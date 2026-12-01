// Copyright 2021-Present Datadog, Inc.
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

use std::collections::HashMap;
use std::ops::Range;
use std::path::{Path, PathBuf};
use std::pin::Pin;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::task::{Context, Poll};
use std::time::Duration;
use std::{fmt, io};

use anyhow::{Context as AnyhhowContext, anyhow};
use async_trait::async_trait;
use aws_config::timeout::TimeoutConfig;
use aws_credential_types::provider::SharedCredentialsProvider;
use aws_sdk_s3::Client as S3Client;
use aws_sdk_s3::config::{Credentials, Region, SharedInterceptor};
use aws_sdk_s3::error::{ProvideErrorMetadata, SdkError};
use aws_sdk_s3::operation::delete_objects::DeleteObjectsOutput;
use aws_sdk_s3::operation::get_object::{GetObjectError, GetObjectOutput};
use aws_sdk_s3::types::builders::ObjectIdentifierBuilder;
use aws_sdk_s3::types::{CompletedMultipartUpload, CompletedPart, Delete, ObjectIdentifier};
use base64::prelude::{BASE64_STANDARD, Engine};
use bytes::Bytes;
use futures::{StreamExt, stream};
use once_cell::sync::{Lazy, OnceCell};
use quickwit_aws::http_client::{S3RemoteIpInterceptor, s3_http_client};
use quickwit_aws::retry::AwsRetryable;
use quickwit_aws::{aws_behavior_version, get_aws_config};
use quickwit_common::metrics::OwnedGaugeGuard;
use quickwit_common::retry::{Retry, RetryParams};
use quickwit_common::thread_pool::with_priority::ThreadPoolWithPriority;
use quickwit_common::uri::Uri;
use quickwit_common::{chunk_range, into_u64_range, rate_limited_warn};
use quickwit_config::{S3EncryptionConfig, S3StorageConfig, StorageTimeoutPolicy};
use regex::Regex;
use tokio::io::{AsyncRead, AsyncReadExt, AsyncWriteExt, BufReader, ReadBuf};
use tokio::sync::Semaphore;
use tracing::{info, instrument, warn};

use crate::metrics::{STORAGE_METRICS, object_storage_get_slice_in_flight_guards};
use crate::metrics_wrappers::{
    ActionLabel, DownloadKind, RequestMetricsWrapperExt, aws_retry_with_metrics, coalesce_segments,
    collect_with_download_metrics, copy_with_download_metrics,
};
use crate::object_storage::MultiPartPolicy;
use crate::stable_deref_bytes::into_owned_bytes;
use crate::storage::SendableAsync;
use crate::{
    BulkDeleteError, DeleteFailure, OwnedBytes, Storage, StorageError, StorageErrorKind,
    StorageResolverError, StorageResult,
};

const MAX_GET_OBJECT_CONNECTIONS_ENV_KEY: &str = "QW_S3_MAX_GET_OBJECT_CONNECTIONS";

/// Maximum number of GetObject attempts in flight at any time. Unlimited when
/// `QW_S3_MAX_GET_OBJECT_CONNECTIONS` is not set. An invalid value is reported as an error
/// when the storage is resolved, see [`S3CompatibleObjectStorage::from_uri_and_client`].
static MAX_GET_OBJECT_CONNECTIONS: Lazy<Result<usize, String>> = Lazy::new(|| {
    let value_opt = std::env::var(MAX_GET_OBJECT_CONNECTIONS_ENV_KEY).ok();
    let max_connections_res = parse_max_get_object_connections(value_opt.as_deref());
    if let (Some(_), Ok(max_connections)) = (&value_opt, &max_connections_res) {
        info!(
            max_connections,
            "using environment variable `{MAX_GET_OBJECT_CONNECTIONS_ENV_KEY}` value"
        );
    }
    max_connections_res
});

fn parse_max_get_object_connections(value_opt: Option<&str>) -> Result<usize, String> {
    let Some(value_str) = value_opt else {
        return Ok(Semaphore::MAX_PERMITS);
    };
    match value_str.trim().parse::<usize>() {
        Ok(max_connections) if (1..=Semaphore::MAX_PERMITS).contains(&max_connections) => {
            Ok(max_connections)
        }
        _ => Err(format!(
            "environment variable `{MAX_GET_OBJECT_CONNECTIONS_ENV_KEY}` must be an integer \
             between 1 and {}, got `{value_str}`",
            Semaphore::MAX_PERMITS
        )),
    }
}

/// Semaphore limiting the number of GetObject attempts in flight at any time.
static GET_OBJECT_CONNECTION_SEMAPHORE: Lazy<Semaphore> = Lazy::new(|| {
    let num_permits = MAX_GET_OBJECT_CONNECTIONS
        .clone()
        .expect("the GetObject connection limit should be validated when resolving the storage");
    Semaphore::new(num_permits)
});

/// A permit from `GET_OBJECT_CONNECTION_SEMAPHORE`. It must be held until the response body
/// has been fully read or dropped.
struct GetObjectConnectionPermit {
    _permit: tokio::sync::SemaphorePermit<'static>,
    _in_use_guard: OwnedGaugeGuard,
}

/// Acquires a connection permit for a GetObject request to `bucket`. The permits are shared by
/// all buckets; the gauges are labelled by bucket to tell which ones hold or wait for them.
async fn acquire_get_object_connection_permit(bucket: &str) -> GetObjectConnectionPermit {
    let mut waiting_guard = OwnedGaugeGuard::from_gauge(
        STORAGE_METRICS
            .object_storage_get_object_connections_waiting
            .with_label_values([bucket]),
    );
    waiting_guard.add(1);
    let permit = GET_OBJECT_CONNECTION_SEMAPHORE
        .acquire()
        .await
        .expect("the semaphore should never be closed");
    drop(waiting_guard);
    let mut in_use_guard = OwnedGaugeGuard::from_gauge(
        STORAGE_METRICS
            .object_storage_get_object_connections_in_use
            .with_label_values([bucket]),
    );
    in_use_guard.add(1);
    GetObjectConnectionPermit {
        _permit: permit,
        _in_use_guard: in_use_guard,
    }
}

/// Wrap the async read handle together with the connection permit to keep the permit alive
/// until the handle is dropped
struct S3AsyncRead<T: AsyncRead + Send + Unpin> {
    read: T,
    _connection_permit: GetObjectConnectionPermit,
}

impl<T: AsyncRead + Send + Unpin> AsyncRead for S3AsyncRead<T> {
    fn poll_read(
        self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buf: &mut ReadBuf<'_>,
    ) -> Poll<io::Result<()>> {
        let self_unpin = self.get_mut();
        Pin::new(&mut self_unpin.read).poll_read(cx, buf)
    }
}

/// Classifies an SDK error for the retry loop: throttled, transient or permanent.
fn into_retry<E>(sdk_error: SdkError<E>) -> Retry<StorageError>
where
    SdkError<E>: AwsRetryable,
    StorageError: From<SdkError<E>>,
{
    if sdk_error.is_throttling() {
        Retry::Throttled(StorageError::from(sdk_error))
    } else if sdk_error.is_retryable() {
        Retry::Transient(StorageError::from(sdk_error))
    } else {
        Retry::Permanent(StorageError::from(sdk_error))
    }
}

/// The deadline of a `get_slice` subject to a timeout policy is this many times the timeout of a
/// single attempt, whatever the number of attempts and including the waits between them: until it
/// completes, it holds resources of its caller, for instance a search permit.
///
/// With [`RetryParams::aggressive`], the throttling backoff between the 5 attempts lasts 5.85s at
/// most, so it fits in the deadline as long as the attempt timeout is at least 2s.
const DEADLINE_FACTOR: u32 = 3;

/// Ranges up to this size are downloaded in [`SMALL_SLICE_CHUNK_NUM_BYTES`] parts, larger ones in
/// [`LARGE_SLICE_CHUNK_NUM_BYTES`] parts. 8 and 16 MiB are the part sizes object stores advise for
/// parallel ranged GETs.
const LARGE_SLICE_MIN_NUM_BYTES: usize = 80 << 20;
const SMALL_SLICE_CHUNK_NUM_BYTES: usize = 8 << 20;
const LARGE_SLICE_CHUNK_NUM_BYTES: usize = 16 << 20;

/// Whether `get_slice` splits large ranges into parallel GETs. On by default; set
/// `QW_S3_GET_SLICE_CHUNKING=false` to fetch every range with a single GET.
static GET_SLICE_CHUNKING_ENABLED: Lazy<bool> =
    Lazy::new(|| quickwit_common::get_bool_from_env("QW_S3_GET_SLICE_CHUNKING", true));

/// The parts in which `get_slice` downloads `range`, in order: a single part up to 8 MiB, 8 MiB
/// parts up to 80 MiB, 16 MiB parts above. The last part holds the remainder.
fn slice_chunks(range: Range<usize>) -> Vec<Range<usize>> {
    let chunk_num_bytes = if range.len() <= LARGE_SLICE_MIN_NUM_BYTES {
        SMALL_SLICE_CHUNK_NUM_BYTES
    } else {
        LARGE_SLICE_CHUNK_NUM_BYTES
    };
    if range.len() <= chunk_num_bytes {
        return vec![range];
    }
    range
        .clone()
        .step_by(chunk_num_bytes)
        .map(|start| start..(start + chunk_num_bytes).min(range.end))
        .collect()
}

/// Records the outcome of a `get_slice` subject to a timeout policy, in the same metric as
/// [`crate::TimeoutAndRetryStorage`]: either it gave up because its last attempt timed out, or it
/// completed, successfully or not, after `num_timeouts` timed-out attempts.
fn record_get_slice_timeout_outcome(num_timeouts: usize, gave_up_on_timeout: bool) {
    if gave_up_on_timeout {
        STORAGE_METRICS.get_slice_timeout_all_timeouts.inc();
    } else {
        STORAGE_METRICS.get_slice_timeout_successes[num_timeouts.min(2)].inc();
    }
}

/// S3-compatible object storage implementation.
pub struct S3CompatibleObjectStorage {
    s3_client: S3Client,
    uri: Uri,
    bucket: String,
    prefix: PathBuf,
    multipart_policy: MultiPartPolicy,
    retry_params: RetryParams,
    disable_multi_object_delete: bool,
    disable_multipart_upload: bool,
    encryption: Option<S3EncryptionConfig>,
    /// Thread pool on which large multi-segment response bodies are assembled into a single
    /// buffer. `None` assembles them inline on the tokio worker. This is not part of the storage
    /// config: it is set by the node that builds the storage (see
    /// [`Self::with_assembly_thread_pool`]).
    assembly_thread_pool: Option<ThreadPoolWithPriority>,
    /// Timeout of each attempt to download a slice. Like the assembly thread pool, it is set by
    /// the node that builds the storage (see [`Self::with_timeout_policy`]).
    timeout_policy: Option<StorageTimeoutPolicy>,
}

impl fmt::Debug for S3CompatibleObjectStorage {
    fn fmt(&self, formatter: &mut fmt::Formatter) -> fmt::Result {
        formatter
            .debug_struct("S3CompatibleObjectStorage")
            .field("bucket", &self.bucket)
            .field("prefix", &self.prefix)
            .field("encryption", &self.encryption)
            .field("assembly_thread_pool", &self.assembly_thread_pool.is_some())
            .finish()
    }
}

pub(super) fn get_credentials_provider(
    s3_storage_config: &S3StorageConfig,
) -> Option<SharedCredentialsProvider> {
    match (
        &s3_storage_config.access_key_id,
        &s3_storage_config.secret_access_key,
    ) {
        (Some(access_key_id), Some(secret_access_key)) => {
            info!("using S3 credentials defined in storage config");
            let credentials = Credentials::from_keys(access_key_id, secret_access_key, None);
            let credentials_provider = SharedCredentialsProvider::new(credentials);
            Some(credentials_provider)
        }
        _ => None,
    }
}

pub(super) fn get_region(s3_storage_config: &S3StorageConfig) -> Option<Region> {
    s3_storage_config.region.clone().map(|region| {
        info!(region=%region, "using S3 region defined in storage config");
        Region::new(region)
    })
}

pub async fn create_s3_client(s3_storage_config: &S3StorageConfig) -> S3Client {
    let aws_config = get_aws_config().await;
    let credentials_provider =
        get_credentials_provider(s3_storage_config).or(aws_config.credentials_provider());
    let region = get_region(s3_storage_config).or(aws_config.region().cloned());
    let mut s3_config = aws_sdk_s3::Config::builder()
        .behavior_version(aws_behavior_version())
        .region(region);

    if let Some(identity_cache) = aws_config.identity_cache() {
        s3_config.set_identity_cache(identity_cache);
    }
    s3_config.set_credentials_provider(credentials_provider);
    s3_config.set_force_path_style(s3_storage_config.force_path_style_access());
    // Records the S3 connection pool's background tasks (socket reads, TLS, HTTP parsing) as
    // `s3` rather than attributing them to whichever caller opened each connection.
    s3_config.set_http_client(aws_config.http_client().map(s3_http_client));
    s3_config.push_interceptor(SharedInterceptor::new(S3RemoteIpInterceptor));
    s3_config.set_retry_config(aws_config.retry_config().cloned());
    s3_config.set_sleep_impl(aws_config.sleep_impl());
    s3_config.set_stalled_stream_protection(aws_config.stalled_stream_protection());
    s3_config.set_timeout_config(Some(
        TimeoutConfig::builder()
            .connect_timeout(Duration::from_secs(5))
            .operation_attempt_timeout(Duration::from_secs(900)) // Single attempt timeout
            .operation_timeout(Duration::from_secs(1800)) // Total timeout
            .build(),
    ));

    if let Some(endpoint) = s3_storage_config.endpoint() {
        info!(endpoint=%endpoint, "using S3 endpoint defined in storage config or environment variable");
        s3_config.set_endpoint_url(Some(endpoint));
    }
    S3Client::from_conf(s3_config.build())
}

impl S3CompatibleObjectStorage {
    /// Creates an object storage given a region and an uri.
    pub async fn from_uri(
        s3_storage_config: &S3StorageConfig,
        uri: &Uri,
    ) -> Result<Self, StorageResolverError> {
        let s3_client = create_s3_client(s3_storage_config).await;
        Self::from_uri_and_client(s3_storage_config, uri, s3_client).await
    }

    /// Creates an object storage given a region, an uri and an S3 client.
    pub async fn from_uri_and_client(
        s3_storage_config: &S3StorageConfig,
        uri: &Uri,
        s3_client: S3Client,
    ) -> Result<Self, StorageResolverError> {
        let (bucket, prefix) = parse_s3_uri(uri).ok_or_else(|| {
            let message = format!("failed to extract bucket name from S3 URI: {uri}");
            StorageResolverError::InvalidUri(message)
        })?;
        MAX_GET_OBJECT_CONNECTIONS
            .as_ref()
            .map_err(|message| StorageResolverError::InvalidConfig(message.clone()))?;
        let retry_params = RetryParams::aggressive();
        let disable_multi_object_delete = s3_storage_config.disable_multi_object_delete;
        let disable_multipart_upload = s3_storage_config.disable_multipart_upload;
        Ok(Self {
            s3_client,
            uri: uri.clone(),
            bucket,
            prefix,
            multipart_policy: MultiPartPolicy::default(),
            retry_params,
            disable_multi_object_delete,
            disable_multipart_upload,
            encryption: s3_storage_config.encryption.clone(),
            assembly_thread_pool: None,
            timeout_policy: None,
        })
    }

    /// Sets a specific for all buckets.
    ///
    /// This method overrides any existing prefix. (It does NOT
    /// append the argument to any existing prefix.)
    pub fn with_prefix(self, prefix: PathBuf) -> Self {
        Self { prefix, ..self }
    }

    /// Assembles large multi-segment response bodies on `thread_pool` instead of the tokio
    /// worker polling the download. See
    /// [`crate::metrics_wrappers::collect_with_download_metrics`] for the threshold.
    pub fn with_assembly_thread_pool(self, thread_pool: ThreadPoolWithPriority) -> Self {
        Self {
            assembly_thread_pool: Some(thread_pool),
            ..self
        }
    }

    /// Applies `timeout_policy` to each attempt to download a slice, response body included. A
    /// timed-out attempt is retried, `max_num_retries` times at most, like any transient error:
    /// waiting for a connection permit and the delays between attempts are not counted in the
    /// timeout. The whole download has a deadline of [`DEADLINE_FACTOR`] times the timeout.
    pub fn with_timeout_policy(self, timeout_policy: StorageTimeoutPolicy) -> Self {
        Self {
            timeout_policy: Some(timeout_policy),
            ..self
        }
    }

    /// Sets the multipart policy.
    ///
    /// See `MultiPartPolicy`.
    #[cfg(feature = "integration-testsuite")]
    pub fn set_policy(&mut self, multipart_policy: MultiPartPolicy) {
        self.multipart_policy = multipart_policy;
    }
}

pub fn parse_s3_uri(uri: &Uri) -> Option<(String, PathBuf)> {
    static S3_URI_PTN: OnceCell<Regex> = OnceCell::new();

    let captures = S3_URI_PTN
        .get_or_init(|| {
            // s3://bucket/path/to/object
            Regex::new(r"s3(\+[^:]+)?://(?P<bucket>[^/]+)(/(?P<prefix>.+))?")
                .expect("The regular expression should compile.")
        })
        .captures(uri.as_str())?;

    let bucket = captures.name("bucket")?.as_str().to_string();
    let prefix = captures
        .name("prefix")
        .map(|prefix_match| PathBuf::from(prefix_match.as_str()))
        .unwrap_or_default();
    Some((bucket, prefix))
}

#[derive(Clone, Debug)]
struct MultipartUploadId(pub String);

#[derive(Clone, Debug)]
struct Part {
    pub part_number: usize,
    pub range: Range<u64>,
    pub md5: md5::Digest,
}

impl Part {
    fn len(&self) -> u64 {
        self.range.end - self.range.start
    }
}

const MD5_CHUNK_SIZE: usize = 1_000_000;

async fn compute_md5<T: AsyncRead + std::marker::Unpin>(mut read: T) -> io::Result<md5::Digest> {
    let mut checksum = md5::Context::new();
    let mut buf = vec![0; MD5_CHUNK_SIZE];
    loop {
        let read_len = read.read(&mut buf).await?;
        checksum.consume(&buf[..read_len]);
        if read_len == 0 {
            return Ok(checksum.finalize());
        }
    }
}

impl S3CompatibleObjectStorage {
    fn key(&self, relative_path: &Path) -> String {
        // FIXME: This may not work on Windows.
        let key_path = self.prefix.join(relative_path);
        key_path.to_string_lossy().to_string()
    }

    fn relative_path(&self, key: &str) -> PathBuf {
        // FIXME: This may not work on Windows.
        Path::new(key)
            .strip_prefix(&self.prefix)
            .expect("The prefix should have been prepended to the key before this method call.")
            .to_path_buf()
    }

    async fn put_single_part_single_try<'a>(
        &'a self,
        bucket: &'a str,
        key: &'a str,
        payload: Box<dyn crate::PutPayload>,
        len: u64,
    ) -> Result<(), Retry<StorageError>> {
        let body = payload
            .byte_stream()
            .await
            .map_err(|io_error| Retry::Permanent(StorageError::from(io_error)))?;

        let mut req_builder = self
            .s3_client
            .put_object()
            .bucket(bucket)
            .key(key)
            .body(body)
            .content_length(len as i64);
        match &self.encryption {
            Some(S3EncryptionConfig::SseC {
                key,
                key_md5,
                read_only: false,
            }) => {
                req_builder = req_builder
                    .set_sse_customer_algorithm(Some("AES256".to_string()))
                    .set_sse_customer_key(Some(key.clone()))
                    .set_sse_customer_key_md5(Some(key_md5.clone()));
            }
            Some(S3EncryptionConfig::SseC {
                read_only: true, ..
            }) => {}
            None => {}
        }
        req_builder
            .send()
            .with_count_and_upload_metrics(ActionLabel::PutObject, bucket, len)
            .await
            .map_err(into_retry)?;
        Ok(())
    }

    async fn put_single_part<'a>(
        &'a self,
        key: &'a str,
        payload: Box<dyn crate::PutPayload>,
        len: u64,
    ) -> StorageResult<()> {
        let bucket = &self.bucket;
        aws_retry_with_metrics(&self.retry_params, ActionLabel::PutObject, || async {
            self.put_single_part_single_try(bucket, key, payload.clone(), len)
                .await
        })
        .await
        .map_err(|error| error.into_inner())?;
        Ok(())
    }

    async fn create_multipart_upload(&self, key: &str) -> StorageResult<MultipartUploadId> {
        let upload_id = aws_retry_with_metrics(
            &self.retry_params,
            ActionLabel::CreateMultipartUpload,
            || async {
                let mut req_builder = self
                    .s3_client
                    .create_multipart_upload()
                    .bucket(self.bucket.clone())
                    .key(key);
                match &self.encryption {
                    Some(S3EncryptionConfig::SseC {
                        key,
                        key_md5,
                        read_only: false,
                    }) => {
                        req_builder = req_builder
                            .set_sse_customer_algorithm(Some("AES256".to_string()))
                            .set_sse_customer_key(Some(key.clone()))
                            .set_sse_customer_key_md5(Some(key_md5.clone()));
                    }
                    Some(S3EncryptionConfig::SseC {
                        read_only: true, ..
                    }) => {}
                    None => {}
                }
                req_builder
                    .send()
                    .with_count_metric(ActionLabel::CreateMultipartUpload, &self.bucket)
                    .await
            },
        )
        .await?
        .upload_id
        .ok_or_else(|| {
            StorageErrorKind::Internal
                .with_error(anyhow!("the returned multipart upload id was null"))
        })?;
        Ok(MultipartUploadId(upload_id))
    }

    async fn create_multipart_requests(
        &self,
        payload: Box<dyn crate::PutPayload>,
        len: u64,
        part_len: u64,
    ) -> io::Result<Vec<Part>> {
        assert!(len > 0);
        let multipart_ranges = chunk_range(0..len as usize, part_len as usize)
            .map(into_u64_range)
            .collect::<Vec<_>>();

        let mut parts = Vec::with_capacity(multipart_ranges.len());

        for (multipart_id, multipart_range) in multipart_ranges.into_iter().enumerate() {
            let read = payload
                .range_byte_stream(multipart_range.clone())
                .await?
                .into_async_read();
            let md5 = compute_md5(read).await?;

            let part = Part {
                part_number: multipart_id + 1, // parts are 1-indexed
                range: multipart_range,
                md5,
            };
            parts.push(part);
        }
        Ok(parts)
    }

    fn build_delete_batch_requests<'a>(
        &self,
        delete_paths: &'a [&'a Path],
    ) -> anyhow::Result<Vec<(&'a [&'a Path], Delete)>> {
        #[cfg(test)]
        const MAX_NUM_KEYS: usize = 3;

        #[cfg(not(test))]
        const MAX_NUM_KEYS: usize = 1_000;

        let path_chunks = delete_paths.chunks(MAX_NUM_KEYS);
        let num_delete_requests = path_chunks.len();
        let mut delete_requests: Vec<(&[&Path], Delete)> = Vec::with_capacity(num_delete_requests);

        for path_chunk in path_chunks {
            let object_ids: Vec<ObjectIdentifier> = path_chunk
                .iter()
                .map(|path| {
                    let key = self.key(path);
                    ObjectIdentifierBuilder::default()
                        .key(key)
                        .build()
                        .context("failed to build object identifier")
                })
                .collect::<anyhow::Result<_>>()?;
            let delete = Delete::builder()
                .set_objects(Some(object_ids))
                .build()
                .context("failed to build delete request")?;
            delete_requests.push((path_chunk, delete));
        }
        Ok(delete_requests)
    }

    async fn upload_part<'a>(
        &'a self,
        upload_id: MultipartUploadId,
        key: &'a str,
        part: Part,
        payload: Box<dyn crate::PutPayload>,
    ) -> Result<CompletedPart, Retry<StorageError>> {
        let byte_stream = payload
            .range_byte_stream(part.range.clone())
            .await
            .map_err(StorageError::from)
            .map_err(Retry::Permanent)?;
        let md5 = BASE64_STANDARD.encode(part.md5.0);

        let mut req_builder = self
            .s3_client
            .upload_part()
            .bucket(self.bucket.clone())
            .key(key)
            .body(byte_stream)
            .content_length(part.len() as i64)
            .content_md5(md5)
            .part_number(part.part_number as i32)
            .upload_id(upload_id.0);
        match &self.encryption {
            Some(S3EncryptionConfig::SseC {
                key,
                key_md5,
                read_only: false,
            }) => {
                req_builder = req_builder
                    .set_sse_customer_algorithm(Some("AES256".to_string()))
                    .set_sse_customer_key(Some(key.clone()))
                    .set_sse_customer_key_md5(Some(key_md5.clone()));
            }
            Some(S3EncryptionConfig::SseC {
                read_only: true, ..
            }) => {}
            None => {}
        }
        let upload_part_output = req_builder
            .send()
            .with_count_and_upload_metrics(ActionLabel::UploadPart, &self.bucket, part.len())
            .await
            .map_err(into_retry)?;

        let completed_part = CompletedPart::builder()
            .set_e_tag(upload_part_output.e_tag)
            .part_number(part.part_number as i32)
            .build();
        Ok(completed_part)
    }

    async fn put_multipart<'a>(
        &'a self,
        key: &'a str,
        payload: Box<dyn crate::PutPayload>,
        part_len: u64,
        total_len: u64,
    ) -> StorageResult<()> {
        let upload_id = self.create_multipart_upload(key).await?;
        let parts = self
            .create_multipart_requests(payload.clone(), total_len, part_len)
            .await?;
        let max_concurrent_upload = self.multipart_policy.max_concurrent_uploads();
        let completed_parts_res: StorageResult<Vec<CompletedPart>> =
            stream::iter(parts.into_iter().map(|part| {
                let payload = payload.clone();
                let upload_id = upload_id.clone();
                aws_retry_with_metrics(&self.retry_params, ActionLabel::UploadPart, move || {
                    self.upload_part(upload_id.clone(), key, part.clone(), payload.clone())
                })
            }))
            .buffered(max_concurrent_upload)
            .collect::<Vec<_>>()
            .await
            .into_iter()
            .map(|res| res.map_err(|e| e.into_inner()))
            .collect();
        match completed_parts_res {
            Ok(completed_parts) => {
                self.complete_multipart_upload(key, completed_parts, &upload_id.0)
                    .await
            }
            Err(upload_error) => {
                let abort_multipart_upload_res: StorageResult<()> =
                    self.abort_multipart_upload(key, &upload_id.0).await;
                if let Err(abort_error) = abort_multipart_upload_res {
                    warn!(
                        key = %key,
                        error = ?abort_error,
                        "Failed to abort multipart upload."
                    );
                }
                Err(upload_error)
            }
        }
    }

    async fn complete_multipart_upload(
        &self,
        key: &str,
        completed_parts: Vec<CompletedPart>,
        upload_id: &str,
    ) -> StorageResult<()> {
        let completed_upload = CompletedMultipartUpload::builder()
            .set_parts(Some(completed_parts))
            .build();
        aws_retry_with_metrics(
            &self.retry_params,
            ActionLabel::CompleteMultipartUpload,
            || async {
                self.s3_client
                    .complete_multipart_upload()
                    .bucket(self.bucket.clone())
                    .key(key)
                    .multipart_upload(completed_upload.clone())
                    .upload_id(upload_id)
                    .send()
                    .with_count_metric(ActionLabel::CompleteMultipartUpload, &self.bucket)
                    .await
            },
        )
        .await?;
        Ok(())
    }

    async fn abort_multipart_upload(&self, key: &str, upload_id: &str) -> StorageResult<()> {
        aws_retry_with_metrics(
            &self.retry_params,
            ActionLabel::AbortMultipartUpload,
            || async {
                self.s3_client
                    .abort_multipart_upload()
                    .bucket(self.bucket.clone())
                    .key(key)
                    .upload_id(upload_id)
                    .send()
                    .with_count_metric(ActionLabel::AbortMultipartUpload, &self.bucket)
                    .await
            },
        )
        .await?;
        Ok(())
    }

    /// Sends a single GetObject request. The returned permit must be kept alive until the body
    /// has been consumed.
    async fn get_object(
        &self,
        path: &Path,
        range_opt: Option<Range<usize>>,
    ) -> Result<(GetObjectOutput, GetObjectConnectionPermit), SdkError<GetObjectError>> {
        let connection_permit = acquire_get_object_connection_permit(&self.bucket).await;
        let get_object_output = self.send_get_object(path, range_opt).await?;
        Ok((get_object_output, connection_permit))
    }

    /// Sends a single GetObject request, on a connection permit acquired by the caller.
    async fn send_get_object(
        &self,
        path: &Path,
        range_opt: Option<Range<usize>>,
    ) -> Result<GetObjectOutput, SdkError<GetObjectError>> {
        let key = self.key(path);
        let range_str = range_opt.map(|range| format!("bytes={}-{}", range.start, range.end - 1));

        let mut req_builder = self
            .s3_client
            .get_object()
            .bucket(self.bucket.clone())
            .key(key)
            .set_range(range_str);
        match &self.encryption {
            Some(S3EncryptionConfig::SseC {
                key,
                key_md5,
                read_only: _,
            }) => {
                req_builder = req_builder
                    .set_sse_customer_algorithm(Some("AES256".to_string()))
                    .set_sse_customer_key(Some(key.clone()))
                    .set_sse_customer_key_md5(Some(key_md5.clone()));
            }
            None => {}
        }
        req_builder
            .send()
            .with_count_and_duration_metrics(ActionLabel::GetObject, &self.bucket)
            .await
    }

    /// A single attempt of [`Self::get_to_bytes`]. The body is read within the attempt: a
    /// connection dropped or stalled while streaming the body fails it, and the whole GET is sent
    /// again.
    async fn get_to_bytes_attempt(
        &self,
        path: &Path,
        range_opt: Option<Range<usize>>,
        _connection_permit: GetObjectConnectionPermit,
    ) -> Result<Bytes, Retry<StorageError>> {
        let download_kind = if range_opt.is_some() {
            DownloadKind::Slice
        } else {
            DownloadKind::Object
        };
        let get_object_output = self
            .send_get_object(path, range_opt.clone())
            .await
            .map_err(into_retry)?;
        // only record ranged get request as being in flight
        let _in_flight_guards =
            range_opt.map(|range| object_storage_get_slice_in_flight_guards(range.len()));
        collect_with_download_metrics(
            get_object_output.body,
            download_kind,
            self.assembly_thread_pool.as_ref(),
        )
        .await
        // GET requests are idempotent, and a body error is a transport failure.
        .map_err(|io_error| Retry::Transient(StorageError::from(io_error)))
    }

    async fn get_to_bytes(
        &self,
        path: &Path,
        range_opt: Option<Range<usize>>,
    ) -> StorageResult<Bytes> {
        // The timeout policy only applies to slices, whose size is known.
        let slice_timeout_policy_opt = range_opt.as_ref().zip(self.timeout_policy.as_ref());
        let num_timeouts = AtomicUsize::new(0);
        let last_attempt_timed_out = AtomicBool::new(false);
        let retry_fut =
            aws_retry_with_metrics(&self.retry_params, ActionLabel::GetObject, || async {
                // Waiting for a connection permit is local queueing: the attempt timeout starts
                // once the permit is acquired.
                let connection_permit = acquire_get_object_connection_permit(&self.bucket).await;
                let attempt = self.get_to_bytes_attempt(path, range_opt.clone(), connection_permit);
                let Some((range, timeout_policy)) = slice_timeout_policy_opt else {
                    return attempt.await;
                };
                let attempt_res =
                    tokio::time::timeout(timeout_policy.timeout(range.len()), attempt).await;
                last_attempt_timed_out.store(attempt_res.is_err(), Ordering::Relaxed);
                attempt_res.unwrap_or_else(|_elapsed| {
                    let error = StorageErrorKind::Timeout
                        .with_error(anyhow!("internal timeout on get_slice"));
                    // Timed-out attempts are retried `max_num_retries` times at most.
                    if num_timeouts.fetch_add(1, Ordering::Relaxed) < timeout_policy.max_num_retries
                    {
                        Err(Retry::Transient(error))
                    } else {
                        Err(Retry::Permanent(error))
                    }
                })
            });
        let Some((range, timeout_policy)) = slice_timeout_policy_opt else {
            return retry_fut.await.map_err(Retry::into_inner);
        };
        let deadline = timeout_policy.timeout(range.len()) * DEADLINE_FACTOR;
        let Ok(payload_res) = tokio::time::timeout(deadline, retry_fut).await else {
            STORAGE_METRICS.get_slice_timeout_deadlines_exceeded.inc();
            rate_limited_warn!(limit_per_min=60, bucket=%self.bucket, key=%self.key(path), num_bytes=range.len(), deadline_secs=deadline.as_secs_f32(), "get_slice deadline exceeded");
            return Err(StorageErrorKind::Timeout
                .with_error(anyhow!("internal timeout on get_slice, deadline exceeded")));
        };
        let num_timeouts = num_timeouts.into_inner();
        let gave_up_on_timeout = payload_res.is_err() && last_attempt_timed_out.into_inner();
        if gave_up_on_timeout {
            rate_limited_warn!(limit_per_min=60, bucket=%self.bucket, key=%self.key(path), num_bytes=range.len(), num_timeouts, "get_slice gave up after a timed-out attempt");
        }
        record_get_slice_timeout_outcome(num_timeouts, gave_up_on_timeout);
        let payload = payload_res.map_err(Retry::into_inner)?;
        Ok(payload)
    }

    /// Downloads a byte range as several ranged GETs sent in parallel (see [`slice_chunks`]), then
    /// joins them in order. A single connection streams well below what the node can receive on
    /// some object stores, so a large range downloads faster in parts. Each part is a full
    /// [`Self::get_to_bytes`]: its own connection permit, retries and timeout, sized to the part.
    async fn get_slice_in_chunks(&self, path: &Path, range: Range<usize>) -> StorageResult<Bytes> {
        let chunks = if *GET_SLICE_CHUNKING_ENABLED {
            slice_chunks(range.clone())
        } else {
            vec![range.clone()]
        };
        if chunks.len() == 1 {
            return self.get_to_bytes(path, Some(range)).await;
        }
        let parts = futures::future::try_join_all(
            chunks
                .into_iter()
                .map(|chunk| self.get_to_bytes(path, Some(chunk))),
        )
        .await?;
        // This copies every byte once more. Before making it a production feature, download the
        // parts straight into one buffer instead.
        let bytes =
            coalesce_segments(parts, range.len(), self.assembly_thread_pool.as_ref()).await?;
        Ok(bytes)
    }

    /// Bulk delete implementation based on the DeleteObject API:
    /// <https://docs.aws.amazon.com/AmazonS3/latest/API/API_DeleteObject.html>
    async fn bulk_delete_single(&self, paths: &[&Path]) -> Result<(), BulkDeleteError> {
        let mut successes = Vec::with_capacity(paths.len());
        let mut failures = HashMap::new();

        let futures = paths
            .iter()
            .map(|path| async move {
                let delete_res = self.delete(path).await;
                (path, delete_res)
            })
            .collect::<Vec<_>>();
        let mut stream = futures::stream::iter(futures).buffer_unordered(100);

        while let Some((path, delete_res)) = stream.next().await {
            match delete_res {
                Ok(_) => successes.push(path.to_path_buf()),
                Err(error) => {
                    let failure = DeleteFailure {
                        error: Some(error),
                        ..Default::default()
                    };
                    failures.insert(path.to_path_buf(), failure);
                }
            };
        }
        if failures.is_empty() {
            Ok(())
        } else {
            Err(BulkDeleteError {
                successes,
                failures,
                ..Default::default()
            })
        }
    }

    /// Bulk delete implementation based on the DeleteObjects API, also called Multi-Object Delete
    /// API: <https://docs.aws.amazon.com/AmazonS3/latest/API/API_DeleteObjects.html>
    async fn bulk_delete_multi(&self, paths: &[&Path]) -> Result<(), BulkDeleteError> {
        let delete_requests: Vec<(&[&Path], Delete)> = self
            .build_delete_batch_requests(paths)
            .map_err(|error: anyhow::Error| {
                let unattempted = paths.iter().copied().map(Path::to_path_buf).collect();
                BulkDeleteError {
                    error: Some(StorageErrorKind::Internal.with_error(error)),
                    successes: Default::default(),
                    failures: Default::default(),
                    unattempted,
                }
            })?;

        let mut error = None;
        let mut successes = Vec::with_capacity(paths.len());
        let mut failures = HashMap::new();
        let mut unattempted = Vec::new();

        let mut delete_requests_it = delete_requests.iter();

        for (path_chunk, delete) in &mut delete_requests_it {
            let delete_objects_res: StorageResult<DeleteObjectsOutput> =
                aws_retry_with_metrics(&self.retry_params, ActionLabel::DeleteObjects, || async {
                    self.s3_client
                        .delete_objects()
                        .bucket(self.bucket.clone())
                        .delete(delete.clone())
                        .send()
                        .with_count_and_duration_metrics(ActionLabel::DeleteObjects, &self.bucket)
                        .await
                })
                .await
                .map_err(Into::into);

            match delete_objects_res {
                Ok(delete_objects_output) => {
                    if let Some(deleted_objects) = delete_objects_output.deleted {
                        for deleted_object in deleted_objects {
                            if let Some(key) = deleted_object.key {
                                let path = self.relative_path(&key);
                                successes.push(path);
                            }
                        }
                    }
                    if let Some(s3_errors) = delete_objects_output.errors {
                        for s3_error in s3_errors {
                            if let Some(key) = s3_error.key {
                                let path = self.relative_path(&key);
                                match s3_error.code {
                                    Some(code) if code == "NoSuchKey" => {
                                        successes.push(path);
                                    }
                                    _ => {
                                        let failure = DeleteFailure {
                                            code: s3_error.code,
                                            message: s3_error.message,
                                            ..Default::default()
                                        };
                                        failures.insert(path, failure);
                                    }
                                }
                            }
                        }
                    }
                }
                Err(delete_objects_error) => {
                    error = Some(delete_objects_error);
                    unattempted.extend(path_chunk.iter().copied().map(PathBuf::from));
                    break;
                }
            }
        }

        if error.is_none() && failures.is_empty() {
            return Ok(());
        }

        // Do we have remaining requests?
        for (path_chunk, _) in delete_requests_it {
            unattempted.extend(path_chunk.iter().copied().map(PathBuf::from));
        }

        Err(BulkDeleteError {
            error,
            successes,
            failures,
            unattempted,
        })
    }
}

#[async_trait]
impl Storage for S3CompatibleObjectStorage {
    async fn check_connectivity(&self) -> anyhow::Result<()> {
        self.s3_client
            .list_objects_v2()
            .bucket(self.bucket.clone())
            .max_keys(1)
            .send()
            .with_count_metric(ActionLabel::ListObjects, &self.bucket)
            .await?;
        Ok(())
    }

    async fn put(
        &self,
        path: &Path,
        payload: Box<dyn crate::PutPayload>,
    ) -> crate::StorageResult<()> {
        let key = self.key(path);
        let total_len = payload.len();
        let part_num_bytes = self.multipart_policy.part_num_bytes(total_len);
        if self.disable_multipart_upload || part_num_bytes >= total_len {
            self.put_single_part(&key, payload, total_len).await?;
        } else {
            self.put_multipart(&key, payload, part_num_bytes, total_len)
                .await?;
        }
        Ok(())
    }

    async fn copy_to(&self, path: &Path, output: &mut dyn SendableAsync) -> StorageResult<()> {
        let (get_object_output, connection_permit) =
            aws_retry_with_metrics(&self.retry_params, ActionLabel::GetObject, || {
                self.get_object(path, None)
            })
            .await?;
        let mut body_read = BufReader::new(get_object_output.body.into_async_read());
        copy_with_download_metrics(&mut body_read, output, DownloadKind::Object).await?;
        // The body has been fully read: release the connection before flushing the output.
        drop(body_read);
        drop(connection_permit);
        output.flush().await?;
        Ok(())
    }

    async fn delete(&self, path: &Path) -> StorageResult<()> {
        let bucket = self.bucket.clone();
        let key = self.key(path);
        let delete_res =
            aws_retry_with_metrics(&self.retry_params, ActionLabel::DeleteObject, || async {
                self.s3_client
                    .delete_object()
                    .bucket(&bucket)
                    .key(&key)
                    .send()
                    .with_count_and_duration_metrics(ActionLabel::DeleteObject, &bucket)
                    .await
            })
            .await;

        match delete_res {
            Ok(_) => Ok(()),
            Err(error) if error.code() == Some("NoSuchKey") => Ok(()),
            Err(error) => Err(error.into()),
        }
    }

    async fn bulk_delete<'a>(&self, paths: &[&'a Path]) -> Result<(), BulkDeleteError> {
        if self.disable_multi_object_delete {
            self.bulk_delete_single(paths).await
        } else {
            self.bulk_delete_multi(paths).await
        }
    }

    #[instrument(level = "debug", skip(self, range), fields(range.start = range.start, range.end = range.end))]
    async fn get_slice(&self, path: &Path, range: Range<usize>) -> StorageResult<OwnedBytes> {
        self.get_slice_in_chunks(path, range.clone())
            .await
            .map(into_owned_bytes)
            .map_err(|err| {
                err.add_context(format!(
                    "failed to fetch slice {:?} for object: {}/{}",
                    range,
                    self.uri,
                    path.display(),
                ))
            })
    }

    #[instrument(level = "debug", skip(self, range), fields(range.start = range.start, range.end = range.end))]
    async fn get_slice_stream(
        &self,
        path: &Path,
        range: Range<usize>,
    ) -> crate::StorageResult<Box<dyn AsyncRead + Send + Unpin>> {
        let (get_object_output, connection_permit) =
            aws_retry_with_metrics(&self.retry_params, ActionLabel::GetObject, || {
                self.get_object(path, Some(range.clone()))
            })
            .await?;
        Ok(Box::new(S3AsyncRead {
            read: get_object_output.body.into_async_read(),
            _connection_permit: connection_permit,
        }))
    }

    #[instrument(level = "debug", skip(self), fields(num_bytes_fetched))]
    async fn get_all(&self, path: &Path) -> StorageResult<OwnedBytes> {
        let bytes = self
            .get_to_bytes(path, None)
            .await
            .map(into_owned_bytes)
            .map_err(|err| {
                err.add_context(format!(
                    "failed to fetch object: {}/{}",
                    self.uri,
                    path.display()
                ))
            })?;
        tracing::Span::current().record("num_bytes_fetched", bytes.len());
        Ok(bytes)
    }

    async fn file_num_bytes(&self, path: &Path) -> StorageResult<u64> {
        let bucket = self.bucket.clone();
        let key = self.key(path);
        let head_object_output =
            aws_retry_with_metrics(&self.retry_params, ActionLabel::HeadObject, || async {
                let mut req_builder = self.s3_client.head_object().bucket(&bucket).key(&key);
                match &self.encryption {
                    Some(S3EncryptionConfig::SseC {
                        key,
                        key_md5,
                        read_only: _,
                    }) => {
                        req_builder = req_builder
                            .set_sse_customer_algorithm(Some("AES256".to_string()))
                            .set_sse_customer_key(Some(key.clone()))
                            .set_sse_customer_key_md5(Some(key_md5.clone()));
                    }
                    None => {}
                }
                req_builder
                    .send()
                    .with_count_metric(ActionLabel::HeadObject, &bucket)
                    .await
            })
            .await?;

        Ok(head_object_output.content_length().unwrap_or(0) as u64)
    }

    fn uri(&self) -> &Uri {
        &self.uri
    }

    fn timeout_policy(&self) -> Option<StorageTimeoutPolicy> {
        self.timeout_policy.clone()
    }
}

#[cfg(test)]
mod tests {

    use std::path::PathBuf;

    use aws_sdk_s3::config::{Credentials, Region};
    use aws_sdk_s3::primitives::SdkBody;
    use aws_smithy_runtime::client::http::test_util::{ReplayEvent, StaticReplayClient};
    use hyper::http;
    use quickwit_aws::aws_behavior_version;
    use quickwit_common::chunk_range;
    use quickwit_common::uri::Uri;

    use super::*;
    use crate::{MultiPartPolicy, S3CompatibleObjectStorage};

    #[tokio::test]
    async fn test_md5_calc() -> std::io::Result<()> {
        let data = (0..1_500_000).map(|el| el as u8).collect::<Vec<_>>();
        let md5 = compute_md5(data.as_slice()).await?;
        assert_eq!(md5, md5::compute(data));

        Ok(())
    }

    #[test]
    fn test_parse_max_get_object_connections() {
        assert_eq!(
            parse_max_get_object_connections(None),
            Ok(Semaphore::MAX_PERMITS)
        );
        assert_eq!(parse_max_get_object_connections(Some("2048")), Ok(2048));
        assert_eq!(parse_max_get_object_connections(Some(" 1 ")), Ok(1));
        let max_permits = Semaphore::MAX_PERMITS.to_string();
        assert_eq!(
            parse_max_get_object_connections(Some(&max_permits)),
            Ok(Semaphore::MAX_PERMITS)
        );
        let too_many_permits = (Semaphore::MAX_PERMITS + 1).to_string();
        for invalid_value in ["0", "-1", "", "abc", "1.5", too_many_permits.as_str()] {
            parse_max_get_object_connections(Some(invalid_value)).unwrap_err();
        }
    }

    #[tokio::test]
    async fn test_get_object_connection_permit_gauges_by_bucket() {
        // Buckets of their own: the gauges are shared with the other tests.
        let in_use = |bucket| {
            STORAGE_METRICS
                .object_storage_get_object_connections_in_use
                .with_label_values([bucket])
                .get()
        };
        let permit = acquire_get_object_connection_permit("test-permit-gauges-a").await;
        assert_eq!(in_use("test-permit-gauges-a"), 1);
        assert_eq!(in_use("test-permit-gauges-b"), 0);
        drop(permit);
        assert_eq!(in_use("test-permit-gauges-a"), 0);
    }

    #[test]
    fn test_split_range_into_chunks_inexact() {
        assert_eq!(
            chunk_range(0..11, 3).collect::<Vec<_>>(),
            vec![0..3, 3..6, 6..9, 9..11]
        );
    }
    #[test]
    fn test_split_range_into_chunks_exact() {
        assert_eq!(
            chunk_range(0..9, 3).collect::<Vec<_>>(),
            vec![0..3, 3..6, 6..9]
        );
    }

    #[test]
    fn test_split_range_empty() {
        assert!(chunk_range(0..0, 1).collect::<Vec<_>>().is_empty());
    }

    #[test]
    fn test_parse_uri() {
        assert_eq!(
            parse_s3_uri(&Uri::for_test("s3://bucket/path/to/object")),
            Some(("bucket".to_string(), PathBuf::from("path/to/object")))
        );
        assert_eq!(
            parse_s3_uri(&Uri::for_test("s3://bucket/path")),
            Some(("bucket".to_string(), PathBuf::from("path")))
        );
        assert_eq!(
            parse_s3_uri(&Uri::for_test("s3://bucket/path/to/object")),
            Some(("bucket".to_string(), PathBuf::from("path/to/object")))
        );
        assert_eq!(
            parse_s3_uri(&Uri::for_test("s3://bucket/")),
            Some(("bucket".to_string(), PathBuf::from("")))
        );
        assert_eq!(
            parse_s3_uri(&Uri::for_test("s3://bucket")),
            Some(("bucket".to_string(), PathBuf::from("")))
        );
        assert_eq!(parse_s3_uri(&Uri::for_test("ram://path/to/file")), None);
    }

    #[tokio::test]
    async fn test_s3_compatible_storage_relative_path() {
        let sdk_config = aws_config::defaults(aws_behavior_version()).load().await;
        let s3_client = S3Client::new(&sdk_config);
        let uri = Uri::for_test("s3://bucket/indexes");
        let bucket = "bucket".to_string();
        let prefix = PathBuf::new();

        let mut s3_storage = S3CompatibleObjectStorage {
            s3_client,
            uri,
            bucket,
            prefix,
            multipart_policy: MultiPartPolicy::default(),
            retry_params: RetryParams::for_test(),
            disable_multi_object_delete: false,
            disable_multipart_upload: false,
            encryption: None,
            assembly_thread_pool: None,
            timeout_policy: None,
        };
        assert_eq!(
            s3_storage.relative_path("indexes/foo"),
            PathBuf::from("indexes/foo")
        );

        s3_storage.prefix = PathBuf::from("indexes");

        assert_eq!(
            s3_storage.relative_path("indexes/foo"),
            PathBuf::from("foo")
        );
    }

    #[tokio::test]
    async fn test_s3_compatible_storage_bulk_delete_single() {
        let client = StaticReplayClient::new(vec![
            ReplayEvent::new(
                http::Request::builder().body(SdkBody::empty()).unwrap(),
                http::Response::builder().body(SdkBody::empty()).unwrap(),
            ),
            ReplayEvent::new(
                http::Request::builder().body(SdkBody::empty()).unwrap(),
                http::Response::builder().body(SdkBody::empty()).unwrap(),
            ),
        ]);
        let credentials = Credentials::new("mock_key", "mock_secret", None, None, "mock_provider");
        let config = aws_sdk_s3::Config::builder()
            .behavior_version(aws_behavior_version())
            .region(Some(Region::new("Foo")))
            .http_client(client.clone())
            .credentials_provider(credentials)
            .build();
        let s3_client = S3Client::from_conf(config);
        let uri = Uri::for_test("s3://bucket/indexes");
        let bucket = "bucket".to_string();
        let prefix = PathBuf::new();

        let s3_storage = S3CompatibleObjectStorage {
            s3_client,
            uri,
            bucket,
            prefix,
            multipart_policy: MultiPartPolicy::default(),
            retry_params: RetryParams::for_test(),
            disable_multi_object_delete: true,
            disable_multipart_upload: false,
            encryption: None,
            assembly_thread_pool: None,
            timeout_policy: None,
        };
        let _ = s3_storage
            .bulk_delete(&[Path::new("foo"), Path::new("bar")])
            .await;

        let requests = client.actual_requests().collect::<Vec<_>>();
        assert_eq!(requests.len(), 2);
        assert!(requests[0].uri().to_string().ends_with("DeleteObject"));
    }

    #[tokio::test]
    async fn test_s3_compatible_storage_bulk_delete_multi() {
        let client = StaticReplayClient::new(vec![ReplayEvent::new(
            http::Request::builder().body(SdkBody::empty()).unwrap(),
            http::Response::builder().body(SdkBody::empty()).unwrap(),
        )]);
        let credentials = Credentials::new("mock_key", "mock_secret", None, None, "mock_provider");
        let config = aws_sdk_s3::Config::builder()
            .behavior_version(aws_behavior_version())
            .region(Some(Region::new("Foo")))
            .http_client(client.clone())
            .credentials_provider(credentials)
            .build();
        let s3_client = S3Client::from_conf(config);
        let uri = Uri::for_test("s3://bucket/indexes");
        let bucket = "bucket".to_string();
        let prefix = PathBuf::new();

        let s3_storage = S3CompatibleObjectStorage {
            s3_client,
            uri,
            bucket,
            prefix,
            multipart_policy: MultiPartPolicy::default(),
            retry_params: RetryParams::for_test(),
            disable_multi_object_delete: false,
            disable_multipart_upload: false,
            encryption: None,
            assembly_thread_pool: None,
            timeout_policy: None,
        };
        let _ = s3_storage
            .bulk_delete(&[Path::new("foo"), Path::new("bar")])
            .await;

        let requests = client.actual_requests().collect::<Vec<_>>();
        assert_eq!(requests.len(), 1);
        assert!(requests[0].uri().to_string().ends_with("delete"));
    }

    #[tokio::test]
    async fn test_s3_compatible_storage_bulk_delete_multi_errors() {
        let client = StaticReplayClient::new(vec![
            ReplayEvent::new(
                // This is quite fragile, currently this is *not* validated by the SDK
                // but may in future, that being said, there is no way to know what the
                // request should look like until it raises an error in reality as this
                // is up to how the validation is implemented.
                http::Request::builder().body(SdkBody::empty()).unwrap(),
                http::Response::builder()
                    .status(200)
                    .body(SdkBody::from(
                        r#"<?xml version="1.0" encoding="UTF-8"?>
                        <DeleteResult xmlns="http://s3.amazonaws.com/doc/2006-03-01/">
                            <Deleted>
                                <Key>foo</Key>
                            </Deleted>
                            <Error>
                                <Key>bar</Key>
                                <Code>NoSuchKey</Code>
                                <Message>The specified key does not exist</Message>
                            </Error>
                            <Error>
                                <Key>baz</Key>
                                <Code>AccessDenied</Code>
                                <Message>Access Denied</Message>
                            </Error>
                        </DeleteResult>"#
                    ))
                    .unwrap()
            ),
            ReplayEvent::new(
                // This is quite fragile, currently this is *not* validated by the SDK
                // but may in future, that being said, there is no way to know what the
                // request should look like until it raises an error in reality as this
                // is up to how the validation is implemented.
                http::Request::builder().body(SdkBody::empty()).unwrap(),
                http::Response::builder()
                    .status(400)
                    .body(SdkBody::from(
                        r#"<?xml version="1.0" encoding="UTF-8"?>
                        <Error>
                            <Code>MalformedXML</Code>
                            <Message>The XML you provided was not well-formed or did not validate against our published schema.</Message>
                            <RequestId>264A17BF16E9E80A</RequestId>
                            <HostId>P3xqrhuhYxlrefdw3rEzmJh8z5KDtGzb+/FB7oiQaScI9Yaxd8olYXc7d1111ab+</HostId>
                        </Error>"#
                    ))
                    .unwrap()
            ),
        ]);
        let credentials = Credentials::new("mock_key", "mock_secret", None, None, "mock_provider");
        let config = aws_sdk_s3::Config::builder()
            .behavior_version(aws_behavior_version())
            .region(Some(Region::new("Foo")))
            .http_client(client)
            .credentials_provider(credentials)
            .build();
        let s3_client = S3Client::from_conf(config);
        let uri = Uri::for_test("s3://bucket/indexes");
        let bucket = "bucket".to_string();
        let prefix = PathBuf::new();

        let s3_storage = S3CompatibleObjectStorage {
            s3_client,
            uri,
            bucket,
            prefix,
            multipart_policy: MultiPartPolicy::default(),
            retry_params: RetryParams::for_test(),
            disable_multi_object_delete: false,
            disable_multipart_upload: false,
            encryption: None,
            assembly_thread_pool: None,
            timeout_policy: None,
        };
        let bulk_delete_error = s3_storage
            .bulk_delete(&[
                Path::new("foo"),
                Path::new("bar"),
                Path::new("baz"),
                Path::new("foobar"),
                Path::new("foobaz"),
                Path::new("barfoo"),
                Path::new("barbaz"),
            ])
            .await
            .unwrap_err();

        assert_eq!(
            bulk_delete_error.successes,
            [PathBuf::from("foo"), PathBuf::from("bar")]
        );
        let failure = bulk_delete_error.failures.get(Path::new("baz")).unwrap();
        assert_eq!(failure.code.as_ref().unwrap(), "AccessDenied");
        assert_eq!(failure.message.as_ref().unwrap(), "Access Denied");
        assert!(failure.error.is_none());

        assert_eq!(
            bulk_delete_error.unattempted,
            [
                PathBuf::from("foobar"),
                PathBuf::from("foobaz"),
                PathBuf::from("barfoo"),
                PathBuf::from("barbaz")
            ]
        );
        let delete_objects_error = bulk_delete_error.error.unwrap();
        assert!(delete_objects_error.to_string().contains("MalformedXML"));
    }

    #[tokio::test]
    async fn test_s3_compatible_storage_retry_put() {
        let client = StaticReplayClient::new(vec![
            ReplayEvent::new(
                // This is quite fragile, currently this is *not* validated by the SDK
                // but may in future, that being said, there is no way to know what the
                // request should look like until it raises an error in reality as this
                // is up to how the validation is implemented.
                http::Request::builder().body(SdkBody::empty()).unwrap(),
                http::Response::builder()
                    .status(429)
                    .body(SdkBody::from(
                        r#"<?xml version="1.0" encoding="UTF-8"?>
                        <Error>
                          <Code>SlowDown</Code>
                          <Message>message</Message>
                          <Resource>/my-path</Resource>
                          <RequestId>4442587FB7D0A2F9</RequestId>
                        </Error>"#,
                    ))
                    .unwrap(),
            ),
            ReplayEvent::new(
                // This is quite fragile, currently this is *not* validated by the SDK
                // but may in future, that being said, there is no way to know what the
                // request should look like until it raises an error in reality as this
                // is up to how the validation is implemented.
                http::Request::builder().body(SdkBody::empty()).unwrap(),
                http::Response::builder()
                    .status(200)
                    .body(SdkBody::empty())
                    .unwrap(),
            ),
        ]);
        let credentials = Credentials::new("mock_key", "mock_secret", None, None, "mock_provider");
        let config = aws_sdk_s3::Config::builder()
            .behavior_version(aws_behavior_version())
            .region(Some(Region::new("Foo")))
            .http_client(client)
            .credentials_provider(credentials)
            .build();
        let s3_client = S3Client::from_conf(config);
        let uri = Uri::for_test("s3://bucket/indexes");
        let bucket = "bucket".to_string();
        let prefix = PathBuf::new();

        let s3_storage = S3CompatibleObjectStorage {
            s3_client,
            uri,
            bucket,
            prefix,
            multipart_policy: MultiPartPolicy::default(),
            retry_params: RetryParams::for_test(),
            disable_multi_object_delete: false,
            disable_multipart_upload: false,
            encryption: None,
            assembly_thread_pool: None,
            timeout_policy: None,
        };
        s3_storage
            .put(Path::new("my-path"), Box::new(vec![1, 2, 3]))
            .await
            .unwrap();
    }

    /// A response whose body streams a few bytes, then fails as if the connection was reset.
    fn get_object_event_with_body_error() -> ReplayEvent {
        let failing_body = http_body_util::StreamBody::new(futures::stream::iter(vec![
            Ok(hyper::body::Frame::data(Bytes::from_static(b"ab"))),
            Err(io::Error::new(
                io::ErrorKind::ConnectionReset,
                "connection reset",
            )),
        ]));
        ReplayEvent::new(
            http::Request::builder().body(SdkBody::empty()).unwrap(),
            http::Response::builder()
                .status(206)
                .body(SdkBody::from_body_1_x(failing_body))
                .unwrap(),
        )
    }

    fn s3_storage_for_get_test(client: StaticReplayClient) -> S3CompatibleObjectStorage {
        let credentials = Credentials::new("mock_key", "mock_secret", None, None, "mock_provider");
        let config = aws_sdk_s3::Config::builder()
            .behavior_version(aws_behavior_version())
            .region(Some(Region::new("Foo")))
            .http_client(client)
            .credentials_provider(credentials)
            .build();
        S3CompatibleObjectStorage {
            s3_client: S3Client::from_conf(config),
            uri: Uri::for_test("s3://bucket/indexes"),
            bucket: "bucket".to_string(),
            prefix: PathBuf::new(),
            multipart_policy: MultiPartPolicy::default(),
            retry_params: RetryParams::for_test(),
            disable_multi_object_delete: false,
            disable_multipart_upload: false,
            encryption: None,
            assembly_thread_pool: None,
            timeout_policy: None,
        }
    }

    #[test]
    fn test_slice_chunks() {
        const MIB: usize = 1 << 20;
        // Up to 8 MiB: a single GET.
        assert_eq!(slice_chunks(0..8 * MIB), vec![0..8 * MIB]);
        // Above 8 MiB and up to 80 MiB: 8 MiB parts, the last one holding the remainder.
        assert_eq!(
            slice_chunks(0..8 * MIB + 1),
            vec![0..8 * MIB, 8 * MIB..8 * MIB + 1]
        );
        let parts = slice_chunks(0..80 * MIB);
        assert_eq!(parts.len(), 10);
        assert!(parts.iter().all(|part| part.len() == 8 * MIB));
        // Above 80 MiB: 16 MiB parts.
        let parts = slice_chunks(0..80 * MIB + 1);
        assert_eq!(parts.len(), 6);
        assert!(parts[..5].iter().all(|part| part.len() == 16 * MIB));
        assert_eq!(parts[5], 80 * MIB..80 * MIB + 1);
        assert_eq!(slice_chunks(0..177 * MIB).len(), 12);
        // Parts cover the range exactly, in order, also when it does not start at 0.
        let range = 3..3 + 20 * MIB;
        let parts = slice_chunks(range.clone());
        assert_eq!(parts.first().unwrap().start, range.start);
        assert_eq!(parts.last().unwrap().end, range.end);
        assert!(parts.windows(2).all(|pair| pair[0].end == pair[1].start));
    }

    #[tokio::test]
    async fn test_s3_compatible_storage_get_slice_downloads_large_range_in_parallel_parts() {
        const MIB: usize = 1 << 20;
        let first_part = vec![b'a'; 8 * MIB];
        let second_part = vec![b'a'; MIB];
        // Both bodies hold the same byte, so the result does not depend on which part the
        // replay client answers first.
        let client = StaticReplayClient::new(vec![
            get_object_event(206, SdkBody::from(first_part)),
            get_object_event(206, SdkBody::from(second_part)),
        ]);
        let s3_storage = s3_storage_for_get_test(client.clone());

        let slice = s3_storage
            .get_slice(Path::new("my-path"), 0..9 * MIB)
            .await
            .unwrap();

        assert_eq!(slice.len(), 9 * MIB);
        assert!(slice.as_slice().iter().all(|byte| *byte == b'a'));
        let mut ranges: Vec<String> = client
            .actual_requests()
            .map(|request| request.headers().get("range").unwrap().to_string())
            .collect();
        ranges.sort();
        assert_eq!(ranges, vec!["bytes=0-8388607", "bytes=8388608-9437183"]);
    }

    #[tokio::test]
    async fn test_s3_compatible_storage_get_slice_retries_body_error() {
        let client = StaticReplayClient::new(vec![
            get_object_event_with_body_error(),
            ReplayEvent::new(
                http::Request::builder().body(SdkBody::empty()).unwrap(),
                http::Response::builder()
                    .status(206)
                    .body(SdkBody::from("abcd"))
                    .unwrap(),
            ),
        ]);
        let s3_storage = s3_storage_for_get_test(client.clone());

        let slice = s3_storage
            .get_slice(Path::new("my-path"), 0..4)
            .await
            .unwrap();
        assert_eq!(slice.as_slice(), b"abcd");
        assert_eq!(client.actual_requests().count(), 2);
    }

    #[tokio::test]
    async fn test_s3_compatible_storage_get_slice_body_error_exhausts_retries() {
        let retry_params = RetryParams::for_test();
        let client = StaticReplayClient::new(
            (0..retry_params.max_attempts)
                .map(|_| get_object_event_with_body_error())
                .collect(),
        );
        let s3_storage = s3_storage_for_get_test(client.clone());

        let error = s3_storage
            .get_slice(Path::new("my-path"), 0..4)
            .await
            .unwrap_err();
        assert_eq!(error.kind(), StorageErrorKind::Io);
        assert_eq!(client.actual_requests().count(), retry_params.max_attempts);
    }

    fn get_object_event(status: u16, body: SdkBody) -> ReplayEvent {
        ReplayEvent::new(
            http::Request::builder().body(SdkBody::empty()).unwrap(),
            http::Response::builder().status(status).body(body).unwrap(),
        )
    }

    fn get_object_error_event(status: u16, code: &str) -> ReplayEvent {
        let body = format!("<Error><Code>{code}</Code><Message>message</Message></Error>");
        get_object_event(status, SdkBody::from(body))
    }

    /// A response whose body never arrives: only a timeout can end the attempt.
    fn get_object_event_with_pending_body() -> ReplayEvent {
        let pending_body = http_body_util::StreamBody::new(futures::stream::pending::<
            Result<hyper::body::Frame<Bytes>, io::Error>,
        >());
        get_object_event(206, SdkBody::from_body_1_x(pending_body))
    }

    fn timeout_policy(timeout: Duration, max_num_retries: usize) -> StorageTimeoutPolicy {
        StorageTimeoutPolicy {
            min_throughtput_bytes_per_secs: 0,
            timeout_millis: timeout.as_millis() as u64,
            max_num_retries,
        }
    }

    #[tokio::test]
    async fn test_s3_compatible_storage_get_slice_retries_timed_out_attempt() {
        tokio::time::pause();
        let client = StaticReplayClient::new(vec![
            get_object_event_with_pending_body(),
            get_object_event(206, SdkBody::from("abcd")),
        ]);
        let s3_storage = s3_storage_for_get_test(client.clone())
            .with_timeout_policy(timeout_policy(Duration::from_secs(2), 1));

        let slice = s3_storage
            .get_slice(Path::new("my-path"), 0..4)
            .await
            .unwrap();
        assert_eq!(slice.as_slice(), b"abcd");
        assert_eq!(client.actual_requests().count(), 2);
    }

    #[tokio::test]
    async fn test_s3_compatible_storage_get_slice_timeout_without_retries() {
        tokio::time::pause();
        let client = StaticReplayClient::new(vec![
            get_object_event_with_pending_body(),
            get_object_event(206, SdkBody::from("abcd")),
        ]);
        let s3_storage = s3_storage_for_get_test(client.clone())
            .with_timeout_policy(timeout_policy(Duration::from_secs(2), 0));

        let error = s3_storage
            .get_slice(Path::new("my-path"), 0..4)
            .await
            .unwrap_err();
        assert_eq!(error.kind(), StorageErrorKind::Timeout);
        assert_eq!(client.actual_requests().count(), 1);
    }

    #[tokio::test]
    async fn test_s3_compatible_storage_get_slice_timeout_excludes_backoff() {
        tokio::time::pause();
        let client = StaticReplayClient::new(vec![
            get_object_error_event(503, "SlowDown"),
            get_object_event(206, SdkBody::from("abcd")),
        ]);
        // The backoff after the throttling error, 1 to 1.999s (jittered), is at least the 1s
        // attempt timeout, yet under the deadline (at least 2s): only the attempts are timed.
        let s3_storage = S3CompatibleObjectStorage {
            retry_params: RetryParams {
                base_delay: Duration::from_millis(1_999),
                max_delay: Duration::from_secs(10),
                max_attempts: 3,
                throttling_base_delay: Duration::from_millis(1_999),
                throttling_max_delay: Duration::from_secs(10),
            },
            ..s3_storage_for_get_test(client.clone())
        }
        .with_timeout_policy(timeout_policy(Duration::from_secs(1), 0));

        let slice = s3_storage
            .get_slice(Path::new("my-path"), 0..4)
            .await
            .unwrap();
        assert_eq!(slice.as_slice(), b"abcd");
        assert_eq!(client.actual_requests().count(), 2);
    }

    /// Returns how long `read` waited before retrying after an error response with `code`.
    /// Time must be paused.
    async fn retry_delay(
        status: u16,
        code: &str,
        read: impl AsyncFn(&S3CompatibleObjectStorage),
    ) -> Duration {
        let client = StaticReplayClient::new(vec![
            get_object_error_event(status, code),
            get_object_event(206, SdkBody::from("abcd")),
        ]);
        let s3_storage = S3CompatibleObjectStorage {
            retry_params: RetryParams {
                base_delay: Duration::from_millis(100),
                max_delay: Duration::from_secs(10),
                max_attempts: 2,
                throttling_base_delay: Duration::from_millis(300),
                throttling_max_delay: Duration::from_secs(10),
            },
            ..s3_storage_for_get_test(client)
        };
        let start = tokio::time::Instant::now();
        read(&s3_storage).await;
        start.elapsed()
    }

    /// Checks that `read` waits for the throttling delay after a `SlowDown`, and for the base delay
    /// after another transient error.
    async fn assert_waits_longer_after_throttling(read: impl AsyncFn(&S3CompatibleObjectStorage)) {
        tokio::time::pause();
        // Throttling: 300ms, jittered.
        let throttled_delay = retry_delay(503, "SlowDown", &read).await;
        assert!(
            (150..=301).contains(&throttled_delay.as_millis()),
            "{throttled_delay:?}"
        );
        // Other transient error: 100ms, jittered.
        let transient_delay = retry_delay(500, "InternalError", &read).await;
        assert!(
            (50..=101).contains(&transient_delay.as_millis()),
            "{transient_delay:?}"
        );
    }

    #[tokio::test]
    async fn test_s3_compatible_storage_get_slice_waits_longer_after_throttling() {
        assert_waits_longer_after_throttling(async |s3_storage: &S3CompatibleObjectStorage| {
            s3_storage
                .get_slice(Path::new("my-path"), 0..4)
                .await
                .unwrap();
        })
        .await;
    }

    /// `copy_to` retries the SDK errors as they are, without `into_retry`.
    #[tokio::test]
    async fn test_s3_compatible_storage_copy_to_waits_longer_after_throttling() {
        assert_waits_longer_after_throttling(async |s3_storage: &S3CompatibleObjectStorage| {
            s3_storage
                .copy_to(Path::new("my-path"), &mut Vec::new())
                .await
                .unwrap();
        })
        .await;
    }

    #[tokio::test]
    async fn test_s3_compatible_storage_get_slice_deadline_exceeded() {
        tokio::time::pause();
        let max_attempts = 20;
        let client = StaticReplayClient::new(
            (0..max_attempts)
                .map(|_| get_object_error_event(503, "SlowDown"))
                .collect(),
        );
        // Attempts never time out, but the throttling lasts longer than the deadline.
        let deadline = Duration::from_secs(1) * DEADLINE_FACTOR;
        let s3_storage = S3CompatibleObjectStorage {
            retry_params: RetryParams {
                base_delay: Duration::from_secs(2),
                max_delay: Duration::from_secs(10),
                max_attempts,
                throttling_base_delay: Duration::from_secs(2),
                throttling_max_delay: Duration::from_secs(10),
            },
            ..s3_storage_for_get_test(client.clone())
        }
        .with_timeout_policy(timeout_policy(Duration::from_secs(1), 0));

        let start = tokio::time::Instant::now();
        let error = s3_storage
            .get_slice(Path::new("my-path"), 0..4)
            .await
            .unwrap_err();
        assert_eq!(error.kind(), StorageErrorKind::Timeout);
        // Tokio timers have a millisecond granularity.
        let elapsed = start.elapsed();
        assert!(
            deadline <= elapsed && elapsed < deadline + Duration::from_millis(10),
            "{elapsed:?}"
        );
        // A throttling backoff of 1 to 2s: at most one attempt per second fits in the deadline.
        assert!(client.actual_requests().count() <= DEADLINE_FACTOR as usize);
    }

    #[tokio::test]
    async fn test_sse_c_headers_in_regular_put() {
        for read_only in [false, true] {
            let client = StaticReplayClient::new(vec![ReplayEvent::new(
                http::Request::builder().body(SdkBody::empty()).unwrap(),
                http::Response::builder()
                    .status(200)
                    .body(SdkBody::empty())
                    .unwrap(),
            )]);

            let credentials = Credentials::new("mock_key", "mock_secret", None, None, "mock");
            let config = aws_sdk_s3::Config::builder()
                .behavior_version(aws_behavior_version())
                .region(Some(Region::new("Foo")))
                .http_client(client.clone())
                .credentials_provider(credentials)
                .build();

            let uri = Uri::for_test("s3://test-bucket/prefix");

            let s3_client = S3Client::from_conf(config.clone());
            let s3_storage = S3CompatibleObjectStorage {
                s3_client,
                uri: uri.clone(),
                bucket: "test-bucket".to_string(),
                prefix: PathBuf::from("prefix"),
                multipart_policy: MultiPartPolicy::default(),
                retry_params: RetryParams::for_test(),
                disable_multi_object_delete: false,
                disable_multipart_upload: false,
                encryption: Some(S3EncryptionConfig::SseC {
                    key: "dGVzdGtleWZvcmVuY3J5cHRpb24xMjM0NTY3OA==".to_string(),
                    key_md5: "SomeBase64MD5Value=".to_string(),
                    read_only,
                }),
                assembly_thread_pool: None,
                timeout_policy: None,
            };

            let small_payload = vec![1u8; 100];
            let _ = s3_storage
                .put(Path::new("small-file"), Box::new(small_payload))
                .await;

            let requests = client.actual_requests().collect::<Vec<_>>();
            assert_eq!(requests.len(), 1, "Expected exactly 1 PutObject requests");

            let headers = requests[0].headers();
            if !read_only {
                assert!(headers.contains_key("x-amz-server-side-encryption-customer-algorithm"));
                assert!(headers.contains_key("x-amz-server-side-encryption-customer-key"));
                assert!(headers.contains_key("x-amz-server-side-encryption-customer-key-md5"));
            }
            if read_only {
                assert!(!headers.contains_key("x-amz-server-side-encryption-customer-algorithm"));
                assert!(!headers.contains_key("x-amz-server-side-encryption-customer-key"));
                assert!(!headers.contains_key("x-amz-server-side-encryption-customer-key-md5"));
            }
        }
    }

    #[tokio::test]
    async fn test_sse_c_headers_in_multipart_upload() {
        for read_only in [false, true] {
            let client = StaticReplayClient::new(vec![
                ReplayEvent::new(
                    http::Request::builder().body(SdkBody::empty()).unwrap(),
                    http::Response::builder()
                        .status(200)
                        .body(SdkBody::from(
                            r#"<?xml version="1.0" encoding="UTF-8"?>
                        <InitiateMultipartUploadResult>
                            <Bucket>test-bucket</Bucket>
                            <Key>large-file</Key>
                            <UploadId>test-upload-id</UploadId>
                        </InitiateMultipartUploadResult>"#,
                        ))
                        .unwrap(),
                ),
                ReplayEvent::new(
                    http::Request::builder().body(SdkBody::empty()).unwrap(),
                    http::Response::builder()
                        .status(200)
                        .header("ETag", "\"etag1\"")
                        .body(SdkBody::empty())
                        .unwrap(),
                ),
                ReplayEvent::new(
                    http::Request::builder().body(SdkBody::empty()).unwrap(),
                    http::Response::builder()
                        .status(200)
                        .header("ETag", "\"etag2\"")
                        .body(SdkBody::empty())
                        .unwrap(),
                ),
                ReplayEvent::new(
                    http::Request::builder().body(SdkBody::empty()).unwrap(),
                    http::Response::builder()
                        .status(200)
                        .body(SdkBody::empty())
                        .unwrap(),
                ),
            ]);

            let credentials = Credentials::new("mock_key", "mock_secret", None, None, "mock");
            let config = aws_sdk_s3::Config::builder()
                .behavior_version(aws_behavior_version())
                .region(Some(Region::new("Foo")))
                .http_client(client.clone())
                .credentials_provider(credentials)
                .build();

            let s3_client = S3Client::from_conf(config);
            let uri = Uri::for_test("s3://test-bucket/prefix");

            // Use a custom multipart policy with a low threshold to trigger multipart
            let multipart_policy = MultiPartPolicy {
                target_part_num_bytes: 5 * 1024 * 1024,          // 5MB parts
                multipart_threshold_num_bytes: 10 * 1024 * 1024, // 10MB threshold
                max_num_parts: 10_000,
                max_object_num_bytes: 5_000_000_000_000u64,
                max_concurrent_uploads: 100,
            };

            let s3_storage = S3CompatibleObjectStorage {
                s3_client,
                uri,
                bucket: "test-bucket".to_string(),
                prefix: PathBuf::from("prefix"),
                multipart_policy,
                retry_params: RetryParams::for_test(),
                disable_multi_object_delete: false,
                disable_multipart_upload: false,
                encryption: Some(S3EncryptionConfig::SseC {
                    key: "dGVzdGtleWZvcmVuY3J5cHRpb24xMjM0NTY3OA==".to_string(),
                    key_md5: "SomeBase64MD5Value=".to_string(),
                    read_only,
                }),
                assembly_thread_pool: None,
                timeout_policy: None,
            };

            // Test multipart upload with large payload that triggers multipart (15MB > 10MB
            // threshold)
            let large_payload = vec![2u8; 15 * 1024 * 1024]; // 15MB to trigger multipart
            let _ = s3_storage
                .put(Path::new("large-file"), Box::new(large_payload))
                .await;

            // Verify captured requests have SSE-C headers
            let requests = client.actual_requests().collect::<Vec<_>>();

            // Should have: CreateMultipartUpload + N UploadParts + CompleteMultipartUpload
            assert!(
                requests.len() >= 3,
                "Expected at least 3 requests got {}",
                requests.len()
            );

            // Check CreateMultipartUpload and UploadPart requests for SSE-C headers
            // CompleteMultipartUpload does not require SSE-C headers
            for (i, request) in requests[..requests.len() - 1].iter().enumerate() {
                let headers = request.headers();
                if read_only {
                    assert!(
                        !headers.contains_key("x-amz-server-side-encryption-customer-algorithm"),
                        "request {i} failed"
                    );
                    assert!(
                        !headers.contains_key("x-amz-server-side-encryption-customer-key"),
                        "request {i} failed"
                    );
                    assert!(
                        !headers.contains_key("x-amz-server-side-encryption-customer-key-md5"),
                        "request {i} failed"
                    );
                }
                if !read_only {
                    assert!(
                        headers.contains_key("x-amz-server-side-encryption-customer-algorithm"),
                        "request {i} failed"
                    );
                    assert!(
                        headers.contains_key("x-amz-server-side-encryption-customer-key"),
                        "request {i} failed"
                    );
                    assert!(
                        headers.contains_key("x-amz-server-side-encryption-customer-key-md5"),
                        "request {i} failed"
                    );
                }
            }
        }
    }
}

/// These tests serve as a playground to test how S3 providers react to
/// encryption headers. They require valid credentials to be configured as
/// environment variables. They are ignored by default and need to be run
/// ad-hoc.
#[cfg(test)]
mod provider_tests {
    use std::path::Path;

    use aws_sdk_s3::types::ServerSideEncryption;
    use quickwit_common::uri::Uri;
    use quickwit_config::{S3EncryptionConfig, S3StorageConfig};

    use crate::{MultiPartPolicy, S3CompatibleObjectStorage, Storage};

    /// Checks that a file was encrypted with a managed encryption (SSE-S3)
    ///
    /// Does not work with SSE-C (meta headers are not the same)
    async fn assert_auto_encrypted(storage: &S3CompatibleObjectStorage, path: &Path) {
        let meta = storage
            .s3_client
            .head_object()
            .bucket(&storage.bucket)
            .key(storage.key(path))
            .send()
            .await
            .unwrap();

        assert_eq!(
            meta.server_side_encryption(),
            Some(&ServerSideEncryption::Aes256)
        );
    }

    #[tokio::test]
    #[ignore]
    async fn test_akamai_s3_encryption() {
        let access_key_id =
            quickwit_common::get_from_env_opt("TEST_AKAMAI_S3_ACCESS_KEY_ID", false);
        let secret_access_key =
            quickwit_common::get_from_env_opt("TEST_AKAMAI_S3_SECRET_ACCESS_KEY", true);
        let endpoint = quickwit_common::get_from_env_opt("TEST_AKAMAI_S3_ENDPOINT_URL", false);
        let bucket = "s3://remi-encryption-tests";

        let config_enc = S3StorageConfig {
            access_key_id: access_key_id.clone(),
            secret_access_key: secret_access_key.clone(),
            endpoint: endpoint.clone(),
            region: Some("akamai".to_string()),
            encryption: Some(S3EncryptionConfig::SseC {
                key: "Ia6VCtDyKCRi3N88na+m7pgiMNeicLVq70Swq1fdDOU=".to_string(),
                key_md5: "viLkS9avbUl3bNFYDdAJRQ==".to_string(),
                read_only: false,
            }),

            ..Default::default()
        };
        let storage_enc = S3CompatibleObjectStorage::from_uri(&config_enc, &Uri::for_test(bucket))
            .await
            .unwrap();

        let config_plain = S3StorageConfig {
            access_key_id: access_key_id.clone(),
            secret_access_key: secret_access_key.clone(),
            endpoint: endpoint.clone(),
            region: Some("akamai".to_string()),
            encryption: None,
            ..Default::default()
        };
        let storage_plain =
            S3CompatibleObjectStorage::from_uri(&config_plain, &Uri::for_test(bucket))
                .await
                .unwrap();

        storage_enc
            .put(
                Path::new("hello_enc"),
                Box::new("Test content".as_bytes().to_vec()),
            )
            .await
            .unwrap();

        storage_plain
            .put(
                Path::new("hello_plain"),
                Box::new("Test content".as_bytes().to_vec()),
            )
            .await
            .unwrap();

        // Nominal SSE-C path (write and read with the key)
        let enc_obj_enc_read = storage_enc.get_all(Path::new("hello_enc")).await.unwrap();
        assert_eq!(enc_obj_enc_read, "Test content".as_bytes());
        let num_bytes = storage_enc
            .file_num_bytes(Path::new("hello_enc"))
            .await
            .unwrap();
        assert_eq!(num_bytes, "Test content".len() as u64);

        // On Akamai, you can read plain objects with the encryption headers
        let plain_obj_enc_read = storage_enc.get_all(Path::new("hello_plain")).await.unwrap();
        assert_eq!(plain_obj_enc_read, "Test content".as_bytes());
        let num_bytes = storage_enc
            .file_num_bytes(Path::new("hello_plain"))
            .await
            .unwrap();
        assert_eq!(num_bytes, "Test content".len() as u64);

        // Nominal plain path (write and read without the key)
        // no SSE-S3 on Akamai, so no auto-encryption
        let plain_obj_plain_read = storage_plain
            .get_all(Path::new("hello_plain"))
            .await
            .unwrap();
        assert_eq!(plain_obj_plain_read, "Test content".as_bytes());

        // Encrypted objects should not be readable without the key
        storage_plain
            .get_all(Path::new("hello_enc"))
            .await
            .unwrap_err();

        storage_enc.delete(Path::new("hello_enc")).await.unwrap();
        storage_enc.delete(Path::new("hello_plain")).await.unwrap();
    }

    #[tokio::test]
    #[ignore]
    async fn test_akamai_s3_sse_c_multipart() {
        let access_key_id =
            quickwit_common::get_from_env_opt("TEST_AKAMAI_S3_ACCESS_KEY_ID", false);
        let secret_access_key =
            quickwit_common::get_from_env_opt("TEST_AKAMAI_S3_SECRET_ACCESS_KEY", true);
        let endpoint = quickwit_common::get_from_env_opt("TEST_AKAMAI_S3_ENDPOINT_URL", false);
        let bucket = "s3://remi-encryption-tests";

        let multipart_policy = MultiPartPolicy {
            target_part_num_bytes: 5 * 1024 * 1024,
            multipart_threshold_num_bytes: 10 * 1024 * 1024,
            max_num_parts: 10_000,
            max_object_num_bytes: 5_000_000_000_000u64,
            max_concurrent_uploads: 100,
        };
        let config_enc = S3StorageConfig {
            access_key_id: access_key_id.clone(),
            secret_access_key: secret_access_key.clone(),
            endpoint: endpoint.clone(),
            region: Some("akamai".to_string()),
            encryption: Some(S3EncryptionConfig::SseC {
                key: "Ia6VCtDyKCRi3N88na+m7pgiMNeicLVq70Swq1fdDOU=".to_string(),
                key_md5: "viLkS9avbUl3bNFYDdAJRQ==".to_string(),
                read_only: false,
            }),
            ..Default::default()
        };
        let mut storage_enc =
            S3CompatibleObjectStorage::from_uri(&config_enc, &Uri::for_test(bucket))
                .await
                .unwrap();
        storage_enc.multipart_policy = multipart_policy;

        storage_enc
            .put(
                Path::new("hello_multipart_enc"),
                Box::new(vec![2u8; 15 * 1024 * 1024]),
            )
            .await
            .unwrap();

        // Nominal SSE-C path (write and read with the key)
        let enc_obj_enc_read = storage_enc
            .get_all(Path::new("hello_multipart_enc"))
            .await
            .unwrap();
        assert_eq!(enc_obj_enc_read, vec![2u8; 15 * 1024 * 1024].as_slice());
        let num_bytes = storage_enc
            .file_num_bytes(Path::new("hello_multipart_enc"))
            .await
            .unwrap();
        assert_eq!(num_bytes, 15 * 1024 * 1024);
    }

    #[tokio::test]
    #[ignore]
    async fn test_aws_s3_encryption() {
        let access_key_id = quickwit_common::get_from_env_opt("TEST_AWS_S3_ACCESS_KEY_ID", false);
        let secret_access_key =
            quickwit_common::get_from_env_opt("TEST_AWS_S3_SECRET_ACCESS_KEY", false);
        let bucket = "s3://amzn-enc-test-sk";

        let config_enc = S3StorageConfig {
            access_key_id: access_key_id.clone(),
            secret_access_key: secret_access_key.clone(),
            region: Some("eu-west-1".to_string()),
            encryption: Some(S3EncryptionConfig::SseC {
                key: "Ia6VCtDyKCRi3N88na+m7pgiMNeicLVq70Swq1fdDOU=".to_string(),
                key_md5: "viLkS9avbUl3bNFYDdAJRQ==".to_string(),
                read_only: false,
            }),
            ..Default::default()
        };
        let storage_enc = S3CompatibleObjectStorage::from_uri(&config_enc, &Uri::for_test(bucket))
            .await
            .unwrap();

        let config_plain = S3StorageConfig {
            access_key_id: access_key_id.clone(),
            secret_access_key: secret_access_key.clone(),
            region: Some("eu-west-1".to_string()),
            encryption: None,
            ..Default::default()
        };
        let storage_plain =
            S3CompatibleObjectStorage::from_uri(&config_plain, &Uri::for_test(bucket))
                .await
                .unwrap();

        storage_enc
            .put(
                Path::new("hello_enc"),
                Box::new("Test content".as_bytes().to_vec()),
            )
            .await
            .unwrap();

        storage_plain
            .put(
                Path::new("hello_plain"),
                Box::new("Test content".as_bytes().to_vec()),
            )
            .await
            .unwrap();

        // Nominal SSE-C path (write and read with the key)
        let enc_obj_enc_read = storage_enc.get_all(Path::new("hello_enc")).await.unwrap();
        assert_eq!(enc_obj_enc_read, "Test content".as_bytes());
        let num_bytes = storage_enc
            .file_num_bytes(Path::new("hello_enc"))
            .await
            .unwrap();
        assert_eq!(num_bytes, "Test content".len() as u64);

        // On AWS S3, you cannot read plain objects with the encryption headers
        storage_enc
            .get_all(Path::new("hello_plain"))
            .await
            .unwrap_err();

        // SSE-S3 enabled on all AWS buckets by default
        let plain_obj_plain_read = storage_plain
            .get_all(Path::new("hello_plain"))
            .await
            .unwrap();
        assert_eq!(plain_obj_plain_read, "Test content".as_bytes());
        assert_auto_encrypted(&storage_plain, Path::new("hello_plain")).await;

        // Encrypted objects should not be readable without the key
        storage_plain
            .get_all(Path::new("hello_enc"))
            .await
            .unwrap_err();
    }

    /// Requires an OVH bucket **with encryption enabled**.
    #[tokio::test]
    #[ignore]
    async fn test_ovh_omk_s3_encryption() {
        let access_key_id = quickwit_common::get_from_env_opt("TEST_OVH_S3_ACCESS_KEY_ID", false);
        let secret_access_key =
            quickwit_common::get_from_env_opt("TEST_OVH_S3_SECRET_ACCESS_KEY", false);
        let endpoint = quickwit_common::get_from_env_opt("TEST_OVH_S3_ENDPOINT_URL", false);
        // OMK enabled on this bucket
        let bucket = "s3://ambitious-walton";

        let config_enc = S3StorageConfig {
            access_key_id: access_key_id.clone(),
            secret_access_key: secret_access_key.clone(),
            region: Some("eu-west-par".to_string()),
            endpoint: endpoint.clone(),
            encryption: Some(S3EncryptionConfig::SseC {
                key: "Ia6VCtDyKCRi3N88na+m7pgiMNeicLVq70Swq1fdDOU=".to_string(),
                key_md5: "viLkS9avbUl3bNFYDdAJRQ==".to_string(),
                read_only: false,
            }),
            ..Default::default()
        };
        let storage_enc = S3CompatibleObjectStorage::from_uri(&config_enc, &Uri::for_test(bucket))
            .await
            .unwrap();

        let config_plain = S3StorageConfig {
            access_key_id: access_key_id.clone(),
            secret_access_key: secret_access_key.clone(),
            region: Some("eu-west-par".to_string()),
            endpoint: endpoint.clone(),
            encryption: None,
            ..Default::default()
        };
        let storage_plain =
            S3CompatibleObjectStorage::from_uri(&config_plain, &Uri::for_test(bucket))
                .await
                .unwrap();

        storage_enc
            .put(
                Path::new("hello_enc"),
                Box::new("Test content".as_bytes().to_vec()),
            )
            .await
            .unwrap();

        storage_plain
            .put(
                Path::new("hello_plain"),
                Box::new("Test content".as_bytes().to_vec()),
            )
            .await
            .unwrap();

        // Nominal SSE-C path (write and read with the key)
        let enc_obj_enc_read = storage_enc.get_all(Path::new("hello_enc")).await.unwrap();
        assert_eq!(enc_obj_enc_read, "Test content".as_bytes());
        let num_bytes = storage_enc
            .file_num_bytes(Path::new("hello_enc"))
            .await
            .unwrap();
        assert_eq!(num_bytes, "Test content".len() as u64);

        // When the object was encrypted using OMK, you cannot read plain
        // objects with the encryption headers
        storage_enc
            .get_all(Path::new("hello_plain"))
            .await
            .unwrap_err();

        // Nominal plain-text path. The auto-encryption assertion will pass only
        // on OVH buckets with SSE-OMK
        let plain_obj_plain_read = storage_plain
            .get_all(Path::new("hello_plain"))
            .await
            .unwrap();
        assert_eq!(plain_obj_plain_read, "Test content".as_bytes());
        assert_auto_encrypted(&storage_plain, Path::new("hello_plain")).await;

        // Encrypted objects should not be readable without the key
        storage_plain
            .get_all(Path::new("hello_enc"))
            .await
            .unwrap_err();
    }

    /// Requires an OVH bucket **with encryption disabled**.
    #[tokio::test]
    #[ignore]
    async fn test_ovh_plain_s3_encryption() {
        let access_key_id = quickwit_common::get_from_env_opt("TEST_OVH_S3_ACCESS_KEY_ID", false);
        let secret_access_key =
            quickwit_common::get_from_env_opt("TEST_OVH_S3_SECRET_ACCESS_KEY", false);
        let endpoint = quickwit_common::get_from_env_opt("TEST_OVH_S3_ENDPOINT_URL", false);
        // OMK disabled on this bucket
        let bucket = "s3://dramatic-akasaki-plaintext";

        let config_enc = S3StorageConfig {
            access_key_id: access_key_id.clone(),
            secret_access_key: secret_access_key.clone(),
            region: Some("eu-west-par".to_string()),
            endpoint: endpoint.clone(),
            encryption: Some(S3EncryptionConfig::SseC {
                key: "Ia6VCtDyKCRi3N88na+m7pgiMNeicLVq70Swq1fdDOU=".to_string(),
                key_md5: "viLkS9avbUl3bNFYDdAJRQ==".to_string(),
                read_only: false,
            }),
            ..Default::default()
        };
        let storage_enc = S3CompatibleObjectStorage::from_uri(&config_enc, &Uri::for_test(bucket))
            .await
            .unwrap();

        let config_plain = S3StorageConfig {
            access_key_id: access_key_id.clone(),
            secret_access_key: secret_access_key.clone(),
            region: Some("eu-west-par".to_string()),
            endpoint: endpoint.clone(),
            encryption: None,
            ..Default::default()
        };
        let storage_plain =
            S3CompatibleObjectStorage::from_uri(&config_plain, &Uri::for_test(bucket))
                .await
                .unwrap();

        storage_enc
            .put(
                Path::new("hello_enc"),
                Box::new("Test content".as_bytes().to_vec()),
            )
            .await
            .unwrap();

        storage_plain
            .put(
                Path::new("hello_plain"),
                Box::new("Test content".as_bytes().to_vec()),
            )
            .await
            .unwrap();

        // Nominal SSE-C path (write and read with the key)
        let enc_obj_enc_read = storage_enc.get_all(Path::new("hello_enc")).await.unwrap();
        assert_eq!(enc_obj_enc_read, "Test content".as_bytes());

        // When encryption is disabled on the bucket, you can read plain-text objects with the
        // encryption headers
        let plain_obj_enc_read = storage_enc.get_all(Path::new("hello_plain")).await.unwrap();
        assert_eq!(plain_obj_enc_read, "Test content".as_bytes());
        let num_bytes = storage_enc
            .file_num_bytes(Path::new("hello_enc"))
            .await
            .unwrap();
        assert_eq!(num_bytes, "Test content".len() as u64);

        // Nominal plain-text path (write and read without the key)
        let plain_obj_plain_read = storage_plain
            .get_all(Path::new("hello_plain"))
            .await
            .unwrap();
        assert_eq!(plain_obj_plain_read, "Test content".as_bytes());
        let num_bytes = storage_enc
            .file_num_bytes(Path::new("hello_enc"))
            .await
            .unwrap();
        assert_eq!(num_bytes, "Test content".len() as u64);

        // Encrypted objects should not be readable without the key
        storage_plain
            .get_all(Path::new("hello_enc"))
            .await
            .unwrap_err();
    }
}
