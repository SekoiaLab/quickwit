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

//! Runs a plan of S3 requests and reports how each of them was served.
//!
//! This is a diagnostic tool for object storage performance, not a code path of the search.
//! A plan is made of lanes. A lane runs one or more replicas, and each replica is a sequential
//! worker that owns exactly one HTTP/1.1 connection slot. The plan decides:
//! - which objects and byte ranges are read (GET) or probed (HEAD),
//! - how many replicas run in parallel, and how each paces its requests,
//! - whether a replica reuses its connection (keep-alive) or opens a new one per request,
//! - which IP each replica connects to, bypassing DNS,
//! - when the plan starts, as a wall-clock timestamp, so that several nodes can start together.
//!
//! Requests are built and signed by the AWS SDK, with the node's S3 configuration (endpoint,
//! credentials, path style, SSE-C), so they are the same requests as Quickwit's. Only the
//! transport is replaced: [`ProbeConnector`] opens and keeps the connections itself, so that it
//! can report the connection that served each request, whether it was new or reused, and the
//! time spent in TCP connect, TLS handshake, waiting for the response headers and reading the
//! body.

use std::collections::{BTreeMap, BTreeSet};
use std::net::{IpAddr, SocketAddr};
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex};
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use anyhow::{Context, bail};
use aws_config::retry::RetryConfig;
use aws_config::stalled_stream_protection::StalledStreamProtectionConfig;
use aws_config::timeout::TimeoutConfig;
use aws_sdk_s3::Client as S3Client;
use aws_sdk_s3::error::{ProvideErrorMetadata, SdkError};
use aws_sdk_s3::operation::RequestId;
use aws_smithy_runtime_api::client::http::{
    HttpClient, HttpConnector, HttpConnectorFuture, HttpConnectorSettings, SharedHttpClient,
    SharedHttpConnector,
};
use aws_smithy_runtime_api::client::orchestrator::{HttpRequest, HttpResponse};
use aws_smithy_runtime_api::client::result::ConnectorError;
use aws_smithy_runtime_api::client::runtime_components::RuntimeComponents;
use aws_smithy_types::body::SdkBody;
use hyper::client::conn::http1::SendRequest;
use hyper_util::rt::TokioIo;
use quickwit_aws::{aws_behavior_version, get_aws_config};
use quickwit_config::{S3EncryptionConfig, S3StorageConfig};
use rand::Rng;
use rustls::pki_types::ServerName;
use serde::{Deserialize, Serialize};
use tokio::io::{AsyncRead, AsyncWrite};
use tokio::net::TcpStream;
use tokio::task::JoinSet;
use tokio::time::Instant;
use tokio_rustls::TlsConnector;

use super::s3_compatible_storage::{get_credentials_provider, get_region};

/// Upper bound on the number of replicas of a plan, all lanes together: the number of
/// connections a plan can have open at once.
const MAX_REPLICAS: usize = 4_096;
/// Upper bound on the duration of a plan.
const MAX_PLAN_DURATION: Duration = Duration::from_secs(900);
/// Upper bound on the timeout of a single request.
const MAX_REQUEST_TIMEOUT: Duration = Duration::from_secs(300);
/// How far in the future a plan can be scheduled.
const MAX_START_DELAY: Duration = Duration::from_secs(600);
/// A plan whose start is this late is rejected: the nodes it was meant to be synchronized with
/// would not be.
const MAX_START_LATENESS: Duration = Duration::from_secs(1);
/// Upper bound on the number of request rows kept in a report. Further requests are still
/// counted in the lane summaries.
const MAX_ROWS: usize = 1_000_000;
/// TCP connect timeout of the probe connections.
const CONNECT_TIMEOUT: Duration = Duration::from_secs(10);

/// Only one plan runs at a time on a node, so that two plans do not measure each other.
static PLAN_LOCK: tokio::sync::Mutex<()> = tokio::sync::Mutex::const_new(());

/// A plan of S3 requests.
#[derive(Clone, Debug, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub struct S3ProbePlan {
    /// Wall-clock time at which the plan starts, in milliseconds since the Unix epoch. Nodes
    /// given the same value start together, within the precision of their clock
    /// synchronization. Defaults to now. Must not be more than 1 s in the past or 10 min in the
    /// future.
    #[serde(default)]
    pub start_at_unix_ms: Option<u64>,
    /// No request starts after this duration from the start of the plan. Defaults to 60 s, at
    /// most 900 s.
    #[serde(default = "S3ProbePlan::default_max_duration_ms")]
    pub max_duration_ms: u64,
    /// Timeout of each request, from its start to the end of its body, including the TCP
    /// connect and the TLS handshake of a new connection. Defaults to 30 s.
    #[serde(default = "S3ProbePlan::default_request_timeout_ms")]
    pub request_timeout_ms: u64,
    /// Whether the report lists every request (`rows`), or only the lane summaries.
    #[serde(default = "S3ProbePlan::default_record_requests")]
    pub record_requests: bool,
    /// The lanes, all run in parallel.
    pub lanes: Vec<S3ProbeLane>,
}

impl S3ProbePlan {
    fn default_max_duration_ms() -> u64 {
        60_000
    }

    fn default_request_timeout_ms() -> u64 {
        30_000
    }

    fn default_record_requests() -> bool {
        true
    }

    fn validate(&self) -> anyhow::Result<()> {
        if self.lanes.is_empty() {
            bail!("the plan has no lanes");
        }
        if Duration::from_millis(self.max_duration_ms) > MAX_PLAN_DURATION {
            bail!(
                "max_duration_ms must be at most {}",
                MAX_PLAN_DURATION.as_millis()
            );
        }
        let request_timeout = Duration::from_millis(self.request_timeout_ms);
        if request_timeout.is_zero() || request_timeout > MAX_REQUEST_TIMEOUT {
            bail!(
                "request_timeout_ms must be between 1 and {}",
                MAX_REQUEST_TIMEOUT.as_millis()
            );
        }
        // A hedging replica has two connection slots.
        let num_slots: usize = self
            .lanes
            .iter()
            .map(|lane| lane.replicas * if lane.hedge_after_ms.is_some() { 2 } else { 1 })
            .sum();
        if num_slots > MAX_REPLICAS {
            bail!(
                "the plan has {num_slots} connection slots (hedging replicas count twice), more \
                 than the maximum of {MAX_REPLICAS}"
            );
        }
        for lane in &self.lanes {
            lane.validate()
                .with_context(|| format!("invalid lane `{}`", lane.name))?;
        }
        Ok(())
    }
}

/// A group of identical sequential workers ("replicas").
#[derive(Clone, Debug, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub struct S3ProbeLane {
    /// Name of the lane, repeated in its summary.
    pub name: String,
    /// Number of replicas. Each replica runs its requests one after the other, on its own
    /// connection slot. Replicas run in parallel. Defaults to 1.
    #[serde(default = "S3ProbeLane::default_replicas")]
    pub replicas: usize,
    /// Delay between the start of the plan and the start of this lane.
    #[serde(default)]
    pub start_offset_ms: u64,
    /// Whether the replicas reuse their connection.
    #[serde(default)]
    pub connection: ConnectionMode,
    /// IPs to connect to, as `ip` or `ip:port` (the port defaults to the endpoint's).
    /// Replica `r` connects to `ips[r % ips.len()]`. When empty, every new connection resolves
    /// the request's host and picks one of the addresses at random.
    #[serde(default)]
    pub ips: Vec<String>,
    /// The requests of the lane. Request `i` of replica `r` is `requests[(r + i) %
    /// requests.len()]`: replicas start on different templates and cycle through all of them.
    pub requests: Vec<S3ProbeRequest>,
    /// Number of requests run by each replica. Unbounded by default: the replica runs until
    /// the end of the lane or of the plan.
    #[serde(default)]
    pub count: Option<u64>,
    /// Duration of the lane, from its start. Defaults to the end of the plan.
    #[serde(default)]
    pub duration_ms: Option<u64>,
    /// Paces each replica: request `i` is scheduled at `lane start + i * interval_ms`. A
    /// replica that falls behind starts its next request as soon as the previous one ends; the
    /// report keeps the scheduled time, so the lag is visible. 0 (default) = no pacing.
    #[serde(default)]
    pub interval_ms: u64,
    /// Pause after each request.
    #[serde(default)]
    pub sleep_ms: u64,
    /// Hedging: when a request has not completed (body included) after this delay, the replica
    /// sends the same request, same range, on a second connection of its own. The first of the two
    /// to complete is reported, the other is cancelled. Unset (default): no hedging.
    #[serde(default)]
    pub hedge_after_ms: Option<u64>,
}

impl S3ProbeLane {
    fn default_replicas() -> usize {
        1
    }

    fn validate(&self) -> anyhow::Result<()> {
        if self.replicas == 0 {
            bail!("replicas must be at least 1");
        }
        if self.requests.is_empty() {
            bail!("the lane has no requests");
        }
        for ip in &self.ips {
            parse_target(ip, 443)?;
        }
        for request in &self.requests {
            request.validate()?;
        }
        if self.hedge_after_ms == Some(0) {
            bail!("hedge_after_ms must be at least 1");
        }
        Ok(())
    }
}

/// How a replica uses its connection.
#[derive(Clone, Copy, Debug, Default, Deserialize, Serialize, PartialEq, Eq)]
#[serde(rename_all = "snake_case")]
pub enum ConnectionMode {
    /// A replica keeps its connection open and sends its next request on it. A new connection
    /// is opened only when the server closed the previous one.
    #[default]
    KeepAlive,
    /// A replica opens a new connection for every request.
    NewPerRequest,
}

/// The S3 operation of a request.
#[derive(Clone, Copy, Debug, Default, Deserialize, Serialize, PartialEq, Eq)]
#[serde(rename_all = "snake_case")]
pub enum ProbeMethod {
    /// `GetObject`, reading the whole body.
    #[default]
    Get,
    /// `HeadObject`.
    Head,
}

/// One request template.
#[derive(Clone, Debug, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub struct S3ProbeRequest {
    /// GET (default) or HEAD.
    #[serde(default)]
    pub method: ProbeMethod,
    /// Bucket of the object.
    pub bucket: String,
    /// Key of the object.
    pub key: String,
    /// First byte of the range. Ignored when `random_offset` is set.
    #[serde(default)]
    pub offset: u64,
    /// Length of the range. When absent, the whole object is read (no `Range` header).
    #[serde(default)]
    pub len: Option<u64>,
    /// Picks the start of the range at random in `[0, object_len - len]` for every request,
    /// so that repeated requests do not read the same bytes. Requires `len` and `object_len`.
    #[serde(default)]
    pub random_offset: bool,
    /// Size of the object, required by `random_offset`.
    #[serde(default)]
    pub object_len: Option<u64>,
}

impl S3ProbeRequest {
    fn validate(&self) -> anyhow::Result<()> {
        if self.len == Some(0) {
            bail!("len must not be 0");
        }
        if self.random_offset {
            let (Some(len), Some(object_len)) = (self.len, self.object_len) else {
                bail!("random_offset requires len and object_len");
            };
            if len > object_len {
                bail!("len ({len}) is larger than object_len ({object_len})");
            }
        }
        if self.method == ProbeMethod::Head && (self.len.is_some() || self.random_offset) {
            bail!("a HEAD request has no range");
        }
        Ok(())
    }

    /// The range to request, as (first byte, length).
    fn range(&self) -> Option<(u64, u64)> {
        let len = self.len?;
        if self.random_offset {
            let max_offset = self.object_len.unwrap_or(len) - len;
            Some((rand::rng().random_range(0..=max_offset), len))
        } else {
            Some((self.offset, len))
        }
    }
}

/// The report of a plan.
#[derive(Debug, Serialize)]
pub struct S3ProbeReport {
    /// When the node received the plan, in milliseconds since the Unix epoch.
    pub received_at_unix_ms: u64,
    /// When the plan was meant to start, in milliseconds since the Unix epoch.
    pub planned_start_unix_ms: u64,
    /// When the node actually started the plan. The difference with the planned start is the
    /// scheduling lag of the node, not its clock error.
    pub actual_start_unix_ms: u64,
    /// When the last request ended, in milliseconds since the Unix epoch.
    pub finished_at_unix_ms: u64,
    /// The addresses DNS returned for each host, when a lane did not pin its IPs.
    pub dns: BTreeMap<String, Vec<IpAddr>>,
    /// One summary per lane, in the order of the plan.
    pub lanes: Vec<LaneSummary>,
    /// Names of the columns of `rows`.
    pub columns: Vec<&'static str>,
    /// One row per request, in the order the requests ended. Times are in milliseconds from the
    /// planned start of the plan.
    pub rows: Vec<RequestRow>,
    /// Requests left out of `rows` because the report reached its size limit.
    pub rows_dropped: u64,
}

/// What a lane did.
#[derive(Debug, Default, Serialize)]
pub struct LaneSummary {
    /// Name of the lane.
    pub name: String,
    /// Number of replicas of the lane.
    pub replicas: usize,
    /// Number of requests run.
    pub requests: u64,
    /// Number of requests by outcome: `ok`, an S3 error code such as `SlowDown`, `timeout`,
    /// or `dispatch` (the request could not be sent or its connection failed).
    pub outcomes: BTreeMap<String, u64>,
    /// Body bytes read.
    pub bytes: u64,
    /// Number of connections opened.
    pub connections_opened: u64,
    /// From the start of the lane to the end of its last request.
    pub elapsed_ms: f64,
    /// Requests per second over `elapsed_ms`.
    pub requests_per_sec: f64,
    /// Time between sending a request and receiving its response headers, on the connection
    /// (excludes connect and TLS handshake).
    pub ttfb_ms: Percentiles,
    /// Body bytes over body reading time, of all requests of the lane, in Mbit/s.
    pub body_mbit_per_sec: f64,
    /// Requests for which a second copy was sent, and how many of those the copy won.
    pub hedged: u64,
    /// Hedged requests completed first by their second copy.
    pub hedges_won: u64,
    /// From the start of a request to the end of its body (of the winning copy when hedged).
    pub total_ms: Percentiles,
}

/// Percentiles of a duration, in milliseconds.
#[derive(Debug, Default, Serialize)]
pub struct Percentiles {
    /// Median.
    pub p50: f64,
    /// 90th percentile.
    pub p90: f64,
    /// 99th percentile.
    pub p99: f64,
    /// Maximum.
    pub max: f64,
}

impl Percentiles {
    fn of(mut values: Vec<f64>) -> Self {
        if values.is_empty() {
            return Self::default();
        }
        values.sort_by(f64::total_cmp);
        let at = |quantile: f64| {
            let index = ((values.len() - 1) as f64 * quantile).round() as usize;
            values[index]
        };
        Self {
            p50: at(0.5),
            p90: at(0.9),
            p99: at(0.99),
            max: at(1.0),
        }
    }
}

const COLUMNS: [&str; 25] = [
    "lane",
    "replica",
    "iter",
    "req",
    "range_start",
    "range_len",
    "conn_id",
    "conn_new",
    "conn_req",
    "local_port",
    "remote_ip",
    "sched_ms",
    "start_ms",
    "connect_ms",
    "tls_ms",
    "ttfb_ms",
    "headers_ms",
    "body_ms",
    "bytes",
    "status",
    "outcome",
    "request_id",
    "total_ms",
    "hedged",
    "hedge_won",
];

/// One request. Serialized as an array, in the order of [`COLUMNS`].
#[derive(Debug, Clone)]
pub struct RequestRow {
    /// Index of the lane in the plan.
    lane: usize,
    replica: usize,
    /// Index of the request in the replica's sequence.
    iter: u64,
    /// Index of the template in the lane's `requests`.
    req: usize,
    range_start: Option<u64>,
    range_len: Option<u64>,
    /// Connection that served the request, unique within the plan. None if no connection
    /// could be obtained.
    conn_id: Option<u64>,
    /// Whether the connection was opened for this request.
    conn_new: bool,
    /// Number of the request on its connection, from 1.
    conn_req: u32,
    local_port: Option<u16>,
    remote_ip: Option<IpAddr>,
    /// When the request was scheduled (paced lanes), or started.
    sched_ms: f64,
    start_ms: f64,
    /// TCP connect and TLS handshake durations, for a new connection.
    connect_ms: Option<f64>,
    tls_ms: Option<f64>,
    /// From sending the request on the connection to its response headers.
    ttfb_ms: Option<f64>,
    /// From the start of the request to its response headers, including connection setup and
    /// request signing.
    headers_ms: Option<f64>,
    /// From the response headers to the end of the body.
    body_ms: Option<f64>,
    bytes: u64,
    /// HTTP status, 0 if there was no response.
    status: u16,
    outcome: String,
    request_id: Option<String>,
    /// From the start of the request to the end of its body, or of the first of the two copies
    /// of a hedged request to complete.
    total_ms: f64,
    /// Whether a second copy of the request was sent (lane `hedge_after_ms`).
    hedged: bool,
    /// Whether that second copy completed first. The other columns then describe it, except
    /// `start_ms`, `headers_ms` and `total_ms`, which count from the start of the first copy.
    hedge_won: bool,
}

impl Serialize for RequestRow {
    fn serialize<S: serde::Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        use serde::ser::SerializeSeq;
        let round = |ms: f64| (ms * 1000.0).round() / 1000.0;
        let mut seq = serializer.serialize_seq(Some(COLUMNS.len()))?;
        seq.serialize_element(&self.lane)?;
        seq.serialize_element(&self.replica)?;
        seq.serialize_element(&self.iter)?;
        seq.serialize_element(&self.req)?;
        seq.serialize_element(&self.range_start)?;
        seq.serialize_element(&self.range_len)?;
        seq.serialize_element(&self.conn_id)?;
        seq.serialize_element(&self.conn_new)?;
        seq.serialize_element(&self.conn_req)?;
        seq.serialize_element(&self.local_port)?;
        seq.serialize_element(&self.remote_ip)?;
        seq.serialize_element(&round(self.sched_ms))?;
        seq.serialize_element(&round(self.start_ms))?;
        seq.serialize_element(&self.connect_ms.map(round))?;
        seq.serialize_element(&self.tls_ms.map(round))?;
        seq.serialize_element(&self.ttfb_ms.map(round))?;
        seq.serialize_element(&self.headers_ms.map(round))?;
        seq.serialize_element(&self.body_ms.map(round))?;
        seq.serialize_element(&self.bytes)?;
        seq.serialize_element(&self.status)?;
        seq.serialize_element(&self.outcome)?;
        seq.serialize_element(&self.request_id)?;
        seq.serialize_element(&round(self.total_ms))?;
        seq.serialize_element(&self.hedged)?;
        seq.serialize_element(&self.hedge_won)?;
        seq.end()
    }
}

fn unix_ms(time: SystemTime) -> u64 {
    time.duration_since(UNIX_EPOCH)
        .unwrap_or_default()
        .as_millis() as u64
}

fn millis(duration: Duration) -> f64 {
    duration.as_secs_f64() * 1000.0
}

/// Parses `ip` or `ip:port`.
fn parse_target(target: &str, default_port: u16) -> anyhow::Result<SocketAddr> {
    if let Ok(socket_addr) = target.parse::<SocketAddr>() {
        return Ok(socket_addr);
    }
    let ip: IpAddr = target
        .parse()
        .with_context(|| format!("`{target}` is not an IP or an IP:port"))?;
    Ok(SocketAddr::new(ip, default_port))
}

/// State shared by every connector of a plan.
struct ProbeShared {
    tls_connector: TlsConnector,
    next_connection_id: AtomicU64,
    dns: Mutex<BTreeMap<String, BTreeSet<IpAddr>>>,
}

impl ProbeShared {
    fn new() -> anyhow::Result<Self> {
        Ok(Self {
            tls_connector: tls_connector()?,
            next_connection_id: AtomicU64::new(1),
            dns: Mutex::default(),
        })
    }

    fn dns_report(&self) -> BTreeMap<String, Vec<IpAddr>> {
        let dns = self
            .dns
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        dns.iter()
            .map(|(host, ips)| (host.clone(), ips.iter().copied().collect()))
            .collect()
    }
}

/// Rustls client config with the system's root certificates, like the AWS SDK's default
/// client. HTTP/1.1 only, like Quickwit's S3 traffic.
fn tls_connector() -> anyhow::Result<TlsConnector> {
    let mut root_cert_store = rustls::RootCertStore::empty();
    let native_certs = rustls_native_certs::load_native_certs();
    let (num_added, _num_ignored) = root_cert_store.add_parsable_certificates(native_certs.certs);
    if num_added == 0 {
        bail!("no root certificate found: {:?}", native_certs.errors);
    }
    let crypto_provider = Arc::new(rustls::crypto::aws_lc_rs::default_provider());
    let mut client_config = rustls::ClientConfig::builder_with_provider(crypto_provider)
        .with_safe_default_protocol_versions()
        .context("failed to configure TLS")?
        .with_root_certificates(root_cert_store)
        .with_no_client_auth();
    client_config.alpn_protocols = vec![b"http/1.1".to_vec()];
    Ok(TlsConnector::from(Arc::new(client_config)))
}

/// An open connection of a replica.
struct OpenConnection {
    id: u64,
    sender: SendRequest<SdkBody>,
    local_port: u16,
    remote_ip: IpAddr,
    num_requests: u32,
}

/// What the connector knows about the last request it sent.
#[derive(Debug, Clone, Default)]
struct ConnectionInfo {
    conn_id: Option<u64>,
    conn_new: bool,
    conn_req: u32,
    local_port: Option<u16>,
    remote_ip: Option<IpAddr>,
    connect: Option<Duration>,
    tls: Option<Duration>,
    ttfb: Option<Duration>,
    status: Option<u16>,
}

/// Hands the connection information of a request to the connector when the request ends,
/// including when the SDK drops it on timeout.
struct ConnectionInfoGuard<'a> {
    connector: &'a ProbeConnector,
    info: ConnectionInfo,
}

impl Drop for ConnectionInfoGuard<'_> {
    fn drop(&mut self) {
        self.connector.set_last(std::mem::take(&mut self.info));
    }
}

/// The HTTP transport of one replica: a single connection slot.
///
/// The replica runs one request at a time, so the slot is never contended. With keep-alive, a
/// request waits for the previous response to be fully read, which the replica does before
/// sending its next request.
struct ProbeConnector {
    shared: Arc<ProbeShared>,
    target: Option<SocketAddr>,
    keep_alive: bool,
    connection: tokio::sync::Mutex<Option<OpenConnection>>,
    last: Mutex<ConnectionInfo>,
}

impl std::fmt::Debug for ProbeConnector {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter
            .debug_struct("ProbeConnector")
            .field("target", &self.target)
            .field("keep_alive", &self.keep_alive)
            .finish()
    }
}

impl ProbeConnector {
    fn new(shared: Arc<ProbeShared>, target: Option<SocketAddr>, keep_alive: bool) -> Self {
        Self {
            shared,
            target,
            keep_alive,
            connection: tokio::sync::Mutex::new(None),
            last: Mutex::default(),
        }
    }

    fn take_last(&self) -> ConnectionInfo {
        std::mem::take(
            &mut *self
                .last
                .lock()
                .unwrap_or_else(|poisoned| poisoned.into_inner()),
        )
    }

    fn set_last(&self, info: ConnectionInfo) {
        *self
            .last
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner()) = info;
    }

    async fn resolve(&self, host: &str, port: u16) -> Result<SocketAddr, ConnectorError> {
        if let Some(target) = self.target {
            return Ok(target);
        }
        let socket_addrs: Vec<SocketAddr> = tokio::net::lookup_host((host, port))
            .await
            .map_err(|error| ConnectorError::io(error.into()))?
            .collect();
        if socket_addrs.is_empty() {
            return Err(ConnectorError::io(
                format!("`{host}` resolved to no address").into(),
            ));
        }
        {
            let mut dns = self
                .shared
                .dns
                .lock()
                .unwrap_or_else(|poisoned| poisoned.into_inner());
            dns.entry(host.to_string())
                .or_default()
                .extend(socket_addrs.iter().map(SocketAddr::ip));
        }
        let index = rand::rng().random_range(0..socket_addrs.len());
        Ok(socket_addrs[index])
    }

    async fn open(
        &self,
        host: &str,
        port: u16,
        use_tls: bool,
        info: &mut ConnectionInfo,
    ) -> Result<OpenConnection, ConnectorError> {
        let socket_addr = self.resolve(host, port).await?;
        info.remote_ip = Some(socket_addr.ip());
        let connect_start = Instant::now();
        let tcp_stream = tokio::time::timeout(CONNECT_TIMEOUT, TcpStream::connect(socket_addr))
            .await
            .map_err(|_| ConnectorError::timeout("TCP connect timed out".into()))?
            .map_err(|error| ConnectorError::io(error.into()))?;
        info.connect = Some(connect_start.elapsed());
        tcp_stream
            .set_nodelay(true)
            .map_err(|error| ConnectorError::io(error.into()))?;
        let local_port = tcp_stream
            .local_addr()
            .map_err(|error| ConnectorError::io(error.into()))?
            .port();
        info.local_port = Some(local_port);

        let sender = if use_tls {
            let server_name = ServerName::try_from(host.to_string())
                .map_err(|error| ConnectorError::user(error.into()))?;
            let tls_start = Instant::now();
            let tls_stream = self
                .shared
                .tls_connector
                .connect(server_name, tcp_stream)
                .await
                .map_err(|error| ConnectorError::io(error.into()))?;
            info.tls = Some(tls_start.elapsed());
            handshake(tls_stream).await?
        } else {
            handshake(tcp_stream).await?
        };
        let id = self
            .shared
            .next_connection_id
            .fetch_add(1, Ordering::Relaxed);
        Ok(OpenConnection {
            id,
            sender,
            local_port,
            remote_ip: socket_addr.ip(),
            num_requests: 0,
        })
    }

    async fn send(&self, request: HttpRequest) -> Result<HttpResponse, ConnectorError> {
        let mut guard = ConnectionInfoGuard {
            connector: self,
            info: ConnectionInfo::default(),
        };
        self.send_inner(request, &mut guard.info).await
    }

    async fn send_inner(
        &self,
        request: HttpRequest,
        info: &mut ConnectionInfo,
    ) -> Result<HttpResponse, ConnectorError> {
        let mut request = request
            .try_into_http1x()
            .map_err(|error| ConnectorError::user(error.into()))?;
        let uri = request.uri().clone();
        let host = uri
            .host()
            .ok_or_else(|| ConnectorError::user("the request URI has no host".into()))?
            .to_string();
        let use_tls = uri.scheme_str() != Some("http");
        let port = uri.port_u16().unwrap_or(if use_tls { 443 } else { 80 });
        // HTTP/1.1 requests are sent in origin form, with the authority in the `Host` header,
        // which is what the request was signed for.
        let authority = uri
            .authority()
            .ok_or_else(|| ConnectorError::user("the request URI has no authority".into()))?
            .as_str()
            .to_string();
        let host_header = http::HeaderValue::from_str(&authority)
            .map_err(|error| ConnectorError::user(error.into()))?;
        request
            .headers_mut()
            .entry(http::header::HOST)
            .or_insert(host_header);
        let path_and_query = uri
            .path_and_query()
            .map(|path_and_query| path_and_query.as_str())
            .unwrap_or("/");
        *request.uri_mut() = path_and_query
            .parse()
            .map_err(|error: http::uri::InvalidUri| ConnectorError::user(error.into()))?;

        let mut slot = self.connection.lock().await;
        let mut reusable = None;
        if self.keep_alive
            && let Some(mut connection) = slot.take()
            && connection.sender.ready().await.is_ok()
        {
            reusable = Some(connection);
        }
        let mut connection = match reusable {
            Some(connection) => connection,
            None => {
                info.conn_new = true;
                self.open(&host, port, use_tls, info).await?
            }
        };
        connection.num_requests += 1;
        info.conn_id = Some(connection.id);
        info.conn_req = connection.num_requests;
        info.local_port = Some(connection.local_port);
        info.remote_ip = Some(connection.remote_ip);

        let send_start = Instant::now();
        let response_result = connection.sender.send_request(request).await;
        info.ttfb = Some(send_start.elapsed());
        if self.keep_alive {
            *slot = Some(connection);
        }
        // Without keep-alive, dropping the sender closes the connection once the response
        // body has been read.
        drop(slot);
        let response = response_result.map_err(|error| {
            if error.is_timeout() {
                ConnectorError::timeout(error.into())
            } else {
                ConnectorError::io(error.into())
            }
        })?;
        info.status = Some(response.status().as_u16());
        HttpResponse::try_from(response.map(SdkBody::from_body_1_x))
            .map_err(|error| ConnectorError::other(error.into(), None))
    }
}

async fn handshake<S>(stream: S) -> Result<SendRequest<SdkBody>, ConnectorError>
where S: AsyncRead + AsyncWrite + Unpin + Send + 'static {
    let (sender, connection) = hyper::client::conn::http1::handshake(TokioIo::new(stream))
        .await
        .map_err(|error| ConnectorError::io(error.into()))?;
    tokio::spawn(async move {
        // Errors surface on the requests sent on the connection.
        let _ = connection.await;
    });
    Ok(sender)
}

#[derive(Debug, Clone)]
struct ProbeHttpConnector(Arc<ProbeConnector>);

impl HttpConnector for ProbeHttpConnector {
    fn call(&self, request: HttpRequest) -> HttpConnectorFuture {
        let connector = self.0.clone();
        HttpConnectorFuture::new(async move { connector.send(request).await })
    }
}

#[derive(Debug, Clone)]
struct ProbeHttpClient(Arc<ProbeConnector>);

impl HttpClient for ProbeHttpClient {
    fn http_connector(
        &self,
        _settings: &HttpConnectorSettings,
        _components: &RuntimeComponents,
    ) -> SharedHttpConnector {
        SharedHttpConnector::new(ProbeHttpConnector(self.0.clone()))
    }
}

/// An S3 client sending its requests through `connector`: the node's S3 configuration, without
/// retries or stalled stream protection, so that every attempt is reported as it happened.
async fn probe_s3_client(
    s3_storage_config: &S3StorageConfig,
    connector: Arc<ProbeConnector>,
    request_timeout: Duration,
) -> S3Client {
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
    s3_config.set_http_client(Some(SharedHttpClient::new(ProbeHttpClient(connector))));
    s3_config.set_retry_config(Some(RetryConfig::disabled()));
    s3_config.set_sleep_impl(aws_config.sleep_impl());
    s3_config.set_stalled_stream_protection(Some(StalledStreamProtectionConfig::disabled()));
    s3_config.set_timeout_config(Some(
        TimeoutConfig::builder()
            .operation_attempt_timeout(request_timeout)
            .operation_timeout(request_timeout)
            .build(),
    ));
    if let Some(endpoint) = s3_storage_config.endpoint() {
        s3_config.set_endpoint_url(Some(endpoint));
    }
    S3Client::from_conf(s3_config.build())
}

/// The outcome of a failed request: HTTP status (0 without response), outcome, request ID.
fn failure<E>(error: &SdkError<E, HttpResponse>) -> (u16, String, Option<String>)
where E: ProvideErrorMetadata {
    match error {
        SdkError::ServiceError(service_error) => {
            let status = service_error.raw().status().as_u16();
            let outcome = service_error
                .err()
                .code()
                .map(str::to_string)
                .unwrap_or_else(|| format!("http_{status}"));
            let request_id = service_error.err().meta().request_id().map(str::to_string);
            (status, outcome, request_id)
        }
        SdkError::TimeoutError(_) => (0, "timeout".to_string(), None),
        SdkError::DispatchFailure(dispatch_failure) => {
            let outcome = if dispatch_failure.is_timeout() {
                "timeout"
            } else {
                "dispatch"
            };
            (0, outcome.to_string(), None)
        }
        SdkError::ResponseError(response_error) => (
            response_error.raw().status().as_u16(),
            "response_error".to_string(),
            None,
        ),
        _ => (0, "other".to_string(), None),
    }
}

/// What one request produced, before the connection information is added.
struct Attempt {
    headers_at: Option<Instant>,
    body: Option<Duration>,
    bytes: u64,
    status: u16,
    outcome: String,
    request_id: Option<String>,
}

async fn run_request(
    s3_client: &S3Client,
    template: &S3ProbeRequest,
    range: Option<(u64, u64)>,
    encryption: Option<&S3EncryptionConfig>,
) -> Attempt {
    let mut attempt = Attempt {
        headers_at: None,
        body: None,
        bytes: 0,
        status: 0,
        outcome: String::new(),
        request_id: None,
    };
    let sse_c = encryption
        .map(|S3EncryptionConfig::SseC { key, key_md5, .. }| (key.clone(), key_md5.clone()));
    match template.method {
        ProbeMethod::Get => {
            let mut request = s3_client
                .get_object()
                .bucket(&template.bucket)
                .key(&template.key)
                .set_range(range.map(|(start, len)| format!("bytes={start}-{}", start + len - 1)));
            if let Some((key, key_md5)) = sse_c {
                request = request
                    .sse_customer_algorithm("AES256")
                    .sse_customer_key(key)
                    .sse_customer_key_md5(key_md5);
            }
            match request.send().await {
                Ok(mut output) => {
                    let headers_at = Instant::now();
                    attempt.headers_at = Some(headers_at);
                    attempt.request_id = output.request_id().map(str::to_string);
                    attempt.outcome = "ok".to_string();
                    loop {
                        match output.body.try_next().await {
                            Ok(Some(chunk)) => attempt.bytes += chunk.len() as u64,
                            Ok(None) => break,
                            Err(_) => {
                                attempt.outcome = "body_error".to_string();
                                break;
                            }
                        }
                    }
                    attempt.body = Some(headers_at.elapsed());
                }
                Err(error) => {
                    attempt.headers_at = None;
                    (attempt.status, attempt.outcome, attempt.request_id) = failure(&error);
                }
            }
        }
        ProbeMethod::Head => {
            let mut request = s3_client
                .head_object()
                .bucket(&template.bucket)
                .key(&template.key);
            if let Some((key, key_md5)) = sse_c {
                request = request
                    .sse_customer_algorithm("AES256")
                    .sse_customer_key(key)
                    .sse_customer_key_md5(key_md5);
            }
            match request.send().await {
                Ok(output) => {
                    attempt.headers_at = Some(Instant::now());
                    attempt.request_id = output.request_id().map(str::to_string);
                    attempt.outcome = "ok".to_string();
                    attempt.body = Some(Duration::ZERO);
                }
                Err(error) => {
                    (attempt.status, attempt.outcome, attempt.request_id) = failure(&error);
                }
            }
        }
    }
    attempt
}

/// Everything a replica needs.
struct ReplicaContext {
    lane_index: usize,
    replica: usize,
    lane: Arc<S3ProbeLane>,
    s3_client: S3Client,
    connector: Arc<ProbeConnector>,
    /// The second connection slot of a hedging lane.
    hedge: Option<(S3Client, Arc<ProbeConnector>)>,
    encryption: Option<S3EncryptionConfig>,
    plan_start: Instant,
    plan_deadline: Instant,
    rows: Arc<Mutex<RowCollector>>,
}

#[derive(Default)]
struct RowCollector {
    record: bool,
    rows: Vec<RequestRow>,
    dropped: u64,
    /// Rows of every request, kept for the lane summaries even when not recorded.
    summaries: Vec<LaneAccumulator>,
}

#[derive(Default)]
struct LaneAccumulator {
    requests: u64,
    outcomes: BTreeMap<String, u64>,
    bytes: u64,
    connections_opened: u64,
    last_end: Option<Duration>,
    ttfbs_ms: Vec<f64>,
    body_bytes: u64,
    body_time: Duration,
    hedged: u64,
    hedges_won: u64,
    totals_ms: Vec<f64>,
}

impl RowCollector {
    fn push(&mut self, row: RequestRow, end: Duration) {
        let accumulator = &mut self.summaries[row.lane];
        accumulator.requests += 1;
        *accumulator.outcomes.entry(row.outcome.clone()).or_default() += 1;
        accumulator.bytes += row.bytes;
        if row.conn_new {
            accumulator.connections_opened += 1;
        }
        accumulator.last_end = accumulator.last_end.max(Some(end));
        if let Some(ttfb_ms) = row.ttfb_ms {
            accumulator.ttfbs_ms.push(ttfb_ms);
        }
        if let Some(body_ms) = row.body_ms {
            accumulator.body_bytes += row.bytes;
            accumulator.body_time += Duration::from_secs_f64(body_ms / 1000.0);
        }
        accumulator.hedged += row.hedged as u64;
        accumulator.hedges_won += row.hedge_won as u64;
        accumulator.totals_ms.push(row.total_ms);
        if !self.record {
            return;
        }
        if self.rows.len() < MAX_ROWS {
            self.rows.push(row);
        } else {
            self.dropped += 1;
        }
    }
}

async fn run_replica(context: ReplicaContext) {
    let lane = &context.lane;
    let lane_start = context.plan_start + Duration::from_millis(lane.start_offset_ms);
    let lane_deadline = match lane.duration_ms {
        Some(duration_ms) => {
            (lane_start + Duration::from_millis(duration_ms)).min(context.plan_deadline)
        }
        None => context.plan_deadline,
    };
    let interval = Duration::from_millis(lane.interval_ms);
    let sleep = Duration::from_millis(lane.sleep_ms);
    tokio::time::sleep_until(lane_start).await;

    let mut next_scheduled = lane_start;
    for iter in 0u64.. {
        if matches!(lane.count, Some(count) if iter >= count) {
            break;
        }
        let scheduled = if interval.is_zero() {
            Instant::now()
        } else {
            tokio::time::sleep_until(next_scheduled).await;
            next_scheduled
        };
        if scheduled >= lane_deadline {
            break;
        }
        next_scheduled = scheduled + interval;

        let req = (context.replica + iter as usize) % lane.requests.len();
        let template = &lane.requests[req];
        let range = template.range();
        let start = Instant::now();
        let encryption = context.encryption.as_ref();
        let primary = run_request(&context.s3_client, template, range, encryption);
        let (attempt, hedged, hedge_won) = match (&context.hedge, lane.hedge_after_ms) {
            (Some((hedge_client, _)), Some(hedge_after_ms)) => {
                tokio::pin!(primary);
                tokio::select! {
                    attempt = &mut primary => (attempt, false, false),
                    _ = tokio::time::sleep(Duration::from_millis(hedge_after_ms)) => {
                        let hedge = run_request(hedge_client, template, range, encryption);
                        tokio::pin!(hedge);
                        // The copy that loses is dropped, which closes its connection.
                        tokio::select! {
                            attempt = &mut primary => (attempt, true, false),
                            attempt = &mut hedge => (attempt, true, true),
                        }
                    }
                }
            }
            _ => (primary.await, false, false),
        };
        let end = Instant::now();
        let connection_info = match (&context.hedge, hedge_won) {
            (Some((_, hedge_connector)), true) => hedge_connector.take_last(),
            _ => context.connector.take_last(),
        };

        let since_plan_start = |instant: Instant| millis(instant - context.plan_start);
        let row = RequestRow {
            lane: context.lane_index,
            replica: context.replica,
            iter,
            req,
            range_start: range.map(|(start, _)| start),
            range_len: range.map(|(_, len)| len),
            conn_id: connection_info.conn_id,
            conn_new: connection_info.conn_new,
            conn_req: connection_info.conn_req,
            local_port: connection_info.local_port,
            remote_ip: connection_info.remote_ip,
            sched_ms: since_plan_start(scheduled),
            start_ms: since_plan_start(start),
            connect_ms: connection_info.connect.map(millis),
            tls_ms: connection_info.tls.map(millis),
            ttfb_ms: connection_info.ttfb.map(millis),
            headers_ms: attempt
                .headers_at
                .map(|headers_at| millis(headers_at - start)),
            body_ms: attempt.body.map(millis),
            bytes: attempt.bytes,
            // The status seen on the wire; the SDK only gives it back for errors.
            status: connection_info.status.unwrap_or(attempt.status),
            outcome: attempt.outcome,
            request_id: attempt.request_id,
            total_ms: millis(end - start),
            hedged,
            hedge_won,
        };
        context
            .rows
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
            .push(row, end - lane_start);

        if !sleep.is_zero() {
            tokio::time::sleep(sleep).await;
        }
    }
}

/// Runs a plan of S3 requests with the node's S3 configuration and reports how each request
/// was served.
///
/// Only one plan runs at a time per process: a plan submitted while another runs is rejected.
pub async fn run_s3_probe_plan(
    s3_storage_config: &S3StorageConfig,
    plan: S3ProbePlan,
) -> anyhow::Result<S3ProbeReport> {
    let received_at = SystemTime::now();
    plan.validate()?;
    let received_at_unix_ms = unix_ms(received_at);
    let requested_start_unix_ms = plan.start_at_unix_ms.unwrap_or(received_at_unix_ms);
    if requested_start_unix_ms + (MAX_START_LATENESS.as_millis() as u64) < received_at_unix_ms {
        bail!(
            "start_at_unix_ms is {} ms in the past on this node",
            received_at_unix_ms - requested_start_unix_ms
        );
    }
    if requested_start_unix_ms > received_at_unix_ms + MAX_START_DELAY.as_millis() as u64 {
        bail!(
            "start_at_unix_ms is more than {} s in the future",
            MAX_START_DELAY.as_secs()
        );
    }
    let Ok(_plan_guard) = PLAN_LOCK.try_lock() else {
        bail!("another probe plan is running on this node");
    };
    let request_timeout = Duration::from_millis(plan.request_timeout_ms);
    let shared = Arc::new(ProbeShared::new()?);
    let default_port = match s3_storage_config.endpoint() {
        Some(endpoint) if endpoint.starts_with("http://") => 80,
        _ => 443,
    };
    // Clients are built before the start, so that their creation (the first one loads the AWS
    // config) does not delay the requests.
    let mut replicas = Vec::new();
    for (lane_index, lane) in plan.lanes.iter().enumerate() {
        let lane = Arc::new(lane.clone());
        let targets = lane
            .ips
            .iter()
            .map(|ip| parse_target(ip, default_port))
            .collect::<anyhow::Result<Vec<SocketAddr>>>()?;
        for replica in 0..lane.replicas {
            let target = (!targets.is_empty()).then(|| targets[replica % targets.len()]);
            let keep_alive = lane.connection == ConnectionMode::KeepAlive;
            let connector = Arc::new(ProbeConnector::new(shared.clone(), target, keep_alive));
            let s3_client =
                probe_s3_client(s3_storage_config, connector.clone(), request_timeout).await;
            let hedge = if lane.hedge_after_ms.is_some() {
                let hedge_connector =
                    Arc::new(ProbeConnector::new(shared.clone(), target, keep_alive));
                let hedge_client =
                    probe_s3_client(s3_storage_config, hedge_connector.clone(), request_timeout)
                        .await;
                Some((hedge_client, hedge_connector))
            } else {
                None
            };
            replicas.push((
                lane_index,
                replica,
                lane.clone(),
                s3_client,
                connector,
                hedge,
            ));
        }
    }

    // The instant matching the planned start, read against the wall clock now that the clients
    // are ready. A start in the past maps to an instant in the past: requests run immediately,
    // and their times stay relative to the planned start, so the lateness shows.
    let planned_start_unix_ms = plan
        .start_at_unix_ms
        .unwrap_or_else(|| unix_ms(SystemTime::now()));
    let now_unix_ms = unix_ms(SystemTime::now());
    let now = Instant::now();
    let plan_start = if planned_start_unix_ms >= now_unix_ms {
        now + Duration::from_millis(planned_start_unix_ms - now_unix_ms)
    } else {
        now.checked_sub(Duration::from_millis(now_unix_ms - planned_start_unix_ms))
            .unwrap_or(now)
    };
    let plan_deadline = plan_start + Duration::from_millis(plan.max_duration_ms);
    let rows = Arc::new(Mutex::new(RowCollector {
        record: plan.record_requests,
        summaries: plan
            .lanes
            .iter()
            .map(|_| LaneAccumulator::default())
            .collect(),
        ..Default::default()
    }));
    let replica_contexts: Vec<ReplicaContext> = replicas
        .into_iter()
        .map(
            |(lane_index, replica, lane, s3_client, connector, hedge)| ReplicaContext {
                lane_index,
                replica,
                lane,
                s3_client,
                connector,
                hedge,
                encryption: s3_storage_config.encryption.clone(),
                plan_start,
                plan_deadline,
                rows: rows.clone(),
            },
        )
        .collect();
    let mut join_set = JoinSet::new();
    for replica_context in replica_contexts {
        join_set.spawn(run_replica(replica_context));
    }
    tokio::time::sleep_until(plan_start).await;
    let actual_start_unix_ms = unix_ms(SystemTime::now());

    // Requests started before the deadline finish within the request timeout.
    let hard_deadline = plan_deadline + request_timeout + Duration::from_secs(5);
    let all_done = async { while join_set.join_next().await.is_some() {} };
    if tokio::time::timeout_at(hard_deadline, all_done)
        .await
        .is_err()
    {
        join_set.abort_all();
    }

    let collector =
        std::mem::take(&mut *rows.lock().unwrap_or_else(|poisoned| poisoned.into_inner()));
    let lanes = plan
        .lanes
        .iter()
        .zip(collector.summaries)
        .map(|(lane, accumulator)| {
            let elapsed_ms = accumulator.last_end.map(millis).unwrap_or(0.0);
            let requests_per_sec = if elapsed_ms > 0.0 {
                accumulator.requests as f64 / (elapsed_ms / 1000.0)
            } else {
                0.0
            };
            let body_mbit_per_sec = if accumulator.body_time.is_zero() {
                0.0
            } else {
                accumulator.body_bytes as f64 * 8.0 / accumulator.body_time.as_secs_f64() / 1e6
            };
            LaneSummary {
                name: lane.name.clone(),
                replicas: lane.replicas,
                requests: accumulator.requests,
                outcomes: accumulator.outcomes,
                bytes: accumulator.bytes,
                connections_opened: accumulator.connections_opened,
                elapsed_ms,
                requests_per_sec,
                ttfb_ms: Percentiles::of(accumulator.ttfbs_ms),
                body_mbit_per_sec,
                hedged: accumulator.hedged,
                hedges_won: accumulator.hedges_won,
                total_ms: Percentiles::of(accumulator.totals_ms),
            }
        })
        .collect();
    Ok(S3ProbeReport {
        received_at_unix_ms,
        planned_start_unix_ms,
        actual_start_unix_ms,
        finished_at_unix_ms: unix_ms(SystemTime::now()),
        dns: shared.dns_report(),
        lanes,
        columns: COLUMNS.to_vec(),
        rows: collector.rows,
        rows_dropped: collector.dropped,
    })
}

/// A page of a bucket listing, to find objects and their sizes for a plan.
#[derive(Debug, Serialize)]
pub struct S3ProbeListing {
    /// Objects of the page.
    pub objects: Vec<S3ProbeObject>,
    /// Common prefixes, when a delimiter is given.
    pub common_prefixes: Vec<String>,
    /// Token of the next page, if any.
    pub next_continuation_token: Option<String>,
    /// The addresses DNS returned for the bucket's host.
    pub dns: BTreeMap<String, Vec<IpAddr>>,
}

/// An object of a listing.
#[derive(Debug, Serialize)]
pub struct S3ProbeObject {
    /// Key of the object.
    pub key: String,
    /// Size of the object in bytes.
    pub size: u64,
}

/// Lists one page of objects of a bucket, with the node's S3 configuration.
pub async fn list_s3_probe_objects(
    s3_storage_config: &S3StorageConfig,
    bucket: &str,
    prefix: Option<&str>,
    delimiter: Option<&str>,
    max_keys: Option<i32>,
    continuation_token: Option<String>,
) -> anyhow::Result<S3ProbeListing> {
    let shared = Arc::new(ProbeShared::new()?);
    let connector = Arc::new(ProbeConnector::new(shared.clone(), None, true));
    let s3_client = probe_s3_client(s3_storage_config, connector, Duration::from_secs(30)).await;
    let output = s3_client
        .list_objects_v2()
        .bucket(bucket)
        .set_prefix(prefix.map(str::to_string))
        .set_delimiter(delimiter.map(str::to_string))
        .set_max_keys(max_keys)
        .set_continuation_token(continuation_token)
        .send()
        .await
        .map_err(|error| {
            anyhow::anyhow!(
                "failed to list bucket `{bucket}`: {}",
                aws_smithy_types::error::display::DisplayErrorContext(&error)
            )
        })?;
    let objects = output
        .contents()
        .iter()
        .filter_map(|object| {
            Some(S3ProbeObject {
                key: object.key()?.to_string(),
                size: object.size().unwrap_or(0).max(0) as u64,
            })
        })
        .collect();
    let common_prefixes = output
        .common_prefixes()
        .iter()
        .filter_map(|common_prefix| common_prefix.prefix().map(str::to_string))
        .collect();
    Ok(S3ProbeListing {
        objects,
        common_prefixes,
        next_continuation_token: output.next_continuation_token().map(str::to_string),
        dns: shared.dns_report(),
    })
}

#[cfg(test)]
mod tests {
    use std::convert::Infallible;
    use std::sync::atomic::AtomicUsize;

    use bytes::Bytes;
    use http_body_util::Full;
    use tokio::net::TcpListener;

    use super::*;

    /// A fake S3 endpoint over plain HTTP: GETs return as many zero bytes as their range asks
    /// for (1000 without range), or a `SlowDown` error. Counts the connections it accepts.
    #[derive(Clone, Copy, PartialEq)]
    enum FakeMode {
        Ok,
        SlowDown,
        /// Waits 10 s before answering.
        Hang,
        /// The first request waits 2 s, the next ones answer at once.
        SlowFirst,
    }

    async fn start_fake_s3(mode: FakeMode) -> (SocketAddr, Arc<AtomicUsize>) {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let socket_addr = listener.local_addr().unwrap();
        let num_connections = Arc::new(AtomicUsize::new(0));
        let num_connections_clone = num_connections.clone();
        let num_requests = Arc::new(AtomicUsize::new(0));
        tokio::spawn(async move {
            loop {
                let (stream, _) = listener.accept().await.unwrap();
                num_connections_clone.fetch_add(1, Ordering::Relaxed);
                let num_requests = num_requests.clone();
                tokio::spawn(async move {
                    let service = hyper::service::service_fn(
                        move |request: http::Request<hyper::body::Incoming>| {
                            let num_requests = num_requests.clone();
                            async move {
                                let request_index = num_requests.fetch_add(1, Ordering::Relaxed);
                                if mode == FakeMode::Hang {
                                    tokio::time::sleep(Duration::from_secs(10)).await;
                                }
                                if mode == FakeMode::SlowFirst && request_index == 0 {
                                    tokio::time::sleep(Duration::from_secs(2)).await;
                                }
                                let response = if mode == FakeMode::SlowDown {
                                    http::Response::builder()
                                    .status(503)
                                    .header("x-amz-request-id", "slow-1")
                                    .body(Full::new(Bytes::from_static(
                                        b"<?xml version=\"1.0\" encoding=\"UTF-8\"?><Error><Code>SlowDown</Code><Message>Please reduce your request rate.</Message><RequestId>slow-1</RequestId></Error>",
                                    )))
                                    .unwrap()
                                } else {
                                    let range = request
                                        .headers()
                                        .get(http::header::RANGE)
                                        .and_then(|value| value.to_str().ok())
                                        .and_then(|value| value.strip_prefix("bytes="))
                                        .and_then(|value| value.split_once('-'))
                                        .map(|(start, end)| {
                                            (
                                                start.parse::<usize>().unwrap(),
                                                end.parse::<usize>().unwrap(),
                                            )
                                        });
                                    let (status, len) = match range {
                                        Some((start, end)) => (206, end - start + 1),
                                        None => (200, 1000),
                                    };
                                    http::Response::builder()
                                        .status(status)
                                        .header("x-amz-request-id", "req-1")
                                        .header(http::header::CONTENT_LENGTH, len)
                                        .body(Full::new(Bytes::from(vec![0u8; len])))
                                        .unwrap()
                                };
                                Ok::<_, Infallible>(response)
                            }
                        },
                    );
                    let _ = hyper::server::conn::http1::Builder::new()
                        .serve_connection(TokioIo::new(stream), service)
                        .await;
                });
            }
        });
        (socket_addr, num_connections)
    }

    fn storage_config(socket_addr: SocketAddr) -> S3StorageConfig {
        S3StorageConfig {
            access_key_id: Some("access-key".to_string()),
            secret_access_key: Some("secret-key".to_string()),
            region: Some("us-east-1".to_string()),
            endpoint: Some(format!("http://{socket_addr}")),
            force_path_style_access: true,
            ..Default::default()
        }
    }

    fn lane(socket_addr: SocketAddr, value: serde_json::Value) -> S3ProbeLane {
        let mut lane = serde_json::json!({
            "name": "lane",
            "ips": [socket_addr.to_string()],
            "requests": [{"bucket": "bucket", "key": "split.split", "len": 100}],
        });
        lane.as_object_mut()
            .unwrap()
            .extend(value.as_object().unwrap().clone());
        serde_json::from_value(lane).unwrap()
    }

    fn plan(lanes: Vec<S3ProbeLane>) -> S3ProbePlan {
        S3ProbePlan {
            start_at_unix_ms: None,
            max_duration_ms: 10_000,
            request_timeout_ms: 5_000,
            record_requests: true,
            lanes,
        }
    }

    fn column(report: &S3ProbeReport, name: &str) -> Vec<serde_json::Value> {
        let index = COLUMNS.iter().position(|column| *column == name).unwrap();
        report
            .rows
            .iter()
            .map(|row| serde_json::to_value(row).unwrap()[index].clone())
            .collect()
    }

    // The scenarios share the plan lock, so they run one after the other in a single test.
    #[tokio::test]
    async fn test_s3_probe_plans() {
        // Keep-alive: one connection serves every request of the replica.
        let (socket_addr, num_connections) = start_fake_s3(FakeMode::Ok).await;
        let config = storage_config(socket_addr);
        let report = run_s3_probe_plan(
            &config,
            plan(vec![lane(socket_addr, serde_json::json!({"count": 5}))]),
        )
        .await
        .unwrap();
        assert_eq!(num_connections.load(Ordering::Relaxed), 1);
        let summary = &report.lanes[0];
        assert_eq!(summary.requests, 5);
        assert_eq!(summary.connections_opened, 1);
        assert_eq!(summary.bytes, 500);
        assert_eq!(summary.outcomes.get("ok"), Some(&5));
        assert_eq!(column(&report, "status"), vec![serde_json::json!(206); 5]);
        assert_eq!(
            column(&report, "conn_req"),
            (1..=5).map(|n| serde_json::json!(n)).collect::<Vec<_>>()
        );
        assert_eq!(column(&report, "request_id")[0], serde_json::json!("req-1"));
        assert_eq!(
            column(&report, "remote_ip")[0],
            serde_json::json!("127.0.0.1")
        );
        assert!(column(&report, "connect_ms")[0].is_number());
        assert!(column(&report, "connect_ms")[1].is_null());

        // New connection per request, two replicas.
        let (socket_addr, num_connections) = start_fake_s3(FakeMode::Ok).await;
        let config = storage_config(socket_addr);
        let report = run_s3_probe_plan(
            &config,
            plan(vec![lane(
                socket_addr,
                serde_json::json!({"count": 3, "replicas": 2, "connection": "new_per_request"}),
            )]),
        )
        .await
        .unwrap();
        assert_eq!(report.lanes[0].requests, 6);
        assert_eq!(report.lanes[0].connections_opened, 6);
        assert_eq!(num_connections.load(Ordering::Relaxed), 6);
        assert!(
            column(&report, "conn_new")
                .iter()
                .all(|conn_new| conn_new == &serde_json::json!(true))
        );

        // Pacing: request i is scheduled at i * interval from the start of the lane, which
        // starts at its offset from the start of the plan.
        let start_at_unix_ms = unix_ms(SystemTime::now()) + 200;
        let mut paced_plan = plan(vec![lane(
            socket_addr,
            serde_json::json!({"count": 4, "interval_ms": 50, "start_offset_ms": 100}),
        )]);
        paced_plan.start_at_unix_ms = Some(start_at_unix_ms);
        let report = run_s3_probe_plan(&config, paced_plan).await.unwrap();
        assert_eq!(report.planned_start_unix_ms, start_at_unix_ms);
        assert!(report.actual_start_unix_ms >= start_at_unix_ms);
        let scheduled: Vec<f64> = column(&report, "sched_ms")
            .iter()
            .map(|value| value.as_f64().unwrap())
            .collect();
        for (iter, scheduled_ms) in scheduled.iter().enumerate() {
            assert!((scheduled_ms - (100.0 + 50.0 * iter as f64)).abs() < 1.0);
        }
        for (start_ms, scheduled_ms) in column(&report, "start_ms").iter().zip(&scheduled) {
            assert!(start_ms.as_f64().unwrap() >= *scheduled_ms);
        }

        // Random ranges stay inside the object.
        let report = run_s3_probe_plan(
            &config,
            plan(vec![lane(
                socket_addr,
                serde_json::json!({"count": 20, "requests": [{"bucket": "bucket", "key": "k", "len": 10, "random_offset": true, "object_len": 50}]}),
            )]),
        )
        .await
        .unwrap();
        assert_eq!(report.lanes[0].bytes, 200);
        assert!(
            column(&report, "range_start")
                .iter()
                .all(|start| start.as_u64().unwrap() <= 40)
        );

        // S3 errors are reported with their code and status, not retried.
        let (socket_addr, _) = start_fake_s3(FakeMode::SlowDown).await;
        let config = storage_config(socket_addr);
        let report = run_s3_probe_plan(
            &config,
            plan(vec![lane(socket_addr, serde_json::json!({"count": 2}))]),
        )
        .await
        .unwrap();
        assert_eq!(report.lanes[0].outcomes.get("SlowDown"), Some(&2));
        assert_eq!(column(&report, "status"), vec![serde_json::json!(503); 2]);
        assert_eq!(
            column(&report, "request_id")[0],
            serde_json::json!("slow-1")
        );

        // A request cut by the timeout keeps the connection it was sent on, and the next request
        // of the replica opens a new connection: the timed-out one is dropped.
        let (socket_addr, num_connections) = start_fake_s3(FakeMode::Hang).await;
        let config = storage_config(socket_addr);
        let mut hang_plan = plan(vec![lane(socket_addr, serde_json::json!({"count": 2}))]);
        hang_plan.request_timeout_ms = 200;
        let report = run_s3_probe_plan(&config, hang_plan).await.unwrap();
        assert_eq!(report.lanes[0].outcomes.get("timeout"), Some(&2));
        assert_eq!(report.lanes[0].connections_opened, 2);
        assert_eq!(num_connections.load(Ordering::Relaxed), 2);
        assert_eq!(column(&report, "conn_id")[0], serde_json::json!(1));
        assert_eq!(
            column(&report, "conn_new"),
            vec![serde_json::json!(true); 2]
        );
        assert_eq!(column(&report, "status"), vec![serde_json::json!(0); 2]);
        assert!(column(&report, "ttfb_ms")[0].is_null());

        // Hedging: the first request hangs, its copy sent after 200 ms wins; the next request
        // answers before the hedging delay and is not hedged.
        let (socket_addr, _) = start_fake_s3(FakeMode::SlowFirst).await;
        let config = storage_config(socket_addr);
        let report = run_s3_probe_plan(
            &config,
            plan(vec![lane(
                socket_addr,
                serde_json::json!({"count": 2, "hedge_after_ms": 200}),
            )]),
        )
        .await
        .unwrap();
        assert_eq!(report.lanes[0].outcomes.get("ok"), Some(&2));
        assert_eq!(report.lanes[0].hedged, 1);
        assert_eq!(report.lanes[0].hedges_won, 1);
        assert_eq!(
            column(&report, "hedged"),
            vec![serde_json::json!(true), serde_json::json!(false)]
        );
        assert_eq!(
            column(&report, "hedge_won"),
            vec![serde_json::json!(true), serde_json::json!(false)]
        );
        let total_ms = column(&report, "total_ms")[0].as_f64().unwrap();
        assert!((200.0..1500.0).contains(&total_ms), "{total_ms}");
        assert_eq!(column(&report, "bytes")[0], serde_json::json!(100));
        let bad_hedge = lane(socket_addr, serde_json::json!({"hedge_after_ms": 0}));
        let error = run_s3_probe_plan(&config, plan(vec![bad_hedge]))
            .await
            .unwrap_err();
        assert!(format!("{error:#}").contains("hedge_after_ms"));

        // Plans that cannot run as asked are rejected.
        let mut late_plan = plan(vec![lane(socket_addr, serde_json::json!({"count": 1}))]);
        late_plan.start_at_unix_ms = Some(unix_ms(SystemTime::now()) - 5_000);
        let error = run_s3_probe_plan(&config, late_plan).await.unwrap_err();
        assert!(error.to_string().contains("in the past"));
        let bad_lane = lane(
            socket_addr,
            serde_json::json!({"requests": [{"bucket": "b", "key": "k", "len": 10, "random_offset": true}]}),
        );
        let error = run_s3_probe_plan(&config, plan(vec![bad_lane]))
            .await
            .unwrap_err();
        assert!(format!("{error:#}").contains("random_offset requires"));
    }

    #[test]
    fn test_parse_target() {
        assert_eq!(
            parse_target("57.130.3.52", 443).unwrap(),
            "57.130.3.52:443".parse().unwrap()
        );
        assert_eq!(
            parse_target("127.0.0.1:9000", 443).unwrap(),
            "127.0.0.1:9000".parse().unwrap()
        );
        assert!(parse_target("s3.example.com", 443).is_err());
    }

    #[test]
    fn test_plan_deserialization_defaults() {
        let plan: S3ProbePlan = serde_json::from_value(serde_json::json!({
            "lanes": [{"name": "a", "requests": [{"bucket": "b", "key": "k"}]}]
        }))
        .unwrap();
        assert_eq!(plan.max_duration_ms, 60_000);
        assert_eq!(plan.request_timeout_ms, 30_000);
        assert!(plan.record_requests);
        let lane = &plan.lanes[0];
        assert_eq!(lane.replicas, 1);
        assert_eq!(lane.connection, ConnectionMode::KeepAlive);
        assert_eq!(lane.requests[0].method, ProbeMethod::Get);
        assert_eq!(lane.requests[0].range(), None);
        // Typos are errors, not silently ignored fields.
        assert!(
            serde_json::from_value::<S3ProbePlan>(serde_json::json!({
                "lanes": [{"name": "a", "replica": 4, "requests": []}]
            }))
            .is_err()
        );
    }
}
