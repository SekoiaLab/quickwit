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

use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};

/// Counters of the object storage reads of a storage resolved with
/// [`crate::StorageResolver::resolve_with_download_counters`].
///
/// Every attempt counts, retries included, and so do the bytes of attempts that do not complete.
/// Reads served by a cache are not counted.
#[derive(Debug, Default)]
pub struct DownloadCounters {
    bytes: AtomicU64,
    requests: AtomicU64,
}

impl DownloadCounters {
    /// Snapshots the current counters as `(bytes, requests)`.
    pub fn snapshot(&self) -> (u64, u64) {
        (
            self.bytes.load(Ordering::Relaxed),
            self.requests.load(Ordering::Relaxed),
        )
    }
}

/// Where a storage records its reads: in the [`DownloadCounters`] it was resolved with, if any.
#[derive(Clone, Debug, Default)]
pub(crate) struct DownloadRecorder(Option<Arc<DownloadCounters>>);

impl DownloadRecorder {
    pub(crate) fn new(download_counters: Arc<DownloadCounters>) -> Self {
        Self(Some(download_counters))
    }

    pub(crate) fn record_request(&self) {
        if let Some(counters) = &self.0 {
            counters.requests.fetch_add(1, Ordering::Relaxed);
        }
    }

    pub(crate) fn record_bytes(&self, num_bytes: u64) {
        if let Some(counters) = &self.0 {
            counters.bytes.fetch_add(num_bytes, Ordering::Relaxed);
        }
    }
}

#[cfg(any(test, feature = "testsuite"))]
pub use self::for_test::ReadCountingStorageFactory;

#[cfg(any(test, feature = "testsuite"))]
mod for_test {
    use std::ops::Range;
    use std::path::Path;
    use std::sync::Arc;

    use async_trait::async_trait;
    use quickwit_common::uri::Uri;
    use quickwit_config::{StorageBackend, StorageTimeoutPolicy};
    use tokio::io::AsyncRead;

    use super::{DownloadCounters, DownloadRecorder};
    use crate::storage::SendableAsync;
    use crate::{
        BulkDeleteError, OwnedBytes, PutPayload, Storage, StorageFactory, StorageResolver,
        StorageResolverError, StorageResult,
    };

    /// For tests of the code above the storage, whose test storages don't count their reads:
    /// resolves with `resolver`, and counts each `get_slice` and `get_all` call as one request.
    pub struct ReadCountingStorageFactory {
        backend: StorageBackend,
        resolver: StorageResolver,
    }

    impl ReadCountingStorageFactory {
        /// Counts the reads of the `backend` storages that `resolver` resolves.
        pub fn new(backend: StorageBackend, resolver: StorageResolver) -> Self {
            Self { backend, resolver }
        }
    }

    #[async_trait]
    impl StorageFactory for ReadCountingStorageFactory {
        fn backend(&self) -> StorageBackend {
            self.backend
        }

        async fn resolve(&self, uri: &Uri) -> Result<Arc<dyn Storage>, StorageResolverError> {
            self.resolver.resolve(uri).await
        }

        async fn resolve_with_download_counters(
            &self,
            uri: &Uri,
            download_counters: Arc<DownloadCounters>,
        ) -> Result<Arc<dyn Storage>, StorageResolverError> {
            let underlying = self.resolver.resolve(uri).await?;
            Ok(Arc::new(ReadCountingStorage {
                underlying,
                download_recorder: DownloadRecorder::new(download_counters),
            }))
        }
    }

    #[derive(Debug)]
    struct ReadCountingStorage {
        underlying: Arc<dyn Storage>,
        download_recorder: DownloadRecorder,
    }

    impl ReadCountingStorage {
        fn record(&self, read_res: &StorageResult<OwnedBytes>) {
            self.download_recorder.record_request();
            if let Ok(bytes) = read_res {
                self.download_recorder.record_bytes(bytes.len() as u64);
            }
        }
    }

    #[async_trait]
    impl Storage for ReadCountingStorage {
        async fn check_connectivity(&self) -> anyhow::Result<()> {
            self.underlying.check_connectivity().await
        }

        async fn put(&self, path: &Path, payload: Box<dyn PutPayload>) -> StorageResult<()> {
            self.underlying.put(path, payload).await
        }

        async fn copy_to(&self, path: &Path, output: &mut dyn SendableAsync) -> StorageResult<()> {
            self.underlying.copy_to(path, output).await
        }

        async fn get_slice(&self, path: &Path, range: Range<usize>) -> StorageResult<OwnedBytes> {
            let read_res = self.underlying.get_slice(path, range).await;
            self.record(&read_res);
            read_res
        }

        async fn get_slice_stream(
            &self,
            path: &Path,
            range: Range<usize>,
        ) -> StorageResult<Box<dyn AsyncRead + Send + Unpin>> {
            self.underlying.get_slice_stream(path, range).await
        }

        async fn get_all(&self, path: &Path) -> StorageResult<OwnedBytes> {
            let read_res = self.underlying.get_all(path).await;
            self.record(&read_res);
            read_res
        }

        async fn delete(&self, path: &Path) -> StorageResult<()> {
            self.underlying.delete(path).await
        }

        async fn bulk_delete<'a>(&self, paths: &[&'a Path]) -> Result<(), BulkDeleteError> {
            self.underlying.bulk_delete(paths).await
        }

        async fn file_num_bytes(&self, path: &Path) -> StorageResult<u64> {
            self.underlying.file_num_bytes(path).await
        }

        fn uri(&self) -> &Uri {
            self.underlying.uri()
        }

        fn timeout_policy(&self) -> Option<StorageTimeoutPolicy> {
            self.underlying.timeout_policy()
        }
    }
}
