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

use std::future::Future;
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};

tokio::task_local! {
    static DOWNLOAD_COUNTERS: Arc<DownloadCounters>;
}

/// Counters of the reads that a future sends to the storage, see [`count_downloads`].
#[derive(Debug, Default)]
pub struct DownloadCounters {
    /// Bytes received, including the partial bodies of failed, timed-out or cancelled
    /// attempts.
    bytes: AtomicU64,
    /// Requests sent, one per attempt: retries count, and so do failed attempts.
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

/// Runs `future`, counting in `counters` the reads it sends to the storage.
///
/// The storages count each request they send and the bytes they receive, below their own
/// retries: every attempt is counted, and so are the bytes of attempts that do not complete.
/// Reads served by a cache never reach the storage, so they are not counted. The counters are
/// updated as the reads progress, so a snapshot taken while `future` runs or after it is
/// dropped includes its reads so far.
///
/// Only the reads performed by the task polling `future` are counted, not the ones of tasks it
/// spawns. A read shared by concurrent identical reads (see `DebouncedStorage`) is counted once,
/// for the reader that polls it.
pub async fn count_downloads<F: Future>(counters: Arc<DownloadCounters>, future: F) -> F::Output {
    DOWNLOAD_COUNTERS.scope(counters, future).await
}

/// Records a request sent to the storage by the current task, see [`count_downloads`].
pub(crate) fn record_download_request() {
    let _ = DOWNLOAD_COUNTERS.try_with(|counters| {
        counters.requests.fetch_add(1, Ordering::Relaxed);
    });
}

/// Records bytes received from the storage by the current task, see [`count_downloads`].
pub(crate) fn record_downloaded_bytes(num_bytes: u64) {
    let _ = DOWNLOAD_COUNTERS.try_with(|counters| {
        counters.bytes.fetch_add(num_bytes, Ordering::Relaxed);
    });
}

#[cfg(test)]
mod tests {
    use std::path::Path;

    use super::*;
    use crate::{RamStorageBuilder, Storage};

    #[tokio::test]
    async fn test_count_downloads_counts_reads() {
        let storage = RamStorageBuilder::default()
            .put("foo", b"hello world")
            .build();
        let counters = Arc::new(DownloadCounters::default());
        count_downloads(counters.clone(), async {
            let bytes = storage.get_slice(Path::new("foo"), 0..5).await.unwrap();
            assert_eq!(bytes.as_slice(), b"hello");
            let bytes = storage.get_all(Path::new("foo")).await.unwrap();
            assert_eq!(bytes.as_slice(), b"hello world");
            // Failed reads count as requests.
            storage
                .get_slice(Path::new("missing"), 0..5)
                .await
                .unwrap_err();
            // Metadata reads don't count.
            assert!(storage.exists(Path::new("foo")).await.unwrap());
            assert_eq!(storage.file_num_bytes(Path::new("foo")).await.unwrap(), 11);
        })
        .await;
        assert_eq!(counters.snapshot(), (16, 3));
    }

    #[tokio::test]
    async fn test_count_downloads_ignores_reads_outside_its_scope() {
        let storage = RamStorageBuilder::default().put("foo", b"hello").build();
        let counters = Arc::new(DownloadCounters::default());
        storage.get_all(Path::new("foo")).await.unwrap();
        count_downloads(counters.clone(), async {
            let spawned_storage = storage.clone();
            tokio::spawn(async move { spawned_storage.get_all(Path::new("foo")).await })
                .await
                .unwrap()
                .unwrap();
        })
        .await;
        assert_eq!(counters.snapshot(), (0, 0));
    }
}
