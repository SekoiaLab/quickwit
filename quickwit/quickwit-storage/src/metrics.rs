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

// See https://prometheus.io/docs/practices/naming/

use std::collections::HashMap;
use std::sync::RwLock;

use bytesize::ByteSize;
use once_cell::sync::Lazy;
use quickwit_common::metrics::{
    GaugeGuard, Histogram, HistogramVec, IntCounter, IntCounterVec, IntGauge, IntGaugeVec,
    new_counter, new_counter_vec, new_gauge, new_gauge_vec, new_histogram, new_histogram_vec,
};
use quickwit_config::CachePolicy;

/// Counters associated to storage operations.
pub struct StorageMetrics {
    pub shortlived_cache: CacheMetricCounters,
    pub partial_request_cache: ComponentCacheMetrics,
    pub predicate_cache: ComponentCacheMetrics,
    pub fd_cache_metrics: ComponentCacheMetrics,
    pub fast_field_cache: ComponentCacheMetrics,
    pub split_footer_cache: ComponentCacheMetrics,
    pub split_footer_disk_cache: ComponentCacheMetrics,
    pub searcher_split_cache: ComponentCacheMetrics,
    /// Per-suffix breakdown of the lookups served by the shared `QuickwitCache` pool.
    ///
    /// The pool itself reports a single aggregate hit rate under
    /// `component_name="fastfields"`, which cannot tell us whether `.fast` regressed or
    /// which suffix is winning the shared space. These counters are recorded *in addition*
    /// to the pool's own metrics, so the two must not be summed together.
    pub cache_route_events: IntCounterVec<2>,
    pub cache_route_hit_bytes: IntCounterVec<1>,
    pub get_slice_timeout_successes: [IntCounter; 3],
    pub get_slice_timeout_all_timeouts: IntCounter,
    pub get_slice_timeout_deadlines_exceeded: IntCounter,
    pub object_storage_requests_total: IntCounterVec<3>,
    pub object_storage_request_duration: HistogramVec<3>,
    pub object_storage_operation_attempts: HistogramVec<2>,
    pub object_storage_get_slice_in_flight_count: IntGauge,
    pub object_storage_get_slice_in_flight_num_bytes: IntGauge,
    pub object_storage_get_object_connections_in_use: IntGaugeVec<1>,
    pub object_storage_get_object_connections_waiting: IntGaugeVec<1>,
    pub object_storage_download_limiter_waiting: IntGauge,
    pub object_storage_download_limiter_wait_seconds: Histogram,
    pub object_storage_download_num_bytes: IntCounterVec<2>,
    pub object_storage_download_errors: IntCounterVec<2>,
    pub object_storage_upload_num_bytes: IntCounterVec<1>,
}

impl Default for StorageMetrics {
    fn default() -> Self {
        let get_slice_timeout_outcome_total_vec = new_counter_vec(
            "get_slice_timeout_outcome",
            "Outcome of get_slice operations. success_after_1_timeout means the operation \
             succeeded after a retry caused by a timeout.",
            "storage",
            &[],
            ["outcome"],
        );
        let get_slice_timeout_successes = [
            get_slice_timeout_outcome_total_vec.with_label_values(["success_after_0_timeout"]),
            get_slice_timeout_outcome_total_vec.with_label_values(["success_after_1_timeout"]),
            get_slice_timeout_outcome_total_vec.with_label_values(["success_after_2+_timeout"]),
        ];
        let get_slice_timeout_all_timeouts =
            get_slice_timeout_outcome_total_vec.with_label_values(["all_timeouts"]);
        let get_slice_timeout_deadlines_exceeded =
            get_slice_timeout_outcome_total_vec.with_label_values(["deadline_exceeded"]);

        StorageMetrics {
            fast_field_cache: ComponentCacheMetrics::for_component("fastfields"),
            fd_cache_metrics: ComponentCacheMetrics::for_component("fd"),
            partial_request_cache: ComponentCacheMetrics::for_component("partial_request"),
            predicate_cache: ComponentCacheMetrics::for_component("predicate"),
            searcher_split_cache: ComponentCacheMetrics::for_component("searcher_split"),
            cache_route_events: new_counter_vec(
                "route_events_total",
                "Lookups on the shared storage cache, by file suffix and outcome. Recorded in \
                 addition to the pool's own component metrics, do not sum the two.",
                "cache",
                &[],
                ["suffix", "outcome"],
            ),
            cache_route_hit_bytes: new_counter_vec(
                "route_hit_bytes_total",
                "Bytes served from the shared storage cache, by file suffix. Approximates the \
                 object storage traffic avoided by that suffix.",
                "cache",
                &[],
                ["suffix"],
            ),
            shortlived_cache: CacheMetricCounters::new_active("shortlived"),
            split_footer_cache: ComponentCacheMetrics::for_component("splitfooter"),
            split_footer_disk_cache: ComponentCacheMetrics::for_component("splitfooter_disk"),
            get_slice_timeout_successes,
            get_slice_timeout_all_timeouts,
            get_slice_timeout_deadlines_exceeded,
            object_storage_requests_total: new_counter_vec(
                "object_storage_requests_total",
                "Number of requests to the object store, by action, status and bucket. Requests \
                 are recorded when the response headers are returned, download failures will not \
                 appear as errors.",
                "storage",
                &[],
                ["action", "status", "bucket"],
            ),
            object_storage_request_duration: new_histogram_vec(
                "object_storage_request_duration",
                "Time to first byte (TTFB) for object store requests, by action, status and \
                 bucket. For download requests, excludes the time to download the response body.",
                "storage",
                &[],
                ["action", "status", "bucket"],
                vec![0.05, 0.1, 0.2, 0.5, 1.0, 2.0, 5.0, 10.0],
            ),
            object_storage_operation_attempts: new_histogram_vec(
                "object_storage_operation_attempts",
                "Number of attempts per object store operation (a request and its retries), by \
                 action and outcome: `success`, `timed_out` (the attempts timed out too many \
                 times), `exhausted` (every attempt failed with a retryable error), \
                 `permanent_error`, `cancelled_during_attempt` or `cancelled_during_backoff`.",
                "storage",
                &[],
                ["action", "outcome"],
                vec![1.0, 2.0, 3.0, 4.0, 5.0],
            ),
            object_storage_get_slice_in_flight_count: new_gauge(
                "object_storage_get_slice_in_flight_count",
                "Number of get_object for which the memory was allocated but the download is \
                 still in progress.",
                "storage",
                &[],
            ),
            object_storage_get_slice_in_flight_num_bytes: new_gauge(
                "object_storage_get_slice_in_flight_num_bytes",
                "Memory allocated for get_object requests that are still in progress.",
                "storage",
                &[],
            ),
            object_storage_get_object_connections_in_use: new_gauge_vec(
                "object_storage_get_object_connections_in_use",
                "Number of GetObject attempts holding a connection permit (see \
                 QW_S3_MAX_GET_OBJECT_CONNECTIONS), from sending the request until the body is \
                 fully read or dropped, by bucket. Retry backoff is not included, nor the wait \
                 for the download bandwidth limiter once the permit is acquired.",
                "storage",
                &[],
                ["bucket"],
            ),
            object_storage_get_object_connections_waiting: new_gauge_vec(
                "object_storage_get_object_connections_waiting",
                "Number of GetObject attempts waiting for a connection permit, by bucket.",
                "storage",
                &[],
                ["bucket"],
            ),
            object_storage_download_limiter_waiting: new_gauge(
                "object_storage_download_limiter_waiting",
                "Number of S3 downloads waiting for the download bandwidth limiter \
                 (`QW_S3_MAX_DOWNLOAD_BYTES_PER_SEC`): GetObject requests reserving their first \
                 window, with a connection permit already acquired, and bodies being read past \
                 their first window.",
                "storage",
                &[],
            ),
            object_storage_download_limiter_wait_seconds: new_histogram(
                "object_storage_download_limiter_wait_seconds",
                "Time spent waiting for the S3 download bandwidth limiter, by acquisitions that \
                 could not proceed right away.",
                "storage",
                vec![
                    0.001, 0.005, 0.01, 0.025, 0.05, 0.1, 0.25, 0.5, 1.0, 2.5, 5.0,
                ],
            ),
            object_storage_download_num_bytes: new_counter_vec(
                "object_storage_download_num_bytes",
                // Whole objects and byte ranges are recorded separately, their size
                // distributions differ by orders of magnitude.
                "Amount of data downloaded from object storage.",
                "storage",
                &[],
                ["status", "kind"],
            ),
            object_storage_download_errors: new_counter_vec(
                "object_storage_download_errors",
                // Download errors are recorded separately because the associated
                // get_object requests were already recorded as successful in
                // object_storage_requests_total
                "Number of download requests that received successful response headers but failed \
                 during download.",
                "storage",
                &[],
                ["status", "kind"],
            ),
            object_storage_upload_num_bytes: new_counter_vec(
                "object_storage_upload_num_bytes",
                "Amount of data uploaded to object storage. The value recorded for failed and \
                 aborted uploads is the full payload size.",
                "storage",
                &[],
                ["status"],
            ),
        }
    }
}

#[derive(Clone, Debug, Hash, PartialEq, Eq)]
pub struct CacheConfigKey {
    pub capacity: ByteSize,
    pub policy: CachePolicy,
}

/// All the metrics counters associated to a component's cache.
pub struct ComponentCacheMetrics {
    pub component_name: String,
    pub active_cache_metrics: CacheMetricCounters,
    /// See `get_or_create_virtual_cache` for details on why a lock is used
    /// here.
    virtual_caches_metrics: RwLock<HashMap<CacheConfigKey, CacheMetricCounters>>,
}

/// Counters associated to a single cache instance (virtual or not).
#[derive(Clone)]
pub struct CacheMetricCounters {
    pub in_cache_count: IntGauge,
    pub in_cache_num_bytes: IntGauge,
    pub hits_num_items: IntCounter,
    pub hits_num_bytes: IntCounter,
    pub misses_num_items: IntCounter,
    pub admission_rejected_num_items: IntCounter,
    pub evict_num_items: IntCounter,
    pub evict_num_bytes: IntCounter,
}

impl CacheMetricCounters {
    fn new_active(component_name: &str) -> Self {
        const CACHE_METRICS_NAMESPACE: &str = "cache";
        CacheMetricCounters {
            in_cache_count: new_gauge(
                "in_cache_count",
                "Count of in cache by component",
                CACHE_METRICS_NAMESPACE,
                &[("component_name", component_name)],
            ),
            in_cache_num_bytes: new_gauge(
                "in_cache_num_bytes",
                "Number of bytes in cache by component",
                CACHE_METRICS_NAMESPACE,
                &[("component_name", component_name)],
            ),
            hits_num_items: new_counter(
                "cache_hits_total",
                "Number of cache hits by component",
                CACHE_METRICS_NAMESPACE,
                &[("component_name", component_name)],
            ),
            hits_num_bytes: new_counter(
                "cache_hits_bytes",
                "Number of cache hits in bytes by component",
                CACHE_METRICS_NAMESPACE,
                &[("component_name", component_name)],
            ),
            misses_num_items: new_counter(
                "cache_misses_total",
                "Number of cache misses by component",
                CACHE_METRICS_NAMESPACE,
                &[("component_name", component_name)],
            ),
            admission_rejected_num_items: new_counter(
                "cache_admission_rejected_total",
                "Number of puts rejected without being stored, by component. Either the value \
                 exceeds the cache capacity, or eviction was withheld because every eviction \
                 candidate had been accessed too recently.",
                CACHE_METRICS_NAMESPACE,
                &[("component_name", component_name)],
            ),
            evict_num_items: new_counter(
                "cache_evict_total",
                "Number of cache entry evicted by component",
                CACHE_METRICS_NAMESPACE,
                &[("component_name", component_name)],
            ),
            evict_num_bytes: new_counter(
                "cache_evict_bytes",
                "Number of cache entry evicted in bytes by component",
                CACHE_METRICS_NAMESPACE,
                &[("component_name", component_name)],
            ),
        }
    }
}

impl ComponentCacheMetrics {
    fn for_component(component_name: &str) -> Self {
        ComponentCacheMetrics {
            component_name: component_name.to_string(),
            active_cache_metrics: CacheMetricCounters::new_active(component_name),
            virtual_caches_metrics: RwLock::default(),
        }
    }

    #[cfg(test)]
    pub(crate) fn for_component_in_tests(component_name_prefix: &str) -> Self {
        Self::for_component(&quickwit_common::rand::append_random_suffix(
            component_name_prefix,
        ))
    }

    /// Get a singleton metric instance for the given cache configuration.
    ///
    /// This ensures that virtual cache metrics are instantiated only once, even
    /// if two different caches are instantiated with the same component metric
    /// name (which is currently the case for `partial_request` that are used by
    /// both regular searches and list field queries).
    pub fn get_or_create_virtual_cache(
        &self,
        capacity: ByteSize,
        policy: CachePolicy,
    ) -> CacheMetricCounters {
        if let Some(virtual_cache_metrics) = self
            .virtual_caches_metrics
            .read()
            .unwrap()
            .get(&CacheConfigKey { capacity, policy })
        {
            return virtual_cache_metrics.clone();
        }

        // The code path below should only be called once on init.

        let mut write_lock_guard = self.virtual_caches_metrics.write().unwrap();
        // Check again in case another thread created the metrics while we were
        // waiting for the write lock (shouldn't happen in practice).
        if let Some(virtual_cache_metrics) =
            write_lock_guard.get(&CacheConfigKey { capacity, policy })
        {
            return virtual_cache_metrics.clone();
        }

        const CACHE_METRICS_NAMESPACE: &str = "cache";
        let capacity_label = capacity.as_u64().to_string();
        let policy_label = policy.to_string();
        let labels = [
            ("component_name", self.component_name.as_str()),
            ("capacity", &capacity_label),
            ("policy", &policy_label),
        ];
        let new_virtual_cache_metrics = CacheMetricCounters {
            in_cache_count: new_gauge(
                "virtual_in_cache_count",
                "Count of in cache by component",
                CACHE_METRICS_NAMESPACE,
                &labels,
            ),
            in_cache_num_bytes: new_gauge(
                "virtual_in_cache_num_bytes",
                "Number of bytes in cache by component",
                CACHE_METRICS_NAMESPACE,
                &labels,
            ),
            hits_num_items: new_counter(
                "virtual_cache_hits_total",
                "Number of cache hits by component",
                CACHE_METRICS_NAMESPACE,
                &labels,
            ),
            hits_num_bytes: new_counter(
                "virtual_cache_hits_bytes",
                "Number of cache hits in bytes by component",
                CACHE_METRICS_NAMESPACE,
                &labels,
            ),
            misses_num_items: new_counter(
                "virtual_cache_misses_total",
                "Number of cache misses by component",
                CACHE_METRICS_NAMESPACE,
                &labels,
            ),
            admission_rejected_num_items: new_counter(
                "virtual_cache_admission_rejected_total",
                "Number of puts rejected without being stored, by component.",
                CACHE_METRICS_NAMESPACE,
                &labels,
            ),
            evict_num_items: new_counter(
                "virtual_cache_evict_total",
                "Number of cache entry evicted by component",
                CACHE_METRICS_NAMESPACE,
                &labels,
            ),
            evict_num_bytes: new_counter(
                "virtual_cache_evict_bytes",
                "Number of cache entry evicted in bytes by component",
                CACHE_METRICS_NAMESPACE,
                &labels,
            ),
        };

        write_lock_guard
            .entry(CacheConfigKey { capacity, policy })
            .or_insert(new_virtual_cache_metrics)
            .clone()
    }
}

/// Storage counters exposes a bunch a set of storage/cache related metrics through a prometheus
/// endpoint.
pub static STORAGE_METRICS: Lazy<StorageMetrics> = Lazy::new(StorageMetrics::default);

#[cfg(test)]
pub static CACHE_METRICS_FOR_TESTS: Lazy<ComponentCacheMetrics> =
    Lazy::new(|| ComponentCacheMetrics::for_component("fortest"));

pub fn object_storage_get_slice_in_flight_guards(
    get_request_size: usize,
) -> (GaugeGuard<'static>, GaugeGuard<'static>) {
    let mut bytes_guard = GaugeGuard::from_gauge(
        &crate::STORAGE_METRICS.object_storage_get_slice_in_flight_num_bytes,
    );
    bytes_guard.add(get_request_size as i64);
    let mut count_guard =
        GaugeGuard::from_gauge(&crate::STORAGE_METRICS.object_storage_get_slice_in_flight_count);
    count_guard.add(1);
    (bytes_guard, count_guard)
}
