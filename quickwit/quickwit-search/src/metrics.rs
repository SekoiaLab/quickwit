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

use std::fmt;

use bytesize::ByteSize;
use once_cell::sync::Lazy;
use quickwit_common::metrics::{
    Histogram, HistogramVec, IntCounter, IntCounterVec, IntGauge, exponential_buckets,
    linear_buckets, new_counter, new_counter_vec, new_gauge, new_gauge_vec, new_histogram,
    new_histogram_vec,
};
use quickwit_proto::search::SplitsByOutcome;

fn print_if_not_null(
    field_name: &'static str,
    counter: &IntCounter,
    f: &mut fmt::Formatter,
) -> fmt::Result {
    let val = counter.get();
    if val > 0 {
        write!(f, "{}={} ", field_name, val)?;
    }
    Ok(())
}

/// Counters to track the outcome of leaf search splits.
///
/// Cancellation counters cover two scenarios: errors in splits and timeouts.
pub struct SplitSearchOutcomeCounters {
    pub cancel_before_warmup: IntCounter,
    pub cache_hit: IntCounter,
    pub processed_from_metadata: IntCounter,
    pub pruned_before_warmup: IntCounter,
    pub cancel_warmup: IntCounter,
    pub pruned_after_warmup: IntCounter,
    pub cancel_cpu_queue: IntCounter,
    pub cancel_cpu: IntCounter,
    pub processed: IntCounter,
}

impl fmt::Display for SplitSearchOutcomeCounters {
    fn fmt(&self, f: &mut fmt::Formatter) -> fmt::Result {
        print_if_not_null("cancel_before_warmup", &self.cancel_before_warmup, f)?;
        print_if_not_null("cache_hit", &self.cache_hit, f)?;
        print_if_not_null("processed_from_metadata", &self.processed_from_metadata, f)?;
        print_if_not_null("pruned_before_warmup", &self.pruned_before_warmup, f)?;
        print_if_not_null("cancel_warmup", &self.cancel_warmup, f)?;
        print_if_not_null("pruned_after_warmup", &self.pruned_after_warmup, f)?;
        print_if_not_null("cancel_cpu_queue", &self.cancel_cpu_queue, f)?;
        print_if_not_null("cancel_cpu", &self.cancel_cpu, f)?;
        print_if_not_null("processed", &self.processed, f)?;
        Ok(())
    }
}

impl SplitSearchOutcomeCounters {
    /// Create a new SplitSearchOutcomeCounters instance, registered in prometheus.
    pub fn new_registered() -> Self {
        let search_split_outcome_vec = new_counter_vec(
            "split_search_outcome",
            "Count the state in which each leaf search split ended",
            "search",
            &[],
            ["category"],
        );
        Self::new_from_counter_vec(search_split_outcome_vec)
    }

    /// Create a new SplitSearchOutcomeCounters instance, but this one won't be reported to
    /// prometheus.
    pub fn new_unregistered() -> Self {
        let search_split_outcome_vec = IntCounterVec::new(
            "split_search_outcome",
            "Count the state in which each leaf search split ended",
            "search",
            &[],
            ["category"],
        );
        Self::new_from_counter_vec(search_split_outcome_vec)
    }

    pub fn new_from_counter_vec(search_split_outcome_vec: IntCounterVec<1>) -> Self {
        SplitSearchOutcomeCounters {
            cancel_before_warmup: search_split_outcome_vec
                .with_label_values(["cancel_before_warmup"]),
            cache_hit: search_split_outcome_vec.with_label_values(["cache_hit"]),
            processed_from_metadata: search_split_outcome_vec
                .with_label_values(["processed_from_metadata"]),
            pruned_before_warmup: search_split_outcome_vec
                .with_label_values(["pruned_before_warmup"]),
            cancel_warmup: search_split_outcome_vec.with_label_values(["cancel_warmup"]),
            pruned_after_warmup: search_split_outcome_vec
                .with_label_values(["pruned_after_warmup"]),
            cancel_cpu_queue: search_split_outcome_vec.with_label_values(["cancel_cpu_queue"]),
            cancel_cpu: search_split_outcome_vec.with_label_values(["cancel_cpu"]),
            processed: search_split_outcome_vec.with_label_values(["processed"]),
        }
    }

    pub fn split_by_outcome(&self) -> SplitsByOutcome {
        // Destructure to make sure we don't forget to update this if we add a
        // new state.
        let Self {
            pruned_before_warmup,
            pruned_after_warmup,
            cancel_before_warmup,
            cancel_warmup,
            cancel_cpu_queue,
            cancel_cpu,
            processed,
            processed_from_metadata,
            cache_hit,
        } = &self;
        SplitsByOutcome {
            pruned_before_warmup: pruned_before_warmup.get(),
            pruned_after_warmup: pruned_after_warmup.get(),
            cancel_before_warmup: cancel_before_warmup.get(),
            cancel_warmup: cancel_warmup.get(),
            cancel_cpu_queue: cancel_cpu_queue.get(),
            cancel_cpu: cancel_cpu.get(),
            processed: processed.get(),
            processed_from_metadata: processed_from_metadata.get(),
            cache_hit: cache_hit.get(),
        }
    }
}

pub struct SearchMetrics {
    pub root_search_requests_total: IntCounterVec<2>,
    pub root_search_request_duration_seconds: HistogramVec<2>,
    pub root_search_targeted_splits: HistogramVec<2>,
    pub leaf_search_requests_total: IntCounterVec<1>,
    pub leaf_search_request_duration_seconds: HistogramVec<1>,
    pub leaf_search_targeted_splits: HistogramVec<1>,
    pub leaf_list_terms_splits_total: IntCounter,
    pub fetch_docs_docs_total: IntCounter,
    pub fetch_docs_blocks_total: IntCounter,
    pub split_search_outcome_total: SplitSearchOutcomeCounters,
    pub leaf_search_split_duration_secs: Histogram,
    pub leaf_search_permit_wait_duration_secs: Histogram,
    pub job_assigned_total: IntCounterVec<1>,
    pub leaf_search_split_retries_total: IntCounterVec<1>,
    pub leaf_search_single_split_tasks_pending: IntGauge,
    pub leaf_search_single_split_tasks_ongoing: IntGauge,
    pub leaf_search_single_split_warmup_num_bytes: Histogram,
    pub searcher_local_kv_store_size_bytes: IntGauge,
    pub tag_advisor_queries_total: IntCounterVec<1>,
    pub tag_advisor_evaluated_splits_total: IntCounterVec<1>,
    pub tag_advisor_prunable_splits_total: IntCounterVec<1>,
    pub tag_advisor_untaggable_splits_total: IntCounterVec<1>,
    pub tag_advisor_unevaluated_splits_total: IntCounterVec<1>,
}

/// From 0.064s to 1048s
fn duration_buckets() -> Vec<f64> {
    exponential_buckets(0.064, 2.0, 15).unwrap()
}

impl Default for SearchMetrics {
    fn default() -> Self {
        let targeted_splits_buckets: Vec<f64> = [
            linear_buckets(0.0, 10.0, 10).unwrap(),
            linear_buckets(100.0, 100.0, 9).unwrap(),
            linear_buckets(1000.0, 1000.0, 9).unwrap(),
            linear_buckets(10000.0, 10000.0, 10).unwrap(),
        ]
        .iter()
        .flatten()
        .copied()
        .collect();

        let pseudo_exponential_bytes_buckets = vec![
            ByteSize::mb(10).as_u64() as f64,
            ByteSize::mb(20).as_u64() as f64,
            ByteSize::mb(50).as_u64() as f64,
            ByteSize::mb(100).as_u64() as f64,
            ByteSize::mb(200).as_u64() as f64,
            ByteSize::mb(500).as_u64() as f64,
            ByteSize::gb(1).as_u64() as f64,
            ByteSize::gb(2).as_u64() as f64,
            ByteSize::gb(5).as_u64() as f64,
        ];

        let leaf_search_single_split_tasks = new_gauge_vec::<1>(
            "leaf_search_single_split_tasks",
            "Number of single split search tasks pending or ongoing",
            "search",
            &[],
            ["status"], // takes values "ongoing" or "pending"
        );

        SearchMetrics {
            root_search_requests_total: new_counter_vec(
                "root_search_requests_total",
                "Total number of root search gRPC requests processed.",
                "search",
                &[("kind", "server")],
                ["user_agent", "status"],
            ),
            root_search_request_duration_seconds: new_histogram_vec(
                "root_search_request_duration_seconds",
                "Duration of root search gRPC requests in seconds.",
                "search",
                &[("kind", "server")],
                ["user_agent", "status"],
                duration_buckets(),
            ),
            root_search_targeted_splits: new_histogram_vec(
                "root_search_targeted_splits",
                "Number of splits targeted per root search GRPC request.",
                "search",
                &[],
                ["user_agent", "status"],
                targeted_splits_buckets.clone(),
            ),
            leaf_search_requests_total: new_counter_vec(
                "leaf_search_requests_total",
                "Total number of leaf search gRPC requests processed.",
                "search",
                &[("kind", "server")],
                ["status"],
            ),
            leaf_search_request_duration_seconds: new_histogram_vec(
                "leaf_search_request_duration_seconds",
                "Duration of leaf search gRPC requests in seconds.",
                "search",
                &[("kind", "server")],
                ["status"],
                duration_buckets(),
            ),
            leaf_search_targeted_splits: new_histogram_vec(
                "leaf_search_targeted_splits",
                "Number of splits targeted per leaf search GRPC request.",
                "search",
                &[],
                ["status"],
                targeted_splits_buckets,
            ),

            leaf_list_terms_splits_total: new_counter(
                "leaf_list_terms_splits_total",
                "Number of list terms splits total",
                "search",
                &[],
            ),
            fetch_docs_docs_total: new_counter(
                "fetch_docs_docs_total",
                "Number of documents fetched by fetch docs requests.",
                "search",
                &[],
            ),
            fetch_docs_blocks_total: new_counter(
                "fetch_docs_blocks_total",
                "Number of doc store blocks read by fetch docs requests. Each block is read and \
                 decompressed once per request and split.",
                "search",
                &[],
            ),
            split_search_outcome_total: SplitSearchOutcomeCounters::new_registered(),
            leaf_search_split_duration_secs: new_histogram(
                "leaf_search_split_duration_secs",
                "Number of seconds required to run a leaf search over a single split. The timer \
                 starts after the semaphore is obtained.",
                "search",
                duration_buckets(),
            ),
            leaf_search_permit_wait_duration_secs: new_histogram(
                "leaf_search_permit_wait_duration_secs",
                "Number of seconds a single split leaf search waited for a search permit, whether \
                 it ended up acquiring it or gave up because the leaf request was cancelled or \
                 timed out.",
                "search",
                // max resolution is 66s
                exponential_buckets(0.001, 2.0, 17).unwrap(),
            ),
            // we need to expose the gauges here to provide a static ref to for the gauge guards
            leaf_search_single_split_tasks_ongoing: leaf_search_single_split_tasks
                .with_label_values(["ongoing"]),
            leaf_search_single_split_tasks_pending: leaf_search_single_split_tasks
                .with_label_values(["pending"]),
            leaf_search_single_split_warmup_num_bytes: new_histogram(
                "leaf_search_single_split_warmup_num_bytes",
                "Size of the short lived cache for a single split once the warmup is done.",
                "search",
                pseudo_exponential_bytes_buckets,
            ),
            job_assigned_total: new_counter_vec(
                "job_assigned_total",
                "Number of job assigned to searchers, per affinity rank.",
                "search",
                &[],
                ["affinity"],
            ),
            leaf_search_split_retries_total: new_counter_vec(
                "leaf_search_split_retries_total",
                "Number of splits whose leaf search failed and was retried once (on another \
                 searcher when one is available), by outcome of the retry: `rescued` or `failed` \
                 again.",
                "search",
                &[],
                ["outcome"],
            ),
            searcher_local_kv_store_size_bytes: new_gauge(
                "searcher_local_kv_store_size_bytes",
                "Size of the searcher kv store in bytes. This store is used to cache scroll \
                 contexts.",
                "search",
                &[],
            ),
            tag_advisor_queries_total: new_counter_vec(
                "tag_advisor_queries_total",
                "Number of root search requests that could use a field for tag pruning if it were \
                 a tag field, counted once per targeted index.",
                "search",
                &[],
                ["field"],
            ),
            tag_advisor_evaluated_splits_total: new_counter_vec(
                "tag_advisor_evaluated_splits_total",
                "Number of searched splits on which the tag advisor evaluated whether a tag on \
                 the field would have pruned the split.",
                "search",
                &[],
                ["field"],
            ),
            tag_advisor_prunable_splits_total: new_counter_vec(
                "tag_advisor_prunable_splits_total",
                "Number of searched splits that tag pruning would have skipped if the field were \
                 a tag field.",
                "search",
                &[],
                ["field"],
            ),
            tag_advisor_untaggable_splits_total: new_counter_vec(
                "tag_advisor_untaggable_splits_total",
                "Number of searched splits with too many distinct values on the field to record \
                 tags for it.",
                "search",
                &[],
                ["field"],
            ),
            tag_advisor_unevaluated_splits_total: new_counter_vec(
                "tag_advisor_unevaluated_splits_total",
                "Number of splits of the leaf requests evaluated by the tag advisor that it could \
                 not evaluate: leaf cache hits, splits answered from metadata or skipped before \
                 warmup, and splits whose terms were not warmed up.",
                "search",
                &[],
                ["field"],
            ),
        }
    }
}

/// Metrics for the permit provider.
#[derive(Clone)]
pub struct SearchTaskMetrics {
    pub ongoing_tasks: &'static IntGauge,
    pub pending_tasks: &'static IntGauge,
}

impl SearchMetrics {
    pub fn search_task_metrics(&'static self) -> SearchTaskMetrics {
        SearchTaskMetrics {
            ongoing_tasks: &self.leaf_search_single_split_tasks_ongoing,
            pending_tasks: &self.leaf_search_single_split_tasks_pending,
        }
    }
}

/// `SEARCH_METRICS` exposes a bunch a set of storage/cache related metrics through a prometheus
/// endpoint.
pub static SEARCH_METRICS: Lazy<SearchMetrics> = Lazy::new(SearchMetrics::default);
