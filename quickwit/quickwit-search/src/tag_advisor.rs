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

//! Measures which fields would let tag pruning skip splits if they were declared as tag fields.
//!
//! The root counts the queries that could use each field for tag pruning. The leaves check, for
//! each split they search, whether the tags the split would get for the field would let tag
//! pruning skip it.
//!
//! The counts are exported as Prometheus counters labeled by field only, so that the number of
//! series does not grow with the number of indexes.
//!
//! Some splits of a leaf request are not evaluated: the ones answered from the leaf cache or from
//! split metadata, the ones skipped before warmup, and the ones whose terms were not warmed up
//! (for example on a predicate cache hit). They are counted as unevaluated, so that
//! `evaluated / (evaluated + unevaluated)` gives the share of the targeted splits the other
//! counts describe.
//!
//! The advisor is off by default. Set `QW_TAG_FIELD_ADVISOR_ENABLED=true` to turn it on, and
//! `QW_TAG_FIELD_ADVISOR_SAMPLE_RATE` to evaluate splits for only a fraction of the leaf requests.

use std::collections::BTreeSet;
use std::sync::LazyLock;
use std::sync::atomic::{AtomicU64, Ordering};

use quickwit_doc_mapper::tag_pruning::{TagFieldCandidate, append_to_tag_set};
use quickwit_doc_mapper::{DocMapper, WarmupInfo};
use quickwit_query::query_ast::QueryAst;
use tantivy::Searcher;
use tantivy::schema::{Field, FieldType, Term};
use tracing::warn;

use crate::SEARCH_METRICS;

/// Maximum number of values a query can target on a field for the advisor to evaluate it. Above
/// it, splits are counted as evaluated but never as prunable: a long list of values rarely
/// prunes, and the cap bounds the number of term lookups per split.
pub(crate) const MAX_ADVISOR_VALUES_PER_FIELD: usize = 128;

/// Maximum number of distinct values a field can have within a split for the packager to record
/// tags for it. Follows the packager, which lowers the limit in tests.
const MAX_VALUES_PER_TAG_FIELD: usize = if cfg!(test) {
    6
} else {
    quickwit_doc_mapper::tag_pruning::MAX_VALUES_PER_TAG_FIELD
};

static TAG_ADVISOR_ENABLED: LazyLock<bool> =
    LazyLock::new(|| quickwit_common::get_bool_from_env("QW_TAG_FIELD_ADVISOR_ENABLED", false));

static TAG_ADVISOR_SAMPLE_RATE: LazyLock<f64> = LazyLock::new(|| {
    let sample_rate: f64 =
        quickwit_common::get_from_env("QW_TAG_FIELD_ADVISOR_SAMPLE_RATE", 1.0, false);
    sanitize_sample_rate(sample_rate)
});

/// Clamps the sample rate to `[0, 1]`. A rate that is not a number disables the leaf evaluation.
fn sanitize_sample_rate(sample_rate: f64) -> f64 {
    if sample_rate.is_nan() {
        warn!(
            sample_rate,
            "invalid `QW_TAG_FIELD_ADVISOR_SAMPLE_RATE`, splits will not be evaluated"
        );
        return 0.0;
    }
    sample_rate.clamp(0.0, 1.0)
}

/// Returns true if the tag field advisor is enabled on this node.
pub(crate) fn is_enabled() -> bool {
    *TAG_ADVISOR_ENABLED
}

/// Returns the names of the fields of the query that would let tag pruning skip splits if they
/// were tag fields of the doc mapper.
pub(crate) fn candidate_field_names(doc_mapper: &DocMapper, query_ast: &QueryAst) -> Vec<String> {
    doc_mapper
        .tag_field_candidates(query_ast, MAX_ADVISOR_VALUES_PER_FIELD)
        .into_iter()
        .map(|candidate| candidate.field_name)
        .collect()
}

/// Counts a root search request on an index for each field that could prune its splits.
pub(crate) fn record_root_query(field_names: &[String]) {
    let query_counts = FieldCounts {
        queries: 1,
        ..Default::default()
    };
    for field_name in field_names {
        export_metrics(field_name, &query_counts);
    }
}

/// Counts of the advisor for one field.
#[derive(Debug, Default, Clone, Copy, PartialEq, Eq)]
pub(crate) struct FieldCounts {
    /// Root search requests that could use the field for tag pruning.
    pub queries: u64,
    /// Splits on which the leaves evaluated the field.
    pub evaluated_splits: u64,
    /// Evaluated splits that a tag on the field would have pruned.
    pub prunable_splits: u64,
    /// Evaluated splits with too many distinct values on the field to record tags for it.
    pub untaggable_splits: u64,
    /// Splits of the leaf requests that the leaves did not evaluate.
    pub unevaluated_splits: u64,
}

/// Adds the counts of a field to the Prometheus counters, which are labeled by field only. All
/// the counters of the field are created, even the ones whose count is zero.
fn export_metrics(field_name: &str, counts: &FieldCounts) {
    let labels = [field_name];
    for (counter_vec, count) in [
        (&SEARCH_METRICS.tag_advisor_queries_total, counts.queries),
        (
            &SEARCH_METRICS.tag_advisor_evaluated_splits_total,
            counts.evaluated_splits,
        ),
        (
            &SEARCH_METRICS.tag_advisor_prunable_splits_total,
            counts.prunable_splits,
        ),
        (
            &SEARCH_METRICS.tag_advisor_untaggable_splits_total,
            counts.untaggable_splits,
        ),
        (
            &SEARCH_METRICS.tag_advisor_unevaluated_splits_total,
            counts.unevaluated_splits,
        ),
    ] {
        // Also called with zero counts: a series missing for a field would make the ratios
        // between counters return no data instead of zero.
        counter_vec.with_label_values(labels).inc_by(count);
    }
}

/// What a tag on a field would have done for a split.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum SplitOutcome {
    /// Tag pruning would have skipped the split.
    Prunable,
    /// Tag pruning would have kept the split.
    NotPrunable,
    /// The split has too many distinct values on the field to record tags for it.
    Untaggable,
}

#[derive(Default)]
struct SplitCounts {
    evaluated: AtomicU64,
    prunable: AtomicU64,
    untaggable: AtomicU64,
}

impl SplitCounts {
    fn record(&self, outcome: SplitOutcome) {
        self.evaluated.fetch_add(1, Ordering::Relaxed);
        match outcome {
            SplitOutcome::Prunable => {
                self.prunable.fetch_add(1, Ordering::Relaxed);
            }
            SplitOutcome::Untaggable => {
                self.untaggable.fetch_add(1, Ordering::Relaxed);
            }
            SplitOutcome::NotPrunable => {}
        }
    }
}

struct CandidateField {
    candidate: TagFieldCandidate,
    counts: SplitCounts,
}

/// Evaluates the tag field candidates of a query on the splits of one leaf request, for one
/// index.
///
/// The counts are added up in memory and exported once, when the advisor is dropped at the end of
/// the leaf request.
pub(crate) struct LeafTagAdvisor {
    /// Number of splits in the leaf request, evaluated or not.
    num_splits: u64,
    fields: Vec<CandidateField>,
}

impl LeafTagAdvisor {
    /// Returns an advisor for the leaf request if the advisor is enabled, if the request is
    /// sampled, and if the query has candidate fields.
    pub(crate) fn for_leaf_request(
        doc_mapper: &DocMapper,
        query_ast_json: &str,
        num_splits: usize,
    ) -> Option<Self> {
        if !is_enabled() {
            return None;
        }
        let sample_rate = *TAG_ADVISOR_SAMPLE_RATE;
        if sample_rate < 1.0 && rand::random::<f64>() >= sample_rate {
            return None;
        }
        let query_ast: QueryAst = serde_json::from_str(query_ast_json).ok()?;
        Self::new(doc_mapper, &query_ast, num_splits)
    }

    /// Returns an advisor evaluating the candidate fields of the query on the `num_splits` splits
    /// of a leaf request, or `None` if the query has no candidate field.
    pub(crate) fn new(
        doc_mapper: &DocMapper,
        query_ast: &QueryAst,
        num_splits: usize,
    ) -> Option<Self> {
        let fields: Vec<CandidateField> = doc_mapper
            .tag_field_candidates(query_ast, MAX_ADVISOR_VALUES_PER_FIELD)
            .into_iter()
            .map(|candidate| CandidateField {
                candidate,
                counts: SplitCounts::default(),
            })
            .collect();
        if fields.is_empty() {
            return None;
        }
        Some(LeafTagAdvisor {
            num_splits: num_splits as u64,
            fields,
        })
    }

    /// Records, for each candidate field, whether a tag on it would have pruned the split.
    ///
    /// Must be called after the split was warmed up with `warmup_info`: the term dictionary is
    /// only read for terms that the warmup fetched. A field that would need other reads is
    /// skipped for this split.
    pub(crate) fn evaluate_split(&self, searcher: &Searcher, warmup_info: &WarmupInfo) {
        for field in &self.fields {
            if let Some(outcome) = evaluate_field(searcher, warmup_info, &field.candidate) {
                field.counts.record(outcome);
            }
        }
    }

    fn counts_per_field(&self) -> impl Iterator<Item = (&str, FieldCounts)> {
        self.fields.iter().map(|field| {
            let evaluated_splits = field.counts.evaluated.load(Ordering::Relaxed);
            let counts = FieldCounts {
                queries: 0,
                evaluated_splits,
                prunable_splits: field.counts.prunable.load(Ordering::Relaxed),
                untaggable_splits: field.counts.untaggable.load(Ordering::Relaxed),
                unevaluated_splits: self.num_splits.saturating_sub(evaluated_splits),
            };
            (field.candidate.field_name.as_str(), counts)
        })
    }
}

impl Drop for LeafTagAdvisor {
    fn drop(&mut self) {
        for (field_name, counts) in self.counts_per_field() {
            export_metrics(field_name, &counts);
        }
    }
}

/// Returns what a tag on the candidate field would have done for the split, or `None` if it
/// cannot be determined without reading data that was not warmed up.
fn evaluate_field(
    searcher: &Searcher,
    warmup_info: &WarmupInfo,
    candidate: &TagFieldCandidate,
) -> Option<SplitOutcome> {
    let schema = searcher.schema();
    let field = schema.get_field(&candidate.field_name).ok()?;
    let field_entry = schema.get_field_entry(field);
    if !field_entry.is_indexed() {
        return None;
    }
    let inverted_indexes = searcher
        .segment_readers()
        .iter()
        .map(|segment_reader| segment_reader.inverted_index(field))
        .collect::<tantivy::Result<Vec<_>>>()
        .ok()?;
    // Same count as the packager, which records no tag for the field above the limit.
    let num_terms: usize = inverted_indexes
        .iter()
        .map(|inverted_index| inverted_index.terms().num_terms())
        .sum();
    if num_terms > MAX_VALUES_PER_TAG_FIELD {
        return Some(SplitOutcome::Untaggable);
    }
    let Some(filter) = &candidate.filter else {
        return Some(SplitOutcome::NotPrunable);
    };
    let mut present_values = Vec::new();
    for value in &filter.values {
        let term = value_to_term(field, field_entry.field_type(), value)?;
        if !warmup_info.warms_up_term(&term) {
            return None;
        }
        let mut is_present = false;
        for inverted_index in &inverted_indexes {
            if inverted_index.get_term_info(&term).ok()?.is_some() {
                is_present = true;
                break;
            }
        }
        if is_present {
            present_values.push(value.clone());
        }
    }
    // The tags the packager would have recorded for the field, restricted to the queried values.
    let mut tag_set = BTreeSet::new();
    append_to_tag_set(&candidate.field_name, &present_values, &mut tag_set);
    if filter.tag_filter_ast.evaluate(&tag_set) {
        Some(SplitOutcome::NotPrunable)
    } else {
        Some(SplitOutcome::Prunable)
    }
}

/// Converts a tag value into the term it designates.
///
/// Numbers are only converted when written the way the packager writes their tags, so that the
/// presence of the term matches the presence of the tag.
fn value_to_term(field: Field, field_type: &FieldType, value: &str) -> Option<Term> {
    match field_type {
        FieldType::Str(_) => Some(Term::from_field_text(field, value)),
        FieldType::U64(_) => {
            let number: u64 = value.parse().ok()?;
            (number.to_string() == value).then(|| Term::from_field_u64(field, number))
        }
        FieldType::I64(_) => {
            let number: i64 = value.parse().ok()?;
            (number.to_string() == value).then(|| Term::from_field_i64(field, number))
        }
        _ => None,
    }
}

#[cfg(test)]
mod tests {
    use quickwit_query::BooleanOperand;
    use quickwit_query::query_ast::{QueryAst, UserInputQuery};
    use tantivy::{Index, IndexWriter};

    use super::*;

    fn test_doc_mapper() -> DocMapper {
        serde_json::from_str(
            r#"{
                "field_mappings": [
                    {"name": "kind", "type": "text", "tokenizer": "raw"},
                    {"name": "host", "type": "text", "tokenizer": "raw"},
                    {"name": "count", "type": "u64"},
                    {"name": "category", "type": "text", "tokenizer": "raw"},
                    {"name": "title", "type": "text"}
                ]
            }"#,
        )
        .unwrap()
    }

    fn parse_query(user_query: &str) -> QueryAst {
        let query_ast: QueryAst = UserInputQuery {
            user_text: user_query.to_string(),
            default_fields: None,
            default_operator: BooleanOperand::Or,
            lenient: false,
        }
        .into();
        query_ast.parse_user_query(&[]).unwrap()
    }

    /// Indexes the documents in an in-memory split. All its data is readable without warmup.
    fn build_searcher(doc_mapper: &DocMapper, docs: &[&str]) -> Searcher {
        let index = Index::create_in_ram(doc_mapper.schema());
        let mut index_writer: IndexWriter = index.writer_with_num_threads(1, 15_000_000).unwrap();
        for doc_json in docs {
            let (_partition, doc) = doc_mapper.doc_from_json_str(doc_json).unwrap();
            index_writer.add_document(doc).unwrap();
        }
        index_writer.commit().unwrap();
        index.reader().unwrap().searcher()
    }

    fn evaluate(docs: &[&str], user_query: &str) -> Vec<(String, Option<SplitOutcome>)> {
        let doc_mapper = test_doc_mapper();
        let searcher = build_searcher(&doc_mapper, docs);
        let query_ast = parse_query(user_query);
        let (_query, warmup_info) = doc_mapper
            .query(searcher.schema().clone(), query_ast.clone(), false, None)
            .unwrap();
        doc_mapper
            .tag_field_candidates(&query_ast, MAX_ADVISOR_VALUES_PER_FIELD)
            .iter()
            .map(|candidate| {
                (
                    candidate.field_name.clone(),
                    evaluate_field(&searcher, &warmup_info, candidate),
                )
            })
            .collect()
    }

    #[test]
    fn test_evaluate_field_prunable() {
        let docs = [r#"{"kind": "alert", "host": "a"}"#, r#"{"kind": "event"}"#];
        assert_eq!(
            evaluate(&docs, "kind:incident"),
            [("kind".to_string(), Some(SplitOutcome::Prunable))]
        );
        assert_eq!(
            evaluate(&docs, "kind:alert"),
            [("kind".to_string(), Some(SplitOutcome::NotPrunable))]
        );
        // The field is missing from the split: the split would get an empty tag set for it.
        assert_eq!(
            evaluate(&docs, "kind:alert AND host:b"),
            [
                ("host".to_string(), Some(SplitOutcome::Prunable)),
                ("kind".to_string(), Some(SplitOutcome::NotPrunable)),
            ]
        );
    }

    #[test]
    fn test_evaluate_field_term_set() {
        let docs = [r#"{"kind": "alert"}"#, r#"{"kind": "event"}"#];
        // More than two terms on a field are warmed up as a term set automaton.
        assert_eq!(
            evaluate(&docs, "kind: IN [incident other alert]"),
            [("kind".to_string(), Some(SplitOutcome::NotPrunable))]
        );
        assert_eq!(
            evaluate(&docs, "kind: IN [incident other third]"),
            [("kind".to_string(), Some(SplitOutcome::Prunable))]
        );
    }

    #[test]
    fn test_evaluate_field_numbers() {
        let docs = [r#"{"count": 42}"#];
        assert_eq!(
            evaluate(&docs, "count:42"),
            [("count".to_string(), Some(SplitOutcome::NotPrunable))]
        );
        assert_eq!(
            evaluate(&docs, "count:43"),
            [("count".to_string(), Some(SplitOutcome::Prunable))]
        );
    }

    #[test]
    fn test_evaluate_field_untaggable() {
        let docs: Vec<String> = (0..=MAX_VALUES_PER_TAG_FIELD)
            .map(|i| format!(r#"{{"kind": "kind-{i}"}}"#))
            .collect();
        let docs: Vec<&str> = docs.iter().map(String::as_str).collect();
        assert_eq!(
            evaluate(&docs, "kind:other"),
            [("kind".to_string(), Some(SplitOutcome::Untaggable))]
        );
    }

    #[test]
    fn test_evaluate_field_too_many_values() {
        let values: Vec<String> = (0..=MAX_ADVISOR_VALUES_PER_FIELD)
            .map(|i| format!("value-{i}"))
            .collect();
        let query = format!("kind: IN [{}]", values.join(" "));
        assert_eq!(
            evaluate(&[r#"{"kind": "alert"}"#], &query),
            [("kind".to_string(), Some(SplitOutcome::NotPrunable))]
        );
    }

    #[test]
    fn test_evaluate_field_skips_terms_not_warmed_up() {
        let doc_mapper = test_doc_mapper();
        let searcher = build_searcher(&doc_mapper, &[r#"{"kind": "alert"}"#]);
        let candidates = doc_mapper
            .tag_field_candidates(&parse_query("kind:other"), MAX_ADVISOR_VALUES_PER_FIELD);
        assert_eq!(candidates.len(), 1);
        let empty_warmup_info = WarmupInfo::default();
        assert_eq!(
            evaluate_field(&searcher, &empty_warmup_info, &candidates[0]),
            None
        );
    }

    #[test]
    fn test_leaf_tag_advisor_exports_counts_on_drop() {
        let doc_mapper = test_doc_mapper();
        // The metrics are global and labeled by field only: no other test uses `category`.
        let query_ast = parse_query("category:alert");
        let (_query, warmup_info) = doc_mapper
            .query(doc_mapper.schema(), query_ast.clone(), false, None)
            .unwrap();
        // Four splits in the leaf request, one of which is never evaluated.
        let advisor = LeafTagAdvisor::new(&doc_mapper, &query_ast, 4).unwrap();
        for doc in [
            r#"{"category": "alert"}"#,
            r#"{"category": "event"}"#,
            r#"{"category": "other"}"#,
        ] {
            let searcher = build_searcher(&doc_mapper, &[doc]);
            advisor.evaluate_split(&searcher, &warmup_info);
        }
        let labels = ["category"];
        let evaluated_counter = SEARCH_METRICS
            .tag_advisor_evaluated_splits_total
            .with_label_values(labels);
        let prunable_counter = SEARCH_METRICS
            .tag_advisor_prunable_splits_total
            .with_label_values(labels);
        let unevaluated_counter = SEARCH_METRICS
            .tag_advisor_unevaluated_splits_total
            .with_label_values(labels);
        assert_eq!(evaluated_counter.get(), 0);
        drop(advisor);
        assert_eq!(evaluated_counter.get(), 3);
        assert_eq!(prunable_counter.get(), 2);
        assert_eq!(unevaluated_counter.get(), 1);
    }

    #[test]
    fn test_export_metrics_creates_zero_series() {
        let counts = FieldCounts {
            queries: 1,
            ..Default::default()
        };
        // No other test uses this field. The series are read from the registry, without
        // `with_label_values`, which would create them.
        export_metrics("export_test_field", &counts);
        let metrics_text = quickwit_common::metrics::metrics_text_payload().unwrap();
        for (metric_name, value) in [
            ("tag_advisor_queries_total", 1),
            ("tag_advisor_evaluated_splits_total", 0),
            ("tag_advisor_prunable_splits_total", 0),
            ("tag_advisor_untaggable_splits_total", 0),
            ("tag_advisor_unevaluated_splits_total", 0),
        ] {
            let sample =
                format!("quickwit_search_{metric_name}{{field=\"export_test_field\"}} {value}\n");
            assert!(metrics_text.contains(&sample), "missing sample `{sample}`");
        }
    }

    #[test]
    fn test_record_root_query() {
        // The metrics are global and labeled by field only: no other test uses these fields.
        let fields = [
            "root_test_field_1".to_string(),
            "root_test_field_2".to_string(),
        ];
        record_root_query(&fields);
        record_root_query(&fields[..1]);
        let queries_counter = |field: &str| {
            SEARCH_METRICS
                .tag_advisor_queries_total
                .with_label_values([field])
                .get()
        };
        assert_eq!(queries_counter("root_test_field_1"), 2);
        assert_eq!(queries_counter("root_test_field_2"), 1);
    }

    #[test]
    fn test_leaf_tag_advisor_without_candidates() {
        let doc_mapper = test_doc_mapper();
        let query_ast = parse_query("title:foo");
        assert!(LeafTagAdvisor::new(&doc_mapper, &query_ast, 1).is_none());
    }

    #[test]
    fn test_for_leaf_request_disabled_by_default() {
        let doc_mapper = test_doc_mapper();
        let query_ast_json = serde_json::to_string(&parse_query("kind:alert")).unwrap();
        assert!(LeafTagAdvisor::for_leaf_request(&doc_mapper, &query_ast_json, 1).is_none());
    }

    #[test]
    fn test_sanitize_sample_rate() {
        assert_eq!(sanitize_sample_rate(0.25), 0.25);
        assert_eq!(sanitize_sample_rate(-1.0), 0.0);
        assert_eq!(sanitize_sample_rate(2.0), 1.0);
        assert_eq!(sanitize_sample_rate(f64::INFINITY), 1.0);
        assert_eq!(sanitize_sample_rate(f64::NAN), 0.0);
    }
}
