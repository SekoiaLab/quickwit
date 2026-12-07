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
//!
//! JSON paths cannot be tag fields: a path must first be declared as a top-level field. To measure
//! what that would bring, the advisor evaluates a list of JSON paths as if they were `raw` text
//! fields holding the values of the path. Only listed paths are evaluated, so that the number of
//! series stays bounded. The list defaults to [`DEFAULT_JSON_PATHS`]. Set
//! `QW_TAG_FIELD_ADVISOR_JSON_PATHS` to replace it with other paths separated by commas (for
//! example `QW_TAG_FIELD_ADVISOR_JSON_PATHS=service.name,event.kind`), or to an empty value to
//! evaluate no JSON path.

use std::collections::{BTreeSet, HashSet};
use std::ops::Bound;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, LazyLock};

use quickwit_doc_mapper::tag_pruning::{
    TagFieldCandidate, TagFieldFilter, append_to_tag_set,
    tag_field_candidates as candidates_with_eligibility,
};
use quickwit_doc_mapper::{DocMapper, WarmupInfo};
use quickwit_query::find_field_or_hit_dynamic;
use quickwit_query::query_ast::QueryAst;
use quickwit_query::tokenizers::RAW_TOKENIZER_NAME;
use tantivy::json_utils::convert_to_fast_value_and_append_to_json_term;
use tantivy::schema::{Field, FieldType, JsonObjectOptions, Schema, Term};
use tantivy::termdict::TermDictionary;
use tantivy::{HasLen, InvertedIndexReader, Searcher};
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

/// JSON paths evaluated when `QW_TAG_FIELD_ADVISOR_JSON_PATHS` is not set: paths that queries
/// often filter on, ordered by the number of splits those queries target.
const DEFAULT_JSON_PATHS: &[&str] = &[
    "action.id",
    "action.name",
    "action.type",
    "alert_short_ids",
    "destination.port",
    "event.action",
    "event.category",
    "event.code",
    "event.kind",
    "event.outcome",
    "event.provider",
    "event.type",
    "network.protocol",
    "network.transport",
    "process.name",
    "related.hash",
    "sekoiaio.case.short_id",
    "sekoiaio.intake.dialect",
    "sekoiaio.intake.parsing_status",
    "user.name",
    "user.target.name",
];

static TAG_ADVISOR_JSON_PATHS: LazyLock<HashSet<String>> = LazyLock::new(|| {
    let json_paths: String = quickwit_common::get_from_env(
        "QW_TAG_FIELD_ADVISOR_JSON_PATHS",
        DEFAULT_JSON_PATHS.join(","),
        false,
    );
    parse_json_paths(&json_paths)
});

/// Parses a comma-separated list of JSON paths.
fn parse_json_paths(json_paths: &str) -> HashSet<String> {
    json_paths
        .split(',')
        .map(str::trim)
        .filter(|json_path| !json_path.is_empty())
        .map(str::to_string)
        .collect()
}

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
    tag_field_candidates(doc_mapper, query_ast, &TAG_ADVISOR_JSON_PATHS)
        .into_iter()
        .map(|candidate| candidate.field_name)
        .collect()
}

/// Returns the fields of the query that would let tag pruning skip splits if they were tag fields:
/// the fields that could be declared as tag fields, and the listed JSON paths that could be
/// declared as `raw` text fields.
fn tag_field_candidates(
    doc_mapper: &DocMapper,
    query_ast: &QueryAst,
    json_paths: &HashSet<String>,
) -> Vec<TagFieldCandidate> {
    let schema = doc_mapper.schema();
    let is_eligible = |field_name: &str| {
        doc_mapper.is_tag_eligible(field_name)
            || (json_paths.contains(field_name) && raw_json_path(&schema, field_name).is_some())
    };
    candidates_with_eligibility(query_ast, is_eligible, MAX_ADVISOR_VALUES_PER_FIELD)
}

/// A JSON path of a JSON field indexed with the `raw` tokenizer.
struct RawJsonPath<'a> {
    field: Field,
    json_options: &'a JsonObjectOptions,
    json_path: &'a str,
}

/// Resolves a field name to a path of a JSON field indexed with the `raw` tokenizer, like the
/// query does. Returns `None` for top-level fields and for other JSON fields.
fn raw_json_path<'a>(schema: &'a Schema, field_name: &'a str) -> Option<RawJsonPath<'a>> {
    let (field, field_entry, json_path) = find_field_or_hit_dynamic(field_name, schema)?;
    if json_path.is_empty() {
        return None;
    }
    let FieldType::JsonObject(json_options) = field_entry.field_type() else {
        return None;
    };
    let tokenizer = json_options.get_text_indexing_options()?.tokenizer();
    if tokenizer != RAW_TOKENIZER_NAME {
        return None;
    }
    Some(RawJsonPath {
        field,
        json_options,
        json_path,
    })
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
        Self::new(doc_mapper, &query_ast, &TAG_ADVISOR_JSON_PATHS, num_splits)
    }

    /// Returns an advisor evaluating the candidate fields of the query on the `num_splits` splits
    /// of a leaf request, or `None` if the query has no candidate field. `json_paths` lists the
    /// JSON paths to evaluate.
    pub(crate) fn new(
        doc_mapper: &DocMapper,
        query_ast: &QueryAst,
        json_paths: &HashSet<String>,
        num_splits: usize,
    ) -> Option<Self> {
        let fields: Vec<CandidateField> = tag_field_candidates(doc_mapper, query_ast, json_paths)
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
    let Ok(field) = schema.get_field(&candidate.field_name) else {
        return evaluate_json_path(searcher, warmup_info, candidate);
    };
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
    Some(prune_outcome(candidate, filter, &present_values))
}

/// Returns whether tag pruning would skip a split whose tags for the field are `present_values`
/// among the queried values.
fn prune_outcome(
    candidate: &TagFieldCandidate,
    filter: &TagFieldFilter,
    present_values: &[String],
) -> SplitOutcome {
    // The tags the packager would have recorded for the field, restricted to the queried values.
    let mut tag_set = BTreeSet::new();
    append_to_tag_set(&candidate.field_name, present_values, &mut tag_set);
    if filter.tag_filter_ast.evaluate(&tag_set) {
        SplitOutcome::NotPrunable
    } else {
        SplitOutcome::Prunable
    }
}

/// Same as [`evaluate_field`] for a JSON path, as if the path was declared as a `raw` text field.
///
/// The term dictionary of the JSON field holds the terms of all its paths, so the values of the
/// path are counted as the terms between the first and the last term of the path. A value is
/// present if one of the terms the query looks up for it is: the query looks up both the string and
/// the number or boolean the value can be parsed as.
fn evaluate_json_path(
    searcher: &Searcher,
    warmup_info: &WarmupInfo,
    candidate: &TagFieldCandidate,
) -> Option<SplitOutcome> {
    let schema = searcher.schema();
    let raw_json_path = raw_json_path(schema, &candidate.field_name)?;
    let path_term = Term::from_field_json_path(
        raw_json_path.field,
        raw_json_path.json_path,
        raw_json_path.json_options.is_expand_dots_enabled(),
    );
    let inverted_indexes = searcher
        .segment_readers()
        .iter()
        .map(|segment_reader| segment_reader.inverted_index(raw_json_path.field))
        .collect::<tantivy::Result<Vec<_>>>()
        .ok()?;
    // The terms the query looks up for each value, restricted to the ones the warmup fetched.
    let mut terms_per_value: Vec<(&String, Vec<Term>)> = Vec::new();
    let mut are_values_warmed_up = true;
    if let Some(filter) = &candidate.filter {
        for value in &filter.values {
            let terms: Vec<Term> = json_value_terms(&path_term, value)
                .into_iter()
                .filter(|term| warmup_info.warms_up_term(term))
                .collect();
            are_values_warmed_up &= !terms.is_empty();
            terms_per_value.push((value, terms));
        }
    }
    let mut warmed_up_keys: Vec<&[u8]> = terms_per_value
        .iter()
        .flat_map(|(_, terms)| terms.iter().map(Term::serialized_value_bytes))
        .collect();
    if let Some(terms) = warmup_info.terms_grouped_by_field.get(&raw_json_path.field) {
        warmed_up_keys.extend(terms.keys().map(Term::serialized_value_bytes));
    }
    let limit = MAX_VALUES_PER_TAG_FIELD as u64;
    let mut num_values = 0;
    for inverted_index in &inverted_indexes {
        num_values += count_json_path_terms(
            inverted_index.terms(),
            path_term.serialized_value_bytes(),
            &warmed_up_keys,
            limit,
        )?;
    }
    if num_values > limit {
        return Some(SplitOutcome::Untaggable);
    }
    let Some(filter) = &candidate.filter else {
        return Some(SplitOutcome::NotPrunable);
    };
    if !are_values_warmed_up {
        return None;
    }
    let mut present_values = Vec::new();
    for (value, terms) in terms_per_value {
        if is_any_term_present(&inverted_indexes, &terms)? {
            present_values.push(value.clone());
        }
    }
    Some(prune_outcome(candidate, filter, &present_values))
}

/// Returns the terms a query looks up for a value of a JSON path: the string, and the number,
/// boolean or date the value can be parsed as.
fn json_value_terms(path_term: &Term, value: &str) -> Vec<Term> {
    let mut str_term = path_term.clone();
    str_term.append_type_and_str(value);
    let mut terms = vec![str_term];
    if let Some(fast_value_term) =
        convert_to_fast_value_and_append_to_json_term(path_term, value, true)
    {
        terms.push(fast_value_term);
    }
    terms
}

/// Returns true if one of the terms is in one of the inverted indexes.
fn is_any_term_present(
    inverted_indexes: &[Arc<InvertedIndexReader>],
    terms: &[Term],
) -> Option<bool> {
    for inverted_index in inverted_indexes {
        for term in terms {
            if inverted_index.get_term_info(term).ok()?.is_some() {
                return Some(true);
            }
        }
    }
    Some(false)
}

/// Length of the empty block ending the blocks of a term dictionary.
const SSTABLE_END_MARKER_LEN: usize = 4;

/// Counts the terms of a term dictionary that start with `path_prefix`, the serialized JSON path
/// followed by its end marker, up to `limit + 1`. Returns `None` if it cannot tell whether there
/// are more than `limit` terms without reading data the warmup did not fetch.
///
/// Reading a term dictionary block that the warmup did not fetch fails, so the terms are only
/// counted when all the terms of the path are in a block fetched for one of `warmed_up_keys`.
/// Otherwise, the block index, which is in memory, can still show that the path has more than
/// `limit` terms.
fn count_json_path_terms(
    term_dictionary: &TermDictionary,
    path_prefix: &[u8],
    warmed_up_keys: &[&[u8]],
    limit: u64,
) -> Option<u64> {
    // The end marker of a JSON path is the byte 0: the terms of the path sort before the prefix
    // ending with the byte 1.
    let mut path_end = path_prefix.to_vec();
    *path_end.last_mut()? += 1;
    let path_range = (
        Bound::Included(path_prefix),
        Bound::Excluded(path_end.as_slice()),
    );
    // The blocks from the one holding the first term of the path to the one holding the first
    // term after it.
    let path_blocks = term_dictionary.file_slice_for_range(path_range, None);
    if path_blocks.is_empty() {
        return Some(0);
    }
    // When no term sorts after the path, the slice of its blocks also holds the end marker of the
    // dictionary.
    let is_last_path = term_dictionary
        .file_slice_for_range(
            (Bound::Included(path_end.as_slice()), Bound::Unbounded),
            None,
        )
        .is_empty();
    let path_blocks_len = if is_last_path {
        path_blocks.len().saturating_sub(SSTABLE_END_MARKER_LEN)
    } else {
        path_blocks.len()
    };
    // With a limit, the slice stops at the block holding the term `limit` terms after the start
    // of the second block, without the end marker. If that block comes before the last block of
    // the path, the path has more than `limit` terms.
    let limited_path_blocks = term_dictionary.file_slice_for_range(path_range, Some(limit));
    if limited_path_blocks.len() < path_blocks_len {
        return Some(limit + 1);
    }
    // A warmed up key of the path lies in one of the blocks of the path: if its block is as long
    // as the blocks of the path, it is the only one.
    let is_single_warmed_up_block = warmed_up_keys.iter().any(|key| {
        key.starts_with(path_prefix)
            && term_dictionary
                .file_slice_for_range((Bound::Included(*key), Bound::Included(*key)), None)
                .len()
                == path_blocks_len
    });
    if !is_single_warmed_up_block {
        return None;
    }
    // Bound the stream by a term of the block, so that it reads the block only.
    let path_terms = term_dictionary.range().ge(path_prefix);
    let path_terms = if is_last_path {
        let mut last_term = Vec::new();
        if !term_dictionary
            .ord_to_term(term_dictionary.num_terms() as u64 - 1, &mut last_term)
            .ok()?
        {
            return None;
        }
        path_terms.le(last_term)
    } else {
        path_terms.lt(&path_end)
    };
    let mut term_stream = path_terms.into_stream().ok()?;
    let mut num_terms = 0;
    while num_terms <= limit && term_stream.advance() {
        num_terms += 1;
    }
    Some(num_terms)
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
                    {"name": "title", "type": "text"},
                    {"name": "attrs", "type": "json", "tokenizer": "default"}
                ],
                "mode": "dynamic",
                "dynamic_mapping": {"tokenizer": "raw", "expand_dots": true}
            }"#,
        )
        .unwrap()
    }

    /// The JSON paths the tests evaluate.
    fn test_json_paths() -> HashSet<String> {
        parse_json_paths("service.name, code,attrs.kind")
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
        tag_field_candidates(&doc_mapper, &query_ast, &test_json_paths())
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
        let candidates =
            tag_field_candidates(&doc_mapper, &parse_query("kind:other"), &HashSet::new());
        assert_eq!(candidates.len(), 1);
        let empty_warmup_info = WarmupInfo::default();
        assert_eq!(
            evaluate_field(&searcher, &empty_warmup_info, &candidates[0]),
            None
        );
    }

    #[test]
    fn test_parse_json_paths() {
        assert_eq!(
            parse_json_paths(" service.name,,event.kind , "),
            HashSet::from(["service.name".to_string(), "event.kind".to_string()])
        );
        assert!(parse_json_paths("").is_empty());
        // The default paths are distinct and none is lost by the parsing.
        let default_json_paths = parse_json_paths(&DEFAULT_JSON_PATHS.join(","));
        assert_eq!(default_json_paths.len(), DEFAULT_JSON_PATHS.len());
    }

    #[test]
    fn test_tag_field_candidates_json_paths() {
        let doc_mapper = test_doc_mapper();
        let candidate_names = |user_query: &str| -> Vec<String> {
            tag_field_candidates(&doc_mapper, &parse_query(user_query), &test_json_paths())
                .into_iter()
                .map(|candidate| candidate.field_name)
                .collect()
        };
        assert_eq!(
            candidate_names("kind:alert AND service.name:api AND other.path:x"),
            ["kind", "service.name"]
        );
        // The paths of a JSON field with the default tokenizer cannot become `raw` fields.
        assert!(candidate_names("attrs.kind:alert").is_empty());
        // Without the list, JSON paths are not candidates.
        let candidates = tag_field_candidates(
            &doc_mapper,
            &parse_query("service.name:api"),
            &HashSet::new(),
        );
        assert!(candidates.is_empty());
    }

    #[test]
    fn test_evaluate_json_path() {
        let docs = [
            r#"{"service": {"name": "api"}, "trace_id": "a"}"#,
            r#"{"service": {"name": "web"}, "trace_id": "b"}"#,
        ];
        assert_eq!(
            evaluate(&docs, "service.name:db"),
            [("service.name".to_string(), Some(SplitOutcome::Prunable))]
        );
        assert_eq!(
            evaluate(&docs, "service.name:api"),
            [("service.name".to_string(), Some(SplitOutcome::NotPrunable))]
        );
        // The path is missing from the split.
        assert_eq!(
            evaluate(&docs, "service.name:api AND code:3"),
            [
                ("code".to_string(), Some(SplitOutcome::Prunable)),
                ("service.name".to_string(), Some(SplitOutcome::NotPrunable)),
            ]
        );
        assert_eq!(
            evaluate(&docs, "service.name: IN [db other api]"),
            [("service.name".to_string(), Some(SplitOutcome::NotPrunable))]
        );
    }

    #[test]
    fn test_evaluate_json_path_numbers() {
        // The query looks up both the string and the number.
        for docs in [[r#"{"code": 4624}"#], [r#"{"code": "4624"}"#]] {
            assert_eq!(
                evaluate(&docs, "code:4624"),
                [("code".to_string(), Some(SplitOutcome::NotPrunable))]
            );
            assert_eq!(
                evaluate(&docs, "code:4625"),
                [("code".to_string(), Some(SplitOutcome::Prunable))]
            );
        }
    }

    #[test]
    fn test_evaluate_json_path_untaggable() {
        let many_values: Vec<String> = (0..=MAX_VALUES_PER_TAG_FIELD)
            .map(|i| format!(r#"{{"service": {{"name": "service-{i}"}}}}"#))
            .collect();
        let many_values: Vec<&str> = many_values.iter().map(String::as_str).collect();
        assert_eq!(
            evaluate(&many_values, "service.name:other"),
            [("service.name".to_string(), Some(SplitOutcome::Untaggable))]
        );
        // The values of other paths do not count.
        let other_paths: Vec<String> = (0..=MAX_VALUES_PER_TAG_FIELD)
            .map(|i| format!(r#"{{"service": {{"name": "api", "id": "id-{i}"}}, "a": "{i}"}}"#))
            .collect();
        let other_paths: Vec<&str> = other_paths.iter().map(String::as_str).collect();
        assert_eq!(
            evaluate(&other_paths, "service.name:other"),
            [("service.name".to_string(), Some(SplitOutcome::Prunable))]
        );
    }

    #[test]
    fn test_evaluate_json_path_skips_terms_not_warmed_up() {
        let doc_mapper = test_doc_mapper();
        let searcher = build_searcher(&doc_mapper, &[r#"{"service": {"name": "api"}}"#]);
        let candidates = tag_field_candidates(
            &doc_mapper,
            &parse_query("service.name:other"),
            &test_json_paths(),
        );
        assert_eq!(candidates.len(), 1);
        assert_eq!(
            evaluate_field(&searcher, &WarmupInfo::default(), &candidates[0]),
            None
        );
    }

    #[test]
    fn test_count_json_path_terms() {
        let doc_mapper = test_doc_mapper();
        // Enough terms to fill many term dictionary blocks.
        let docs: Vec<String> = (0..5_000)
            .map(|i| {
                format!(
                    r#"{{"a": "a-{i:05}", "b": "b-{i:05}", "c": "c-{i:05}", "small": "{}", "z": "{}"}}"#,
                    i % 3,
                    // The last path, with fewer terms than the limit in several blocks.
                    format!("{:03}{}", i % 500, "x".repeat(64)),
                )
            })
            .collect();
        let docs: Vec<&str> = docs.iter().map(String::as_str).collect();
        let searcher = build_searcher(&doc_mapper, &docs);
        let dynamic_field = searcher.schema().get_field("_dynamic").unwrap();
        let inverted_index = searcher
            .segment_reader(0)
            .inverted_index(dynamic_field)
            .unwrap();
        let term_dictionary = inverted_index.terms();
        let path_term =
            |json_path: &str| Term::from_field_json_path(dynamic_field, json_path, true);
        let count = |json_path: &str, warmed_up_terms: &[Term]| {
            let warmed_up_keys: Vec<&[u8]> = warmed_up_terms
                .iter()
                .map(Term::serialized_value_bytes)
                .collect();
            count_json_path_terms(
                term_dictionary,
                path_term(json_path).serialized_value_bytes(),
                &warmed_up_keys,
                1_000,
            )
        };
        let value_term = |json_path: &str, value: &str| {
            let mut term = path_term(json_path);
            term.append_type_and_str(value);
            term
        };
        // The block index shows that the path has more terms than the limit, whatever was
        // warmed up.
        assert_eq!(count("b", &[]), Some(1_001));
        assert_eq!(count("b", &[value_term("b", "b-00000")]), Some(1_001));
        // A small path is counted if its block was warmed up.
        assert_eq!(count("small", &[value_term("small", "1")]), Some(3));
        // The warmup of a missing value fetches the block it would be in.
        assert_eq!(count("small", &[value_term("small", "1a")]), Some(3));
        assert_eq!(count("small", &[]), None);
        assert_eq!(count("small", &[value_term("b", "b-04999")]), None);
        // The blocks of the last path end with the end marker of the dictionary, which does not
        // count as a block of the path.
        let z_value = format!("{:03}{}", 0, "x".repeat(64));
        let z_key = value_term("z", &z_value);
        let z_block_len = term_dictionary
            .file_slice_for_range(
                (
                    Bound::Included(z_key.serialized_value_bytes()),
                    Bound::Included(z_key.serialized_value_bytes()),
                ),
                None,
            )
            .len();
        let z_blocks_len = term_dictionary
            .file_slice_for_range(
                (
                    Bound::Included(path_term("z").serialized_value_bytes()),
                    Bound::Unbounded,
                ),
                None,
            )
            .len();
        assert!(z_block_len + SSTABLE_END_MARKER_LEN < z_blocks_len);
        assert_eq!(count("z", &[z_key]), None);
        // A path after all the terms, and missing paths between two others.
        assert_eq!(count("zzz", &[]), Some(0));
        assert_eq!(count("ab", &[value_term("ab", "x")]), Some(0));
        assert_eq!(count("smallest", &[value_term("smallest", "x")]), Some(0));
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
        let advisor = LeafTagAdvisor::new(&doc_mapper, &query_ast, &HashSet::new(), 4).unwrap();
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
        assert!(LeafTagAdvisor::new(&doc_mapper, &query_ast, &HashSet::new(), 1).is_none());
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
