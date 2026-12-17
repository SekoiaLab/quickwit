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

mod date_time_type;
mod doc_mapper_builder;
mod doc_mapper_impl;
mod field_mapping_entry;
mod field_mapping_type;
mod field_presence;
mod mapping_tree;
mod tantivy_val_to_json;
mod tokenizer_entry;

use std::collections::{HashMap, HashSet};
use std::fmt::Debug;
use std::ops::Bound;

use anyhow::bail;
pub use doc_mapper_builder::DocMapperBuilder;
pub use doc_mapper_impl::DocMapper;
pub use field_mapping_entry::{
    BinaryFormat, FastFieldOptions, FieldMappingEntry, QuickwitBytesOptions, QuickwitJsonOptions,
    QuickwitTextNormalizer,
};
pub(crate) use field_mapping_entry::{
    FieldMappingEntryForSerialization, IndexRecordOptionSchema, QuickwitTextTokenizer,
};
#[cfg(test)]
pub(crate) use field_mapping_entry::{QuickwitNumericOptions, QuickwitTextOptions};
pub use field_mapping_type::FieldMappingType;
use quickwit_query::JsonPath;
use quickwit_query::query_ast::JsonNumberWildcard;
use serde_json::Value as JsonValue;
use tantivy::Term;
use tantivy::schema::{Field, FieldType};
use tantivy_fst::Automaton as TantivyFstAutomaton;
pub(crate) use tokenizer_entry::{
    NgramTokenizerOption, RegexTokenizerOption, TokenFilterType, TokenizerType,
};
pub use tokenizer_entry::{TokenizerConfig, TokenizerEntry, analyze_text};

pub type Partition = u64;

/// An alias for serde_json's object type.
pub type JsonObject = serde_json::Map<String, JsonValue>;

/// A struct to wrap a tantivy field with its name.
#[derive(Clone, Debug)]
pub struct NamedField {
    /// Name of the field.
    pub name: String,
    /// Tantivy schema field.
    pub field: Field,
    /// Tantivy schema field type.
    pub field_type: FieldType,
}

/// Bounds for a range of terms, with an optional max count of terms being matched.
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub struct TermRange {
    /// Start of the range
    pub start: Bound<Term>,
    /// End of the range
    pub end: Bound<Term>,
    /// Max number of matched terms
    pub limit: Option<u64>,
}

#[derive(Debug, Clone, PartialEq, Eq, Hash)]
/// Supported automaton types to warmup
pub enum Automaton {
    /// One or more regexes (in their str representation, as tantivy_fst::Regex isn't PartialEq)
    /// targeting the same field and json path. They are warmed up as a single combined automaton
    /// matching the union of the patterns. The optional path is the json path prefix when the
    /// field is a json field.
    Regex(Option<JsonPath>, Vec<String>),
    /// An exact-match automaton for a TermSet query.
    TermSet(ExactSetAutomaton),
    /// One or more wildcards matched against the integers of a JSON field. They are warmed up as a
    /// single automaton matching any of them. The path is the prefix shared by the terms of every
    /// type of the field (no type code).
    JsonNumberWildcard(JsonPath, Vec<JsonNumberWildcard>),
}

/// A byte-level DFA that accepts exactly the strings in a sorted, deduplicated byte-sequence
/// set. State = `(depth, lo, hi)` meaning all terms in `self.terms[lo..hi]` share the first
/// `depth` bytes consumed so far. Transitions are computed via binary search, avoiding any
/// upfront DFA materialisation.
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub struct ExactSetAutomaton {
    /// Holds sorted, deduplicated `term.serialized_value_bytes()` for all terms in the set.
    /// Using `warm_postings_automaton` coalesces both the SSTable lookup and the postings
    /// downloads into a small number of merged range requests.
    terms: Vec<Vec<u8>>,
}

impl ExactSetAutomaton {
    /// Create an `ExactSetAutomaton` from an iterator of terms.
    pub fn try_from_terms<'a>(terms: impl IntoIterator<Item = &'a Term>) -> anyhow::Result<Self> {
        let mut sorted_bytes: Vec<Vec<u8>> = terms
            .into_iter()
            .map(|term| term.serialized_value_bytes().to_vec())
            .collect();
        if sorted_bytes.is_empty() {
            bail!("Cannot create an ExactSetAutomaton from an empty set of terms");
        }
        sorted_bytes.sort();
        sorted_bytes.dedup();
        Ok(ExactSetAutomaton {
            terms: sorted_bytes,
        })
    }

    /// Returns true if the set contains a term with these serialized value bytes.
    pub fn contains(&self, serialized_value_bytes: &[u8]) -> bool {
        self.terms
            .binary_search_by(|term| term.as_slice().cmp(serialized_value_bytes))
            .is_ok()
    }

    /// Returns true if the set contains a term whose serialized value bytes start with `prefix`.
    pub fn contains_prefix(&self, prefix: &[u8]) -> bool {
        !self.terms_with_prefix(prefix).is_empty()
    }

    /// Returns the serialized value bytes of the terms of the set that start with `prefix`.
    pub fn terms_with_prefix(&self, prefix: &[u8]) -> &[Vec<u8>] {
        let start = self.terms.partition_point(|term| term.as_slice() < prefix);
        let len = self.terms[start..].partition_point(|term| term.starts_with(prefix));
        &self.terms[start..start + len]
    }
}

impl TantivyFstAutomaton for ExactSetAutomaton {
    /// (depth, lo, hi)
    type State = (usize, usize, usize);

    fn start(&self) -> Self::State {
        (0, 0, self.terms.len())
    }

    fn is_match(&self, &(depth, lo, hi): &Self::State) -> bool {
        lo < hi && self.terms[lo].len() == depth
    }

    fn can_match(&self, &(_, lo, hi): &Self::State) -> bool {
        lo < hi
    }

    fn accept(&self, &(depth, lo, hi): &Self::State, byte: u8) -> Self::State {
        // Within [lo, hi), terms are sorted by their bytes. Terms of length == depth (exact
        // matches) sort before any extension, so there is at most one such term at index lo.
        // Skip it — it has no byte at position `depth`.
        let lo = lo + usize::from(lo < hi && self.terms[lo].len() == depth);
        // Binary-search for the sub-range where terms[i][depth] == byte.
        // All remaining terms in [lo, hi) have length > depth, so indexing [depth] is safe.
        let new_lo = lo + self.terms[lo..hi].partition_point(|t| t[depth] < byte);
        let new_hi = new_lo + self.terms[new_lo..hi].partition_point(|t| t[depth] <= byte);
        (depth + 1, new_lo, new_hi)
    }
}

/// Description of how a fast field should be warmed up
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub struct FastFieldWarmupInfo {
    /// Name of the fast field
    pub name: String,
    /// Whether subfields should also be loaded for warmup
    pub with_subfields: bool,
}

/// Information about what a DocMapper think should be warmed up before
/// running the query.
#[derive(Debug, Default, Clone, PartialEq, Eq)]
pub struct WarmupInfo {
    /// Fast fields which needs to be loaded
    pub fast_fields: HashSet<FastFieldWarmupInfo>,
    /// Whether to warmup field norms. Used mostly for scoring.
    pub field_norms: bool,
    /// Terms to warmup, and whether their position is needed too.
    pub terms_grouped_by_field: HashMap<Field, HashMap<Term, bool>>,
    /// Term ranges to warmup, and whether their position is needed too.
    pub term_ranges_grouped_by_field: HashMap<Field, HashMap<TermRange, bool>>,
    /// Automatons to warmup
    pub automatons_grouped_by_field: HashMap<Field, HashSet<Automaton>>,
}

impl WarmupInfo {
    /// Merge other WarmupInfo into self.
    pub fn merge(&mut self, other: WarmupInfo) {
        self.field_norms |= other.field_norms;

        for fast_field_warmup_info in other.fast_fields.into_iter() {
            // avoid overwriting with a less demanding warmup
            if !self.fast_fields.contains(&FastFieldWarmupInfo {
                name: fast_field_warmup_info.name.clone(),
                with_subfields: true,
            }) {
                self.fast_fields.insert(fast_field_warmup_info);
            }
        }

        for (field, term_and_pos) in other.terms_grouped_by_field.into_iter() {
            let sub_map = self.terms_grouped_by_field.entry(field).or_default();

            for (term, include_position) in term_and_pos.into_iter() {
                *sub_map.entry(term).or_default() |= include_position;
            }
        }

        // this merge is suboptimal in case of overlapping range with no limit.
        for (field, term_range_and_pos) in other.term_ranges_grouped_by_field.into_iter() {
            let sub_map = self.term_ranges_grouped_by_field.entry(field).or_default();

            for (term_range, include_position) in term_range_and_pos.into_iter() {
                *sub_map.entry(term_range).or_default() |= include_position;
            }
        }

        for (field, automatons) in other.automatons_grouped_by_field.into_iter() {
            let sub_map = self.automatons_grouped_by_field.entry(field).or_default();
            sub_map.extend(automatons);
        }
    }

    /// Returns true if warming up fetches the term dictionary block of this exact term, either as
    /// a single term or as part of a term set.
    pub fn warms_up_term(&self, term: &Term) -> bool {
        let field = term.field();
        if let Some(terms) = self.terms_grouped_by_field.get(&field)
            && terms.contains_key(term)
        {
            return true;
        }
        let Some(automatons) = self.automatons_grouped_by_field.get(&field) else {
            return false;
        };
        let serialized_value_bytes = term.serialized_value_bytes();
        automatons.iter().any(|automaton| match automaton {
            Automaton::TermSet(term_set) => term_set.contains(serialized_value_bytes),
            Automaton::Regex(..) | Automaton::JsonNumberWildcard(..) => false,
        })
    }

    /// Returns true if warming up fetches the term dictionary block of at least one term of the
    /// field whose serialized value bytes start with `prefix`, either as a single term or as part
    /// of a term set.
    pub fn warms_up_term_with_prefix(&self, field: Field, prefix: &[u8]) -> bool {
        !self.warmed_up_terms_with_prefix(field, prefix).is_empty()
    }

    /// Returns the serialized value bytes of the terms of the field that start with `prefix` and
    /// that warming up looks up, either as a single term or as part of a term set.
    ///
    /// Warming up a term fetches the term dictionary block that may hold it, if any: a term that
    /// sorts after the last block of the dictionary fetches no block.
    pub fn warmed_up_terms_with_prefix<'a>(&'a self, field: Field, prefix: &[u8]) -> Vec<&'a [u8]> {
        let mut warmed_up_terms: Vec<&[u8]> = Vec::new();
        if let Some(terms) = self.terms_grouped_by_field.get(&field) {
            warmed_up_terms.extend(
                terms
                    .keys()
                    .map(|term| term.serialized_value_bytes())
                    .filter(|term_bytes| term_bytes.starts_with(prefix)),
            );
        }
        if let Some(automatons) = self.automatons_grouped_by_field.get(&field) {
            for automaton in automatons {
                if let Automaton::TermSet(term_set) = automaton {
                    warmed_up_terms
                        .extend(term_set.terms_with_prefix(prefix).iter().map(Vec::as_slice));
                }
            }
        }
        warmed_up_terms
    }

    /// Simplify a WarmupInfo, removing some redundant tasks
    pub fn simplify(&mut self) {
        // TODO we could remove from terms_grouped_by_field for ranges with no `limit` in
        // term_ranges_grouped_by_field
    }
}

#[cfg(test)]
mod tests {
    use std::collections::{HashMap, HashSet};
    use std::ops::Bound;

    use quickwit_query::BooleanOperand;
    use quickwit_query::query_ast::{UserInputQuery, query_ast_from_user_text};
    use tantivy::schema::{Field, FieldType, Term};

    use super::*;
    use crate::{
        Cardinality, DYNAMIC_FIELD_NAME, DocMapper, DocMapperBuilder, DocParsingError,
        FieldMappingEntry, TermRange, WarmupInfo,
    };

    const JSON_DEFAULT_DOC_MAPPER: &str = r#"
        {
            "type": "default",
            "default_search_fields": [],
            "tag_fields": [],
            "field_mappings": []
        }"#;

    #[test]
    fn test_doc_from_json_bytes() {
        let doc_mapper = DocMapperBuilder::default().try_build().unwrap();
        let json_doc = br#"{"title": "hello", "body": "world"}"#;
        doc_mapper.doc_from_json_bytes(json_doc).unwrap();

        let DocParsingError::NotJsonObject(json_doc_sample) = doc_mapper
            .doc_from_json_bytes(br#"Not a JSON object"#)
            .unwrap_err()
        else {
            panic!("Expected `DocParsingError::NotJsonObject` error");
        };
        assert_eq!(json_doc_sample, "Not a JSON object...");
    }

    #[test]
    fn test_doc_from_json_str() {
        let doc_mapper = DocMapperBuilder::default().try_build().unwrap();
        let json_doc = r#"{"title": "hello", "body": "world"}"#;
        doc_mapper.doc_from_json_str(json_doc).unwrap();

        let DocParsingError::NotJsonObject(json_doc_sample) = doc_mapper
            .doc_from_json_str(r#"Not a JSON object"#)
            .unwrap_err()
        else {
            panic!("Expected `DocParsingError::NotJsonObject` error");
        };
        assert_eq!(json_doc_sample, "Not a JSON object...");
    }

    #[test]
    fn test_deserialize_doc_mapper() -> anyhow::Result<()> {
        let deserialized_default_doc_mapper =
            serde_json::from_str::<Box<DocMapper>>(JSON_DEFAULT_DOC_MAPPER)?;
        let expected_default_doc_mapper = DocMapperBuilder::default().try_build()?;
        assert_eq!(
            format!("{deserialized_default_doc_mapper:?}"),
            format!("{expected_default_doc_mapper:?}"),
        );
        Ok(())
    }

    #[test]
    fn test_deserialize_minimal_doc_mapper() -> anyhow::Result<()> {
        let deserialized_default_doc_mapper =
            serde_json::from_str::<Box<DocMapper>>(r#"{"type": "default"}"#)?;
        let expected_default_doc_mapper = DocMapperBuilder::default().try_build()?;
        assert_eq!(
            format!("{deserialized_default_doc_mapper:?}"),
            format!("{expected_default_doc_mapper:?}"),
        );
        Ok(())
    }

    #[test]
    fn test_deserialize_doc_mapper_default_dynamic_tokenizer() {
        let doc_mapper =
            serde_json::from_str::<Box<DocMapper>>(r#"{"type": "default", "mode": "dynamic"}"#)
                .unwrap();
        let tantivy_schema = doc_mapper.schema();
        let dynamic_field = tantivy_schema.get_field(DYNAMIC_FIELD_NAME).unwrap();
        if let FieldType::JsonObject(json_options) =
            tantivy_schema.get_field_entry(dynamic_field).field_type()
        {
            let text_opt = json_options.get_text_indexing_options().unwrap();
            assert_eq!(text_opt.tokenizer(), "raw");
        } else {
            panic!("dynamic field should be of JSON type");
        }
    }

    #[test]
    fn test_doc_mapper_query_with_json_field() {
        let mut doc_mapper_builder = DocMapperBuilder::default();
        doc_mapper_builder
            .doc_mapping
            .field_mappings
            .push(FieldMappingEntry {
                name: "json_field".to_string(),
                mapping_type: FieldMappingType::Json(
                    QuickwitJsonOptions::default(),
                    Cardinality::SingleValued,
                ),
            });
        let doc_mapper = doc_mapper_builder.try_build().unwrap();
        let schema = doc_mapper.schema();
        let query_ast = UserInputQuery {
            user_text: "json_field.toto.titi:hello".to_string(),
            default_fields: None,
            default_operator: BooleanOperand::And,
            lenient: false,
        }
        .parse_user_query(&[])
        .unwrap();
        let (query, _) = doc_mapper.query(schema, query_ast, true, None).unwrap();
        assert_eq!(
            format!("{query:?}"),
            r#"TermQuery(Term(field=2, type=Json, path=toto.titi, type=Str, "hello"))"#
        );
    }

    #[test]
    fn test_doc_mapper_query_with_json_field_default_search_fields() {
        let doc_mapper = DocMapperBuilder::default().try_build().unwrap();
        let schema = doc_mapper.schema();
        let query_ast = query_ast_from_user_text("toto.titi:hello", None)
            .parse_user_query(doc_mapper.default_search_fields())
            .unwrap();
        let (query, _) = doc_mapper.query(schema, query_ast, true, None).unwrap();
        assert_eq!(
            format!("{query:?}"),
            r#"TermQuery(Term(field=1, type=Json, path=toto.titi, type=Str, "hello"))"#
        );
    }

    #[test]
    fn test_doc_mapper_query_with_json_field_ambiguous_term() {
        let doc_mapper = DocMapperBuilder::default().try_build().unwrap();
        let schema = doc_mapper.schema();
        let query_ast = query_ast_from_user_text("toto:5", None)
            .parse_user_query(&[])
            .unwrap();
        let (query, _) = doc_mapper.query(schema, query_ast, true, None).unwrap();
        assert_eq!(
            format!("{query:?}"),
            r#"BooleanQuery { subqueries: [(Should, TermQuery(Term(field=1, type=Json, path=toto, type=I64, 5))), (Should, TermQuery(Term(field=1, type=Json, path=toto, type=Str, "5")))], minimum_number_should_match: 1 }"#
        );
    }

    #[track_caller]
    fn test_validate_doc_aux(
        doc_mapper: &DocMapper,
        doc_json: &str,
    ) -> Result<(), DocParsingError> {
        let json_val: serde_json_borrow::Value = serde_json::from_str(doc_json).unwrap();
        let json_obj = json_val.as_object().unwrap();
        doc_mapper.validate_json_obj(json_obj)
    }

    #[test]
    fn test_validate_doc() {
        const JSON_CONFIG_VALUE: &str = r#"{
            "timestamp_field": "timestamp",
            "field_mappings": [
            {
                "name": "timestamp",
                "type": "datetime",
                "fast": true
            },
            {
                "name": "body",
                "type": "text"
            },
            {
                "name": "response_date",
                "type": "datetime",
                "input_formats": ["rfc3339", "unix_timestamp"]
            },
            {
                "name": "response_time",
                "type": "f64"
            },
            {
                "name": "response_time_no_coercion",
                "type": "f64",
                "coerce": false
            },
            {
                "name": "response_payload",
                "type": "bytes"
            },
            {
                "name": "is_important",
                "type": "bool"
            },
            {
                "name": "properties",
                "type": "json"
            },
            {
                "name": "attributes",
                "type": "object",
                "field_mappings": [
                    {
                        "name": "numbers",
                        "type": "array<i64>"
                    }
                ]
            }]
        }"#;
        let doc_mapper = serde_json::from_str::<DocMapper>(JSON_CONFIG_VALUE).unwrap();
        {
            assert!(
                test_validate_doc_aux(
                    &doc_mapper,
                    r#"{ "body": "toto", "timestamp": "2024-01-01T01:01:01Z"}"#
                )
                .is_ok()
            );
        }
        {
            assert!(matches!(
                test_validate_doc_aux(
                    &doc_mapper,
                    r#"{ "response_time": "toto", "timestamp": "2024-01-01T01:01:01Z"}"#
                )
                .unwrap_err(),
                DocParsingError::ValueError(_, _)
            ));
        }
        {
            assert!(
                test_validate_doc_aux(
                    &doc_mapper,
                    r#"{ "response_time": "2.3", "timestamp": "2024-01-01T01:01:01Z"}"#
                )
                .is_ok(),
            );
        }
        {
            // coercion disabled
            assert!(matches!(
                test_validate_doc_aux(
                    &doc_mapper,
                    r#"{"response_time_no_coercion": "2.3", "timestamp": "2024-01-01T01:01:01Z"}"#
                )
                .unwrap_err(),
                DocParsingError::ValueError(_, _)
            ));
        }
        {
            assert!(matches!(
                test_validate_doc_aux(
                    &doc_mapper,
                    r#"{"response_time": [2.3], "timestamp": "2024-01-01T01:01:01Z"}"#
                )
                .unwrap_err(),
                DocParsingError::MultiValuesNotSupported(_)
            ));
        }
        {
            assert!(
                test_validate_doc_aux(
                    &doc_mapper,
                    r#"{"attributes": {"numbers": [-2]}, "timestamp": "2024-01-01T01:01:01Z"}"#
                )
                .is_ok()
            );
        }
    }

    #[test]
    fn test_validate_doc_timestamp() {
        const JSON_CONFIG_TS_AT_ROOT: &str = r#"{
            "timestamp_field": "timestamp",
            "field_mappings": [
            {
                "name": "timestamp",
                "type": "datetime",
                "fast": true
            },
            {
                "name": "body",
                "type": "text"
            }
            ]
        }"#;
        const JSON_CONFIG_TS_WITH_DOT: &str = r#"{
            "timestamp_field": "timestamp\\.now",
            "field_mappings": [
            {
                "name": "timestamp.now",
                "type": "datetime",
                "fast": true
            },
            {
                "name": "body",
                "type": "text"
            }
            ]
        }"#;
        const JSON_CONFIG_TS_NESTED: &str = r#"{
            "timestamp_field": "doc.timestamp",
            "field_mappings": [
            {
                "name": "doc",
                "type": "object",
                "field_mappings": [
                    {
                        "name": "timestamp",
                        "type": "datetime",
                        "fast": true
                    }
                ]
            },
            {
                "name": "body",
                "type": "text"
            }
            ]
        }"#;
        let doc_mapper = serde_json::from_str::<DocMapper>(JSON_CONFIG_TS_AT_ROOT).unwrap();
        {
            assert!(
                test_validate_doc_aux(
                    &doc_mapper,
                    r#"{ "body": "toto", "timestamp": "2024-01-01T01:01:01Z"}"#
                )
                .is_ok()
            );
        }
        {
            assert!(matches!(
                test_validate_doc_aux(
                    &doc_mapper,
                    r#"{ "body": "toto", "timestamp": "invalid timestamp"}"#
                )
                .unwrap_err(),
                DocParsingError::ValueError(_, _),
            ));
        }
        {
            assert!(matches!(
                test_validate_doc_aux(&doc_mapper, r#"{ "body": "toto", "timestamp": null}"#)
                    .unwrap_err(),
                DocParsingError::RequiredField(_),
            ));
        }
        {
            assert!(matches!(
                test_validate_doc_aux(&doc_mapper, r#"{ "body": "toto"}"#).unwrap_err(),
                DocParsingError::RequiredField(_),
            ));
        }

        let doc_mapper = serde_json::from_str::<DocMapper>(JSON_CONFIG_TS_WITH_DOT).unwrap();
        {
            assert!(
                test_validate_doc_aux(
                    &doc_mapper,
                    r#"{ "body": "toto", "timestamp.now": "2024-01-01T01:01:01Z"}"#
                )
                .is_ok()
            );
        }
        {
            assert!(matches!(
                test_validate_doc_aux(
                    &doc_mapper,
                    r#"{ "body": "toto", "timestamp.now": "invalid timestamp"}"#
                )
                .unwrap_err(),
                DocParsingError::ValueError(_, _),
            ));
        }
        {
            assert!(matches!(
                test_validate_doc_aux(
                    &doc_mapper,
                    r#"{ "body": "toto", "timestamp": {"now": "2024-01-01T01:01:01Z"}}"#
                )
                .unwrap_err(),
                DocParsingError::RequiredField(_),
            ));
        }

        let doc_mapper = serde_json::from_str::<DocMapper>(JSON_CONFIG_TS_NESTED).unwrap();
        {
            assert!(
                test_validate_doc_aux(
                    &doc_mapper,
                    r#"{ "body": "toto", "doc":{"timestamp": "2024-01-01T01:01:01Z"}}"#
                )
                .is_ok()
            );
        }
        {
            assert!(matches!(
                test_validate_doc_aux(
                    &doc_mapper,
                    r#"{ "body": "toto", "doc.timestamp": "2024-01-01T01:01:01Z"}"#
                )
                .unwrap_err(),
                DocParsingError::RequiredField(_),
            ));
        }
    }

    #[test]
    fn test_validate_doc_mode() {
        const DOC: &str = r#"{ "whatever": "blop" }"#;
        {
            const JSON_CONFIG_VALUE: &str = r#"{ "mode": "strict", "field_mappings": [] }"#;
            let doc_mapper = serde_json::from_str::<DocMapper>(JSON_CONFIG_VALUE).unwrap();
            assert!(matches!(
                test_validate_doc_aux(&doc_mapper, DOC).unwrap_err(),
                DocParsingError::NoSuchFieldInSchema(_)
            ));
        }
        {
            const JSON_CONFIG_VALUE: &str = r#"{ "mode": "lenient", "field_mappings": [] }"#;
            let doc_mapper = serde_json::from_str::<DocMapper>(JSON_CONFIG_VALUE).unwrap();
            assert!(test_validate_doc_aux(&doc_mapper, DOC).is_ok());
        }
        {
            const JSON_CONFIG_VALUE: &str = r#"{ "mode": "dynamic", "field_mappings": [] }"#;
            let doc_mapper = serde_json::from_str::<DocMapper>(JSON_CONFIG_VALUE).unwrap();
            assert!(test_validate_doc_aux(&doc_mapper, DOC).is_ok());
        }
    }

    fn hashset_fast(elements: &[&str]) -> HashSet<FastFieldWarmupInfo> {
        elements
            .iter()
            .map(|elem| FastFieldWarmupInfo {
                name: elem.to_string(),
                with_subfields: false,
            })
            .collect()
    }

    fn automaton_hashset(elements: &[&str]) -> HashSet<Automaton> {
        elements
            .iter()
            .map(|elem| Automaton::Regex(None, vec![elem.to_string()]))
            .collect()
    }

    fn hashmap(elements: &[(u32, &str, bool)]) -> HashMap<Field, HashMap<Term, bool>> {
        let mut result: HashMap<Field, HashMap<Term, bool>> = HashMap::new();
        for (field, term, pos) in elements {
            let field = Field::from_field_id(*field);
            *result
                .entry(field)
                .or_default()
                .entry(Term::from_field_text(field, term))
                .or_default() |= pos;
        }

        result
    }

    fn hashmap_ranges(elements: &[(u32, &str, bool)]) -> HashMap<Field, HashMap<TermRange, bool>> {
        let mut result: HashMap<Field, HashMap<TermRange, bool>> = HashMap::new();
        for (field, term, pos) in elements {
            let field = Field::from_field_id(*field);
            let term = Term::from_field_text(field, term);
            // this is a 1 element bound, but it's enough for testing.
            let range = TermRange {
                start: Bound::Included(term.clone()),
                end: Bound::Included(term),
                limit: None,
            };
            *result.entry(field).or_default().entry(range).or_default() |= pos;
        }

        result
    }

    #[test]
    fn test_warmup_info_merge() {
        let wi_base = WarmupInfo {
            fast_fields: hashset_fast(&["fast1", "fast2"]),
            field_norms: false,
            terms_grouped_by_field: hashmap(&[(1, "term1", false), (1, "term2", false)]),
            term_ranges_grouped_by_field: hashmap_ranges(&[
                (2, "term1", false),
                (2, "term2", false),
            ]),
            automatons_grouped_by_field: [(
                Field::from_field_id(1),
                automaton_hashset(&["my_reg.*ex"]),
            )]
            .into_iter()
            .collect(),
        };

        // merging with default has no impact
        let mut wi_cloned = wi_base.clone();
        wi_cloned.merge(WarmupInfo::default());
        assert_eq!(wi_cloned, wi_base);

        let mut wi_base = wi_base;
        let wi_2 = WarmupInfo {
            fast_fields: hashset_fast(&["fast2", "fast3"]),
            field_norms: true,
            terms_grouped_by_field: hashmap(&[(2, "term1", false), (1, "term2", true)]),
            term_ranges_grouped_by_field: hashmap_ranges(&[
                (3, "term1", false),
                (2, "term2", true),
            ]),
            automatons_grouped_by_field: [
                (Field::from_field_id(1), automaton_hashset(&["other-re.ex"])),
                (Field::from_field_id(2), automaton_hashset(&["my_reg.*ex"])),
            ]
            .into_iter()
            .collect(),
        };
        wi_base.merge(wi_2.clone());

        assert_eq!(
            wi_base.fast_fields,
            hashset_fast(&["fast1", "fast2", "fast3"])
        );
        assert!(wi_base.field_norms);

        let expected_terms = [(1, "term1", false), (1, "term2", true), (2, "term1", false)];
        for (field, term, pos) in expected_terms {
            let field = Field::from_field_id(field);
            let term = Term::from_field_text(field, term);

            assert_eq!(
                *wi_base
                    .terms_grouped_by_field
                    .get(&field)
                    .unwrap()
                    .get(&term)
                    .unwrap(),
                pos
            );
        }

        let expected_ranges = [(2, "term1", false), (2, "term2", true), (3, "term1", false)];
        for (field, term, pos) in expected_ranges {
            let field = Field::from_field_id(field);
            let term = Term::from_field_text(field, term);
            let range = TermRange {
                start: Bound::Included(term.clone()),
                end: Bound::Included(term),
                limit: None,
            };

            assert_eq!(
                *wi_base
                    .term_ranges_grouped_by_field
                    .get(&field)
                    .unwrap()
                    .get(&range)
                    .unwrap(),
                pos
            );
        }

        let expected_automatons = [(1, "my_reg.*ex"), (1, "other-re.ex"), (2, "my_reg.*ex")];
        for (field, regex) in expected_automatons {
            let field = Field::from_field_id(field);
            let automaton = Automaton::Regex(None, vec![regex.to_string()]);
            assert!(
                wi_base
                    .automatons_grouped_by_field
                    .get(&field)
                    .unwrap()
                    .contains(&automaton)
            );
        }

        // merge is idempotent
        let mut wi_cloned = wi_base.clone();
        wi_cloned.merge(wi_2);
        assert_eq!(wi_cloned, wi_base);
    }

    #[test]
    fn test_warms_up_term_with_prefix() {
        let field = Field::from_field_id(1);
        let other_field = Field::from_field_id(2);
        let json_term = |json_path: &str, value: &str| {
            let mut term = Term::from_field_json_path(field, json_path, false);
            term.append_type_and_str(value);
            term
        };
        let path_prefix = |json_path: &str| {
            Term::from_field_json_path(field, json_path, false)
                .serialized_value_bytes()
                .to_vec()
        };
        let mut warmup_info = WarmupInfo::default();
        assert!(!warmup_info.warms_up_term_with_prefix(field, &path_prefix("a")));

        warmup_info
            .terms_grouped_by_field
            .entry(field)
            .or_default()
            .insert(json_term("a", "x"), false);
        let term_set_terms = [json_term("b", "x"), json_term("d", "y")];
        let term_set = ExactSetAutomaton::try_from_terms(&term_set_terms).unwrap();
        warmup_info
            .automatons_grouped_by_field
            .entry(field)
            .or_default()
            .insert(Automaton::TermSet(term_set));

        assert!(warmup_info.warms_up_term_with_prefix(field, &path_prefix("a")));
        assert!(warmup_info.warms_up_term_with_prefix(field, &path_prefix("b")));
        assert!(warmup_info.warms_up_term_with_prefix(field, &path_prefix("d")));
        // `c` sorts between the terms of the set, and `ab` is a longer path than `a`.
        assert!(!warmup_info.warms_up_term_with_prefix(field, &path_prefix("c")));
        assert!(!warmup_info.warms_up_term_with_prefix(field, &path_prefix("ab")));
        assert!(!warmup_info.warms_up_term_with_prefix(field, &path_prefix("e")));
        assert!(!warmup_info.warms_up_term_with_prefix(other_field, &path_prefix("a")));

        // The warmed up terms themselves, from single terms and term sets.
        let warmed_up_terms = |json_path: &str| -> Vec<Vec<u8>> {
            warmup_info
                .warmed_up_terms_with_prefix(field, &path_prefix(json_path))
                .into_iter()
                .map(<[u8]>::to_vec)
                .collect()
        };
        let term_bytes = |term: Term| term.serialized_value_bytes().to_vec();
        assert_eq!(warmed_up_terms("a"), [term_bytes(json_term("a", "x"))]);
        assert_eq!(warmed_up_terms("d"), [term_bytes(json_term("d", "y"))]);
        assert!(warmed_up_terms("c").is_empty());
    }

    #[test]
    fn test_warmup_info_simplify() {
        let mut warmup_info = WarmupInfo {
            fast_fields: hashset_fast(&["fast1", "fast2"]),
            field_norms: false,
            terms_grouped_by_field: hashmap(&[
                (1, "term1", false),
                (1, "term2", true),
                (2, "term3", false),
            ]),
            term_ranges_grouped_by_field: hashmap_ranges(&[
                (1, "term1", false),
                (1, "term2", true),
                (2, "term3", false),
            ]),
            automatons_grouped_by_field: [
                (Field::from_field_id(1), automaton_hashset(&["other-re.ex"])),
                (Field::from_field_id(1), automaton_hashset(&["other-re.ex"])),
                (Field::from_field_id(2), automaton_hashset(&["my_reg.ex"])),
            ]
            .into_iter()
            .collect(),
        };
        let expected = WarmupInfo {
            fast_fields: hashset_fast(&["fast1", "fast2"]),
            field_norms: false,
            terms_grouped_by_field: hashmap(&[
                (1, "term1", false),
                (1, "term2", true),
                (2, "term3", false),
            ]),
            term_ranges_grouped_by_field: hashmap_ranges(&[
                (1, "term1", false),
                (1, "term2", true),
                (2, "term3", false),
            ]),
            automatons_grouped_by_field: [
                (Field::from_field_id(1), automaton_hashset(&["other-re.ex"])),
                (Field::from_field_id(2), automaton_hashset(&["my_reg.ex"])),
            ]
            .into_iter()
            .collect(),
        };

        warmup_info.simplify();
        assert_eq!(warmup_info, expected);
    }
}
