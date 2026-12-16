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

//! Regression tests guarding the tantivy schema derived from a doc mapping representative of a
//! log/event workload.
//!
//! The schema is written into every split. A change in the way a doc mapping is turned into a
//! tantivy schema (doc mapper change, tantivy upgrade, ...) means new splits no longer have the
//! same schema as the existing ones, so such a change must be visible in review. The expected
//! schema is checked in as a pretty-printed JSON file and compared byte for byte.
//!
//! To accept an intentional change, regenerate the expected file and commit it:
//!
//! ```sh
//! QW_UPDATE_SCHEMA_REGRESSION_FILES=1 cargo test -p quickwit-doc-mapper schema_regression
//! ```

use std::fmt::Write;
use std::path::{Path, PathBuf};

use serde_json::Value as JsonValue;
use tantivy::schema::FieldType;

use crate::{DocMapper, DocMapperBuilder, DocMapping};

/// When this environment variable is set, the expected files are rewritten instead of compared.
const UPDATE_ENV_VAR: &str = "QW_UPDATE_SCHEMA_REGRESSION_FILES";

const DOC_MAPPING_FILE_NAME: &str = "log-event-doc-mapping.json";

const EXPECTED_SCHEMA_FILE_NAME: &str = "log-event-tantivy-schema.expected.json";

/// Number of unchanged lines shown around each change in the diff.
const DIFF_CONTEXT_NUM_LINES: usize = 3;

fn test_data_dir() -> PathBuf {
    Path::new(env!("CARGO_MANIFEST_DIR")).join("test-data/schema-regression")
}

/// Builds the doc mapper the same way index configs do (see `build_doc_mapper` in
/// `quickwit-config`).
fn build_log_event_doc_mapper() -> DocMapper {
    let doc_mapping_path = test_data_dir().join(DOC_MAPPING_FILE_NAME);
    let doc_mapping_json = std::fs::read_to_string(&doc_mapping_path)
        .unwrap_or_else(|error| panic!("failed to read {}: {error}", doc_mapping_path.display()));
    let doc_mapping: DocMapping = serde_json::from_str(&doc_mapping_json)
        .unwrap_or_else(|error| panic!("failed to parse {}: {error}", doc_mapping_path.display()));
    DocMapperBuilder {
        doc_mapping,
        default_search_fields: Vec::new(),
        legacy_type_tag: None,
    }
    .try_build()
    .unwrap_or_else(|error| {
        panic!(
            "failed to build doc mapper from {}: {error:#}",
            doc_mapping_path.display()
        )
    })
}

/// Returns a line diff of `expected` and `actual`, with `- ` and `+ ` prefixes and only
/// [`DIFF_CONTEXT_NUM_LINES`] unchanged lines around each change.
fn line_diff(expected: &str, actual: &str) -> String {
    let expected_lines: Vec<&str> = expected.lines().collect();
    let actual_lines: Vec<&str> = actual.lines().collect();
    let num_expected_lines = expected_lines.len();
    let num_actual_lines = actual_lines.len();

    // `lcs[i][j]` is the length of the longest common subsequence of `expected_lines[i..]` and
    // `actual_lines[j..]`.
    let mut lcs = vec![vec![0usize; num_actual_lines + 1]; num_expected_lines + 1];
    for i in (0..num_expected_lines).rev() {
        for j in (0..num_actual_lines).rev() {
            lcs[i][j] = if expected_lines[i] == actual_lines[j] {
                lcs[i + 1][j + 1] + 1
            } else {
                lcs[i + 1][j].max(lcs[i][j + 1])
            };
        }
    }
    let mut diff_lines: Vec<(char, &str)> = Vec::new();
    let (mut i, mut j) = (0, 0);
    while i < num_expected_lines || j < num_actual_lines {
        if i < num_expected_lines && j < num_actual_lines && expected_lines[i] == actual_lines[j] {
            diff_lines.push((' ', expected_lines[i]));
            i += 1;
            j += 1;
        } else if i < num_expected_lines
            && (j == num_actual_lines || lcs[i + 1][j] >= lcs[i][j + 1])
        {
            diff_lines.push(('-', expected_lines[i]));
            i += 1;
        } else {
            diff_lines.push(('+', actual_lines[j]));
            j += 1;
        }
    }
    let is_near_change = |line_idx: usize| {
        let start = line_idx.saturating_sub(DIFF_CONTEXT_NUM_LINES);
        let end = (line_idx + DIFF_CONTEXT_NUM_LINES + 1).min(diff_lines.len());
        diff_lines[start..end].iter().any(|(tag, _)| *tag != ' ')
    };
    let mut diff = String::new();
    let mut skipped_lines = false;
    for (line_idx, (tag, line)) in diff_lines.iter().enumerate() {
        if !is_near_change(line_idx) {
            skipped_lines = true;
            continue;
        }
        if skipped_lines {
            diff.push_str("  ...\n");
            skipped_lines = false;
        }
        writeln!(diff, "{tag} {line}").unwrap();
    }
    if skipped_lines {
        diff.push_str("  ...\n");
    }
    diff
}

/// Returns the names of the schema fields that were added, removed, changed or moved.
fn changed_field_names(expected_schema_json: &str, actual_schema_json: &str) -> Vec<String> {
    let parse_field_entries = |schema_json: &str| -> Vec<(String, JsonValue)> {
        let field_entries: Vec<JsonValue> = serde_json::from_str(schema_json).unwrap_or_default();
        field_entries
            .into_iter()
            .map(|field_entry| {
                let field_name = field_entry["name"].as_str().unwrap_or_default().to_string();
                (field_name, field_entry)
            })
            .collect()
    };
    let expected_field_entries = parse_field_entries(expected_schema_json);
    let actual_field_entries = parse_field_entries(actual_schema_json);
    let mut changed_field_names: Vec<String> = Vec::new();

    for (position, (field_name, actual_field_entry)) in actual_field_entries.iter().enumerate() {
        if expected_field_entries.get(position)
            != Some(&(field_name.clone(), actual_field_entry.clone()))
        {
            changed_field_names.push(field_name.clone());
        }
    }
    for (field_name, _) in &expected_field_entries {
        if !actual_field_entries
            .iter()
            .any(|(name, _)| name == field_name)
        {
            changed_field_names.push(field_name.clone());
        }
    }
    changed_field_names
}

#[test]
fn test_schema_regression_log_event_tantivy_schema() {
    let doc_mapper = build_log_event_doc_mapper();
    let mut actual_schema_json = serde_json::to_string_pretty(&doc_mapper.schema()).unwrap();
    actual_schema_json.push('\n');

    let expected_schema_path = test_data_dir().join(EXPECTED_SCHEMA_FILE_NAME);

    if std::env::var_os(UPDATE_ENV_VAR).is_some() {
        std::fs::write(&expected_schema_path, &actual_schema_json).unwrap_or_else(|error| {
            panic!(
                "failed to write {}: {error}",
                expected_schema_path.display()
            )
        });
        return;
    }
    let regenerate_instructions = format!(
        "If this change is intentional, regenerate the expected file and commit it:\n\n    \
         {UPDATE_ENV_VAR}=1 cargo test -p quickwit-doc-mapper schema_regression\n"
    );
    let expected_schema_json = match std::fs::read_to_string(&expected_schema_path) {
        Ok(expected_schema_json) => expected_schema_json,
        Err(error) => panic!(
            "failed to read the expected tantivy schema {}: {error}\n\n{regenerate_instructions}",
            expected_schema_path.display()
        ),
    };
    if actual_schema_json == expected_schema_json {
        return;
    }
    panic!(
        "\nThe tantivy schema produced from the doc mapping `{}` changed.\n\nThe schema is \
         written into every split: new splits would no longer have the same schema as the \
         existing ones. Check that searches and merges across old and new splits stay \
         correct.\n\n{regenerate_instructions}\nChanged fields: {}\n\nDiff of `{}` (- expected, + \
         actual):\n\n{}",
        test_data_dir().join(DOC_MAPPING_FILE_NAME).display(),
        changed_field_names(&expected_schema_json, &actual_schema_json).join(", "),
        expected_schema_path.display(),
        line_diff(&expected_schema_json, &actual_schema_json),
    );
}

/// Every tokenizer and fast field normalizer named in the schema must be registered, otherwise
/// indexing the corresponding fields fails.
#[test]
fn test_schema_regression_log_event_tokenizers_are_registered() {
    let doc_mapper = build_log_event_doc_mapper();
    let fast_field_normalizer_manager = quickwit_query::get_quickwit_fastfield_normalizer_manager();
    let mut num_checked_names = 0;

    for (_field, field_entry) in doc_mapper.schema().fields() {
        let (tokenizer_name_opt, normalizer_name_opt) = match field_entry.field_type() {
            FieldType::Str(text_options) => (
                text_options
                    .get_indexing_options()
                    .map(|indexing_options| indexing_options.tokenizer()),
                text_options.get_fast_field_tokenizer_name(),
            ),
            FieldType::JsonObject(json_options) => (
                json_options
                    .get_text_indexing_options()
                    .map(|indexing_options| indexing_options.tokenizer()),
                json_options.get_fast_field_tokenizer_name(),
            ),
            _ => continue,
        };
        if let Some(tokenizer_name) = tokenizer_name_opt {
            assert!(
                doc_mapper
                    .tokenizer_manager()
                    .tantivy_manager()
                    .get(tokenizer_name)
                    .is_some(),
                "tokenizer `{tokenizer_name}` of field `{}` is not registered",
                field_entry.name()
            );
            num_checked_names += 1;
        }
        if let Some(normalizer_name) = normalizer_name_opt {
            assert!(
                fast_field_normalizer_manager
                    .tantivy_manager()
                    .get(normalizer_name)
                    .is_some(),
                "fast field normalizer `{normalizer_name}` of field `{}` is not registered",
                field_entry.name()
            );
            num_checked_names += 1;
        }
    }
    assert!(num_checked_names > 0);
}

/// The fields resolved from the doc mapping that drive how splits are built besides the schema.
#[test]
fn test_schema_regression_log_event_special_fields() {
    let doc_mapper = build_log_event_doc_mapper();

    assert_eq!(doc_mapper.timestamp_field_name(), Some("@timestamp"));
    assert_eq!(
        doc_mapper.secondary_timestamp_field_name(),
        Some("event.created")
    );
    assert_eq!(
        doc_mapper.indexation_time_field_name(),
        Some("pipeline.indexed_at")
    );
    assert_eq!(doc_mapper.max_num_partitions().get(), 200);

    let schema = doc_mapper.schema();
    for field_name in ["@timestamp", "event.created", "pipeline.indexed_at"] {
        let field = schema
            .get_field(field_name)
            .unwrap_or_else(|_| panic!("field `{field_name}` is missing from the schema"));
        let field_entry = schema.get_field_entry(field);
        assert!(
            matches!(field_entry.field_type(), FieldType::Date(_)),
            "field `{field_name}` should be a date field"
        );
        assert!(field_entry.is_fast(), "field `{field_name}` should be fast");
    }

    let tag_named_fields = doc_mapper.tag_named_fields().unwrap();
    let tag_field_names: Vec<&str> = tag_named_fields
        .iter()
        .map(|named_field| named_field.name.as_str())
        .collect();
    assert_eq!(tag_field_names, ["pipeline.source.id"]);
}
