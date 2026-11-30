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

//! Benchmarks the wildcards matched against the numbers of a JSON field.
//!
//! Each benchmark runs an `AutomatonQuery` with the `JsonNumberWildcardAutomaton` of a wildcard,
//! counting the documents of an in-memory segment: the walk of the term dictionary, the matching
//! of the numbers and the postings together. It is named after the JSON path, which describes the
//! numbers it holds, and the wildcard: `i64_1_to_12_digits_1m_distinct/*04`.
//!
//! To compare a change against the current code:
//! ```text
//! cargo bench -p quickwit-query --bench json_number_wildcard_bench -- --save-baseline before
//! # apply the change
//! cargo bench -p quickwit-query --bench json_number_wildcard_bench -- --baseline before
//! ```

use std::sync::Arc;

use criterion::{Criterion, criterion_group, criterion_main};
use quickwit_query::JsonPath;
use quickwit_query::query_ast::{
    AutomatonQuery, JsonNumberWildcardAutomaton, JsonPathPrefix, WildcardQuery,
};
use tantivy::collector::Count;
use tantivy::schema::{Field, IndexRecordOption, JsonObjectOptions, Schema, TextFieldIndexing};
use tantivy::{Index, IndexWriter, Searcher, TantivyDocument};

// The searchers run on jemalloc: the cost of an allocation depends on the allocator.
#[global_allocator]
static GLOBAL: tikv_jemallocator::Jemalloc = tikv_jemallocator::Jemalloc;

const NUM_DOCS: usize = 1_000_000;

/// A number field of the documents. Its JSON path describes its values: type, number of digits
/// and number of distinct values over the documents.
struct NumberField {
    path: &'static str,
    sample: fn(&mut XorShift) -> serde_json::Value,
}

const NUMBER_FIELDS: [NumberField; 5] = [
    // 100 to 599, like HTTP status codes.
    NumberField {
        path: "i64_3_digits_500_distinct",
        sample: |rng| (100 + rng.next() % 500).into(),
    },
    // 0 to 65535, like ports: 85% have 5 digits.
    NumberField {
        path: "i64_1_to_5_digits_65k_distinct",
        sample: |rng| (rng.next() % 65_536).into(),
    },
    // 0 to 10^12 - 1, like byte counts: 90% have 12 digits.
    NumberField {
        path: "i64_1_to_12_digits_1m_distinct",
        sample: |rng| (rng.next() % 1_000_000_000_000).into(),
    },
    // Above `i64::MAX`, indexed as `u64`: 90% have 20 digits.
    NumberField {
        path: "u64_19_to_20_digits_1m_distinct",
        sample: |rng| (i64::MAX as u64 + 1 + rng.next() % (u64::MAX / 2)).into(),
    },
    // 0.0005 to 9999.9995 with 4 decimals, like latencies: non-integral floats are the only ones
    // indexed as `f64`.
    NumberField {
        path: "f64_non_integral_950k_distinct",
        sample: |rng| ((rng.next() % 10_000_000) as f64 / 1000.0 + 0.0005).into(),
    },
];

/// The wildcards run on each path.
const CASES: [(&str, &[&str]); 5] = [
    // Few terms: the matching is negligible.
    ("i64_3_digits_500_distinct", &["2??"]),
    ("i64_1_to_5_digits_65k_distinct", &["*04"]),
    // `2??` skips every block of the path, `1*` only reads the integers it matches.
    (
        "i64_1_to_12_digits_1m_distinct",
        &["2??", "1*", "1*5", "*04"],
    ),
    ("u64_19_to_20_digits_1m_distinct", &["1*5", "*04"]),
    ("f64_non_integral_950k_distinct", &["*.5*"]),
];

/// Deterministic xorshift, to avoid depending on `rand`.
struct XorShift(u64);

impl XorShift {
    fn new(seed: u64) -> Self {
        XorShift(0x9E37_79B9_7F4A_7C15 ^ (seed + 1))
    }

    fn next(&mut self) -> u64 {
        self.0 ^= self.0 << 13;
        self.0 ^= self.0 >> 7;
        self.0 ^= self.0 << 17;
        self.0
    }
}

fn build_index() -> (Searcher, Field) {
    let mut schema_builder = Schema::builder();
    // The indexing of the dynamic fields of a doc mapping.
    let json_options = JsonObjectOptions::default().set_indexing_options(
        TextFieldIndexing::default()
            .set_tokenizer("raw")
            .set_index_option(IndexRecordOption::Basic),
    );
    let field = schema_builder.add_json_field("attrs", json_options);
    let schema = schema_builder.build();
    let index = Index::create_in_ram(schema.clone());
    let mut writer: IndexWriter = index.writer_with_num_threads(1, 2_000_000_000).unwrap();
    let mut rngs: Vec<XorShift> = (0..NUMBER_FIELDS.len() as u64).map(XorShift::new).collect();
    for _ in 0..NUM_DOCS {
        let attrs: serde_json::Map<String, serde_json::Value> = NUMBER_FIELDS
            .iter()
            .zip(rngs.iter_mut())
            .map(|(number_field, rng)| (number_field.path.to_string(), (number_field.sample)(rng)))
            .collect();
        let doc = serde_json::json!({ "attrs": attrs });
        writer
            .add_document(TantivyDocument::parse_json(&schema, &doc.to_string()).unwrap())
            .unwrap();
    }
    writer.commit().unwrap();
    writer.wait_merging_threads().unwrap();
    let searcher = index.reader().unwrap().searcher();
    (searcher, field)
}

/// Returns the JSON path prefix shared by the number terms of the path, and the automaton matching
/// their text against the wildcard: the ones the leaf builds for a wildcard query.
fn number_automaton(path: &str, wildcard: &str) -> (JsonPath, JsonNumberWildcardAutomaton) {
    let wildcard_query = WildcardQuery {
        field: format!("attrs.{path}"),
        value: wildcard.to_string(),
        lenient: false,
        case_insensitive: false,
    };
    let (prefix, number_wildcard) = wildcard_query
        .to_json_number_wildcard(Some(&JsonPath::from_json_path(path, false)))
        .expect("a number can match the wildcard");
    (prefix, number_wildcard.to_automaton().unwrap())
}

fn bench_json_number_wildcards(c: &mut Criterion) {
    let (searcher, field) = build_index();
    for (path, wildcards) in CASES {
        let mut group = c.benchmark_group(path);
        group.sample_size(20);
        for wildcard in wildcards {
            let (prefix, automaton) = number_automaton(path, wildcard);
            let query = AutomatonQuery {
                field,
                automaton: Arc::new(JsonPathPrefix {
                    prefix,
                    automaton: Arc::new(automaton),
                }),
            };
            group.bench_function(*wildcard, |b| {
                b.iter(|| searcher.search(&query, &Count).unwrap())
            });
        }
        group.finish();
    }
}

criterion_group!(benches, bench_json_number_wildcards);
criterion_main!(benches);
