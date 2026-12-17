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

use std::cmp::Ordering;
use std::collections::{BTreeMap, BTreeSet};
use std::vec;

use assert_json_diff::{assert_json_eq, assert_json_include};
use quickwit_config::SearcherConfig;
use quickwit_doc_mapper::DocMapper;
use quickwit_doc_mapper::tag_pruning::extract_tags_from_query;
use quickwit_indexing::TestSandbox;
use quickwit_opentelemetry::otlp::TraceId;
use quickwit_proto::search::{
    CountHits, LeafListTermsResponse, ListTermsRequest, PartialHit, SearchRequest, SortByValue,
    SortDatetimeFormat, SortField, SortOrder, SortValue,
};
use quickwit_query::query_ast::{
    QueryAst, qast_helper, qast_json_helper, query_ast_from_user_text,
};
use serde_json::{Value as JsonValue, json};
use tantivy::Term;
use tantivy::schema::OwnedValue as TantivyValue;
use tantivy::time::OffsetDateTime;

use self::leaf::single_doc_mapping_leaf_search;
use super::*;
use crate::find_trace_ids_collector::Span;
use crate::list_terms::leaf_list_terms;
use crate::search_permit_provider::QueryRemainingCost;
use crate::service::SearcherContext;
use crate::single_node_search;

#[tokio::test]
async fn test_single_node_simple() -> anyhow::Result<()> {
    let index_id = "single-node-simple-1";
    let doc_mapping_yaml = r#"
            field_mappings:
              - name: title
                type: text
              - name: body
                type: text
              - name: url
                type: text
              - name: binary
                type: bytes
        "#;
    let test_sandbox = TestSandbox::create(index_id, doc_mapping_yaml, "{}", &["body"]).await?;
    let docs = vec![
        json!({"title": "snoopy", "body": "Snoopy is an anthropomorphic beagle[5] in the comic strip...", "url": "http://snoopy", "binary": "dGhpcyBpcyBhIHRlc3Qu"}),
        json!({"title": "beagle", "body": "The beagle is a breed of small scent hound, similar in appearance to the much larger foxhound.", "url": "http://beagle", "binary": "bWFkZSB5b3UgbG9vay4="}),
    ];
    test_sandbox.add_documents(docs.clone()).await?;
    let search_request = SearchRequest {
        index_id_patterns: vec![index_id.to_string()],
        query_ast: qast_json_helper("anthropomorphic", &["body"]),
        max_hits: 2,
        ..Default::default()
    };
    let single_node_result = single_node_search(
        search_request,
        test_sandbox.metastore(),
        test_sandbox.storage_resolver(),
    )
    .await?;
    assert_eq!(single_node_result.num_hits, 1);
    assert_eq!(single_node_result.hits.len(), 1);
    let hit_json: JsonValue = serde_json::from_str(&single_node_result.hits[0].json)?;
    let expected_json: JsonValue = json!({"title": "snoopy", "body": "Snoopy is an anthropomorphic beagle[5] in the comic strip...", "url": "http://snoopy", "binary": "dGhpcyBpcyBhIHRlc3Qu"});
    assert_json_include!(actual: hit_json, expected: expected_json);
    assert!(single_node_result.elapsed_time_micros > 10);
    assert!(single_node_result.elapsed_time_micros < 1_000_000);
    test_sandbox.assert_quit().await;
    Ok(())
}

#[tokio::test]
async fn test_single_node_termset() -> anyhow::Result<()> {
    let index_id = "single-node-termset-1";
    let doc_mapping_yaml = r#"
            field_mappings:
              - name: title
                type: text
              - name: body
                type: text
              - name: url
                type: text
              - name: binary
                type: bytes
        "#;
    let test_sandbox = TestSandbox::create(index_id, doc_mapping_yaml, "{}", &["body"]).await?;
    let docs = vec![
        json!({"title": "snoopy", "body": "Snoopy is an anthropomorphic beagle[5] in the comic strip...", "url": "http://snoopy", "binary": "dGhpcyBpcyBhIHRlc3Qu"}),
        json!({"title": "beagle", "body": "The beagle is a breed of small scent hound, similar in appearance to the much larger foxhound.", "url": "http://beagle", "binary": "bWFkZSB5b3UgbG9vay4="}),
    ];
    test_sandbox.add_documents(docs.clone()).await?;
    let search_request = SearchRequest {
        index_id_patterns: vec![index_id.to_string()],
        query_ast: qast_json_helper("title: IN [beagle]", &[]),
        start_timestamp: None,
        end_timestamp: None,
        max_hits: 2,
        start_offset: 0,
        ..Default::default()
    };
    let single_node_result = single_node_search(
        search_request,
        test_sandbox.metastore(),
        test_sandbox.storage_resolver(),
    )
    .await?;
    assert_eq!(single_node_result.num_hits, 1);
    assert_eq!(single_node_result.hits.len(), 1);
    let hit_json: JsonValue = serde_json::from_str(&single_node_result.hits[0].json)?;
    let expected_json: JsonValue = json!({"title": "beagle", "body": "The beagle is a breed of small scent hound, similar in appearance to the much larger foxhound.", "url": "http://beagle", "binary": "bWFkZSB5b3UgbG9vay4="});
    assert_json_include!(actual: hit_json, expected: expected_json);
    assert!(single_node_result.elapsed_time_micros > 10);
    assert!(single_node_result.elapsed_time_micros < 1_000_000);
    test_sandbox.assert_quit().await;
    Ok(())
}

#[tokio::test]
async fn test_single_search_with_snippet() -> anyhow::Result<()> {
    let index_id = "single-node-with-snippet";
    let doc_mapping_yaml = r#"
            field_mappings:
              - name: title
                type: text
              - name: body
                type: text
        "#;
    let test_sandbox = TestSandbox::create(index_id, doc_mapping_yaml, "{}", &["body"]).await?;
    let docs = vec![
        json!({"title": "snoopy", "body": "Snoopy is an anthropomorphic beagle in the comic strip."}),
        json!({"title": "beagle", "body": "The beagle is a breed of small scent hound."}),
        json!({"title": "lisa", "body": "Lisa is a character in `The Simpsons` animated tv series."}),
    ];
    test_sandbox.add_documents(docs.clone()).await?;
    let search_request = SearchRequest {
        index_id_patterns: vec![index_id.to_string()],
        query_ast: qast_json_helper("beagle", &["title", "body"]),
        snippet_fields: vec!["title".to_string(), "body".to_string()],
        max_hits: 2,
        ..Default::default()
    };
    let single_node_result = single_node_search(
        search_request,
        test_sandbox.metastore(),
        test_sandbox.storage_resolver(),
    )
    .await?;
    assert_eq!(single_node_result.num_hits, 2);
    assert_eq!(single_node_result.hits.len(), 2);

    let highlight_json: JsonValue =
        serde_json::from_str(single_node_result.hits[0].snippet.as_ref().unwrap())?;
    let expected_json: JsonValue = json!({
        "title": ["<b>beagle</b>"],
        "body": ["The <b>beagle</b> is a breed of small scent hound"]
    });

    assert_json_eq!(highlight_json, expected_json);
    let highlight_json: JsonValue =
        serde_json::from_str(single_node_result.hits[1].snippet.as_ref().unwrap())?;
    let expected_json: JsonValue = json!({"title": [], "body": ["Snoopy is an anthropomorphic <b>beagle</b> in the comic strip"]});
    assert_json_eq!(highlight_json, expected_json);

    test_sandbox.assert_quit().await;
    Ok(())
}

/// Search with "body" as default field and assert expected number of matches.
async fn search_and_check(
    test_sandbox: &TestSandbox,
    index_id: &str,
    query: &str,
    expected_num_match: u64,
) -> anyhow::Result<()> {
    let query_ast = qast_json_helper(query, &["body"]);
    let search_request = SearchRequest {
        index_id_patterns: vec![index_id.to_string()],
        query_ast,
        max_hits: 5,
        ..Default::default()
    };
    let single_node_result = single_node_search(
        search_request,
        test_sandbox.metastore(),
        test_sandbox.storage_resolver(),
    )
    .await?;
    assert_eq!(
        single_node_result.num_hits, expected_num_match,
        "query: {query}"
    );
    assert_eq!(
        single_node_result.hits.len(),
        expected_num_match as usize,
        "query: {query}"
    );
    Ok(())
}

#[tokio::test]
async fn test_slop_queries() {
    let index_id = "slop-query";
    let doc_mapping_yaml = r#"
            field_mappings:
              - name: title
                type: text
              - name: body
                type: text
                record: position
        "#;

    let test_sandbox = TestSandbox::create(index_id, doc_mapping_yaml, "{}", &["body"])
        .await
        .unwrap();
    let docs = vec![
        json!({"title": "one", "body": "a red bike"}),
        json!({"title": "two", "body": "a small blue bike"}),
        json!({"title": "three", "body": "a small, rusty, and yellow bike"}),
        json!({"title": "four", "body": "fred's small bike"}),
        json!({"title": "five", "body": "a tiny shelter"}),
    ];
    test_sandbox.add_documents(docs.clone()).await.unwrap();

    search_and_check(&test_sandbox, index_id, "\"small bird\"~2", 0)
        .await
        .unwrap();
    search_and_check(&test_sandbox, index_id, "\"red bike\"~2", 1)
        .await
        .unwrap();
    search_and_check(&test_sandbox, index_id, "\"small blue bike\"~3", 1)
        .await
        .unwrap();
    search_and_check(&test_sandbox, index_id, "\"small bike\"", 1)
        .await
        .unwrap();
    search_and_check(&test_sandbox, index_id, "\"small bike\"~1", 2)
        .await
        .unwrap();
    search_and_check(&test_sandbox, index_id, "\"small bike\"~2", 2)
        .await
        .unwrap();
    search_and_check(&test_sandbox, index_id, "\"small bike\"~3", 3)
        .await
        .unwrap();
    search_and_check(&test_sandbox, index_id, "\"tiny shelter\"~3", 1)
        .await
        .unwrap();
    test_sandbox.assert_quit().await;
}

#[tokio::test]
async fn test_multi_term_queries() {
    let index_id = "multi-term-query";
    let doc_mapping_yaml = r#"
            field_mappings:
              - name: title
                type: text
              - name: body
                type: text
                record: position
        "#;

    let test_sandbox = TestSandbox::create(index_id, doc_mapping_yaml, "{}", &["body"])
        .await
        .unwrap();
    let docs = vec![
        json!({"title": "one", "body": "a red bike"}),
        json!({"title": "two", "body": "a small blue bike"}),
        json!({"title": "three", "body": "a small, rusty, and yellow bike"}),
        json!({"title": "four", "body": "fred's small bike"}),
        json!({"title": "five", "body": "a tiny shelter"}),
    ];
    test_sandbox.add_documents(docs.clone()).await.unwrap();

    search_and_check(
        &test_sandbox,
        index_id,
        "IN [red blue green yellow pink black]",
        3,
    )
    .await
    .unwrap();

    search_and_check(&test_sandbox, index_id, "IN [aaaa]", 0)
        .await
        .unwrap();

    search_and_check(&test_sandbox, index_id, "IN [red]", 1)
        .await
        .unwrap();

    search_and_check(&test_sandbox, index_id, "IN [zzzz]", 0)
        .await
        .unwrap();

    search_and_check(
        &test_sandbox,
        index_id,
        "red OR blue OR green OR yellow OR pink OR black",
        3,
    )
    .await
    .unwrap();

    search_and_check(&test_sandbox, index_id, "red AND \"small bike\"", 0)
        .await
        .unwrap();

    search_and_check(&test_sandbox, index_id, "bike AND \"small bike\"", 1)
        .await
        .unwrap();

    test_sandbox.assert_quit().await;
}

#[tokio::test]
async fn test_single_node_several_splits() -> anyhow::Result<()> {
    let index_id = "single-node-several-splits";
    let doc_mapping_yaml = r#"
            tag_fields:
              - "owner"
            field_mappings:
              - name: title
                type: text
              - name: body
                type: text
              - name: url
                type: text
              - name: owner
                type: text
                tokenizer: 'raw'
        "#;
    let test_sandbox = TestSandbox::create(index_id, doc_mapping_yaml, "{}", &["body"]).await?;
    for _ in 0..10u32 {
        test_sandbox.add_documents(vec![
                json!({"title": "snoopy", "body": "Snoopy is an anthropomorphic beagle[5] in the comic strip...", "url": "http://snoopy"}),
                json!({"title": "beagle", "body": "The beagle is a breed of small scent hound, similar in appearance to the much larger foxhound.", "url": "http://beagle"}),
            ]).await?;
    }
    let query_ast = query_ast_from_user_text("beagle", None);
    let query_ast_json = serde_json::to_string(&query_ast).unwrap();
    let search_request = SearchRequest {
        index_id_patterns: vec![index_id.to_string()],
        query_ast: query_ast_json,
        max_hits: 6,
        ..Default::default()
    };
    let single_node_result = single_node_search(
        search_request,
        test_sandbox.metastore(),
        test_sandbox.storage_resolver(),
    )
    .await?;
    assert_eq!(single_node_result.num_hits, 20);
    assert_eq!(single_node_result.hits.len(), 6);
    assert!(&single_node_result.hits[0].json.contains("breed"));
    assert!(&single_node_result.hits[1].json.contains("Snoopy"));
    let hit_keys = single_node_result.hits.iter().flat_map(|hit| {
        hit.partial_hit
            .as_ref()
            .map(|partial_hit| (partial_hit.split_id.as_str(), partial_hit.doc_id as i32))
    });
    assert!(hit_keys.is_sorted_by(|left, right| left.cmp(right) == Ordering::Greater));
    assert!(single_node_result.elapsed_time_micros > 10);
    assert!(single_node_result.elapsed_time_micros < 1_000_000);
    test_sandbox.assert_quit().await;
    Ok(())
}

#[tokio::test]
async fn test_single_node_filtering() -> anyhow::Result<()> {
    let index_id = "single-node-filtering";
    let doc_mapping_yaml = r#"
            tag_fields:
              - owner
            field_mappings:
              - name: body
                type: text
              - name: ts
                type: datetime
                input_formats:
                    - "rfc3339"
                    - "unix_timestamp"
                fast: true
              - name: owner
                type: text
                tokenizer: raw
            timestamp_field: ts
            mode: lenient
        "#;
    let indexing_settings_json = r#"{}"#;
    let test_sandbox = TestSandbox::create(
        index_id,
        doc_mapping_yaml,
        indexing_settings_json,
        &["body"],
    )
    .await?;

    let mut docs = Vec::new();
    let start_timestamp = OffsetDateTime::now_utc().unix_timestamp();
    for i in 0..30 {
        let body = format!("info @ t:{}", i + 1);
        docs.push(json!({"body": body, "ts": start_timestamp + i + 1}));
    }
    test_sandbox.add_documents(docs).await?;

    let search_request = SearchRequest {
        index_id_patterns: vec![index_id.to_string()],
        query_ast: qast_json_helper("info", &["body"]),
        start_timestamp: Some(start_timestamp + 10),
        end_timestamp: Some(start_timestamp + 20),
        max_hits: 15,
        sort_fields: vec![SortField {
            field_name: "ts".to_string(),
            sort_order: SortOrder::Desc as i32,
            sort_datetime_format: None,
        }],
        ..Default::default()
    };
    let single_node_response = single_node_search(
        search_request,
        test_sandbox.metastore(),
        test_sandbox.storage_resolver(),
    )
    .await
    .unwrap();
    assert_eq!(single_node_response.num_hits, 10);
    assert_eq!(single_node_response.hits.len(), 10);
    assert!(&single_node_response.hits[0].json.contains("t:19"));
    assert!(&single_node_response.hits[9].json.contains("t:10"));

    // filter on time range [i64::MIN 20[ should only hit first 19 docs because of filtering
    let search_request = SearchRequest {
        index_id_patterns: vec![index_id.to_string()],
        query_ast: qast_json_helper("info", &["body"]),
        end_timestamp: Some(start_timestamp + 20),
        max_hits: 25,
        sort_fields: vec![SortField {
            field_name: "ts".to_string(),
            sort_order: SortOrder::Desc as i32,
            sort_datetime_format: None,
        }],
        ..Default::default()
    };
    let single_node_response = single_node_search(
        search_request,
        test_sandbox.metastore(),
        test_sandbox.storage_resolver(),
    )
    .await
    .unwrap();
    assert_eq!(single_node_response.num_hits, 19);
    assert_eq!(single_node_response.hits.len(), 19);
    assert!(&single_node_response.hits[0].json.contains("t:19"));
    assert!(&single_node_response.hits[18].json.contains("t:1"));

    // filter on tag, should return an error since no split is tagged
    let search_request = SearchRequest {
        index_id_patterns: vec![index_id.to_string()],
        query_ast: qast_json_helper("tag:foo AND info", &["body"]),
        max_hits: 25,
        sort_fields: vec![SortField {
            field_name: "ts".to_string(),
            sort_order: SortOrder::Desc as i32,
            sort_datetime_format: None,
        }],
        ..Default::default()
    };
    let single_node_response = single_node_search(
        search_request,
        test_sandbox.metastore(),
        test_sandbox.storage_resolver(),
    )
    .await;
    assert!(single_node_response.is_err());
    assert_eq!(
        single_node_response.err().map(|err| err.to_string()),
        Some("invalid query: field does not exist: `tag`".to_string())
    );
    test_sandbox.assert_quit().await;
    Ok(())
}

#[tokio::test]
async fn test_single_node_without_timestamp_with_query_start_timestamp_enabled()
-> anyhow::Result<()> {
    let index_id = "single-node-no-timestamp";
    let doc_mapping_yaml = r#"
            tag_fields:
              - owner
            field_mappings:
              - name: body
                type: text
              - name: owner
                type: text
                tokenizer: raw
        "#;
    let indexing_settings_json = r#"{}"#;
    let test_sandbox = TestSandbox::create(
        index_id,
        doc_mapping_yaml,
        indexing_settings_json,
        &["body"],
    )
    .await?;

    let mut docs = Vec::new();
    let start_timestamp = OffsetDateTime::now_utc().unix_timestamp();
    for i in 0..30 {
        let body = format!("info @ t:{}", i + 1);
        docs.push(json!({ "body": body }));
    }
    test_sandbox.add_documents(docs).await?;

    let search_request = SearchRequest {
        index_id_patterns: vec![index_id.to_string()],
        query_ast: qast_json_helper("info", &["body"]),
        start_timestamp: Some(start_timestamp + 10),
        end_timestamp: Some(start_timestamp + 20),
        max_hits: 15,
        ..Default::default()
    };
    let single_node_response = single_node_search(
        search_request,
        test_sandbox.metastore(),
        test_sandbox.storage_resolver(),
    )
    .await;

    assert!(single_node_response.is_err());
    assert_eq!(
        single_node_response.err().map(|err| err.to_string()),
        Some(
            "the timestamp field is not set in index: [\"single-node-no-timestamp\"] definition \
             but start-timestamp or end-timestamp are set in the query"
                .to_string()
        )
    );
    test_sandbox.assert_quit().await;
    Ok(())
}

async fn single_node_search_sort_by_field(
    sort_by_field: &str,
    fieldnorms_enabled: bool,
) -> anyhow::Result<()> {
    let index_id = "single-node-sorting-sort-by-".to_string()
        + sort_by_field
        + "fieldnorms-"
        + &fieldnorms_enabled.to_string();

    let doc_mapping_with_fieldnorms = r#"
            field_mappings:
              - name: description
                type: text
                fieldnorms: true
              - name: ts
                type: datetime
                fast: true
              - name: temperature
                type: i64
                fast: true
            timestamp_field: ts
            "#;

    let doc_mapping_without_fieldnorms = r#"
            field_mappings:
              - name: description
                type: text
              - name: ts
                type: datetime
                fast: true
              - name: temperature
                type: i64
                fast: true
            timestamp_field: ts
            "#;

    let doc_mapping_yaml = if fieldnorms_enabled {
        doc_mapping_with_fieldnorms
    } else {
        doc_mapping_without_fieldnorms
    };

    let indexing_settings_json = r#"{}"#;
    let test_sandbox = TestSandbox::create(
        &index_id,
        doc_mapping_yaml,
        indexing_settings_json,
        &["description"],
    )
    .await?;

    let mut docs = Vec::new();
    let start_timestamp = 72057595;
    for i in 0..30 {
        let timestamp = start_timestamp + (i + 1) as i64;
        let description = format!("city info-{timestamp}");
        docs.push(json!({"description": description, "ts": timestamp, "temperature": i+32}));
    }
    test_sandbox.add_documents(docs).await?;

    let search_request = SearchRequest {
        index_id_patterns: vec![index_id.to_string()],
        query_ast: qast_json_helper("city", &["description"]),
        max_hits: 15,
        sort_fields: vec![SortField {
            field_name: sort_by_field.to_string(),
            sort_order: SortOrder::Desc as i32,
            sort_datetime_format: None,
        }],
        ..Default::default()
    };

    match single_node_search(
        search_request,
        test_sandbox.metastore(),
        test_sandbox.storage_resolver(),
    )
    .await
    {
        Ok(single_node_response) => {
            assert_eq!(single_node_response.num_hits, 30);
            assert_eq!(single_node_response.hits.len(), 15);
            assert!(
                single_node_response.hits.windows(2).all(|hits| hits[0]
                    .partial_hit
                    .as_ref()
                    .unwrap()
                    .sort_value
                    >= hits[1].partial_hit.as_ref().unwrap().sort_value)
            );
            test_sandbox.assert_quit().await;
            Ok(())
        }
        Err(err) => {
            test_sandbox.assert_quit().await;
            Err(anyhow::Error::from(err))
        }
    }
}

#[tokio::test]
async fn test_single_node_sorting_with_query_fieldnorms_enabled() -> anyhow::Result<()> {
    single_node_search_sort_by_field("_score", true).await
}

#[tokio::test]
async fn test_single_node_sorting_with_query_fieldnorms_disabled() -> anyhow::Result<()> {
    single_node_search_sort_by_field("temperature", false).await
}

#[tokio::test]
async fn test_sort_bm25() {
    let index_id = "sort_by_bm25".to_string();
    let doc_mapping_yaml = r#"
            field_mappings:
              - name: title
                type: text
                record: freq
                fieldnorms: true
              - name: body
                type: text
                record: freq
                fieldnorms: true
              - name: nofreq
                type: text
                record: basic
                fieldnorms: true
              - name: nofreq_nofieldnorms
                type: text
                fieldnorms: false
            "#;
    let default_search_fields = &["title", "body", "nofreq", "nofreq_nofieldnorms"];
    let test_sandbox = TestSandbox::create(
        &index_id,
        doc_mapping_yaml,
        "{}",
        &default_search_fields[..],
    )
    .await
    .unwrap();
    let docs = vec![
        json!({"title": "one pad", "nofreq": "two pad"}), // 0
        json!({"title": "one", "nofreq": "two"}),         // 1
        json!({"title": "one one", "nofreq": "two two"}), // 2
    ];
    test_sandbox.add_documents(docs).await.unwrap();
    let search_hits = |query: &str| {
        let query_ast_json = serde_json::to_string(&query_ast_from_user_text(query, None)).unwrap();
        let search_request = SearchRequest {
            index_id_patterns: vec![index_id.to_string()],
            query_ast: query_ast_json,
            max_hits: 1_000,
            sort_fields: vec![SortField {
                field_name: "_score".to_string(),
                sort_order: SortOrder::Desc as i32,
                sort_datetime_format: None,
            }],
            ..Default::default()
        };
        let metastore = test_sandbox.metastore();
        let storage_resolver = test_sandbox.storage_resolver();
        async move {
            single_node_search(search_request, metastore, storage_resolver)
                .await
                .unwrap()
                .hits
                .into_iter()
                .map(|hit| {
                    let partial_hit = hit.partial_hit.unwrap();
                    let Some(SortByValue {
                        sort_value: Some(SortValue::F64(score)),
                    }) = partial_hit.sort_value
                    else {
                        panic!()
                    };
                    (score as f32, partial_hit.doc_id)
                })
                .collect()
        }
    };
    {
        let hits: Vec<(f32, u32)> = search_hits("title:one").await;
        assert_eq!(
            &hits[..],
            &[(0.1738279, 2), (0.15965714, 1), (0.12343242, 0)]
        );
    }
    {
        let hits: Vec<(f32, u32)> = search_hits("nofreq:two").await;
        assert_eq!(
            &hits[..],
            &[(0.15965714, 1), (0.12343242, 2), (0.12343242, 0)]
        );
    }
    {
        let hits: Vec<(f32, u32)> = search_hits("title:one nofreq:two").await;
        assert_eq!(
            &hits[..],
            &[(0.31931427, 1), (0.2972603, 2), (0.24686484, 0)]
        );
    }
    test_sandbox.assert_quit().await;
}

#[tokio::test]
async fn test_sort_by_static_and_dynamic_field() {
    let index_id = "sort_by_dynamic_field".to_string();
    // In this test, we will try sorting docs by several fields.
    // - static_i64
    // - static_u64
    // - dynamic_i64
    // - dynamic_u64
    let doc_mapping_yaml = r#"
            mode: dynamic
            field_mappings:
              - name: static_u64
                type: u64
                fast: true
              - name: static_i64
                type: i64
                fast: true
            dynamic_mapping:
                fast: true
                stored: true
            "#;
    let test_sandbox = TestSandbox::create(&index_id, doc_mapping_yaml, "{}", &[])
        .await
        .unwrap();
    let docs = vec![
        // 0
        json!({"static_u64": 3u64, "dynamic_u64": 3u64, "static_i64": 0i64, "dynamic_i64": 0i64}),
        // 1
        json!({"static_u64": 2u64, "dynamic_u64": 2u64, "static_i64": -1i64, "dynamic_i64": -1i64}),
        // 2
        json!({}),
        // 3
        json!({"static_u64": 4u64, "dynamic_u64": (i64::MAX as u64) + 1, "static_i64": 1i64, "dynamic_i64": 1i64}),
    ];
    test_sandbox.add_documents(docs).await.unwrap();
    let search_hits = |sort_field: &str, order: SortOrder| {
        let query_ast_json = serde_json::to_string(&QueryAst::MatchAll).unwrap();
        let search_request = SearchRequest {
            index_id_patterns: vec![index_id.to_string()],
            query_ast: query_ast_json,
            max_hits: 1_000,
            sort_fields: vec![SortField {
                field_name: sort_field.to_string(),
                sort_order: order as i32,
                sort_datetime_format: None,
            }],
            ..Default::default()
        };
        let metastore = test_sandbox.metastore();
        let storage_resolver = test_sandbox.storage_resolver();
        async move {
            let search_resp = single_node_search(search_request, metastore, storage_resolver)
                .await
                .unwrap();
            assert_eq!(search_resp.num_hits, 4);
            search_resp
                .hits
                .into_iter()
                .map(|hit| {
                    let partial_hit = hit.partial_hit.unwrap();
                    partial_hit.doc_id
                })
                .collect::<Vec<u32>>()
        }
    };
    {
        let ordered_docs: Vec<u32> = search_hits("static_u64", SortOrder::Desc).await;
        assert_eq!(&ordered_docs[..], &[3, 0, 1, 2]);
    }
    {
        let ordered_docs: Vec<u32> = search_hits("static_u64", SortOrder::Asc).await;
        assert_eq!(&ordered_docs[..], &[1, 0, 3, 2]);
    }
    {
        let ordered_docs: Vec<u32> = search_hits("static_i64", SortOrder::Desc).await;
        assert_eq!(&ordered_docs[..], &[3, 0, 1, 2]);
    }
    {
        let ordered_docs: Vec<u32> = search_hits("static_i64", SortOrder::Asc).await;
        assert_eq!(&ordered_docs[..], &[1, 0, 3, 2]);
    }
    {
        let ordered_docs: Vec<u32> = search_hits("dynamic_u64", SortOrder::Desc).await;
        assert_eq!(&ordered_docs[..], &[3, 0, 1, 2]);
    }
    {
        let ordered_docs: Vec<u32> = search_hits("dynamic_u64", SortOrder::Asc).await;
        assert_eq!(&ordered_docs[..], &[1, 0, 3, 2]);
    }
    {
        let ordered_docs: Vec<u32> = search_hits("dynamic_i64", SortOrder::Desc).await;
        assert_eq!(&ordered_docs[..], &[3, 0, 1, 2]);
    }
    {
        let ordered_docs: Vec<u32> = search_hits("dynamic_i64", SortOrder::Asc).await;
        assert_eq!(&ordered_docs[..], &[1, 0, 3, 2]);
    }
    test_sandbox.assert_quit().await;
}

#[tokio::test]
async fn test_sort_by_2_field() {
    let index_id = "sort_by_dynamic_field".to_string();
    // In this test, we will try sorting docs by several fields.
    // - static_u64
    // - dynamic_u64
    let doc_mapping_yaml = r#"
            mode: dynamic
            field_mappings:
              - name: static_u64
                type: u64
                fast: true
            dynamic_mapping:
                fast: true
                stored: true
            "#;
    let test_sandbox = TestSandbox::create(&index_id, doc_mapping_yaml, "{}", &[])
        .await
        .unwrap();
    let docs = vec![
        // 0
        json!({"static_u64": 3u64, "dynamic_u64": 3u64}),
        // 1
        json!({"static_u64": 3u64, "dynamic_u64": 2u64}),
        // 2
        json!({}),
        // 3
        json!({"dynamic_u64": 2u64}),
        // 4
        json!({"static_u64": 4u64, "dynamic_u64": (i64::MAX as u64) + 1}),
    ];
    test_sandbox.add_documents(docs).await.unwrap();
    let search_hits =
        |sort_field1: &str, order1: SortOrder, sort_field2: &str, order2: SortOrder| {
            let query_ast_json = serde_json::to_string(&QueryAst::MatchAll).unwrap();
            let search_request = SearchRequest {
                index_id_patterns: vec![index_id.to_string()],
                query_ast: query_ast_json,
                max_hits: 1_000,
                sort_fields: vec![
                    SortField {
                        field_name: sort_field1.to_string(),
                        sort_order: order1 as i32,
                        sort_datetime_format: None,
                    },
                    SortField {
                        field_name: sort_field2.to_string(),
                        sort_order: order2 as i32,
                        sort_datetime_format: None,
                    },
                ],
                ..Default::default()
            };
            let metastore = test_sandbox.metastore();
            let storage_resolver = test_sandbox.storage_resolver();
            async move {
                let search_resp = single_node_search(search_request, metastore, storage_resolver)
                    .await
                    .unwrap();
                assert_eq!(search_resp.num_hits, 5);
                search_resp
                    .hits
                    .into_iter()
                    .map(|hit| {
                        let partial_hit = hit.partial_hit.unwrap();
                        partial_hit.doc_id
                    })
                    .collect::<Vec<u32>>()
            }
        };
    {
        let ordered_docs: Vec<u32> = search_hits(
            "static_u64",
            SortOrder::Desc,
            "dynamic_u64",
            SortOrder::Desc,
        )
        .await;
        assert_eq!(&ordered_docs[..], &[4, 0, 1, 3, 2]);
    }
    {
        let ordered_docs: Vec<u32> =
            search_hits("static_u64", SortOrder::Desc, "dynamic_u64", SortOrder::Asc).await;
        assert_eq!(&ordered_docs[..], &[4, 1, 0, 3, 2]);
    }
    {
        let ordered_docs: Vec<u32> =
            search_hits("static_u64", SortOrder::Asc, "dynamic_u64", SortOrder::Desc).await;
        assert_eq!(&ordered_docs[..], &[0, 1, 4, 3, 2]);
    }
    {
        let ordered_docs: Vec<u32> =
            search_hits("static_u64", SortOrder::Asc, "dynamic_u64", SortOrder::Asc).await;
        assert_eq!(&ordered_docs[..], &[1, 0, 4, 3, 2]);
    }
    test_sandbox.assert_quit().await;
}

#[tokio::test]
async fn test_sort_by_text() {
    let index_id = "single-node-invalid-sorting";
    let doc_mapping_yaml = r#"
            field_mappings:
              - name: description
                type: text
                fast: true
              - name: temperature
                type: i64
        "#;
    let test_sandbox = TestSandbox::create(index_id, doc_mapping_yaml, "{}", &["description"])
        .await
        .unwrap();

    let mut docs = Vec::new();
    for i in 0..30 {
        let description = format!("city info-{:02}", i + 1);
        docs.push(json!({"description": description, "ts": i+1, "temperature": i+32}));
    }
    test_sandbox.add_documents(docs).await.unwrap();

    let search_request = SearchRequest {
        index_id_patterns: vec![index_id.to_string()],
        query_ast: qast_json_helper("city", &["description"]),
        max_hits: 15,
        sort_fields: vec![SortField {
            field_name: "description".to_string(),
            sort_order: SortOrder::Desc as i32,
            sort_datetime_format: None,
        }],
        ..Default::default()
    };
    let single_node_response = single_node_search(
        search_request,
        test_sandbox.metastore(),
        test_sandbox.storage_resolver(),
    )
    .await
    .unwrap();

    assert_eq!(single_node_response.num_hits, 30);
    assert_eq!(single_node_response.hits.len(), 15);
    assert!(single_node_response.hits.windows(2).all(|hits| {
        let hit0: JsonValue = serde_json::from_str(&hits[0].json).unwrap();
        let hit1: JsonValue = serde_json::from_str(&hits[1].json).unwrap();
        hit0["description"].as_str().unwrap() >= hit1["description"].as_str().unwrap()
    }));
    assert!(single_node_response.hits[0].json.contains("city info-30"));
    assert!(single_node_response.hits[14].json.contains("city info-16"));

    test_sandbox.assert_quit().await;
}

#[tokio::test]
async fn test_single_node_split_pruning_by_tags() -> anyhow::Result<()> {
    let doc_mapping_yaml = r#"
            tag_fields:
              - owner
            field_mappings:
              - name: owner
                type: text
                tokenizer: raw
        "#;
    let index_id = "single-node-pruning-by-tags";
    let test_sandbox = TestSandbox::create(index_id, doc_mapping_yaml, "{}", &[]).await?;
    let index_uid = test_sandbox.index_uid();

    let owners = ["paul", "adrien"];
    for owner in owners {
        let mut docs = Vec::new();
        for i in 0..10 {
            docs.push(json!({"body": format!("content num #{}", i + 1), "owner": owner}));
        }
        test_sandbox.add_documents(docs).await?;
    }

    let query_ast: QueryAst = qast_helper("owner:francois", &[]);
    let tag_fields: BTreeSet<String> = [String::from("owner")].into_iter().collect();

    let selected_splits = list_relevant_splits(
        vec![index_uid.clone()],
        None,
        None,
        extract_tags_from_query(query_ast.clone(), Some(&tag_fields)),
        &mut test_sandbox.metastore(),
    )
    .await?;
    assert!(selected_splits.is_empty());
    let selected_splits = list_relevant_splits(
        vec![index_uid.clone()],
        None,
        None,
        extract_tags_from_query(query_ast, Some(&BTreeSet::new())),
        &mut test_sandbox.metastore(),
    )
    .await?;
    assert_eq!(selected_splits.len(), 2);

    let query_ast: QueryAst = qast_helper("", &[]);

    let selected_splits = list_relevant_splits(
        vec![index_uid.clone()],
        None,
        None,
        extract_tags_from_query(query_ast.clone(), Some(&tag_fields)),
        &mut test_sandbox.metastore(),
    )
    .await?;
    assert_eq!(selected_splits.len(), 2);

    let selected_splits = list_relevant_splits(
        vec![index_uid.clone()],
        None,
        None,
        extract_tags_from_query(query_ast, Some(&BTreeSet::new())),
        &mut test_sandbox.metastore(),
    )
    .await?;
    assert_eq!(selected_splits.len(), 2);

    let query_ast: QueryAst = qast_helper("owner:francois OR owner:paul OR owner:adrien", &[]);

    let selected_splits = list_relevant_splits(
        vec![index_uid.clone()],
        None,
        None,
        extract_tags_from_query(query_ast, Some(&tag_fields)),
        &mut test_sandbox.metastore(),
    )
    .await?;
    assert_eq!(selected_splits.len(), 2);
    let split_tags: BTreeSet<String> = selected_splits
        .iter()
        .flat_map(|split| split.tags.clone())
        .collect();
    assert_eq!(
        split_tags
            .iter()
            .map(|tag| tag.as_str())
            .collect::<Vec<&str>>(),
        vec!["owner!", "owner:adrien", "owner:paul"]
    );

    // Patterns can't be matched against tags, so they must not prune any split.
    for query in ["owner:pa*", "owner:\"pa\"*"] {
        let query_ast: QueryAst = qast_helper(query, &[]);
        let selected_splits = list_relevant_splits(
            vec![index_uid.clone()],
            None,
            None,
            extract_tags_from_query(query_ast, Some(&tag_fields)),
            &mut test_sandbox.metastore(),
        )
        .await?;
        assert_eq!(selected_splits.len(), 2, "{query}");
    }
    test_sandbox.assert_quit().await;
    Ok(())
}

async fn test_search_util(test_sandbox: &TestSandbox, query: &str) -> Vec<u32> {
    let splits = test_sandbox
        .metastore()
        .list_splits(ListSplitsRequest::try_from_index_uid(test_sandbox.index_uid()).unwrap())
        .await
        .unwrap()
        .collect_splits()
        .await
        .unwrap();
    let splits_offsets: Vec<_> = splits
        .into_iter()
        .map(|split| extract_split_and_footer_offsets(&split.split_metadata))
        .collect();
    let request = Arc::new(SearchRequest {
        index_id_patterns: vec![test_sandbox.index_uid().index_id.to_string()],
        query_ast: qast_json_helper(query, &[]),
        max_hits: 100,
        ..Default::default()
    });
    let searcher_context: Arc<SearcherContext> =
        Arc::new(SearcherContext::new(SearcherConfig::default(), None, None));

    let agg_limits = searcher_context.get_aggregation_limits();

    let search_response = single_doc_mapping_leaf_search(
        searcher_context,
        request,
        test_sandbox.storage(),
        splits_offsets,
        test_sandbox.doc_mapper(),
        agg_limits,
        1.0,
        QueryRemainingCost::new(0),
        None,
    )
    .await
    .unwrap();

    search_response
        .partial_hits
        .into_iter()
        .map(|partial_hit| partial_hit.doc_id)
        .collect::<Vec<u32>>()
}

/// Returns the tag advisor counters of a field.
fn tag_advisor_counts(field: &str) -> crate::tag_advisor::FieldCounts {
    let get = |counter_vec: &quickwit_common::metrics::IntCounterVec<1>| {
        counter_vec.with_label_values([field]).get()
    };
    crate::tag_advisor::FieldCounts {
        queries: get(&SEARCH_METRICS.tag_advisor_queries_total),
        evaluated_splits: get(&SEARCH_METRICS.tag_advisor_evaluated_splits_total),
        prunable_splits: get(&SEARCH_METRICS.tag_advisor_prunable_splits_total),
        untaggable_splits: get(&SEARCH_METRICS.tag_advisor_untaggable_splits_total),
        unevaluated_splits: get(&SEARCH_METRICS.tag_advisor_unevaluated_splits_total),
    }
}

/// Runs a leaf search on all the splits of the sandbox with a tag advisor evaluating
/// `json_paths`, and returns how much it increased the counters of `field`. The metrics are
/// global and labeled by field only: no other test exports counts for the fields of these tests.
async fn leaf_tag_advisor_counts(
    test_sandbox: &TestSandbox,
    searcher_context: &Arc<SearcherContext>,
    query: &str,
    field: &str,
    json_paths: &[&str],
) -> crate::tag_advisor::FieldCounts {
    let splits = test_sandbox
        .metastore()
        .list_splits(ListSplitsRequest::try_from_index_uid(test_sandbox.index_uid()).unwrap())
        .await
        .unwrap()
        .collect_splits()
        .await
        .unwrap();
    let splits_offsets: Vec<_> = splits
        .into_iter()
        .map(|split| extract_split_and_footer_offsets(&split.split_metadata))
        .collect();
    let query_ast = qast_helper(query, &[]);
    let request = Arc::new(SearchRequest {
        index_id_patterns: vec![test_sandbox.index_uid().index_id.to_string()],
        query_ast: serde_json::to_string(&query_ast).unwrap(),
        max_hits: 100,
        ..Default::default()
    });
    let doc_mapper = test_sandbox.doc_mapper();
    let json_paths = json_paths
        .iter()
        .map(|json_path| json_path.to_string())
        .collect();
    let tag_advisor = crate::tag_advisor::LeafTagAdvisor::new(
        &doc_mapper,
        &query_ast,
        &json_paths,
        splits_offsets.len(),
    )
    .unwrap();
    let counts_before = tag_advisor_counts(field);
    let agg_limits = searcher_context.get_aggregation_limits();
    single_doc_mapping_leaf_search(
        searcher_context.clone(),
        request,
        test_sandbox.storage(),
        splits_offsets,
        doc_mapper,
        agg_limits,
        1.0,
        QueryRemainingCost::new(0),
        Some(tag_advisor),
    )
    .await
    .unwrap();

    let counts_after = tag_advisor_counts(field);
    crate::tag_advisor::FieldCounts {
        queries: counts_after.queries - counts_before.queries,
        evaluated_splits: counts_after.evaluated_splits - counts_before.evaluated_splits,
        prunable_splits: counts_after.prunable_splits - counts_before.prunable_splits,
        untaggable_splits: counts_after.untaggable_splits - counts_before.untaggable_splits,
        unevaluated_splits: counts_after.unevaluated_splits - counts_before.unevaluated_splits,
    }
}

#[tokio::test]
async fn test_leaf_tag_advisor_on_splits() -> anyhow::Result<()> {
    let doc_mapping_yaml = r#"
            field_mappings:
              - name: kind
                type: text
                tokenizer: raw
              - name: body
                type: text
        "#;
    let test_sandbox =
        TestSandbox::create("leaf-tag-advisor-on-splits", doc_mapping_yaml, "{}", &[]).await?;
    for kind in ["alert", "event", "incident"] {
        let docs: Vec<JsonValue> = (0..5)
            .map(|i| json!({"kind": kind, "body": format!("doc {i}")}))
            .collect();
        test_sandbox.add_documents(docs).await?;
    }
    // A split with more distinct values than a tag field can record: the packager limit is 6 in
    // tests.
    let docs: Vec<JsonValue> = (0..10)
        .map(|i| json!({"kind": format!("kind-{i}")}))
        .collect();
    test_sandbox.add_documents(docs).await?;

    let new_searcher_context =
        || Arc::new(SearcherContext::new(SearcherConfig::default(), None, None));

    // A single term, warmed up on its own.
    let searcher_context = new_searcher_context();
    assert_eq!(
        leaf_tag_advisor_counts(&test_sandbox, &searcher_context, "kind:alert", "kind", &[]).await,
        crate::tag_advisor::FieldCounts {
            queries: 0,
            evaluated_splits: 4,
            prunable_splits: 2,
            untaggable_splits: 1,
            unevaluated_splits: 0,
        }
    );
    // The same request again is answered from the leaf cache: no split is evaluated.
    assert_eq!(
        leaf_tag_advisor_counts(&test_sandbox, &searcher_context, "kind:alert", "kind", &[]).await,
        crate::tag_advisor::FieldCounts {
            queries: 0,
            evaluated_splits: 0,
            prunable_splits: 0,
            untaggable_splits: 0,
            unevaluated_splits: 4,
        }
    );
    // Three terms, warmed up as a term set automaton.
    assert_eq!(
        leaf_tag_advisor_counts(
            &test_sandbox,
            &new_searcher_context(),
            "kind: IN [alert event other]",
            "kind",
            &[],
        )
        .await,
        crate::tag_advisor::FieldCounts {
            queries: 0,
            evaluated_splits: 4,
            prunable_splits: 1,
            untaggable_splits: 1,
            unevaluated_splits: 0,
        }
    );
    // The field is required next to a clause on another field.
    assert_eq!(
        leaf_tag_advisor_counts(
            &test_sandbox,
            &new_searcher_context(),
            "kind:incident AND body:doc",
            "kind",
            &[],
        )
        .await,
        crate::tag_advisor::FieldCounts {
            queries: 0,
            evaluated_splits: 4,
            prunable_splits: 2,
            untaggable_splits: 1,
            unevaluated_splits: 0,
        }
    );
    test_sandbox.assert_quit().await;
    Ok(())
}

#[tokio::test]
async fn test_leaf_tag_advisor_on_json_paths() -> anyhow::Result<()> {
    let doc_mapping_yaml = r#"
            field_mappings:
              - name: body
                type: text
            mode: dynamic
            dynamic_mapping:
                tokenizer: raw
                expand_dots: true
        "#;
    let test_sandbox = TestSandbox::create(
        "leaf-tag-advisor-on-json-paths",
        doc_mapping_yaml,
        "{}",
        &[],
    )
    .await?;
    for service in ["api", "web", "db"] {
        // Other paths with many values share the term dictionary of the dynamic field.
        let docs: Vec<JsonValue> = (0..20)
            .map(|i| {
                json!({
                    "source": {"service": service, "code": 4624},
                    "trace_id": format!("{service}-{i}"),
                    "body": "doc",
                })
            })
            .collect();
        test_sandbox.add_documents(docs).await?;
    }
    // A split with more distinct values than a tag field can record: the packager limit is 6 in
    // tests.
    let docs: Vec<JsonValue> = (0..10)
        .map(|i| json!({"source": {"service": format!("service-{i}"), "code": i}}))
        .collect();
    test_sandbox.add_documents(docs).await?;

    let new_searcher_context =
        || Arc::new(SearcherContext::new(SearcherConfig::default(), None, None));
    let json_paths = ["source.service", "source.code"];

    assert_eq!(
        leaf_tag_advisor_counts(
            &test_sandbox,
            &new_searcher_context(),
            "source.service:api",
            "source.service",
            &json_paths,
        )
        .await,
        crate::tag_advisor::FieldCounts {
            queries: 0,
            evaluated_splits: 4,
            prunable_splits: 2,
            untaggable_splits: 1,
            unevaluated_splits: 0,
        }
    );
    assert_eq!(
        leaf_tag_advisor_counts(
            &test_sandbox,
            &new_searcher_context(),
            "source.service: IN [api web other] AND body:doc",
            "source.service",
            &json_paths,
        )
        .await,
        crate::tag_advisor::FieldCounts {
            queries: 0,
            evaluated_splits: 4,
            prunable_splits: 1,
            untaggable_splits: 1,
            unevaluated_splits: 0,
        }
    );
    // Numbers are indexed as numbers in the dynamic field and looked up as such by the query.
    assert_eq!(
        leaf_tag_advisor_counts(
            &test_sandbox,
            &new_searcher_context(),
            "source.code:4624",
            "source.code",
            &json_paths,
        )
        .await,
        crate::tag_advisor::FieldCounts {
            queries: 0,
            evaluated_splits: 4,
            prunable_splits: 0,
            untaggable_splits: 1,
            unevaluated_splits: 0,
        }
    );
    // A path that is not listed is not evaluated.
    assert_eq!(
        leaf_tag_advisor_counts(
            &test_sandbox,
            &new_searcher_context(),
            "source.service:api AND trace_id:api-1",
            "trace_id",
            &json_paths,
        )
        .await,
        crate::tag_advisor::FieldCounts::default()
    );
    test_sandbox.assert_quit().await;
    Ok(())
}

#[tokio::test]
async fn test_search_dynamic_mode() -> anyhow::Result<()> {
    let doc_mapping_yaml = r#"
            field_mappings:
              - name: body
                type: text
                tokenizer: default
                indexed: true
            mode: dynamic
            dynamic_mapping:
                tokenizer: raw
        "#;
    let test_sandbox = TestSandbox::create("search_dynamic_mode", doc_mapping_yaml, "{}", &[])
        .await
        .unwrap();
    let docs = vec![
        json!({"body": "hello happy tax payer"}),
        json!({"body": "hello"}),
        json!({"body_dynamic": "hello happy tax payer"}),
        json!({"body_dynamic": "hello"}),
    ];
    test_sandbox.add_documents(docs).await.unwrap();
    {
        let docs = test_search_util(&test_sandbox, "body:hello").await;
        assert_eq!(&docs[..], &[1u32, 0u32]);
    }
    {
        let docs = test_search_util(&test_sandbox, "body_dynamic:hello").await;
        assert_eq!(&docs[..], &[3u32]); // 1 is not matched due to the raw tokenizer
    }
    test_sandbox.assert_quit().await;
    Ok(())
}

/// Returns the sorted `id`s of the documents matching the query.
async fn search_ids(test_sandbox: &TestSandbox, query_ast: QueryAst) -> Vec<u64> {
    let search_request = SearchRequest {
        index_id_patterns: vec![test_sandbox.index_uid().index_id.to_string()],
        query_ast: serde_json::to_string(&query_ast).unwrap(),
        max_hits: 100,
        ..Default::default()
    };
    let search_response = single_node_search(
        search_request,
        test_sandbox.metastore(),
        test_sandbox.storage_resolver(),
    )
    .await
    .unwrap();
    let mut ids: Vec<u64> = search_response
        .hits
        .iter()
        .map(|hit| {
            let doc: JsonValue = serde_json::from_str(&hit.json).unwrap();
            doc["id"].as_u64().unwrap()
        })
        .collect();
    ids.sort_unstable();
    ids
}

#[tokio::test]
async fn test_search_wildcard_matches_numbers_of_dynamic_fields() -> anyhow::Result<()> {
    // The dynamic mapping of the Sekoia event indices.
    let doc_mapping_yaml = r#"
            field_mappings: []
            mode: dynamic
            dynamic_mapping:
                indexed: true
                stored: true
                tokenizer: raw
                expand_dots: true
                fast:
                    normalizer: raw
        "#;
    let test_sandbox = TestSandbox::create(
        "search_wildcard_dynamic_numbers",
        doc_mapping_yaml,
        "{}",
        &[],
    )
    .await?;
    // Numbers in one split, text in another.
    test_sandbox
        .add_documents(vec![
            json!({"id": 1, "http": {"status": 200}}),
            json!({"id": 2, "http": {"status": 404}}),
            json!({"id": 3, "http": {"status": 200.5}}),
            json!({"id": 4, "http": {"status": u64::MAX}}),
            json!({"id": 5, "http": {"status": -12}}),
            json!({"id": 6, "http": {"status": 2}}),
        ])
        .await?;
    test_sandbox
        .add_documents(vec![
            json!({"id": 7, "http": {"status": "200"}}),
            json!({"id": 8, "http": {"status": "2ab"}}),
            json!({"id": 9, "http": {"other": 200}}),
        ])
        .await?;

    let wildcard = |value: &str| {
        QueryAst::Wildcard(quickwit_query::query_ast::WildcardQuery {
            field: "http.status".to_string(),
            value: value.to_string(),
            lenient: false,
            case_insensitive: false,
        })
    };
    for (value, expected_ids) in [
        ("2??", vec![1, 7, 8]),
        ("2*", vec![1, 6, 7, 8]),
        ("*04", vec![2]),
        ("4?4", vec![2]),
        ("-1?", vec![5]),
        ("1844674407370955161?", vec![4]),
        ("2?b", vec![8]),
        ("3*", vec![]),
    ] {
        assert_eq!(
            search_ids(&test_sandbox, wildcard(value)).await,
            expected_ids,
            "http.status: {value}"
        );
    }
    // Through the query language.
    let query_ast = query_ast_from_user_text("http.status:2*", None)
        .parse_user_query(&[])
        .unwrap();
    assert_eq!(search_ids(&test_sandbox, query_ast).await, vec![1, 6, 7, 8]);
    test_sandbox.assert_quit().await;
    Ok(())
}

#[tokio::test]
async fn test_search_dynamic_mode_expand_dots() -> anyhow::Result<()> {
    let doc_mapping_yaml = r#"
            field_mappings: []
            mode: dynamic
            #dynamic_mapping:
            #  expand_dots: true -- that's the default value.
        "#;
    let test_sandbox = TestSandbox::create(
        "search_dynamic_mode_expand_dots",
        doc_mapping_yaml,
        "{}",
        &[],
    )
    .await
    .unwrap();
    let docs = vec![json!({"k8s.component.name": "quickwit"})];
    test_sandbox.add_documents(docs).await.unwrap();
    {
        let docs = test_search_util(&test_sandbox, "k8s.component.name:quickwit").await;
        assert_eq!(&docs[..], &[0u32]);
    }
    {
        let docs = test_search_util(&test_sandbox, r"k8s\.component\.name:quickwit").await;
        assert_eq!(&docs[..], &[0u32]);
    }
    test_sandbox.assert_quit().await;
    Ok(())
}

#[tokio::test]
async fn test_search_dynamic_mode_do_not_expand_dots() -> anyhow::Result<()> {
    let doc_mapping_yaml = r#"
            field_mappings: []
            mode: dynamic
            dynamic_mapping:
                expand_dots: false
        "#;
    let test_sandbox = TestSandbox::create(
        "search_dynamic_mode_not_expand_dots",
        doc_mapping_yaml,
        "{}",
        &[],
    )
    .await
    .unwrap();
    let docs = vec![json!({"k8s.component.name": "quickwit"})];
    test_sandbox.add_documents(docs).await.unwrap();
    {
        let docs = test_search_util(&test_sandbox, r"k8s\.component\.name:quickwit").await;
        assert_eq!(&docs[..], &[0u32]);
    }
    {
        let docs = test_search_util(&test_sandbox, r#"k8s.component.name:quickwit"#).await;
        assert!(docs.is_empty());
    }
    test_sandbox.assert_quit().await;
    Ok(())
}

fn json_to_named_field_doc(doc_json: JsonValue) -> NamedFieldDocument {
    assert!(doc_json.is_object());
    let mut doc_map: BTreeMap<String, Vec<TantivyValue>> = BTreeMap::new();
    for (key, value) in doc_json.as_object().unwrap().clone() {
        doc_map.insert(key, json_value_to_tantivy_value(value));
    }
    NamedFieldDocument(doc_map)
}

fn json_value_to_tantivy_value(value: JsonValue) -> Vec<TantivyValue> {
    match value {
        JsonValue::Bool(val) => vec![TantivyValue::Bool(val)],
        JsonValue::String(val) => vec![TantivyValue::Str(val)],
        JsonValue::Array(values) => values
            .into_iter()
            .flat_map(json_value_to_tantivy_value)
            .collect(),
        JsonValue::Object(object) => {
            vec![TantivyValue::Object(
                object
                    .into_iter()
                    .map(|(key, val)| (key, TantivyValue::from(val)))
                    .collect(),
            )]
        }
        JsonValue::Null => Vec::new(),
        value => vec![value.into()],
    }
}

#[track_caller]
fn test_convert_leaf_hit_aux(
    default_doc_mapper_json: JsonValue,
    document_json: JsonValue,
    expected_hit_json: JsonValue,
) {
    let default_doc_mapper: DocMapper = serde_json::from_value(default_doc_mapper_json).unwrap();
    let named_field_doc = json_to_named_field_doc(document_json);
    let hit_json_str =
        convert_document_to_json_string(named_field_doc, &default_doc_mapper).unwrap();
    let hit_json: JsonValue = serde_json::from_str(&hit_json_str).unwrap();
    assert_eq!(hit_json, expected_hit_json);
}

#[test]
fn test_convert_leaf_hit_multiple_cardinality() {
    test_convert_leaf_hit_aux(
        json!({
            "field_mappings": [
                { "name": "body", "type": "array<text>" }
            ],
            "mode": "lenient"
        }),
        json!({ "body": ["hello", "happy"] }),
        json!({ "body": ["hello", "happy"] }),
    );
}

#[test]
fn test_convert_leaf_hit_simple_cardinality() {
    test_convert_leaf_hit_aux(
        json!({
            "field_mappings": [
                { "name": "body", "type": "text" }
            ],
            "mode": "lenient"
        }),
        json!({ "body": ["hello", "happy"] }),
        json!({ "body": "hello" }),
    );
}

#[test]
fn test_convert_dynamic() {
    test_convert_leaf_hit_aux(
        json!({
            "field_mappings": [
                { "name": "body", "type": "text" }
            ],
            "mode": "dynamic"
        }),
        json!({ "body": ["hello", "happy"], "_dynamic": [{"title": "hello"}] }),
        json!({ "body": "hello", "title": "hello" }),
    );
}

#[test]
fn test_convert_leaf_object() {
    test_convert_leaf_hit_aux(
        json!({
            "field_mappings": [
                {
                    "name": "user",
                    "type": "object",
                    "field_mappings": [
                        {"name": "username", "type": "text"},
                        {"name": "email", "type": "text"}
                    ]
                }
            ],
            "mode": "lenient"
        }),
        json!({ "user.username": ["fulmicoton"], "user.email": ["werwe33@quickwit.io"]}),
        json!({ "user": {"username": "fulmicoton", "email": "werwe33@quickwit.io"}}),
    );
}

#[test]
fn test_convert_leaf_object_used_to_be_dynamic() {
    test_convert_leaf_hit_aux(
        json!({
            "field_mappings": [
                {
                    "name": "user",
                    "type": "object",
                    "field_mappings": [
                        {"name": "username", "type": "text"},
                    ]
                }
            ],
            "mode": "dynamic"
        }),
        json!({ "_dynamic": [{ "user": {"username": "fulmicoton", "email": "werwe33@quickwit.io"}}]}),
        json!({ "user": {"username": "fulmicoton", "email": "werwe33@quickwit.io"}}),
    );
    test_convert_leaf_hit_aux(
        json!({
            "field_mappings": [
                {
                    "name": "user",
                    "type": "object",
                    "field_mappings": [
                        {"name": "username", "type": "text"},
                    ]
                }
            ],
            "mode": "dynamic"
        }),
        json!({ "_dynamic": [{ "user": {"email": "werwe33@quickwit.io"}}], "user.username": ["fulmicoton"] }),
        json!({ "user": {"username": "fulmicoton", "email": "werwe33@quickwit.io"}}),
    );
}

// This spec might change in the future. The mode has no impact on the
// output of convert_document_to_json_string. In particular, it does not ignore
// the previously gathered dynamic field.
#[test]
fn test_convert_leaf_object_arguable_mode_does_not_affect_format() {
    test_convert_leaf_hit_aux(
        json!({ "mode": "strict" }),
        json!({ "_dynamic": [{ "user": {"username": "fulmicoton", "email": "werwe33@quickwit.io"}}]}),
        json!({ "user": {"username": "fulmicoton", "email": "werwe33@quickwit.io"}}),
    );
}

#[test]
fn test_convert_leaf_hit_with_source() {
    test_convert_leaf_hit_aux(
        json!({
            "field_mappings": [ {"name": "username", "type": "text"} ],
            "mode": "strict"
        }),
        json!({ "_source": [{"username": "fulmicoton"}], "username": ["fulmicoton"] }),
        json!({ "username": "fulmicoton", "_source": {"username": "fulmicoton"}}),
    );
}

#[tokio::test]
async fn test_single_node_aggregation() -> anyhow::Result<()> {
    let index_id = "single-node-agg-1";
    let doc_mapping_yaml = r#"
            field_mappings:
              - name: color
                type: text
                fast: true
              - name: price
                type: f64
                fast: true
        "#;
    let test_sandbox = TestSandbox::create(index_id, doc_mapping_yaml, "{}", &["color"]).await?;
    let docs = vec![
        json!({"color": "blue", "price": 10.0}),
        json!({"color": "blue", "price": 15.0}),
        json!({"color": "green", "price": 10.0}),
        json!({"color": "white", "price": 100.0}),
        json!({"color": "white", "price": 1.0}),
    ];
    let agg_req = r#"
 {
   "expensive_colors": {
     "terms": {
       "field": "color",
       "order": {
            "price_stats.max": "desc"
       }
     },
     "aggs": {
       "price_stats" : {
          "stats": {
              "field": "price"
          }
       }
     }
   }
 }"#;

    test_sandbox.add_documents(docs.clone()).await?;
    let search_request = SearchRequest {
        index_id_patterns: vec![index_id.to_string()],
        query_ast: qast_json_helper("*", &[]),
        max_hits: 2,
        aggregation_request: Some(agg_req.to_string()),
        ..Default::default()
    };
    let single_node_result = single_node_search(
        search_request,
        test_sandbox.metastore(),
        test_sandbox.storage_resolver(),
    )
    .await?;
    let agg_res_struct =
        AggregationResults::from_postcard(&single_node_result.aggregation_postcard.unwrap())?;
    let agg_res_json = serde_json::to_string(&agg_res_struct)?;
    let agg_res_parsed_json: JsonValue = serde_json::from_str(&agg_res_json)?;
    assert_eq!(
        agg_res_parsed_json["expensive_colors"]["buckets"][0]["key"],
        "white"
    );
    assert_eq!(
        agg_res_parsed_json["expensive_colors"]["buckets"][1]["key"],
        "blue"
    );
    assert_eq!(
        agg_res_parsed_json["expensive_colors"]["buckets"][2]["key"],
        "green"
    );
    assert!(single_node_result.elapsed_time_micros > 10);
    assert!(single_node_result.elapsed_time_micros < 1_000_000);
    test_sandbox.assert_quit().await;
    Ok(())
}

#[tokio::test]
async fn test_single_node_cardinality_aggregation_merges_splits() -> anyhow::Result<()> {
    let index_id = "single-node-agg-cardinality";
    let doc_mapping_yaml = r#"
            field_mappings:
              - name: num
                type: u64
                fast: true
              - name: str
                type: text
                tokenizer: raw
                fast: true
        "#;
    let test_sandbox = TestSandbox::create(index_id, doc_mapping_yaml, "{}", &["str"]).await?;
    // 4 splits of 100 distinct values, each overlapping half of the previous one: 250 distinct
    // values overall, which is above what a sketch counts exactly with a precision threshold of
    // 100, and below the default threshold.
    for split_ord in 0..4u64 {
        let docs: Vec<JsonValue> = (split_ord * 50..split_ord * 50 + 100)
            .map(|value| json!({"num": value, "str": format!("value-{value}")}))
            .collect();
        test_sandbox.add_documents(docs).await?;
    }
    let agg_req = json!({
        "num": {"cardinality": {"field": "num"}},
        "str": {"cardinality": {"field": "str"}},
        "num_low_precision": {"cardinality": {"field": "num", "precision_threshold": 100}},
    });
    let search_request = SearchRequest {
        index_id_patterns: vec![index_id.to_string()],
        query_ast: qast_json_helper("*", &[]),
        aggregation_request: Some(agg_req.to_string()),
        ..Default::default()
    };
    let single_node_result = single_node_search(
        search_request,
        test_sandbox.metastore(),
        test_sandbox.storage_resolver(),
    )
    .await?;
    let agg_res_struct =
        AggregationResults::from_postcard(&single_node_result.aggregation_postcard.unwrap())?;
    let agg_res_json: JsonValue = serde_json::to_value(&agg_res_struct)?;
    assert_eq!(agg_res_json["num"]["value"], 250.0);
    assert_eq!(agg_res_json["str"]["value"], 250.0);
    let low_precision = agg_res_json["num_low_precision"]["value"].as_f64().unwrap();
    assert!((low_precision - 250.0).abs() < 25.0, "{low_precision}");
    test_sandbox.assert_quit().await;
    Ok(())
}

#[tokio::test]
async fn test_single_node_aggregation_missing_fast_field() {
    let index_id = "single-node-agg-2";
    let doc_mapping_yaml = r#"
            field_mappings:
              - name: color
                type: text
              - name: price
                type: f64
                fast: true
        "#;
    let test_sandbox = TestSandbox::create(index_id, doc_mapping_yaml, "{}", &["color"])
        .await
        .unwrap();
    let docs = vec![
        json!({"color": "blue", "price": 10.0}),
        json!({"color": "blue", "price": 15.0}),
        json!({"color": "green", "price": 10.0}),
        json!({"color": "white", "price": 100.0}),
        json!({"color": "white", "price": 1.0}),
    ];
    let agg_req = r#"
 {
   "expensive_colors": {
     "terms": {
       "field": "color",
       "order": {
            "price_stats.max": "desc"
       }
     },
     "aggs": {
       "price_stats" : {
          "stats": {
              "field": "price"
          }
       }
     }
   }
 }"#;

    test_sandbox.add_documents(docs.clone()).await.unwrap();
    let search_request = SearchRequest {
        index_id_patterns: vec![index_id.to_string()],
        query_ast: qast_json_helper("*", &[]),
        max_hits: 2,
        aggregation_request: Some(agg_req.to_string()),
        ..Default::default()
    };
    let single_node_error = single_node_search(
        search_request,
        test_sandbox.metastore(),
        test_sandbox.storage_resolver(),
    )
    .await
    .unwrap_err();
    let SearchError::InvalidArgument(error_msg) = single_node_error else {
        panic!();
    };
    assert!(error_msg.contains("Field \"color\" is not configured as a fast field"));
    test_sandbox.assert_quit().await;
}

#[tokio::test]
async fn test_single_node_with_ip_field() -> anyhow::Result<()> {
    let index_id = "single-node-with-ip-field";
    let doc_mapping_yaml = r#"
            field_mappings:
              - name: log
                type: text
              - name: host
                type: ip
        "#;
    let test_sandbox = TestSandbox::create(index_id, doc_mapping_yaml, "{}", &["log"]).await?;
    let docs = vec![
        json!({"log": "User not found", "host": "192.168.0.1"}),
        json!({"log": "Request failed", "host": "10.10.12.123"}),
        json!({"log": "Request successful", "host": "10.10.11.125"}),
        json!({"log": "Auth service error", "host": "2001:db8::1:0:0:1"}),
        json!({"log": "Settings saved", "host": "::afff:4567:890a"}),
        json!({"log": "Request failed", "host": "10.10.12.123"}),
    ];
    test_sandbox.add_documents(docs.clone()).await?;
    {
        let search_request = SearchRequest {
            index_id_patterns: vec![index_id.to_string()],
            query_ast: qast_json_helper("*", &[]),
            max_hits: 10,
            ..Default::default()
        };
        let single_node_result = single_node_search(
            search_request,
            test_sandbox.metastore(),
            test_sandbox.storage_resolver(),
        )
        .await?;
        assert_eq!(single_node_result.num_hits, 6);
        assert_eq!(single_node_result.hits.len(), 6);
    }
    {
        let search_request = SearchRequest {
            index_id_patterns: vec![index_id.to_string()],
            query_ast: qast_json_helper("10.10.11.125", &["host"]),
            max_hits: 10,
            ..Default::default()
        };
        let single_node_result = single_node_search(
            search_request,
            test_sandbox.metastore(),
            test_sandbox.storage_resolver(),
        )
        .await?;
        assert_eq!(single_node_result.num_hits, 1);
        assert_eq!(single_node_result.hits.len(), 1);
        let hit_json: JsonValue = serde_json::from_str(&single_node_result.hits[0].json)?;
        let expected_json: JsonValue = json!({"log": "Request successful", "host": "10.10.11.125"});
        assert_json_include!(actual: hit_json, expected: expected_json);
    }
    test_sandbox.assert_quit().await;
    Ok(())
}

#[tokio::test]
async fn test_single_node_range_queries() -> anyhow::Result<()> {
    let index_id = "single-node-range-queries";
    let doc_mapping_yaml = r#"
            field_mappings:
              - name: datetime
                type: datetime
                fast: true
              - name: log
                type: text
              - name: status_code
                type: u64
                fast: true
              - name: host
                type: ip
                fast: true
              - name: latency
                type: f64
                fast: true
              - name: error_code
                type: i64
                fast: true
        "#;
    let docs = vec![
        json!({"datetime": "2023-01-10T15:13:35Z", "log": "User not found", "status_code": 404, "host": "192.168.0.1", "latency": 12.34, "error_code": 4}),
        json!({"datetime": "2023-01-10T15:13:36Z", "log": "Request failed", "status_code": 400, "host": "10.10.12.123", "latency": 56.78, "error_code": 1}),
        json!({"datetime": "2023-01-10T15:13:37Z", "log": "Request successful", "status_code": 200, "host": "10.10.11.125", "latency": 91.10, "error_code": -1}),
        json!({"datetime": "2023-01-10T15:13:38Z", "log": "Auth service error", "status_code": 401, "host": "2001:db8::1:0:0:1", "latency": 111.12, "error_code": 2}),
        json!({"datetime": "2023-01-10T15:13:39Z", "log": "Settings saved", "status_code": 200, "host": "::afff:4567:890a", "latency": 112.13, "error_code": -1}),
        json!({"datetime": "2023-01-10T15:13:40Z", "log": "Request failed", "status_code": 400, "host": "10.10.12.123", "latency": 114.15, "error_code": 1}),
    ];
    let test_sandbox = TestSandbox::create(index_id, doc_mapping_yaml, "{}", &["log"]).await?;
    test_sandbox.add_documents(docs).await?;
    {
        let search_request = SearchRequest {
            index_id_patterns: vec![index_id.to_string()],
            query_ast: qast_json_helper(
                "datetime:[2023-01-10T15:13:36Z TO 2023-01-10T15:13:38Z}",
                &[],
            ),
            max_hits: 10,
            ..Default::default()
        };
        let single_node_result = single_node_search(
            search_request,
            test_sandbox.metastore(),
            test_sandbox.storage_resolver(),
        )
        .await?;
        assert_eq!(single_node_result.num_hits, 2);
        assert_eq!(single_node_result.hits.len(), 2);
    }
    {
        let search_request = SearchRequest {
            index_id_patterns: vec![index_id.to_string()],
            query_ast: qast_json_helper("status_code:[400 TO 401]", &[]),
            max_hits: 10,
            ..Default::default()
        };
        let single_node_result = single_node_search(
            search_request,
            test_sandbox.metastore(),
            test_sandbox.storage_resolver(),
        )
        .await?;
        assert_eq!(single_node_result.num_hits, 3);
        assert_eq!(single_node_result.hits.len(), 3);
    }
    {
        let search_request = SearchRequest {
            index_id_patterns: vec![index_id.to_string()],
            query_ast: qast_json_helper("host:[10.0.0.0 TO 10.255.255.255]", &[]),
            max_hits: 10,
            ..Default::default()
        };
        let single_node_result = single_node_search(
            search_request,
            test_sandbox.metastore(),
            test_sandbox.storage_resolver(),
        )
        .await?;
        assert_eq!(single_node_result.num_hits, 3);
        assert_eq!(single_node_result.hits.len(), 3);
    }
    {
        let search_request = SearchRequest {
            index_id_patterns: vec![index_id.to_string()],
            query_ast: qast_json_helper("latency:[100 TO *]", &[]),
            max_hits: 10,
            ..Default::default()
        };
        let single_node_result = single_node_search(
            search_request,
            test_sandbox.metastore(),
            test_sandbox.storage_resolver(),
        )
        .await?;
        assert_eq!(single_node_result.num_hits, 3);
        assert_eq!(single_node_result.hits.len(), 3);
    }
    {
        let search_request = SearchRequest {
            index_id_patterns: vec![index_id.to_string()],
            query_ast: qast_json_helper("error_code:[-1 TO 1]", &[]),
            max_hits: 10,
            ..Default::default()
        };
        let single_node_result = single_node_search(
            search_request,
            test_sandbox.metastore(),
            test_sandbox.storage_resolver(),
        )
        .await?;
        assert_eq!(single_node_result.num_hits, 4);
        assert_eq!(single_node_result.hits.len(), 4);
    }
    test_sandbox.assert_quit().await;
    Ok(())
}

#[allow(deprecated)]
fn collect_str_terms(response: LeafListTermsResponse) -> Vec<String> {
    response
        .terms
        .into_iter()
        .map(|term| Term::wrap(&term).value().as_str().unwrap().to_string())
        .collect()
}

#[tokio::test]
async fn test_single_node_list_terms() -> anyhow::Result<()> {
    let doc_mapping_yaml = r#"
            field_mappings:
              - name: title
                type: text
              - name: body
                type: text
              - name: url
                type: text
              - name: binary
                type: bytes
        "#;
    let test_sandbox =
        TestSandbox::create("single-node-list-terms", doc_mapping_yaml, "{}", &["body"]).await?;
    let docs = vec![
        json!({"title": "snoopy", "body": "Snoopy is an anthropomorphic beagle[5] in the comic strip...", "url": "http://snoopy", "binary": "dGhpcyBpcyBhIHRlc3Qu"}),
        json!({"title": "beagle", "body": "The beagle is a breed of small scent hound, similar in appearance to the much larger foxhound.", "url": "http://beagle", "binary": "bWFkZSB5b3UgbG9vay4="}),
    ];
    test_sandbox.add_documents(docs).await.unwrap();

    let splits = test_sandbox
        .metastore()
        .list_splits(ListSplitsRequest::try_from_index_uid(test_sandbox.index_uid()).unwrap())
        .await?
        .collect_splits()
        .await
        .unwrap();
    let splits_offsets: Vec<_> = splits
        .into_iter()
        .map(|split| extract_split_and_footer_offsets(&split.split_metadata))
        .collect();
    let searcher_context = Arc::new(SearcherContext::new(SearcherConfig::default(), None, None));

    {
        let request = ListTermsRequest {
            index_id_patterns: vec![test_sandbox.index_uid().index_id.to_string()],
            field: "title".to_string(),
            start_key: None,
            end_key: None,
            start_timestamp: None,
            end_timestamp: None,
            max_hits: Some(100),
        };
        let search_response = leaf_list_terms(
            searcher_context.clone(),
            &request,
            test_sandbox.storage(),
            &splits_offsets,
        )
        .await
        .unwrap();
        let terms = collect_str_terms(search_response);
        assert_eq!(terms, &["beagle", "snoopy",]);
    }
    {
        let request = ListTermsRequest {
            index_id_patterns: vec![test_sandbox.index_uid().index_id.to_string()],
            field: "title".to_string(),
            start_key: None,
            end_key: None,
            start_timestamp: None,
            end_timestamp: None,
            max_hits: Some(1),
        };
        let search_response = leaf_list_terms(
            searcher_context.clone(),
            &request,
            test_sandbox.storage(),
            &splits_offsets,
        )
        .await
        .unwrap();
        let terms = collect_str_terms(search_response);
        assert_eq!(terms, &["beagle"]);
    }
    {
        let request = ListTermsRequest {
            index_id_patterns: vec![test_sandbox.index_uid().index_id.to_string()],
            field: "title".to_string(),
            start_key: Some("casper".as_bytes().to_vec()),
            end_key: None,
            start_timestamp: None,
            end_timestamp: None,
            max_hits: Some(100),
        };
        let search_response = leaf_list_terms(
            searcher_context.clone(),
            &request,
            test_sandbox.storage(),
            &splits_offsets,
        )
        .await
        .unwrap();
        let terms = collect_str_terms(search_response);
        assert_eq!(terms, &["snoopy"]);
    }
    {
        let request = ListTermsRequest {
            index_id_patterns: vec![test_sandbox.index_uid().index_id.to_string()],
            field: "title".to_string(),
            start_key: None,
            end_key: Some("casper".as_bytes().to_vec()),
            start_timestamp: None,
            end_timestamp: None,
            max_hits: Some(100),
        };
        let search_response = leaf_list_terms(
            searcher_context.clone(),
            &request,
            test_sandbox.storage(),
            &splits_offsets,
        )
        .await
        .unwrap();
        let terms = collect_str_terms(search_response);
        assert_eq!(terms, &["beagle"]);
    }
    test_sandbox.assert_quit().await;
    Ok(())
}

#[tokio::test]
async fn test_single_node_find_trace_ids_collector() {
    let index_id = "single-node-find-trace-ids-collector";
    let doc_mapping_yaml = r#"
            field_mappings:
              - name: trace_id
                type: bytes
                fast: true
                input_format: hex
                output_format: hex
              - name: span_timestamp_secs
                type: datetime
                fast: true
                fast_precision: seconds
        "#;
    let foo_trace_id = TraceId::new([1u8; 16]);
    let bar_trace_id = TraceId::new([2u8; 16]);
    let qux_trace_id = TraceId::new([3u8; 16]);
    let baz_trace_id = TraceId::new([4u8; 16]);

    let docs = vec![
        json!({"trace_id": foo_trace_id, "span_timestamp_secs": "2023-01-10T15:13:35Z"}),
        json!({"trace_id": foo_trace_id, "span_timestamp_secs": "2023-01-10T15:13:36Z"}),
        json!({"trace_id": foo_trace_id, "span_timestamp_secs": "2023-01-10T15:13:37Z"}),
        json!({"trace_id": foo_trace_id, "span_timestamp_secs": "2023-01-10T15:13:38Z"}),
        json!({"trace_id": foo_trace_id, "span_timestamp_secs": "2023-01-10T15:13:39Z"}),
        json!({"trace_id": foo_trace_id, "span_timestamp_secs": "2023-01-10T15:13:40Z"}),
        json!({"trace_id": bar_trace_id, "span_timestamp_secs": "2024-01-10T15:13:35Z"}),
        json!({"trace_id": bar_trace_id, "span_timestamp_secs": "2024-01-10T15:13:40Z"}),
        json!({"trace_id": qux_trace_id, "span_timestamp_secs": "2025-01-10T15:13:40Z"}),
        json!({"trace_id": qux_trace_id, "span_timestamp_secs": "2025-01-10T15:13:35Z"}),
        json!({"trace_id": baz_trace_id, "span_timestamp_secs": "2022-01-10T15:13:35Z"}),
    ];
    let test_sandbox = TestSandbox::create(index_id, doc_mapping_yaml, "{}", &[])
        .await
        .unwrap();
    test_sandbox.add_documents(docs).await.unwrap();
    {
        let aggregations = r#"{
            "num_traces": 3,
            "trace_id_field_name": "trace_id",
            "span_timestamp_field_name": "span_timestamp_secs"
        }"#
        .to_string();

        let search_request = SearchRequest {
            index_id_patterns: vec![index_id.to_string()],
            query_ast: qast_json_helper("*", &[]),
            aggregation_request: Some(aggregations),
            ..Default::default()
        };
        let single_node_result = single_node_search(
            search_request,
            test_sandbox.metastore(),
            test_sandbox.storage_resolver(),
        )
        .await
        .unwrap();
        let aggregation_postcard = single_node_result.aggregation_postcard.unwrap();
        let trace_ids: Vec<Span> = postcard::from_bytes(&aggregation_postcard).unwrap();
        assert_eq!(trace_ids.len(), 3);

        assert_eq!(trace_ids[0].trace_id, qux_trace_id);
        assert_eq!(
            trace_ids[0].span_timestamp.into_timestamp_secs(),
            1736522020
        );
        assert_eq!(trace_ids[1].trace_id, bar_trace_id);
        assert_eq!(
            trace_ids[1].span_timestamp.into_timestamp_secs(),
            1704899620
        );
        assert_eq!(trace_ids[2].trace_id, foo_trace_id);
        assert_eq!(
            trace_ids[2].span_timestamp.into_timestamp_secs(),
            1673363620
        );
    }
    test_sandbox.assert_quit().await;
}

#[tokio::test]
async fn test_search_in_text_field_with_custom_tokenizer() -> anyhow::Result<()> {
    let doc_mapping_yaml = r#"
            tokenizers:
              - name: custom_tokenizer
                type: ngram
                min_gram: 3
                max_gram: 5
                prefix_only: true
            field_mappings:
              - name: body
                type: text
                tokenizer: custom_tokenizer
                indexed: true
        "#;
    let test_sandbox = TestSandbox::create("search_custom_tokenizer", doc_mapping_yaml, "{}", &[])
        .await
        .unwrap();
    let docs = vec![json!({"body": "hellohappy"})];
    test_sandbox.add_documents(docs).await.unwrap();
    {
        let docs = test_search_util(&test_sandbox, "body:happy").await;
        assert!(&docs.is_empty());
    }
    {
        let docs = test_search_util(&test_sandbox, "body:hel").await;
        assert_eq!(&docs[..], &[0u32]);
    }
    test_sandbox.assert_quit().await;
    Ok(())
}

#[test]
fn test_global_doc_address_ser_deser() {
    let doc_address = GlobalDocAddress {
        split: "split_id".to_string(),
        doc_addr: DocAddress {
            segment_ord: 0,
            doc_id: 123456,
        },
    };
    let doc_address_string = doc_address.to_string();
    let doc_address_deser: GlobalDocAddress = doc_address_string.parse().unwrap();
    assert_eq!(doc_address_deser, doc_address);
}

#[tokio::test]
async fn test_single_node_soft_delete_excludes_from_search() -> anyhow::Result<()> {
    use quickwit_metastore::IndexMetadataResponseExt;
    use quickwit_proto::metastore::{
        IndexMetadataRequest, MetastoreService, SoftDeleteDocumentsRequest, SplitDocIds,
    };

    let index_id = "test-soft-delete-search";
    let doc_mapping_yaml = r#"
        field_mappings:
          - name: title
            type: text
    "#;
    let test_sandbox = TestSandbox::create(index_id, doc_mapping_yaml, "{}", &["title"]).await?;
    let docs = vec![
        json!({"title": "alpha"}),
        json!({"title": "beta"}),
        json!({"title": "gamma"}),
    ];
    test_sandbox.add_documents(docs).await?;

    // Search all — should find 3
    let search_request = SearchRequest {
        index_id_patterns: vec![index_id.to_string()],
        query_ast: qast_json_helper("*", &["title"]),
        max_hits: 10,
        ..Default::default()
    };
    let result = single_node_search(
        search_request.clone(),
        test_sandbox.metastore(),
        test_sandbox.storage_resolver(),
    )
    .await?;
    assert_eq!(result.num_hits, 3);

    // Search for "alpha" specifically to find its doc_id and split_id
    let alpha_request = SearchRequest {
        index_id_patterns: vec![index_id.to_string()],
        query_ast: qast_json_helper("alpha", &["title"]),
        max_hits: 10,
        ..Default::default()
    };
    let alpha_result = single_node_search(
        alpha_request,
        test_sandbox.metastore(),
        test_sandbox.storage_resolver(),
    )
    .await?;
    assert_eq!(alpha_result.num_hits, 1);
    let alpha_hit = &alpha_result.hits[0];
    let partial_hit = alpha_hit.partial_hit.as_ref().unwrap();
    let split_id = partial_hit.split_id.clone();
    let doc_id = partial_hit.doc_id;

    // Soft-delete that document via the metastore
    let index_uid = test_sandbox
        .metastore()
        .index_metadata(IndexMetadataRequest::for_index_id(index_id.to_string()))
        .await?
        .deserialize_index_metadata()?
        .index_uid;

    let metastore = test_sandbox.metastore();
    metastore
        .soft_delete_documents(SoftDeleteDocumentsRequest {
            index_uid: Some(index_uid),
            split_doc_ids: vec![SplitDocIds {
                split_id: split_id.clone(),
                doc_ids: vec![doc_id],
            }],
        })
        .await?;

    // Search all again — should find only 2
    let result = single_node_search(
        search_request,
        test_sandbox.metastore(),
        test_sandbox.storage_resolver(),
    )
    .await?;
    assert_eq!(result.num_hits, 2);

    // Verify that the soft-deleted document ("alpha") is not in the results
    for hit in &result.hits {
        let hit_json: JsonValue = serde_json::from_str(&hit.json)?;
        assert_ne!(hit_json["title"], "alpha");
    }

    test_sandbox.assert_quit().await;
    Ok(())
}

#[tokio::test]
async fn test_single_node_soft_delete_count_only() -> anyhow::Result<()> {
    use quickwit_metastore::IndexMetadataResponseExt;
    use quickwit_proto::metastore::{
        IndexMetadataRequest, MetastoreService, SoftDeleteDocumentsRequest, SplitDocIds,
    };

    let index_id = "test-soft-delete-count-only";
    let doc_mapping_yaml = r#"
        field_mappings:
          - name: title
            type: text
    "#;
    let test_sandbox = TestSandbox::create(index_id, doc_mapping_yaml, "{}", &["title"]).await?;
    let docs = vec![
        json!({"title": "alpha"}),
        json!({"title": "beta"}),
        json!({"title": "gamma"}),
    ];
    test_sandbox.add_documents(docs).await?;

    // Count-only search (max_hits: 0) — should find 3
    let count_request = SearchRequest {
        index_id_patterns: vec![index_id.to_string()],
        query_ast: qast_json_helper("*", &["title"]),
        max_hits: 0,
        ..Default::default()
    };
    let result = single_node_search(
        count_request.clone(),
        test_sandbox.metastore(),
        test_sandbox.storage_resolver(),
    )
    .await?;
    assert_eq!(result.num_hits, 3);
    assert!(result.hits.is_empty());

    // Find the doc_id for "alpha" so we can soft-delete it
    let alpha_request = SearchRequest {
        index_id_patterns: vec![index_id.to_string()],
        query_ast: qast_json_helper("alpha", &["title"]),
        max_hits: 10,
        ..Default::default()
    };
    let alpha_result = single_node_search(
        alpha_request,
        test_sandbox.metastore(),
        test_sandbox.storage_resolver(),
    )
    .await?;
    assert_eq!(alpha_result.num_hits, 1);
    let partial_hit = alpha_result.hits[0].partial_hit.as_ref().unwrap();
    let split_id = partial_hit.split_id.clone();
    let doc_id = partial_hit.doc_id;

    // Soft-delete that document via the metastore
    let index_uid = test_sandbox
        .metastore()
        .index_metadata(IndexMetadataRequest::for_index_id(index_id.to_string()))
        .await?
        .deserialize_index_metadata()?
        .index_uid;

    let metastore = test_sandbox.metastore();
    metastore
        .soft_delete_documents(SoftDeleteDocumentsRequest {
            index_uid: Some(index_uid),
            split_doc_ids: vec![SplitDocIds {
                split_id,
                doc_ids: vec![doc_id],
            }],
        })
        .await?;

    // Count-only search again — should find only 2
    let result = single_node_search(
        count_request,
        test_sandbox.metastore(),
        test_sandbox.storage_resolver(),
    )
    .await?;
    assert_eq!(result.num_hits, 2);
    assert!(result.hits.is_empty());

    test_sandbox.assert_quit().await;
    Ok(())
}

/// Regression test: the `is_count_only` path (non-MatchAll query with max_hits=0) was calling
/// `query.count(&searcher)` which bypasses Quickwit's soft-delete filter entirely.
/// MatchAll + max_hits=0 goes through `is_metadata_count_request_with_ast` (already correct);
/// this test specifically exercises the `is_count_only` branch with a real term query.
#[tokio::test]
async fn test_single_node_soft_delete_count_only_term_query() -> anyhow::Result<()> {
    use quickwit_metastore::IndexMetadataResponseExt;
    use quickwit_proto::metastore::{
        IndexMetadataRequest, MetastoreService, SoftDeleteDocumentsRequest, SplitDocIds,
    };

    let index_id = "test-soft-delete-count-only-term-query";
    let doc_mapping_yaml = r#"
        field_mappings:
          - name: title
            type: text
    "#;
    let test_sandbox = TestSandbox::create(index_id, doc_mapping_yaml, "{}", &["title"]).await?;
    let docs = vec![
        json!({"title": "alpha"}),
        json!({"title": "beta"}),
        json!({"title": "gamma"}),
    ];
    test_sandbox.add_documents(docs).await?;

    // Use a non-MatchAll query so that the `is_count_only` branch is taken instead of
    // `is_metadata_count_request_with_ast`. "alpha OR beta OR gamma" matches all 3 docs
    // but is not `QueryAst::MatchAll`.
    let count_request = SearchRequest {
        index_id_patterns: vec![index_id.to_string()],
        query_ast: qast_json_helper("alpha OR beta OR gamma", &["title"]),
        max_hits: 0,
        ..Default::default()
    };
    let result = single_node_search(
        count_request.clone(),
        test_sandbox.metastore(),
        test_sandbox.storage_resolver(),
    )
    .await?;
    assert_eq!(result.num_hits, 3);
    assert!(result.hits.is_empty());

    // Locate the doc_id for "alpha" so we can soft-delete it.
    let alpha_result = single_node_search(
        SearchRequest {
            index_id_patterns: vec![index_id.to_string()],
            query_ast: qast_json_helper("alpha", &["title"]),
            max_hits: 10,
            ..Default::default()
        },
        test_sandbox.metastore(),
        test_sandbox.storage_resolver(),
    )
    .await?;
    assert_eq!(alpha_result.num_hits, 1);
    let partial_hit = alpha_result.hits[0].partial_hit.as_ref().unwrap();
    let split_id = partial_hit.split_id.clone();
    let doc_id = partial_hit.doc_id;

    // Soft-delete the "alpha" document.
    let index_uid = test_sandbox
        .metastore()
        .index_metadata(IndexMetadataRequest::for_index_id(index_id.to_string()))
        .await?
        .deserialize_index_metadata()?
        .index_uid;
    test_sandbox
        .metastore()
        .soft_delete_documents(SoftDeleteDocumentsRequest {
            index_uid: Some(index_uid),
            split_doc_ids: vec![SplitDocIds {
                split_id,
                doc_ids: vec![doc_id],
            }],
        })
        .await?;

    // Count-only term query: before the fix this returned 3 (soft-deleted doc was counted);
    // after the fix it must return 2.
    let result = single_node_search(
        count_request,
        test_sandbox.metastore(),
        test_sandbox.storage_resolver(),
    )
    .await?;
    assert_eq!(result.num_hits, 2);
    assert!(result.hits.is_empty());

    test_sandbox.assert_quit().await;
    Ok(())
}

/// Tests that when sorting by a datetime field with `sort_datetime_format` set to millis:
/// 1. The sort values returned in `partial_hit` are in milliseconds (not nanoseconds).
/// 2. Those values can be fed back as `search_after` to retrieve the next page correctly.
#[tokio::test]
async fn test_sort_by_datetime_format_millis_and_search_after() -> anyhow::Result<()> {
    let index_id = "sort-datetime-millis-search-after";
    let doc_mapping_yaml = r#"
            field_mappings:
              - name: ts
                type: datetime
                fast: true
              - name: body
                type: text
            timestamp_field: ts
        "#;
    let test_sandbox = TestSandbox::create(index_id, doc_mapping_yaml, "{}", &["body"]).await?;

    // Index 10 documents with timestamps 100_000_000_000 .. 100_000_009_000 ms since epoch.
    let base_secs: i64 = 100_000_000;
    let docs: Vec<_> = (0..10)
        .map(|i| json!({"ts": base_secs + i, "body": format!("doc {i}")}))
        .collect();
    test_sandbox.add_documents(docs).await?;

    let sort_field = SortField {
        field_name: "ts".to_string(),
        sort_order: SortOrder::Desc as i32,
        sort_datetime_format: Some(SortDatetimeFormat::UnixTimestampMillis as i32),
    };

    // Page 1: top 5 hits sorted by ts desc with millis output
    let page1 = single_node_search(
        SearchRequest {
            index_id_patterns: vec![index_id.to_string()],
            query_ast: qast_json_helper("*", &["body"]),
            max_hits: 5,
            sort_fields: vec![sort_field.clone()],
            ..Default::default()
        },
        test_sandbox.metastore(),
        test_sandbox.storage_resolver(),
    )
    .await?;

    assert_eq!(page1.num_hits, 10);
    assert_eq!(page1.hits.len(), 5);

    // Verify sort values are in milliseconds (not nanoseconds)
    let expected_millis: Vec<i64> = (5..10).rev().map(|i| (base_secs + i) * 1_000).collect();
    let actual_millis: Vec<i64> = page1
        .hits
        .iter()
        .map(|hit| {
            let partial_hit = hit.partial_hit.as_ref().unwrap();
            match &partial_hit.sort_value.as_ref().unwrap().sort_value {
                Some(SortValue::I64(ms)) => *ms,
                other => panic!("expected I64 sort value in millis, got {other:?}"),
            }
        })
        .collect();
    assert_eq!(actual_millis, expected_millis);

    // Page 2: use the last hit's sort value as search_after
    let last_hit = page1.hits.last().unwrap().partial_hit.as_ref().unwrap();
    let search_after = PartialHit {
        sort_value: last_hit.sort_value.clone(),
        sort_value2: None,
        split_id: String::new(),
        segment_ord: 0,
        doc_id: 0,
    };

    let page2 = single_node_search(
        SearchRequest {
            index_id_patterns: vec![index_id.to_string()],
            query_ast: qast_json_helper("*", &["body"]),
            max_hits: 5,
            sort_fields: vec![sort_field],
            search_after: Some(search_after),
            ..Default::default()
        },
        test_sandbox.metastore(),
        test_sandbox.storage_resolver(),
    )
    .await?;

    assert_eq!(page2.hits.len(), 5);
    // Page 2 should contain docs with timestamps base_secs+4 down to base_secs+0 in millis
    let expected_millis_page2: Vec<i64> = (0..5).rev().map(|i| (base_secs + i) * 1_000).collect();
    let actual_millis_page2: Vec<i64> = page2
        .hits
        .iter()
        .map(|hit| {
            let partial_hit = hit.partial_hit.as_ref().unwrap();
            match &partial_hit.sort_value.as_ref().unwrap().sort_value {
                Some(SortValue::I64(ms)) => *ms,
                other => panic!("expected I64 sort value in millis, got {other:?}"),
            }
        })
        .collect();
    assert_eq!(actual_millis_page2, expected_millis_page2);

    test_sandbox.assert_quit().await;
    Ok(())
}

#[tokio::test]
async fn test_sort_by_dynamic_with_datetime_page_fails() -> anyhow::Result<()> {
    let index_id = "sort-dynamic-datetime-page-fails";
    let doc_mapping_yaml = r#"
            field_mappings:
              - name: ts
                type: datetime
                fast: true
            mode: dynamic
            dynamic_mapping:
                fast: true
            timestamp_field: ts
        "#;
    let test_sandbox = TestSandbox::create(index_id, doc_mapping_yaml, "{}", &["body"]).await?;

    let docs = [
        json!({"ts": 100_000_001, "my_dynamic_field": 2024}),
        json!({"ts": 100_000_002, "my_dynamic_field": "2024-03-30T00:00:00Z"}),
        json!({"ts": 100_000_001, "my_dynamic_field": 2025}),
        json!({"ts": 100_000_002, "my_dynamic_field": "2025-03-30T00:00:00Z"}),
        json!({"ts": 100_000_001, "my_dynamic_field": 2026}),
        json!({"ts": 100_000_002, "my_dynamic_field": "2026-03-30T00:00:00Z"}),
    ];
    test_sandbox.add_documents(docs).await?;

    let sort_field = SortField {
        field_name: "my_dynamic_field".to_string(),
        sort_order: SortOrder::Desc as i32,
        ..Default::default()
    };

    // Page 1: sort should work even on a dynamic field with a datetime column
    // values for the first page
    let page1 = single_node_search(
        SearchRequest {
            index_id_patterns: vec![index_id.to_string()],
            query_ast: qast_json_helper("*", &["body"]),
            max_hits: 5,
            sort_fields: vec![sort_field.clone()],
            ..Default::default()
        },
        test_sandbox.metastore(),
        test_sandbox.storage_resolver(),
    )
    .await?;

    assert_eq!(page1.num_hits, 6);
    assert_eq!(page1.hits.len(), 5);

    // Verify sort values are in milliseconds (not nanoseconds)
    let page_1_sort_values: Vec<_> = page1
        .hits
        .iter()
        .map(|hit| {
            &hit.partial_hit
                .as_ref()
                .unwrap()
                .sort_value
                .as_ref()
                .unwrap()
                .sort_value
        })
        .collect();
    assert_eq!(
        page_1_sort_values,
        vec![
            &Some(SortValue::Datetime(1774828800000000000)),
            &Some(SortValue::Datetime(1743292800000000000)),
            &Some(SortValue::Datetime(1711756800000000000)),
            &Some(SortValue::I64(2026)),
            &Some(SortValue::I64(2025)),
        ]
    );

    // Page 2: search after not yet supported
    let last_hit = page1.hits.last().unwrap().partial_hit.as_ref().unwrap();
    let search_after = PartialHit {
        sort_value: last_hit.sort_value.clone(),
        sort_value2: None,
        split_id: String::new(),
        segment_ord: 0,
        doc_id: 0,
    };

    let page2 = single_node_search(
        SearchRequest {
            index_id_patterns: vec![index_id.to_string()],
            query_ast: qast_json_helper("*", &["body"]),
            max_hits: 5,
            sort_fields: vec![sort_field],
            search_after: Some(search_after),
            ..Default::default()
        },
        test_sandbox.metastore(),
        test_sandbox.storage_resolver(),
    )
    .await
    .unwrap();

    assert_eq!(page2.failed_splits.len(), 1);
    assert_eq!(page2.hits.len(), 0);

    test_sandbox.assert_quit().await;
    Ok(())
}

#[tokio::test]
async fn test_sort_by_two_fields_with_null() -> anyhow::Result<()> {
    let index_id = "sort-datetime-millis-search-after";
    let doc_mapping_yaml = r#"
            field_mappings:
              - name: ts
                type: datetime
                fast: true
              - name: body
                type: text
                fast: true
            timestamp_field: ts
        "#;
    let test_sandbox = TestSandbox::create(index_id, doc_mapping_yaml, "{}", &["body"]).await?;

    // timestamps with 10 digits should be interpreted as secs
    let docs: Vec<_> = vec![
        json!({"ts": 1_000_000_001i64, "body": format!("doc 9")}),
        json!({"ts": 1_000_000_002i64, "body": format!("doc 8")}),
        json!({"ts": 1_000_000_003i64, "body": format!("doc 7")}),
        json!({"ts": 1_000_000_004i64}),
        json!({"ts": 1_000_000_005i64}),
        json!({"ts": 1_000_000_006i64}),
    ];
    test_sandbox.add_documents(docs).await?;

    let sort_fields = vec![
        SortField {
            field_name: "body".to_string(),
            sort_order: SortOrder::Asc as i32,
            ..Default::default()
        },
        SortField {
            field_name: "ts".to_string(),
            sort_order: SortOrder::Asc as i32,
            sort_datetime_format: Some(SortDatetimeFormat::UnixTimestampMillis as i32),
        },
    ];

    let page1 = single_node_search(
        SearchRequest {
            index_id_patterns: vec![index_id.to_string()],
            query_ast: qast_json_helper("*", &["body"]),
            max_hits: 5,
            sort_fields: sort_fields.clone(),
            ..Default::default()
        },
        test_sandbox.metastore(),
        test_sandbox.storage_resolver(),
    )
    .await?;

    assert_eq!(page1.num_hits, 6);
    assert_eq!(page1.hits.len(), 5);
    let page_1_hits = page1
        .hits
        .iter()
        .map(|hit| hit.partial_hit.clone().unwrap())
        .collect::<Vec<_>>();
    let split_id = page_1_hits[0].split_id.clone();
    // for the timestamp field we convert to sort_datetime_format repr as I64
    assert_eq!(
        page_1_hits,
        vec![
            PartialHit {
                sort_value: Some(SortValue::Str("doc 7".to_string()).into()),
                sort_value2: Some(SortValue::I64(1_000_000_003_000).into()),
                split_id: split_id.clone(),
                segment_ord: 0,
                doc_id: 2,
            },
            PartialHit {
                sort_value: Some(SortValue::Str("doc 8".to_string()).into()),
                sort_value2: Some(SortValue::I64(1_000_000_002_000).into()),
                split_id: split_id.clone(),
                segment_ord: 0,
                doc_id: 1,
            },
            PartialHit {
                sort_value: Some(SortValue::Str("doc 9".to_string()).into()),
                sort_value2: Some(SortValue::I64(1_000_000_001_000).into()),
                split_id: split_id.clone(),
                segment_ord: 0,
                doc_id: 0,
            },
            PartialHit {
                sort_value: Some(SortByValue { sort_value: None }),
                sort_value2: Some(SortValue::I64(1_000_000_004_000).into()),
                split_id: split_id.clone(),
                segment_ord: 0,
                doc_id: 3,
            },
            PartialHit {
                sort_value: Some(SortByValue { sort_value: None }),
                sort_value2: Some(SortValue::I64(1_000_000_005_000).into()),
                split_id: split_id.clone(),
                segment_ord: 0,
                doc_id: 4,
            },
        ]
    );

    let page2 = single_node_search(
        SearchRequest {
            index_id_patterns: vec![index_id.to_string()],
            query_ast: qast_json_helper("*", &["body"]),
            max_hits: 5,
            sort_fields: sort_fields.clone(),
            search_after: Some(page_1_hits[4].clone()),
            ..Default::default()
        },
        test_sandbox.metastore(),
        test_sandbox.storage_resolver(),
    )
    .await
    .unwrap();

    assert_eq!(page2.num_hits, 6);
    assert_eq!(page2.hits.len(), 1);
    let page_2_hits = page2
        .hits
        .iter()
        .map(|hit| hit.partial_hit.clone().unwrap())
        .collect::<Vec<_>>();
    let split_id = page_2_hits[0].split_id.clone();
    // for the timestamp field we convert to sort_datetime_format repr as I64
    assert_eq!(
        page_2_hits,
        vec![PartialHit {
            sort_value: Some(SortByValue { sort_value: None }),
            sort_value2: Some(SortValue::I64(1_000_000_006_000).into()),
            split_id: split_id.clone(),
            segment_ord: 0,
            doc_id: 5,
        },]
    );

    test_sandbox.assert_quit().await;
    Ok(())
}

#[tokio::test]
async fn test_single_node_splits_by_outcome() -> anyhow::Result<()> {
    let index_id = "test-splits-by-outcome";
    let doc_mapping_yaml = r#"
            field_mappings:
              - name: body
                type: text
              - name: ts
                type: datetime
                input_formats:
                    - "rfc3339"
                    - "unix_timestamp"
                fast: true
            timestamp_field: ts
            mode: lenient
        "#;
    let test_sandbox = TestSandbox::create(index_id, doc_mapping_yaml, "{}", &["body"]).await?;

    // Three splits with non-overlapping timestamp ranges
    let base_ts = OffsetDateTime::now_utc().unix_timestamp();
    test_sandbox
        .add_documents(vec![
            json!({"body": "old doc 1", "ts": base_ts - 2_000_000}),
            json!({"body": "old doc 2", "ts": base_ts - 1_999_999}),
        ])
        .await?;
    test_sandbox
        .add_documents(vec![
            json!({"body": "mid doc 1", "ts": base_ts - 1_000_000}),
            json!({"body": "mid doc 2", "ts": base_ts - 999_999}),
        ])
        .await?;
    test_sandbox
        .add_documents(vec![
            json!({"body": "new doc 1", "ts": base_ts}),
            json!({"body": "new doc 2", "ts": base_ts + 1}),
        ])
        .await?;

    // All 3 splits should be processed for an unrestricted search.
    let response = single_node_search(
        SearchRequest {
            index_id_patterns: vec![index_id.to_string()],
            query_ast: qast_json_helper("doc", &["body"]),
            max_hits: 10,
            ..Default::default()
        },
        test_sandbox.metastore(),
        test_sandbox.storage_resolver(),
    )
    .await?;
    assert_eq!(response.num_hits, 6);
    let outcomes = response.splits_by_outcome.unwrap();
    assert_eq!(outcomes.processed, 3, "all 3 splits should be processed");
    assert_eq!(outcomes.pruned_before_warmup, 0);
    assert_eq!(outcomes.cancel_before_warmup, 0);
    assert_eq!(outcomes.cancel_warmup, 0);
    assert_eq!(outcomes.cancel_cpu_queue, 0);
    assert_eq!(outcomes.cancel_cpu, 0);

    // With MatchAll, we expect an early optimization that prevents the
    // processing of older splits.
    let response = single_node_search(
        SearchRequest {
            index_id_patterns: vec![index_id.to_string()],
            query_ast: serde_json::to_string(&QueryAst::MatchAll).unwrap(),
            max_hits: 1,
            count_hits: CountHits::Underestimate as i32,
            sort_fields: vec![SortField {
                field_name: "ts".to_string(),
                sort_order: SortOrder::Desc as i32,
                sort_datetime_format: None,
            }],
            ..Default::default()
        },
        test_sandbox.metastore(),
        test_sandbox.storage_resolver(),
    )
    .await?;
    assert_eq!(response.num_hits, 2);
    let outcomes = response.splits_by_outcome.unwrap();
    assert_eq!(outcomes.processed, 1);
    assert_eq!(outcomes.pruned_before_warmup, 2);

    // MatchAll + max_hits=0 + CountAll triggers the metadata-count fast path: the split's
    // stored num_docs is used directly without opening the tantivy index.
    let response = single_node_search(
        SearchRequest {
            index_id_patterns: vec![index_id.to_string()],
            query_ast: serde_json::to_string(&QueryAst::MatchAll).unwrap(),
            max_hits: 0,
            count_hits: CountHits::CountAll as i32,
            ..Default::default()
        },
        test_sandbox.metastore(),
        test_sandbox.storage_resolver(),
    )
    .await?;
    assert_eq!(response.num_hits, 6);
    let outcomes = response.splits_by_outcome.unwrap();
    assert_eq!(outcomes.processed_from_metadata, 3);
    assert_eq!(outcomes.processed, 0);
    assert_eq!(outcomes.pruned_before_warmup, 0);

    // MatchAll with a time range that fully covers 1 split but only partially
    // overlaps the 2 others
    let response = single_node_search(
        SearchRequest {
            index_id_patterns: vec![index_id.to_string()],
            query_ast: serde_json::to_string(&QueryAst::MatchAll).unwrap(),
            max_hits: 0,
            count_hits: CountHits::CountAll as i32,
            start_timestamp: Some(base_ts - 1_999_999),
            end_timestamp: Some(base_ts + 1),
            ..Default::default()
        },
        test_sandbox.metastore(),
        test_sandbox.storage_resolver(),
    )
    .await?;
    // split 1: 1 doc (base_ts-1_999_999), split 2: 2 docs, split 3: 1 doc (base_ts)
    assert_eq!(response.num_hits, 4);
    let outcomes = response.splits_by_outcome.unwrap();
    assert_eq!(outcomes.processed_from_metadata, 1);
    assert_eq!(outcomes.processed, 2);
    assert_eq!(outcomes.pruned_before_warmup, 0);

    test_sandbox.assert_quit().await;
    Ok(())
}

/// Pages through an index with `search_after` while sorting on a datetime field and a UUID
/// keyword field, building each cursor only from the previous page's sort values (round-tripped
/// through JSON, as the Elasticsearch-compatible API does). Checks every document comes back
/// exactly once, in the expected order.
async fn check_search_after_datetime_and_uuid(
    fast_precision: &str,
    sort_datetime_format: Option<SortDatetimeFormat>,
    datetime_first: bool,
    ts_order: SortOrder,
    uuid_order: SortOrder,
) -> anyhow::Result<()> {
    let index_id = format!(
        "search-after-dt-uuid-{fast_precision}-{datetime_first}-{}-{}",
        ts_order.as_str_name(),
        uuid_order.as_str_name()
    )
    .to_lowercase()
    .replace('_', "-");
    let doc_mapping_yaml = format!(
        r#"
            field_mappings:
              - name: ts
                type: datetime
                fast: true
                fast_precision: {fast_precision}
                input_formats: [rfc3339]
              - name: uuid
                type: text
                tokenizer: raw
                fast: true
            timestamp_field: ts
        "#
    );
    let test_sandbox = TestSandbox::create(&index_id, &doc_mapping_yaml, "{}", &["uuid"]).await?;

    // Microsecond offsets chosen to create ties at every precision: same second, same
    // millisecond, sub-millisecond differences, and values straddling second boundaries.
    let base_micros: i64 = 1_700_000_000 * 1_000_000;
    let offsets_micros: [i64; 9] = [
        0, 1, 500, 1_000, 1_700, 999_999, 1_000_000, 1_000_500, 2_000_000,
    ];
    let mut rng_state: u64 = 0x9E37_79B9_7F4A_7C15;
    let mut next_rand = || {
        rng_state = rng_state
            .wrapping_mul(6364136223846793005)
            .wrapping_add(1442695040888963407);
        rng_state
    };
    let mut all_docs: Vec<(i64, String)> = Vec::new();
    for _split in 0..3 {
        let mut split_docs = Vec::new();
        for _ in 0..15 {
            let ts_micros = base_micros + offsets_micros[(next_rand() >> 33) as usize % 9];
            let (a, b) = (next_rand(), next_rand());
            let uuid = format!(
                "{:08x}-{:04x}-4{:03x}-8{:03x}-{:012x}",
                a >> 32,
                (a >> 16) & 0xffff,
                a & 0xfff,
                (b >> 48) & 0xfff,
                b & 0xffff_ffff_ffff
            );
            let ts_rfc3339 = OffsetDateTime::from_unix_timestamp_nanos(ts_micros as i128 * 1_000)
                .unwrap()
                .format(&tantivy::time::format_description::well_known::Rfc3339)
                .unwrap();
            split_docs.push(json!({"ts": ts_rfc3339, "uuid": uuid}));
            all_docs.push((ts_micros, uuid));
        }
        test_sandbox.add_documents(split_docs).await?;
    }

    let truncate_micros = match fast_precision {
        "seconds" => 1_000_000,
        "milliseconds" => 1_000,
        "microseconds" => 1,
        _ => unreachable!(),
    };
    let apply_order = |ordering: Ordering, order: SortOrder| match order {
        SortOrder::Asc => ordering,
        SortOrder::Desc => ordering.reverse(),
    };
    let mut expected = all_docs.clone();
    expected.sort_by(|(ts_a, uuid_a), (ts_b, uuid_b)| {
        let ts_cmp = apply_order(
            (ts_a / truncate_micros).cmp(&(ts_b / truncate_micros)),
            ts_order,
        );
        let uuid_cmp = apply_order(uuid_a.cmp(uuid_b), uuid_order);
        if datetime_first {
            ts_cmp.then(uuid_cmp)
        } else {
            uuid_cmp.then(ts_cmp)
        }
    });
    let expected_uuids: Vec<String> = expected.into_iter().map(|(_, uuid)| uuid).collect();

    let ts_sort_field = SortField {
        field_name: "ts".to_string(),
        sort_order: ts_order as i32,
        sort_datetime_format: sort_datetime_format.map(|format| format as i32),
    };
    let uuid_sort_field = SortField {
        field_name: "uuid".to_string(),
        sort_order: uuid_order as i32,
        sort_datetime_format: None,
    };
    let sort_fields = if datetime_first {
        vec![ts_sort_field, uuid_sort_field]
    } else {
        vec![uuid_sort_field, ts_sort_field]
    };

    let mut search_after: Option<PartialHit> = None;
    let mut actual_uuids: Vec<String> = Vec::new();
    for _page in 0..100 {
        let response = single_node_search(
            SearchRequest {
                index_id_patterns: vec![index_id.clone()],
                query_ast: qast_json_helper("*", &["uuid"]),
                max_hits: 4,
                sort_fields: sort_fields.clone(),
                search_after: search_after.clone(),
                ..Default::default()
            },
            test_sandbox.metastore(),
            test_sandbox.storage_resolver(),
        )
        .await?;
        let Some(last_hit) = response.hits.last() else {
            break;
        };
        for hit in &response.hits {
            let partial_hit = hit.partial_hit.as_ref().unwrap();
            let uuid_sort_value = if datetime_first {
                &partial_hit.sort_value2
            } else {
                &partial_hit.sort_value
            };
            let Some(SortValue::Str(uuid)) = uuid_sort_value.clone().unwrap().sort_value else {
                panic!("expected a string uuid sort value, got {uuid_sort_value:?}");
            };
            actual_uuids.push(uuid);
        }
        // Mimic an Elasticsearch client: only the sort values travel back, as JSON.
        let last_partial_hit = last_hit.partial_hit.as_ref().unwrap();
        let roundtrip = |value: &Option<SortByValue>| {
            SortByValue::try_from_json(value.clone().unwrap().into_json())
        };
        search_after = Some(PartialHit {
            sort_value: roundtrip(&last_partial_hit.sort_value),
            sort_value2: roundtrip(&last_partial_hit.sort_value2),
            ..Default::default()
        });
    }

    assert_eq!(
        actual_uuids, expected_uuids,
        "precision={fast_precision} datetime_first={datetime_first} ts={ts_order:?} \
         uuid={uuid_order:?}"
    );
    test_sandbox.assert_quit().await;
    Ok(())
}

#[tokio::test]
async fn test_search_after_datetime_and_uuid() -> anyhow::Result<()> {
    for fast_precision in ["seconds", "milliseconds"] {
        for datetime_first in [true, false] {
            for ts_order in [SortOrder::Desc, SortOrder::Asc] {
                for uuid_order in [SortOrder::Asc, SortOrder::Desc] {
                    check_search_after_datetime_and_uuid(
                        fast_precision,
                        None,
                        datetime_first,
                        ts_order,
                        uuid_order,
                    )
                    .await?;
                }
            }
        }
    }
    Ok(())
}

/// With sub-millisecond fast precision, the default millisecond cursor is lossy (documents get
/// skipped), so the cursor must be requested in nanoseconds.
#[tokio::test]
async fn test_search_after_datetime_microseconds_and_uuid() -> anyhow::Result<()> {
    for datetime_first in [true, false] {
        for ts_order in [SortOrder::Desc, SortOrder::Asc] {
            check_search_after_datetime_and_uuid(
                "microseconds",
                Some(SortDatetimeFormat::UnixTimestampNanos),
                datetime_first,
                ts_order,
                SortOrder::Asc,
            )
            .await?;
        }
    }
    Ok(())
}
