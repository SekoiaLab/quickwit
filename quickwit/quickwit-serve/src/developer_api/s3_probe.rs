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

//! `/api/developer/s3-probe`: runs a plan of S3 requests from this node and reports how each
//! request was served. See [`quickwit_storage::s3_probe`].
//!
//! The plan runs with the node's S3 credentials and can open thousands of connections, so the
//! endpoint is disabled unless `QW_ENABLE_DEVELOPER_S3_PROBE=true`.

use std::sync::Arc;

use http::StatusCode;
use quickwit_config::S3StorageConfig;
use quickwit_storage::s3_probe::{S3ProbePlan, list_s3_probe_objects, run_s3_probe_plan};
use serde::Deserialize;
use serde_json::json;
use warp::{Filter, Rejection, Reply};

use crate::with_arg;

const ENABLE_ENV_VAR: &str = "QW_ENABLE_DEVELOPER_S3_PROBE";
/// A plan lists its requests as templates, so a few MB is plenty.
const MAX_PLAN_BODY_BYTES: u64 = 16 * 1024 * 1024;

fn is_enabled() -> bool {
    quickwit_common::get_bool_from_env(ENABLE_ENV_VAR, false)
}

fn error_reply(status_code: StatusCode, message: String) -> warp::reply::Response {
    warp::reply::with_status(
        warp::reply::json(&json!({ "message": message })),
        status_code,
    )
    .into_response()
}

fn disabled_reply() -> warp::reply::Response {
    error_reply(
        StatusCode::FORBIDDEN,
        format!("the S3 probe is disabled on this node, set `{ENABLE_ENV_VAR}=true` to enable it"),
    )
}

/// `POST /api/developer/s3-probe` with a plan (JSON), and
/// `GET /api/developer/s3-probe/list?bucket=…&prefix=…&delimiter=…&max_keys=…&continuation_token=…
/// `.
pub(super) fn s3_probe_handlers(
    node_id: String,
    s3_storage_config: S3StorageConfig,
) -> impl Filter<Extract = (impl Reply,), Error = Rejection> + Clone {
    let s3_storage_config = Arc::new(s3_storage_config);
    s3_probe_run_handler(node_id, s3_storage_config.clone())
        .or(s3_probe_list_handler(s3_storage_config))
}

fn s3_probe_run_handler(
    node_id: String,
    s3_storage_config: Arc<S3StorageConfig>,
) -> impl Filter<Extract = (impl Reply,), Error = Rejection> + Clone {
    warp::path!("s3-probe")
        .and(warp::post())
        .and(warp::body::content_length_limit(MAX_PLAN_BODY_BYTES))
        .and(warp::body::json())
        .and(with_arg(node_id))
        .and(with_arg(s3_storage_config))
        .then(
            |plan: S3ProbePlan, node_id: String, s3_storage_config: Arc<S3StorageConfig>| async move {
                if !is_enabled() {
                    return disabled_reply();
                }
                match run_s3_probe_plan(&s3_storage_config, plan).await {
                    Ok(report) => {
                        let mut body = serde_json::to_value(&report).unwrap_or_default();
                        if let Some(object) = body.as_object_mut() {
                            object.insert("node_id".to_string(), json!(node_id));
                        }
                        warp::reply::json(&body).into_response()
                    }
                    Err(error) => error_reply(StatusCode::BAD_REQUEST, format!("{error:#}")),
                }
            },
        )
}

#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
struct ListQueryParams {
    bucket: String,
    prefix: Option<String>,
    delimiter: Option<String>,
    max_keys: Option<i32>,
    continuation_token: Option<String>,
}

fn s3_probe_list_handler(
    s3_storage_config: Arc<S3StorageConfig>,
) -> impl Filter<Extract = (impl Reply,), Error = Rejection> + Clone {
    warp::path!("s3-probe" / "list")
        .and(warp::get())
        .and(warp::query::<ListQueryParams>())
        .and(with_arg(s3_storage_config))
        .then(
            |params: ListQueryParams, s3_storage_config: Arc<S3StorageConfig>| async move {
                if !is_enabled() {
                    return disabled_reply();
                }
                let listing_result = list_s3_probe_objects(
                    &s3_storage_config,
                    &params.bucket,
                    params.prefix.as_deref(),
                    params.delimiter.as_deref(),
                    params.max_keys,
                    params.continuation_token,
                )
                .await;
                match listing_result {
                    Ok(listing) => warp::reply::json(&listing).into_response(),
                    Err(error) => error_reply(StatusCode::BAD_REQUEST, format!("{error:#}")),
                }
            },
        )
}
