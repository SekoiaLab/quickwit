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

//! The positions of the checkpoints stored in the index metadata are read from and
//! written to the `source_checkpoints` table, one row per partition.
//!
//! The `checkpoint` field of the index metadata JSON only decides which sources have
//! a checkpoint: it keeps an empty checkpoint per source (see
//! [`index_metadata_json`]). A source without any row has an empty checkpoint, and a
//! source absent from the JSON (never added, or reset) has none.

use std::collections::HashMap;

use quickwit_proto::metastore::{MetastoreResult, serde_utils};
use quickwit_proto::types::{IndexUid, Position, SourceId};
use sqlx::{Executor, Postgres};

use crate::IndexMetadata;
use crate::checkpoint::{IndexCheckpoint, PartitionId, SourceCheckpoint};

/// Serializes `index_metadata` as it is stored in `index_metadata_json`: without the
/// checkpoint positions, which only live in the `source_checkpoints` table.
///
/// Each source keeps an empty checkpoint, because the keys of the `checkpoint` field
/// tell which sources have a checkpoint: a source without one cannot be indexed.
pub(super) fn index_metadata_json(index_metadata: &IndexMetadata) -> MetastoreResult<String> {
    let mut stored_index_metadata = index_metadata.clone();
    for (_, source_checkpoint) in stored_index_metadata.checkpoint.iter_mut() {
        *source_checkpoint = SourceCheckpoint::default();
    }
    serde_utils::to_json_str(&stored_index_metadata)
}

/// Replaces the positions of the checkpoints of `indexes_metadata` with the rows of the
/// `source_checkpoints` table.
pub(super) async fn load_source_checkpoints<'a, E>(
    executor: E,
    indexes_metadata: &mut [IndexMetadata],
) -> MetastoreResult<()>
where
    E: Executor<'a, Database = Postgres>,
{
    const FETCH_SOURCE_CHECKPOINTS_QUERY: &str =
        include_str!("queries/source_checkpoints/fetch.sql");

    if indexes_metadata
        .iter()
        .all(|index_metadata| index_metadata.checkpoint.is_empty())
    {
        return Ok(());
    }
    let index_uids: Vec<String> = indexes_metadata
        .iter()
        .map(|index_metadata| index_metadata.index_uid.to_string())
        .collect();
    let rows: Vec<(String, SourceId, String, String)> =
        sqlx::query_as(FETCH_SOURCE_CHECKPOINTS_QUERY)
            .bind(&index_uids)
            .fetch_all(executor)
            .await?;

    let mut partitions_per_source: HashMap<(String, SourceId), Vec<(PartitionId, Position)>> =
        HashMap::new();
    for (index_uid, source_id, partition_id, position) in rows {
        partitions_per_source
            .entry((index_uid, source_id))
            .or_default()
            .push((PartitionId::from(partition_id), Position::from(position)));
    }
    for (index_metadata, index_uid) in indexes_metadata.iter_mut().zip(index_uids) {
        for (source_id, source_checkpoint) in index_metadata.checkpoint.iter_mut() {
            *source_checkpoint = partitions_per_source
                .remove(&(index_uid.clone(), source_id.clone()))
                .map(SourceCheckpoint::from_iter)
                .unwrap_or_default();
        }
    }
    Ok(())
}

/// Makes the rows of the `source_checkpoints` table of an index match its checkpoint.
pub(super) async fn sync_source_checkpoints<'a, E>(
    executor: E,
    index_uid: &IndexUid,
    checkpoint: &IndexCheckpoint,
) -> MetastoreResult<()>
where
    E: Executor<'a, Database = Postgres>,
{
    const SYNC_SOURCE_CHECKPOINTS_QUERY: &str = include_str!("queries/source_checkpoints/sync.sql");

    let mut source_ids: Vec<String> = Vec::new();
    let mut partition_ids: Vec<String> = Vec::new();
    let mut positions: Vec<String> = Vec::new();

    for (source_id, source_checkpoint) in checkpoint.iter() {
        for (partition_id, position) in source_checkpoint.iter() {
            source_ids.push(source_id.clone());
            partition_ids.push(partition_id.to_string());
            positions.push(position.to_string());
        }
    }
    sqlx::query(SYNC_SOURCE_CHECKPOINTS_QUERY)
        .bind(index_uid)
        .bind(source_ids)
        .bind(partition_ids)
        .bind(positions)
        .execute(executor)
        .await?;
    Ok(())
}
