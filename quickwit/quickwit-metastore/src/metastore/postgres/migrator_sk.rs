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

use std::collections::BTreeMap;

use quickwit_proto::metastore::{MetastoreError, MetastoreResult};
use sqlx::migrate::{Migrate, Migrator};
use sqlx::{Acquire, PgConnection, Postgres};
use tracing::{error, instrument};

use super::pool::TrackedPool;

fn get_migrations() -> Migrator {
    sqlx::migrate!("migrations_sk/postgresql")
}

/// Configure the search path to a separate schema
///
/// This is necessary to create a separate migration table for schema changes
/// belonging to the fork.
async fn set_schema_to_fork_migrations_temporarily(conn: &mut PgConnection) -> MetastoreResult<()> {
    sqlx::query("SET LOCAL search_path TO sk_fork_migrations")
        .execute(conn)
        .await?;
    Ok(())
}

/// Runs migrations in parallel to the upstream migrations
///
/// We should restrain to simple schema changes that do not interfere with
/// upstream migrations (e.g., adding columns).
#[instrument(skip_all)]
pub(super) async fn run_fork_migrations(
    pool: &TrackedPool<Postgres>,
    skip_migrations: bool,
    skip_locking: bool,
) -> MetastoreResult<()> {
    let mut tx = pool.begin().await?;
    let conn = tx.acquire().await?;

    if !skip_migrations {
        sqlx::query("CREATE SCHEMA IF NOT EXISTS sk_fork_migrations")
            .execute(&mut *conn)
            .await?;
    }

    set_schema_to_fork_migrations_temporarily(&mut *conn).await?;

    let mut migrator = get_migrations();

    if skip_locking {
        migrator.set_locking(false);
    }

    if !skip_migrations {
        // this is an hidden function, made to get "around the annoying "implementation of `Acquire`
        // is not general enough" error", which is the error we get otherwise.
        let migrate_result = migrator.run_direct(conn).await;

        let Err(migrate_error) = migrate_result else {
            tx.commit().await?;
            return Ok(());
        };
        tx.rollback().await?;
        error!(error=%migrate_error, "failed to run PostgreSQL migrations");

        Err(MetastoreError::Internal {
            message: "failed to run PostgreSQL migrations".to_string(),
            cause: migrate_error.to_string(),
        })
    } else {
        check_migrations(migrator, conn).await
    }
}

async fn check_migrations(migrator: Migrator, conn: &mut PgConnection) -> MetastoreResult<()> {
    let dirty = match conn.dirty_version().await {
        Ok(dirty) => dirty,
        Err(migrate_error) => {
            error!(error=%migrate_error, "failed to validate PostgreSQL migrations");

            return Err(MetastoreError::Internal {
                message: "failed to validate PostgreSQL migrations".to_string(),
                cause: migrate_error.to_string(),
            });
        }
    };
    if let Some(dirty) = dirty {
        error!("migration {dirty} is dirty");

        return Err(MetastoreError::Internal {
            message: "failed to validate PostgreSQL migrations".to_string(),
            cause: format!("migration {dirty} is dirty"),
        });
    };
    let applied_migrations = match conn.list_applied_migrations().await {
        Ok(applied_migrations) => applied_migrations,
        Err(migrate_error) => {
            error!(error=%migrate_error, "failed to validate PostgreSQL migrations");

            return Err(MetastoreError::Internal {
                message: "failed to validate PostgreSQL migrations".to_string(),
                cause: migrate_error.to_string(),
            });
        }
    };
    let expected_migrations: BTreeMap<_, _> = migrator
        .iter()
        .filter(|migration| migration.migration_type.is_up_migration())
        .map(|migration| (migration.version, migration))
        .collect();
    if applied_migrations.len() < expected_migrations.len() {
        error!(
            "missing migrations, expected {} migrations, only {} present in database",
            expected_migrations.len(),
            applied_migrations.len()
        );

        return Err(MetastoreError::Internal {
            message: "failed to validate PostgreSQL migrations".to_string(),
            cause: format!(
                "missing migrations, expected {} migrations, only {} present in database",
                expected_migrations.len(),
                applied_migrations.len()
            ),
        });
    }
    for applied_migration in applied_migrations {
        let Some(migration) = expected_migrations.get(&applied_migration.version) else {
            error!(
                "found unknown migration {} in database",
                applied_migration.version
            );

            return Err(MetastoreError::Internal {
                message: "failed to validate PostgreSQL migrations".to_string(),
                cause: format!(
                    "found unknown migration {} in database",
                    applied_migration.version
                ),
            });
        };
        if migration.checksum != applied_migration.checksum {
            error!(
                "migration {} differ between database and expected value",
                applied_migration.version
            );

            return Err(MetastoreError::Internal {
                message: "failed to validate PostgreSQL migrations".to_string(),
                cause: format!(
                    "migration {} differ between database and expected value",
                    applied_migration.version
                ),
            });
        }
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use std::time::Duration;

    use quickwit_common::uri::Uri;
    use sqlx::migrate::{Migrate, Migration};
    use sqlx::{Acquire, Postgres};

    use super::{get_migrations, run_fork_migrations};
    use crate::metastore::postgres::migrator::run_migrations;
    use crate::metastore::postgres::migrator_sk::set_schema_to_fork_migrations_temporarily;
    use crate::metastore::postgres::pool::TrackedPool;
    use crate::metastore::postgres::utils::establish_connection;

    async fn get_search_path(pool: &TrackedPool<Postgres>) -> String {
        let mut conn = pool.acquire().await.unwrap();
        sqlx::query_scalar("SHOW search_path")
            .fetch_one(&mut *conn)
            .await
            .unwrap()
    }

    #[tokio::test]
    #[serial_test::file_serial]
    async fn test_metastore_check_migration() {
        let _ = tracing_subscriber::fmt::try_init();

        dotenvy::dotenv().ok();
        let uri: Uri = std::env::var("QW_TEST_DATABASE_URL")
            .expect("environment variable `QW_TEST_DATABASE_URL` should be set")
            .parse()
            .expect("environment variable `QW_TEST_DATABASE_URL` should be a valid URI");

        {
            let connection_pool =
                establish_connection(&uri, 1, 1, Duration::from_secs(2), None, None, false)
                    .await
                    .unwrap();

            let original_search_path = get_search_path(&connection_pool).await;

            // make sure upstream migrations are run
            run_migrations(&connection_pool, false, false)
                .await
                .unwrap();

            run_fork_migrations(&connection_pool, false, false)
                .await
                .unwrap();

            // we just ran migration, nothing else to run
            run_fork_migrations(&connection_pool, true, false)
                .await
                .unwrap();

            let migrations = get_migrations();
            let last_migration = migrations
                .iter()
                .map(|migration| migration.version)
                .max()
                .expect("no migration exists?");
            let up_migration = migrations
                .iter()
                .find(|migration| {
                    migration.version == last_migration
                        && migration.migration_type.is_up_migration()
                })
                .unwrap();
            let down_migration = migrations
                .iter()
                .find(|migration| {
                    migration.version == last_migration
                        && migration.migration_type.is_down_migration()
                })
                .unwrap();

            // verify that the search path modification doesn't leak
            let current_search_path = get_search_path(&connection_pool).await;
            assert_eq!(
                original_search_path, current_search_path,
                "search_path should not be modified after migrations"
            );

            // check that a read only migration that wasn't already applied fails
            {
                let mut tx = connection_pool.begin().await.unwrap();
                let conn = tx.acquire().await.unwrap();
                set_schema_to_fork_migrations_temporarily(&mut *conn)
                    .await
                    .unwrap();
                conn.revert(down_migration).await.unwrap();
                tx.commit().await.unwrap();
            }

            run_fork_migrations(&connection_pool, true, false)
                .await
                .unwrap_err();

            {
                let mut tx = connection_pool.begin().await.unwrap();
                let conn = tx.acquire().await.unwrap();
                set_schema_to_fork_migrations_temporarily(&mut *conn)
                    .await
                    .unwrap();
                conn.apply(up_migration).await.unwrap();
                tx.commit().await.unwrap();
            }
        }

        {
            let connection_pool =
                establish_connection(&uri, 1, 5, Duration::from_secs(2), None, None, true)
                    .await
                    .unwrap();
            // error because we are in read only mode, and we try to run migrations
            run_fork_migrations(&connection_pool, false, false)
                .await
                .unwrap_err();
            // okay because all migrations were already run before
            run_fork_migrations(&connection_pool, true, false)
                .await
                .unwrap();
        }
    }

    /// Version of the migration that creates the `source_checkpoints` table.
    const SOURCE_CHECKPOINTS_MIGRATION_VERSION: i64 = 2;
    /// Version of the migration that drops the triggers syncing that table from the index
    /// metadata.
    const DROP_SYNC_TRIGGERS_MIGRATION_VERSION: i64 = 3;

    fn find_migration(version: i64, is_up_migration: bool) -> Migration {
        get_migrations()
            .iter()
            .find(|migration| {
                migration.version == version
                    && migration.migration_type.is_up_migration() == is_up_migration
            })
            .unwrap()
            .clone()
    }

    /// Applies an up migration, or reverts a down one.
    async fn run_migration(
        pool: &TrackedPool<Postgres>,
        migration: &Migration,
    ) -> anyhow::Result<()> {
        let mut tx = pool.begin().await?;
        let conn = tx.acquire().await?;
        set_schema_to_fork_migrations_temporarily(&mut *conn).await?;
        if migration.migration_type.is_up_migration() {
            conn.apply(migration).await?;
        } else {
            conn.revert(migration).await?;
        }
        tx.commit().await?;
        Ok(())
    }

    /// Reverts the migrations down to the one that creates the `source_checkpoints` table,
    /// included.
    async fn revert_source_checkpoints(pool: &TrackedPool<Postgres>) {
        run_migration(
            pool,
            &find_migration(DROP_SYNC_TRIGGERS_MIGRATION_VERSION, false),
        )
        .await
        .unwrap();
        run_migration(
            pool,
            &find_migration(SOURCE_CHECKPOINTS_MIGRATION_VERSION, false),
        )
        .await
        .unwrap();
    }

    /// Reverts the migration that drops the triggers syncing the `source_checkpoints`
    /// table from the index metadata: its down migration recreates them.
    async fn revert_to_sync_triggers(pool: &TrackedPool<Postgres>) {
        run_migration(
            pool,
            &find_migration(DROP_SYNC_TRIGGERS_MIGRATION_VERSION, false),
        )
        .await
        .unwrap();
    }

    async fn num_sync_triggers(pool: &TrackedPool<Postgres>) -> i64 {
        sqlx::query_scalar(
            "SELECT COUNT(*) FROM pg_trigger WHERE tgname LIKE 'sync_source_checkpoints_%'",
        )
        .fetch_one(pool)
        .await
        .unwrap()
    }

    /// Waits until a migration whose SQL contains `sql_snippet` waits for a lock.
    async fn wait_for_migration_to_wait_for_lock(pool: &TrackedPool<Postgres>, sql_snippet: &str) {
        tokio::time::timeout(Duration::from_secs(5), async {
            loop {
                let num_waiting_migrations: i64 = sqlx::query_scalar(
                    "SELECT COUNT(*) FROM pg_stat_activity WHERE wait_event_type = 'Lock' AND \
                     STRPOS(query, $1) > 0",
                )
                .bind(sql_snippet)
                .fetch_one(pool)
                .await
                .unwrap();
                if num_waiting_migrations > 0 {
                    break;
                }
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
        })
        .await
        .expect("the migration should wait for a lock");
    }

    async fn stored_checkpoints(
        pool: &TrackedPool<Postgres>,
        index_uid: &str,
    ) -> Vec<(String, String, String)> {
        sqlx::query_as(
            "SELECT source_id, partition_id, position FROM source_checkpoints WHERE index_uid = \
             $1 ORDER BY source_id, partition_id",
        )
        .bind(index_uid)
        .fetch_all(pool)
        .await
        .unwrap()
    }

    #[tokio::test]
    #[serial_test::file_serial]
    async fn test_source_checkpoints_migration_backfills_existing_checkpoints() {
        use quickwit_common::rand::append_random_suffix;
        use quickwit_proto::types::Position;

        use crate::IndexMetadata;
        use crate::checkpoint::{IndexCheckpointDelta, PartitionId, SourceCheckpointDelta};

        dotenvy::dotenv().ok();
        let uri: Uri = std::env::var("QW_TEST_DATABASE_URL")
            .expect("environment variable `QW_TEST_DATABASE_URL` should be set")
            .parse()
            .expect("environment variable `QW_TEST_DATABASE_URL` should be a valid URI");
        let connection_pool =
            establish_connection(&uri, 1, 5, Duration::from_secs(2), None, None, false)
                .await
                .unwrap();
        run_migrations(&connection_pool, false, false)
            .await
            .unwrap();
        run_fork_migrations(&connection_pool, false, false)
            .await
            .unwrap();

        // Revert the migration, so that the index below is written as a metastore that
        // predates it would: without the triggers.
        revert_source_checkpoints(&connection_pool).await;
        let index_id = append_random_suffix("test-source-checkpoints-backfill");
        let mut index_metadata =
            IndexMetadata::for_test(&index_id, &format!("ram:///indexes/{index_id}"));
        let source_delta = SourceCheckpointDelta::from_partition_delta(
            PartitionId::from("0"),
            Position::Beginning,
            Position::offset(42u64),
        )
        .unwrap();
        index_metadata
            .checkpoint
            .try_apply_delta(IndexCheckpointDelta {
                source_id: "test-source".to_string(),
                source_delta,
            })
            .unwrap();
        let index_uid = index_metadata.index_uid.to_string();
        sqlx::query(
            "INSERT INTO indexes (index_uid, index_id, index_metadata_json) VALUES ($1, $2, $3)",
        )
        .bind(&index_uid)
        .bind(&index_id)
        .bind(serde_json::to_string(&index_metadata).unwrap())
        .execute(&connection_pool)
        .await
        .unwrap();

        run_migration(
            &connection_pool,
            &find_migration(SOURCE_CHECKPOINTS_MIGRATION_VERSION, true),
        )
        .await
        .unwrap();
        let row = |partition_id: &str, offset: u64| {
            (
                "test-source".to_string(),
                partition_id.to_string(),
                Position::offset(offset).to_string(),
            )
        };
        assert_eq!(
            stored_checkpoints(&connection_pool, &index_uid).await,
            [row("0", 42)]
        );

        // The triggers keep the rows in sync with metadata written as a metastore that predates
        // the table does: in the JSON only.
        async fn write_index_metadata(
            pool: &TrackedPool<Postgres>,
            index_metadata: &IndexMetadata,
        ) {
            sqlx::query("UPDATE indexes SET index_metadata_json = $1 WHERE index_uid = $2")
                .bind(serde_json::to_string(index_metadata).unwrap())
                .bind(index_metadata.index_uid.to_string())
                .execute(pool)
                .await
                .unwrap();
        }
        let partition_delta =
            |partition_id: &str, from_position: Position, to_position| IndexCheckpointDelta {
                source_id: "test-source".to_string(),
                source_delta: SourceCheckpointDelta::from_partition_delta(
                    PartitionId::from(partition_id),
                    from_position,
                    to_position,
                )
                .unwrap(),
            };
        for delta in [
            partition_delta("0", Position::offset(42u64), Position::offset(50u64)),
            partition_delta("1", Position::Beginning, Position::offset(7u64)),
        ] {
            index_metadata.checkpoint.try_apply_delta(delta).unwrap();
        }
        write_index_metadata(&connection_pool, &index_metadata).await;
        assert_eq!(
            stored_checkpoints(&connection_pool, &index_uid).await,
            [row("0", 50), row("1", 7)]
        );

        // Partitions that are gone from the checkpoint are deleted.
        index_metadata.checkpoint.reset_source("test-source");
        index_metadata
            .checkpoint
            .try_apply_delta(partition_delta(
                "1",
                Position::Beginning,
                Position::offset(7u64),
            ))
            .unwrap();
        write_index_metadata(&connection_pool, &index_metadata).await;
        let expected_checkpoints = vec![row("1", 7)];
        assert_eq!(
            stored_checkpoints(&connection_pool, &index_uid).await,
            expected_checkpoints
        );

        // Metadata without a checkpoint field leaves the rows untouched.
        sqlx::query(
            "UPDATE indexes SET index_metadata_json = (index_metadata_json::JSONB - \
             'checkpoint')::TEXT WHERE index_uid = $1",
        )
        .bind(&index_uid)
        .execute(&connection_pool)
        .await
        .unwrap();
        assert_eq!(
            stored_checkpoints(&connection_pool, &index_uid).await,
            expected_checkpoints
        );

        sqlx::query("DELETE FROM indexes WHERE index_uid = $1")
            .bind(&index_uid)
            .execute(&connection_pool)
            .await
            .unwrap();
        assert!(
            stored_checkpoints(&connection_pool, &index_uid)
                .await
                .is_empty()
        );
        run_migration(
            &connection_pool,
            &find_migration(DROP_SYNC_TRIGGERS_MIGRATION_VERSION, true),
        )
        .await
        .unwrap();
    }

    /// A publish from a metastore that predates the migration locks its index row, then
    /// writes the metadata. The migration must wait for it rather than deadlock with it.
    #[tokio::test]
    #[serial_test::file_serial]
    async fn test_source_checkpoints_migration_waits_for_publish_in_progress() {
        use quickwit_common::rand::append_random_suffix;
        use quickwit_proto::types::Position;

        use crate::IndexMetadata;
        use crate::checkpoint::{IndexCheckpointDelta, PartitionId, SourceCheckpointDelta};

        dotenvy::dotenv().ok();
        let uri: Uri = std::env::var("QW_TEST_DATABASE_URL")
            .expect("environment variable `QW_TEST_DATABASE_URL` should be set")
            .parse()
            .expect("environment variable `QW_TEST_DATABASE_URL` should be a valid URI");
        let connection_pool =
            establish_connection(&uri, 1, 5, Duration::from_secs(2), None, None, false)
                .await
                .unwrap();
        run_migrations(&connection_pool, false, false)
            .await
            .unwrap();
        run_fork_migrations(&connection_pool, false, false)
            .await
            .unwrap();

        revert_source_checkpoints(&connection_pool).await;
        let index_id = append_random_suffix("test-source-checkpoints-deadlock");
        let mut index_metadata =
            IndexMetadata::for_test(&index_id, &format!("ram:///indexes/{index_id}"));
        let partition_delta =
            |from_position: Position, to_position: Position| IndexCheckpointDelta {
                source_id: "test-source".to_string(),
                source_delta: SourceCheckpointDelta::from_partition_delta(
                    PartitionId::from("0"),
                    from_position,
                    to_position,
                )
                .unwrap(),
            };
        // The backfill inserts a row for this index, so it checks its foreign key.
        index_metadata
            .checkpoint
            .try_apply_delta(partition_delta(
                Position::Beginning,
                Position::offset(10u64),
            ))
            .unwrap();
        let index_uid = index_metadata.index_uid.to_string();
        sqlx::query(
            "INSERT INTO indexes (index_uid, index_id, index_metadata_json) VALUES ($1, $2, $3)",
        )
        .bind(&index_uid)
        .bind(&index_id)
        .bind(serde_json::to_string(&index_metadata).unwrap())
        .execute(&connection_pool)
        .await
        .unwrap();

        // The publish locks its index row.
        let mut publish_tx = connection_pool.begin().await.unwrap();
        sqlx::query("SELECT 1 FROM indexes WHERE index_uid = $1 FOR UPDATE")
            .bind(&index_uid)
            .execute(publish_tx.as_mut())
            .await
            .unwrap();

        // The migration starts and waits for a lock.
        let migration_pool = connection_pool.clone();
        let up_migration = find_migration(SOURCE_CHECKPOINTS_MIGRATION_VERSION, true);
        let migration_handle =
            tokio::spawn(async move { run_migration(&migration_pool, &up_migration).await });
        wait_for_migration_to_wait_for_lock(&connection_pool, "SET LOCAL lock_timeout").await;

        // The publish writes the metadata and commits.
        index_metadata
            .checkpoint
            .try_apply_delta(partition_delta(
                Position::offset(10u64),
                Position::offset(42u64),
            ))
            .unwrap();
        sqlx::query("UPDATE indexes SET index_metadata_json = $1 WHERE index_uid = $2")
            .bind(serde_json::to_string(&index_metadata).unwrap())
            .bind(&index_uid)
            .execute(publish_tx.as_mut())
            .await
            .unwrap();
        publish_tx.commit().await.unwrap();

        // The migration then completes and backfills the published checkpoint.
        tokio::time::timeout(Duration::from_secs(10), migration_handle)
            .await
            .expect("the migration should complete")
            .unwrap()
            .unwrap();
        assert_eq!(
            stored_checkpoints(&connection_pool, &index_uid).await,
            [(
                "test-source".to_string(),
                "0".to_string(),
                Position::offset(42u64).to_string()
            )]
        );

        sqlx::query("DELETE FROM indexes WHERE index_uid = $1")
            .bind(&index_uid)
            .execute(&connection_pool)
            .await
            .unwrap();
        run_migration(
            &connection_pool,
            &find_migration(DROP_SYNC_TRIGGERS_MIGRATION_VERSION, true),
        )
        .await
        .unwrap();
    }

    /// The triggers are dropped while a metastore that still writes the positions to the
    /// index metadata, and relies on them, publishes: the migration waits for the publish
    /// rather than deadlock with it, and the positions of the table are kept afterwards.
    #[tokio::test]
    #[serial_test::file_serial]
    async fn test_drop_sync_triggers_migration_waits_for_publish_in_progress() {
        use quickwit_common::rand::append_random_suffix;
        use quickwit_proto::types::Position;

        use crate::IndexMetadata;
        use crate::checkpoint::{IndexCheckpointDelta, PartitionId, SourceCheckpointDelta};

        dotenvy::dotenv().ok();
        let uri: Uri = std::env::var("QW_TEST_DATABASE_URL")
            .expect("environment variable `QW_TEST_DATABASE_URL` should be set")
            .parse()
            .expect("environment variable `QW_TEST_DATABASE_URL` should be a valid URI");
        let connection_pool =
            establish_connection(&uri, 1, 5, Duration::from_secs(2), None, None, false)
                .await
                .unwrap();
        run_migrations(&connection_pool, false, false)
            .await
            .unwrap();
        run_fork_migrations(&connection_pool, false, false)
            .await
            .unwrap();
        assert_eq!(num_sync_triggers(&connection_pool).await, 0);
        revert_to_sync_triggers(&connection_pool).await;
        assert_eq!(num_sync_triggers(&connection_pool).await, 2);

        let index_id = append_random_suffix("test-drop-sync-triggers");
        let mut index_metadata =
            IndexMetadata::for_test(&index_id, &format!("ram:///indexes/{index_id}"));
        let partition_delta =
            |from_position: Position, to_position: Position| IndexCheckpointDelta {
                source_id: "test-source".to_string(),
                source_delta: SourceCheckpointDelta::from_partition_delta(
                    PartitionId::from("0"),
                    from_position,
                    to_position,
                )
                .unwrap(),
            };
        index_metadata
            .checkpoint
            .try_apply_delta(partition_delta(
                Position::Beginning,
                Position::offset(10u64),
            ))
            .unwrap();
        let index_uid = index_metadata.index_uid.to_string();
        sqlx::query(
            "INSERT INTO indexes (index_uid, index_id, index_metadata_json) VALUES ($1, $2, $3)",
        )
        .bind(&index_uid)
        .bind(&index_id)
        .bind(serde_json::to_string(&index_metadata).unwrap())
        .execute(&connection_pool)
        .await
        .unwrap();

        // The publish locks its index row.
        let mut publish_tx = connection_pool.begin().await.unwrap();
        sqlx::query("SELECT 1 FROM indexes WHERE index_uid = $1 FOR UPDATE")
            .bind(&index_uid)
            .execute(publish_tx.as_mut())
            .await
            .unwrap();

        // The migration starts and waits for the lock on `indexes`.
        let migration_pool = connection_pool.clone();
        let up_migration = find_migration(DROP_SYNC_TRIGGERS_MIGRATION_VERSION, true);
        let migration_handle =
            tokio::spawn(async move { run_migration(&migration_pool, &up_migration).await });
        wait_for_migration_to_wait_for_lock(&connection_pool, "DROP TRIGGER").await;

        // The publish writes the metadata, which fires the triggers, and commits.
        index_metadata
            .checkpoint
            .try_apply_delta(partition_delta(
                Position::offset(10u64),
                Position::offset(42u64),
            ))
            .unwrap();
        sqlx::query("UPDATE indexes SET index_metadata_json = $1 WHERE index_uid = $2")
            .bind(serde_json::to_string(&index_metadata).unwrap())
            .bind(&index_uid)
            .execute(publish_tx.as_mut())
            .await
            .unwrap();
        publish_tx.commit().await.unwrap();

        // The migration then completes.
        tokio::time::timeout(Duration::from_secs(10), migration_handle)
            .await
            .expect("the migration should complete")
            .unwrap()
            .unwrap();
        assert_eq!(num_sync_triggers(&connection_pool).await, 0);
        let expected_checkpoints = [(
            "test-source".to_string(),
            "0".to_string(),
            Position::offset(42u64).to_string(),
        )];
        assert_eq!(
            stored_checkpoints(&connection_pool, &index_uid).await,
            expected_checkpoints
        );

        // Metadata without the positions no longer deletes them from the table.
        index_metadata.checkpoint.reset_source("test-source");
        index_metadata.checkpoint.add_source("test-source");
        sqlx::query("UPDATE indexes SET index_metadata_json = $1 WHERE index_uid = $2")
            .bind(serde_json::to_string(&index_metadata).unwrap())
            .bind(&index_uid)
            .execute(&connection_pool)
            .await
            .unwrap();
        assert_eq!(
            stored_checkpoints(&connection_pool, &index_uid).await,
            expected_checkpoints
        );

        sqlx::query("DELETE FROM indexes WHERE index_uid = $1")
            .bind(&index_uid)
            .execute(&connection_pool)
            .await
            .unwrap();
    }

    /// Reverting the migration that drops the triggers puts the positions back into the
    /// index metadata, and recreates triggers that keep the positions of a source the
    /// metadata keeps an empty checkpoint for.
    #[tokio::test]
    #[serial_test::file_serial]
    async fn test_drop_sync_triggers_migration_revert_restores_positions() {
        use quickwit_common::rand::append_random_suffix;
        use quickwit_proto::types::Position;

        use crate::IndexMetadata;

        async fn stored_metadata_checkpoint(
            pool: &TrackedPool<Postgres>,
            index_uid: &str,
        ) -> serde_json::Value {
            let checkpoint_json: String = sqlx::query_scalar(
                "SELECT (index_metadata_json::JSONB -> 'checkpoint')::TEXT FROM indexes WHERE \
                 index_uid = $1",
            )
            .bind(index_uid)
            .fetch_one(pool)
            .await
            .unwrap();
            serde_json::from_str(&checkpoint_json).unwrap()
        }

        /// Sets the checkpoint of `test-source` in the metadata, or removes it.
        async fn set_metadata_source_checkpoint(
            pool: &TrackedPool<Postgres>,
            index_uid: &str,
            source_checkpoint_opt: Option<serde_json::Value>,
        ) {
            let query = if let Some(source_checkpoint) = source_checkpoint_opt {
                sqlx::query(
                    "UPDATE indexes SET index_metadata_json = \
                     JSONB_SET(index_metadata_json::JSONB, '{checkpoint,test-source}', \
                     $2::JSONB)::TEXT WHERE index_uid = $1",
                )
                .bind(index_uid)
                .bind(source_checkpoint.to_string())
            } else {
                sqlx::query(
                    "UPDATE indexes SET index_metadata_json = (index_metadata_json::JSONB #- \
                     '{checkpoint,test-source}')::TEXT WHERE index_uid = $1",
                )
                .bind(index_uid)
            };
            query.execute(pool).await.unwrap();
        }

        dotenvy::dotenv().ok();
        let uri: Uri = std::env::var("QW_TEST_DATABASE_URL")
            .expect("environment variable `QW_TEST_DATABASE_URL` should be set")
            .parse()
            .expect("environment variable `QW_TEST_DATABASE_URL` should be a valid URI");
        let connection_pool =
            establish_connection(&uri, 1, 5, Duration::from_secs(2), None, None, false)
                .await
                .unwrap();
        run_migrations(&connection_pool, false, false)
            .await
            .unwrap();
        run_fork_migrations(&connection_pool, false, false)
            .await
            .unwrap();

        // The metadata as the current version writes it: an empty checkpoint per source,
        // the positions in the table only.
        let index_id = append_random_suffix("test-drop-sync-triggers-revert");
        let mut index_metadata =
            IndexMetadata::for_test(&index_id, &format!("ram:///indexes/{index_id}"));
        index_metadata.checkpoint.add_source("test-source");
        index_metadata.checkpoint.add_source("other-source");
        let index_uid = index_metadata.index_uid.to_string();
        sqlx::query(
            "INSERT INTO indexes (index_uid, index_id, index_metadata_json) VALUES ($1, $2, $3)",
        )
        .bind(&index_uid)
        .bind(&index_id)
        .bind(serde_json::to_string(&index_metadata).unwrap())
        .execute(&connection_pool)
        .await
        .unwrap();
        sqlx::query(
            "INSERT INTO source_checkpoints (index_uid, source_id, partition_id, position) VALUES \
             ($1, 'test-source', '0', $2), ($1, 'test-source', '1', $3)",
        )
        .bind(&index_uid)
        .bind(Position::offset(42u64).to_string())
        .bind(Position::offset(7u64).to_string())
        .execute(&connection_pool)
        .await
        .unwrap();

        revert_to_sync_triggers(&connection_pool).await;
        assert_eq!(num_sync_triggers(&connection_pool).await, 2);
        assert_eq!(
            stored_metadata_checkpoint(&connection_pool, &index_uid).await,
            serde_json::json!({
                "test-source": {
                    "0": Position::offset(42u64).to_string(),
                    "1": Position::offset(7u64).to_string(),
                },
                "other-source": {},
            })
        );
        let row = |partition_id: &str, offset: u64| {
            (
                "test-source".to_string(),
                partition_id.to_string(),
                Position::offset(offset).to_string(),
            )
        };

        // A source with an empty checkpoint in the metadata keeps its rows.
        set_metadata_source_checkpoint(&connection_pool, &index_uid, Some(serde_json::json!({})))
            .await;
        assert_eq!(
            stored_checkpoints(&connection_pool, &index_uid).await,
            [row("0", 42), row("1", 7)]
        );

        // A source with positions in the metadata is synced from them.
        set_metadata_source_checkpoint(
            &connection_pool,
            &index_uid,
            Some(serde_json::json!({ "0": Position::offset(50u64).to_string() })),
        )
        .await;
        assert_eq!(
            stored_checkpoints(&connection_pool, &index_uid).await,
            [row("0", 50)]
        );

        // A source absent from the metadata loses its rows.
        set_metadata_source_checkpoint(&connection_pool, &index_uid, None).await;
        assert!(
            stored_checkpoints(&connection_pool, &index_uid)
                .await
                .is_empty()
        );

        sqlx::query("DELETE FROM indexes WHERE index_uid = $1")
            .bind(&index_uid)
            .execute(&connection_pool)
            .await
            .unwrap();
        run_migration(
            &connection_pool,
            &find_migration(DROP_SYNC_TRIGGERS_MIGRATION_VERSION, true),
        )
        .await
        .unwrap();
    }
}
