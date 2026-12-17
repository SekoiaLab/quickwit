-- Fork migrations run with `search_path` set to the `sk_fork_migrations` schema:
-- every object below is qualified with `public.`.

-- Fail the migration rather than stall publishes if `indexes` cannot be locked
-- quickly. The metastore retries the migration on its next start.
SET LOCAL lock_timeout = '5s';

-- Writes to `indexes` wait until this migration commits, so the time it holds its
-- lock is bounded too: each statement, the backfill included, is expected to take
-- about a second at most.
SET LOCAL statement_timeout = '10s';

-- Lock out every write to `indexes` before doing anything else. The SHARE ROW
-- EXCLUSIVE lock that `CREATE TABLE` and `CREATE TRIGGER` take below is not enough:
-- it lets a publish lock its index row with `SELECT ... FOR UPDATE`, then wait for
-- this migration on its `UPDATE`, while the foreign key check of the backfill waits
-- for that row lock: a deadlock. EXCLUSIVE also conflicts with row locks, so this
-- statement waits for the transactions that hold one to finish, and later ones wait
-- for this migration to commit. Plain reads are not blocked.
LOCK TABLE public.indexes IN EXCLUSIVE MODE;

-- Checkpoints of the sources that do not use the shard API (e.g. Kafka), one row
-- per partition. `index_metadata_json` remains the source of truth: the trigger
-- below derives these rows from it.
CREATE TABLE IF NOT EXISTS public.source_checkpoints (
    index_uid VARCHAR(282) NOT NULL,
    source_id VARCHAR(255) NOT NULL,
    partition_id TEXT NOT NULL,
    position TEXT NOT NULL,
    update_timestamp TIMESTAMP NOT NULL DEFAULT (CURRENT_TIMESTAMP AT TIME ZONE 'UTC'),
    PRIMARY KEY (index_uid, source_id, partition_id),
    FOREIGN KEY (index_uid) REFERENCES public.indexes (index_uid) ON DELETE CASCADE
);

-- Rebuilds the rows of one index from the `checkpoint` field of its metadata:
-- inserts new partitions, updates moved positions, and deletes partitions that
-- are gone (source reset or deleted). Rows whose position did not change are
-- left untouched, so their `update_timestamp` tells when the partition last
-- progressed.
CREATE OR REPLACE FUNCTION public.sync_source_checkpoints() RETURNS trigger AS $$
DECLARE
    index_checkpoint JSONB := NEW.index_metadata_json::JSONB -> 'checkpoint';
BEGIN
    -- Metadata without a checkpoint field says nothing about checkpoints: keep
    -- the rows rather than deleting them all.
    IF index_checkpoint IS NULL THEN
        RETURN NULL;
    END IF;

    WITH new_checkpoint AS (
        SELECT
            source_checkpoint.key AS source_id,
            partition.key AS partition_id,
            partition.value AS position
        FROM
            JSONB_EACH(index_checkpoint) AS source_checkpoint,
            JSONB_EACH_TEXT(source_checkpoint.value) AS partition
    ),
    deleted AS (
        DELETE FROM public.source_checkpoints AS current_checkpoint
        WHERE
            current_checkpoint.index_uid = NEW.index_uid
            AND NOT EXISTS (
                SELECT 1
                FROM new_checkpoint
                WHERE
                    new_checkpoint.source_id = current_checkpoint.source_id
                    AND new_checkpoint.partition_id = current_checkpoint.partition_id
            )
    )
    INSERT INTO public.source_checkpoints AS stored_checkpoint
        (index_uid, source_id, partition_id, position)
    SELECT NEW.index_uid, source_id, partition_id, position
    FROM new_checkpoint
    ON CONFLICT (index_uid, source_id, partition_id) DO UPDATE
    SET
        position = EXCLUDED.position,
        update_timestamp = (CURRENT_TIMESTAMP AT TIME ZONE 'UTC')
    WHERE
        stored_checkpoint.position IS DISTINCT FROM EXCLUDED.position;

    RETURN NULL;
END;
$$ LANGUAGE plpgsql;

-- The triggers run in the transaction of the statement that writes the metadata,
-- so the rows always match the JSON, whichever metastore version wrote it.
--
-- Writes to `indexes` wait for this migration to commit (see the lock above), then
-- fire the triggers. The backfill below therefore sees every write made without
-- the triggers.
DROP TRIGGER IF EXISTS sync_source_checkpoints_on_insert ON public.indexes;
CREATE TRIGGER sync_source_checkpoints_on_insert
    AFTER INSERT ON public.indexes
    FOR EACH ROW
    EXECUTE FUNCTION public.sync_source_checkpoints();

-- Publishing splits without a checkpoint delta (merges) writes the same metadata
-- again: skip parsing it then.
DROP TRIGGER IF EXISTS sync_source_checkpoints_on_update ON public.indexes;
CREATE TRIGGER sync_source_checkpoints_on_update
    AFTER UPDATE OF index_metadata_json ON public.indexes
    FOR EACH ROW
    WHEN (OLD.index_metadata_json IS DISTINCT FROM NEW.index_metadata_json)
    EXECUTE FUNCTION public.sync_source_checkpoints();

INSERT INTO public.source_checkpoints (index_uid, source_id, partition_id, position)
SELECT
    indexes.index_uid,
    source_checkpoint.key,
    partition.key,
    partition.value
FROM
    public.indexes,
    JSONB_EACH(indexes.index_metadata_json::JSONB -> 'checkpoint') AS source_checkpoint,
    JSONB_EACH_TEXT(source_checkpoint.value) AS partition
ON CONFLICT (index_uid, source_id, partition_id) DO NOTHING;
