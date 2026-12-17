-- Fork migrations run with `search_path` set to the `sk_fork_migrations` schema:
-- every object below is qualified with `public.`.
--
-- Reverting this migration puts back what the metastore version that predates it
-- relies on to roll back one version further: the checkpoint positions in
-- `index_metadata_json`, and the triggers that sync `source_checkpoints` from it.
-- The previous metastore version itself writes both, and needs neither.
--
-- Rollback procedure, to avoid stopping every metastore at once:
-- 1. Delete only this migration's record:
--    `DELETE FROM sk_fork_migrations._sqlx_migrations WHERE version = 3`.
--    Running metastores only check migrations at startup, so they keep serving, and
--    the previous version can start: roll its image out.
-- 2. Once no metastore runs this version any more, run this file. Until then, the
--    metastores of this version keep advancing positions in the table only, so the
--    positions copied into the JSON below would lag behind. Run it in a single
--    transaction that stops at the first error:
--    `psql --single-transaction -v ON_ERROR_STOP=1 -f <this file>`.
--    Outside a transaction, `LOCK TABLE` fails, `SET LOCAL` has no effect, and each
--    statement commits on its own.

-- Writes to `indexes` wait until this script commits: bound how long.
SET LOCAL lock_timeout = '5s';
SET LOCAL statement_timeout = '10s';

-- Lock out every write to `indexes` first, so that this script never holds a lock
-- while waiting for another one, and no write slips between the copy below and the
-- creation of the triggers. Plain reads are not blocked.
LOCK TABLE public.indexes IN EXCLUSIVE MODE;

-- Copy the positions of the table back into the JSON. The sources keep the keys
-- of the JSON, which tell which sources have a checkpoint.
UPDATE public.indexes
SET index_metadata_json = JSONB_SET(
    public.indexes.index_metadata_json::JSONB,
    '{checkpoint}',
    restored.checkpoint
)::TEXT
FROM (
    SELECT
        indexes.index_uid,
        JSONB_OBJECT_AGG(
            source_checkpoint.key,
            COALESCE(positions.positions, '{}'::JSONB)
        ) AS checkpoint
    FROM
        public.indexes
        CROSS JOIN LATERAL JSONB_EACH(indexes.index_metadata_json::JSONB -> 'checkpoint')
            AS source_checkpoint
        LEFT JOIN LATERAL (
            SELECT JSONB_OBJECT_AGG(stored_checkpoint.partition_id, stored_checkpoint.position)
                AS positions
            FROM public.source_checkpoints AS stored_checkpoint
            WHERE
                stored_checkpoint.index_uid = indexes.index_uid
                AND stored_checkpoint.source_id = source_checkpoint.key
        ) AS positions ON TRUE
    GROUP BY indexes.index_uid
) AS restored
WHERE
    public.indexes.index_uid = restored.index_uid
    AND public.indexes.index_metadata_json::JSONB -> 'checkpoint'
        IS DISTINCT FROM restored.checkpoint;

-- Same function as the one created by `2_create-source-checkpoints`, except that a
-- source that keeps an empty checkpoint in the JSON keeps its rows: metastores of
-- this version write the metadata without the positions, and may still be serving
-- when this script runs. Older versions never write a source with an empty
-- checkpoint once it has positions: a reset removes the source from the JSON.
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
            AND COALESCE(index_checkpoint -> current_checkpoint.source_id, '[]'::JSONB)
                <> '{}'::JSONB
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

DROP TRIGGER IF EXISTS sync_source_checkpoints_on_insert ON public.indexes;
CREATE TRIGGER sync_source_checkpoints_on_insert
    AFTER INSERT ON public.indexes
    FOR EACH ROW
    EXECUTE FUNCTION public.sync_source_checkpoints();

DROP TRIGGER IF EXISTS sync_source_checkpoints_on_update ON public.indexes;
CREATE TRIGGER sync_source_checkpoints_on_update
    AFTER UPDATE OF index_metadata_json ON public.indexes
    FOR EACH ROW
    WHEN (OLD.index_metadata_json IS DISTINCT FROM NEW.index_metadata_json)
    EXECUTE FUNCTION public.sync_source_checkpoints();
