-- Makes the rows of one index match its checkpoint: inserts new partitions,
-- updates moved positions and deletes partitions that are gone. Rows whose
-- position did not change are left untouched.
WITH new_checkpoint AS (
    SELECT
        source_id,
        partition_id,
        position
    FROM
        UNNEST($2::TEXT[], $3::TEXT[], $4::TEXT[]) AS new_checkpoint(source_id, partition_id, position)
),
deleted AS (
    DELETE FROM source_checkpoints AS stored_checkpoint
    WHERE
        stored_checkpoint.index_uid = $1
        AND NOT EXISTS (
            SELECT 1
            FROM new_checkpoint
            WHERE
                new_checkpoint.source_id = stored_checkpoint.source_id
                AND new_checkpoint.partition_id = stored_checkpoint.partition_id
        )
)
INSERT INTO source_checkpoints AS stored_checkpoint
    (index_uid, source_id, partition_id, position)
SELECT $1, source_id, partition_id, position
FROM new_checkpoint
ON CONFLICT (index_uid, source_id, partition_id) DO UPDATE
SET
    position = EXCLUDED.position,
    update_timestamp = (CURRENT_TIMESTAMP AT TIME ZONE 'UTC')
WHERE
    stored_checkpoint.position IS DISTINCT FROM EXCLUDED.position
