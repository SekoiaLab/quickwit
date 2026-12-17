SELECT
    index_uid,
    source_id,
    partition_id,
    position
FROM
    source_checkpoints
WHERE
    index_uid = ANY ($1)
