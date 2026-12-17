-- Fork migrations run with `search_path` set to the `sk_fork_migrations` schema:
-- every object below is qualified with `public.`.
--
-- Every metastore now writes the checkpoint positions to `source_checkpoints`
-- itself, and stops writing them to `index_metadata_json`: the triggers that
-- derived the table from the JSON are no longer needed, and would now delete the
-- positions, since the JSON only keeps an empty checkpoint per source.
--
-- From now on, the table holds the only up-to-date positions. Reverting this
-- migration copies them back into the JSON (see the down migration for the
-- rollback procedure).

-- `DROP TRIGGER` locks `indexes` in ACCESS EXCLUSIVE mode, which also blocks reads:
-- while this migration waits for the lock and until it commits, every query on
-- `indexes` waits too, including the index metadata reads of searches, indexers
-- and the control plane. Dropping the triggers takes milliseconds once the lock is
-- granted, so the stall is the wait for the write transactions in progress, at
-- most `lock_timeout`. Past it, the migration fails and the metastore retries it
-- on its next start, stalling reads again for as long.
SET LOCAL lock_timeout = '2s';
SET LOCAL statement_timeout = '10s';

-- Take the only lock this migration needs first, so that it never holds a lock
-- while waiting for another one: it cannot be part of a deadlock. Writers that
-- already hold a lock on `indexes` (a publish between its `SELECT ... FOR UPDATE`
-- and its `UPDATE`) go ahead of this statement, then it waits for them to commit.
LOCK TABLE public.indexes IN ACCESS EXCLUSIVE MODE;

DROP TRIGGER IF EXISTS sync_source_checkpoints_on_insert ON public.indexes;
DROP TRIGGER IF EXISTS sync_source_checkpoints_on_update ON public.indexes;
DROP FUNCTION IF EXISTS public.sync_source_checkpoints();
