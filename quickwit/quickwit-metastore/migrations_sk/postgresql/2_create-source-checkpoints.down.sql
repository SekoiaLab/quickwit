DROP TRIGGER IF EXISTS sync_source_checkpoints_on_insert ON public.indexes;
DROP TRIGGER IF EXISTS sync_source_checkpoints_on_update ON public.indexes;
DROP FUNCTION IF EXISTS public.sync_source_checkpoints();
DROP TABLE IF EXISTS public.source_checkpoints;
