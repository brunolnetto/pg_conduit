-- ==============================================================================
-- Migração única: pgflow → pg_conduit (#49)
-- ==============================================================================
-- O projeto se chamava pgflow e a API pública ficava no schema "pgflow"; agora é o
-- schema "conduit" (os GUCs de execução também passaram de pgflow.* para conduit.*).
-- Para um banco criado com o motor antigo:
--
--   psql -v ON_ERROR_STOP=1 -f pg_conduit.sql                  -- cria o schema conduit
--   psql -v ON_ERROR_STOP=1 -f scripts/migrate_from_pgflow.sql -- este script
--
-- O que faz, numa transação:
--   1. reescreve "pgflow.trigger_dag" → "conduit.trigger_dag" nos specs versionados
--      (spec_hash é recalculado pela coluna gerada), nas tasks e no histórico de
--      task_instances; um redeploy do spec novo cai em "Spec idêntico";
--   2. remove o schema pgflow (só tinha a API: funções, procedures e views);
--   3. lista as rotinas suas que ainda citam pgflow.* (report_rows, chunk_window,
--      in_chunk, current_run_date...): essas você precisa recriar com conduit.*.
-- Idempotente: rodar de novo não muda nada.
-- ==============================================================================

BEGIN;

DO $$
BEGIN
    IF to_regnamespace('conduit') IS NULL THEN
        RAISE EXCEPTION 'Schema conduit não existe: aplique pg_conduit.sql antes desta migração.';
    END IF;
END $$;

UPDATE dag_engine.dag_versions
SET spec = replace(spec::text, '"pgflow.trigger_dag"', '"conduit.trigger_dag"')::jsonb
WHERE spec::text LIKE '%"pgflow.trigger_dag"%';

UPDATE dag_engine.tasks SET call_fn = 'conduit.trigger_dag' WHERE call_fn = 'pgflow.trigger_dag';
UPDATE dag_engine.task_instances SET call_fn = 'conduit.trigger_dag' WHERE call_fn = 'pgflow.trigger_dag';

DROP SCHEMA IF EXISTS pgflow CASCADE;

DO $$
DECLARE
    r RECORD;
BEGIN
    FOR r IN
        SELECT p.oid::regprocedure AS fn
        FROM pg_proc p
        JOIN pg_namespace n ON n.oid = p.pronamespace
        WHERE p.prosrc ~ '\mpgflow\s*\.'
          AND n.nspname NOT IN ('conduit', 'dag_engine', 'dag_medallion', 'dag_semantic', 'pg_catalog')
        ORDER BY 1::text
    LOOP
        RAISE WARNING 'Rotina % ainda cita pgflow.*: recrie-a com conduit.*', r.fn;
    END LOOP;
END $$;

COMMIT;
