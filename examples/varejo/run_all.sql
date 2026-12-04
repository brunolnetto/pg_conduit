-- ==============================================================================
-- Domínio varejo: executa tudo a partir do raw (~1–2 min)
-- ==============================================================================
-- Pré-requisito: pgflow_engine.sql. Execute fora de transação.
--   psql -v ON_ERROR_STOP=1 -f examples/varejo/run_all.sql
-- ==============================================================================
\ir setup.sql
\ir procedures.sql
\ir procedures_engajamento.sql
\ir dags.sql
\ir executar.sql
\ir analise.sql

-- Tour pelos recursos do motor (cumulativo, sobre o estado deixado por executar.sql)
\ir tour/01_observability.sql
\ir tour/02_versioning.sql
\ir tour/03_async_execution.sql
\ir tour/04_proactive_alerts.sql
\ir tour/05_chunking.sql
\ir tour/06_semantic_layer.sql
