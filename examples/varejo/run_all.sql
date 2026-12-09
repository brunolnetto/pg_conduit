-- ==============================================================================
-- Domínio varejo: executa tudo a partir do raw (~1 min)
-- ==============================================================================
-- Pré-requisito: pg_conduit.sql. Execute fora de transação.
--   psql -v ON_ERROR_STOP=1 -f examples/varejo/run_all.sql
-- ==============================================================================
\ir setup.sql
\ir procedures/_all.sql
\ir dags/_all.sql
\ir executar.sql
\ir analise/_all.sql

-- Tour pelos recursos do motor, cumulativo sobre o estado deixado por executar.sql:
-- os passos genéricos (examples/tour/) valem para qualquer DAG; versioning e chunking
-- são ações deste domínio, e semantic declara a camada semântica sobre o Gold dele
\set dag varejo_diario
\ir ../tour/observability.sql
\ir tour/versioning.sql
\ir ../tour/operations.sql
\ir tour/chunking.sql
\ir ../tour/reliability.sql
\ir tour/semantic.sql
