-- ==============================================================================
-- Domínio saúde: executa tudo a partir do raw
-- ==============================================================================
-- Pré-requisito: pgflow_engine.sql. Execute fora de transação.
--   psql -v ON_ERROR_STOP=1 -f examples/saude/run_all.sql
-- ==============================================================================
\ir setup.sql
\ir procedures.sql
\ir dags.sql
\ir executar.sql
\ir analise.sql
