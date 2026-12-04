-- ==============================================================================
-- Exemplos do pgflow: os três domínios a partir do raw
-- ==============================================================================
-- Pré-requisito: pgflow_engine.sql. Execute fora de transação.
--   psql -v ON_ERROR_STOP=1 -f examples/run_all.sql
-- ==============================================================================
\ir varejo/run_all.sql
\ir saude/run_all.sql
\ir social/run_all.sql
