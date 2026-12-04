-- ==============================================================================
-- Domínio social: executa tudo a partir do raw
-- ==============================================================================
-- Pré-requisito: pgflow_engine.sql. Execute fora de transação.
--   psql -v ON_ERROR_STOP=1 -f examples/social/run_all.sql
-- ==============================================================================
\ir setup.sql
\ir procedures.sql
\ir procedures_recomendacoes.sql
\ir dags.sql
\ir executar.sql
\ir analise.sql
