-- ==============================================================================
-- Exemplo tabelas_ponte (Aula 07): executa tudo a partir do raw
-- ==============================================================================
-- Pré-requisito: pgflow_engine.sql
--   psql -v ON_ERROR_STOP=1 -f examples/tabelas_ponte/run_all.sql
-- ==============================================================================
\ir setup.sql
\ir procedures.sql
\ir dag.sql
\ir analise.sql
