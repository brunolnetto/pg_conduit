-- ==============================================================================
-- Exemplo atividade_acumulada (Aula 05): executa tudo a partir do raw
-- ==============================================================================
-- Pré-requisitos: pgflow_engine.sql e o raw do varejo (examples/varejo_dw/setup.sql).
--   psql -v ON_ERROR_STOP=1 -f examples/atividade_acumulada/run_all.sql
-- ==============================================================================
\ir setup.sql
\ir procedures.sql
\ir dag.sql
\ir analise.sql
