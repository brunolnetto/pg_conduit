-- ==============================================================================
-- Domínio saúde — procedures/_all.sql
-- ==============================================================================
-- Duas formas de alocar o valor de uma fato multi-valorada, derivadas do mesmo raw.
-- Usado por scripts/setup_database.sql e run_all.sql. Requer: setup.sql.
-- ==============================================================================

\ir alocacao_bridge.sql
\ir alocacao_array.sql
\ir diario.sql
