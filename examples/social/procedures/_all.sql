-- ==============================================================================
-- Domínio social — procedures/_all.sql
-- ==============================================================================
-- Usado por scripts/setup_database.sql e run_all.sql. Requer: setup.sql.
-- O orquestrador social_diario só dispara DAGs: não tem procedures.
-- ==============================================================================

\ir grafo.sql
\ir recomendacoes.sql
