-- ==============================================================================
-- Domínio varejo — procedures/_all.sql
-- ==============================================================================
-- Procedures (e tabelas derivadas) de todos os DAGs do domínio, na ordem de
-- dependência. Usado por scripts/setup_database.sql e run_all.sql.
-- Requer: setup.sql.
-- ==============================================================================

\ir dimensoes.sql
\ir vendas.sql
\ir engajamento.sql
\ir diario.sql
