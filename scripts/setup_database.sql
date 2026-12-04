-- ==============================================================================
-- Setup do banco de exemplo: raw e procedures dos três domínios
-- ==============================================================================
-- Recria o schema public e, para cada domínio, o raw (setup.sql) e as procedures
-- das camadas derivadas. Os DAGs exigem o motor e são deployados depois
-- (examples/<domínio>/dags.sql).
-- \ir resolve caminhos relativos a este arquivo (Docker, psql local ou validador).
-- ==============================================================================

DROP SCHEMA IF EXISTS public CASCADE;
CREATE SCHEMA public;

\ir ../examples/varejo/setup.sql
\ir ../examples/varejo/procedures_engajamento.sql
\ir ../examples/varejo/procedures.sql

\ir ../examples/saude/setup.sql
\ir ../examples/saude/procedures.sql

\ir ../examples/social/setup.sql
\ir ../examples/social/procedures.sql
\ir ../examples/social/procedures_recomendacoes.sql

ALTER ROLE CURRENT_USER SET search_path TO public, varejo, engajamento, saude, social;
