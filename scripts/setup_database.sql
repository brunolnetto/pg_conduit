-- ==============================================================================
-- Setup do banco de exemplo: raw e procedures dos três domínios
-- ==============================================================================
-- Recria o schema public e, para cada domínio, o raw (setup.sql) e as procedures
-- das camadas derivadas (procedures/_all.sql). Os DAGs exigem o motor e são
-- deployados depois (examples/<domínio>/dags/_all.sql).
-- \ir resolve caminhos relativos a este arquivo (Docker, psql local ou validador).
-- ==============================================================================

DROP SCHEMA IF EXISTS public CASCADE;
CREATE SCHEMA public;

\ir ../examples/varejo/setup.sql
\ir ../examples/varejo/procedures/_all.sql

\ir ../examples/saude/setup.sql
\ir ../examples/saude/procedures/_all.sql

\ir ../examples/social/setup.sql
\ir ../examples/social/procedures/_all.sql

ALTER ROLE CURRENT_USER SET search_path TO public, varejo, engajamento, saude, social;
