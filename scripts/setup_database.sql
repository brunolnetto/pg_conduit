-- ==============================================
-- SCRIPT DE SETUP: CURSO MODELAGEM DE DADOS
-- ==============================================

-- 1. Resetar o Ambiente
DROP SCHEMA IF EXISTS public CASCADE;
CREATE SCHEMA public;

-- Criar Schemas Organizacionais
DROP SCHEMA IF EXISTS biblioteca CASCADE;
CREATE SCHEMA biblioteca;

DROP SCHEMA IF EXISTS varejo CASCADE;
CREATE SCHEMA varejo;

DROP SCHEMA IF EXISTS rede_social CASCADE;
CREATE SCHEMA rede_social;

-- Configurar Search Path do usuário aluno
ALTER ROLE CURRENT_USER SET search_path TO public, biblioteca, varejo, rede_social;
SET search_path TO public, biblioteca, varejo, rede_social;

-- ==============================================
-- INICIALIZAÇÃO DE MÓDULOS (raw + procedures)
-- ==============================================
-- \ir resolve caminhos relativos a este arquivo (Docker, psql local ou validador).
-- Cada exemplo: setup.sql (raw/seed da aula) + procedures.sql (camadas derivadas).
-- Os DAGs (dag.sql) exigem o motor e são executados depois.

\ir setup_biblioteca.sql

\ir ../examples/varejo_dw/setup.sql
\ir ../examples/varejo_dw/procedures.sql

-- Aula 05 deriva do raw do varejo (precisa vir depois dele)
\ir ../examples/atividade_acumulada/setup.sql
\ir ../examples/atividade_acumulada/procedures.sql

\ir ../examples/tabelas_ponte/setup.sql
\ir ../examples/tabelas_ponte/procedures.sql

\ir ../examples/grafo_social/setup.sql
\ir ../examples/grafo_social/procedures.sql
