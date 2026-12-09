-- ==============================================================================
-- pg_conduit — orquestrador de DAGs nativo do PostgreSQL
-- ==============================================================================
-- Ponto de entrada: carrega os módulos de engine/ em ordem de dependência.
-- Idempotente: pode ser reaplicado sobre um banco existente.
--
--   psql -v ON_ERROR_STOP=1 -f pg_conduit.sql
--
-- Execute a partir de qualquer diretório: \ir resolve caminhos relativos a este arquivo.
-- Cada objeto é definido uma única vez, num único módulo, depois de tudo que
-- ele referencia. Ao criar um módulo, adicione-o aqui na posição correta.
-- Exemplos: examples/ (três domínios, cada um com vários DAGs e um orquestrador)
-- ==============================================================================

\ir engine/01_bootstrap.sql
\ir engine/02_runtime_tables.sql
\ir engine/03_runner_helpers.sql
\ir engine/04_medallion_bronze_silver.sql
\ir engine/05_medallion_gold.sql
\ir engine/06_semantic.sql
\ir engine/07_versioning.sql
\ir engine/08_lineage_mermaid.sql
\ir engine/09_catchup.sql
\ir engine/10_async_workers.sql
\ir engine/11_scheduler_runner.sql
\ir engine/12_proactive_observability.sql
\ir engine/13_public_api.sql
\ir engine/14_data_contracts.sql
\ir engine/15_node_ids.sql
\ir engine/16_semantic_layer.sql
\ir engine/17_semantic_saved_queries.sql
\ir engine/18_engine_semantic.sql
-- Sempre o último: passos que dependem de todo o motor
\ir engine/99_finalize.sql
