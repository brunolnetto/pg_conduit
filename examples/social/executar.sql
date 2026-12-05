-- ==============================================================================
-- Domínio social — executar.sql
-- ==============================================================================
-- O grafo é um snapshot completo do OLTP: uma run do orquestrador por dia basta.
-- Pré-requisito: dags/_all.sql. Execute fora de transação.
-- ==============================================================================

CALL conduit.run('social_diario', CURRENT_DATE);

SELECT dag_name, run_date, status, tasks_total, parent_run_id FROM conduit.runs
WHERE dag_name LIKE 'social_%' ORDER BY run_id;
