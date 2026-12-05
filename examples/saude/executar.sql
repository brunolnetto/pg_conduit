-- ==============================================================================
-- Domínio saúde — executar.sql
-- ==============================================================================
-- Processa cada dia com consultas no raw pelo orquestrador saude_diario.
-- Pré-requisito: dags/_all.sql. Execute fora de transação.
-- ==============================================================================

SELECT MIN(data_consulta) AS ini, MAX(data_consulta) AS fim FROM saude.fato_consulta \gset
CALL conduit.catchup('saude_diario', :'ini', :'fim');

SELECT dag_name, run_date, status, run_type, parent_run_id FROM conduit.runs
WHERE dag_name LIKE 'saude_%' ORDER BY run_id;
