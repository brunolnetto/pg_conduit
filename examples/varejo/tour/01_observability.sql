-- ==============================================================================
-- Domínio varejo — tour/01_observability
-- ==============================================================================
-- Diagnóstico do orquestrador pela API pública (conduit.*): cada função filtra por
-- DAG e inclui os DAGs que ele dispara. Tudo junto, para qualquer DAG:
--   SELECT conduit.diagnose('<dag>');               -- JSONB
--   SELECT conduit.diagnose('<dag>', 'markdown');   -- texto
--
-- Pré-requisito: executar.sql (os passos são cumulativos)
-- ==============================================================================

\echo '► Resumo de plantão da última run de varejo_diario e dos DAGs filhos'
SELECT dag_name, run_date, run_status, total_tasks, failed_tasks, wall_clock_ms, sla_breaches
FROM conduit.report('varejo_diario');

\echo '► Perfil da última run: início relativo, fila, duração e volume de cada task'
SELECT dag_name, task_name, start_offset_ms, queue_wait_ms, duration_ms, rows_processed, sla_status
FROM conduit.run_profile('varejo_diario');

\echo '► Saúde por task (histórico de runs)'
SELECT * FROM conduit.health('varejo_diario') ORDER BY health_score, dag_name, task_name;
