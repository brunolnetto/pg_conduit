-- ==============================================================================
-- Tour genérico — observabilidade da última run (qualquer DAG)
-- ==============================================================================
--   \set dag <nome>   (os run_all.sql de cada domínio definem o orquestrador)
-- Cada função filtra pelo DAG e inclui os DAGs que ele dispara; tudo junto, num
-- documento só: SELECT conduit.diagnose(:'dag')  (JSONB; 'markdown' para texto).
-- ==============================================================================

\echo '► Resumo de plantão da última run (conduit.report)'
SELECT dag_name, run_date, run_status, total_tasks, failed_tasks, wall_clock_ms, sla_breaches
FROM conduit.report(:'dag');

\echo '► Perfil da última run: início relativo, fila, duração e volume (conduit.run_profile)'
SELECT dag_name, task_name, start_offset_ms, queue_wait_ms, duration_ms, rows_processed, sla_status
FROM conduit.run_profile(:'dag');

\echo '► Saúde por task, piores primeiro (conduit.health)'
SELECT * FROM conduit.health(:'dag') ORDER BY health_score, dag_name, task_name;

-- Cada mudança de estado, na ordem: onde a run esperou, retries e o erro da falha final
\echo '► Trilha de auditoria da última run (conduit.audit_trail)'
SELECT dag_name, offset_ms, task_name, old_state, new_state, attempt, error_text
FROM conduit.audit_trail(:'dag') LIMIT 30;
