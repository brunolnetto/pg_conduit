-- ==============================================================================
-- Diagnóstico de um DAG pela API pública (conduit.*): roda sobre qualquer DAG,
-- dos exemplos ou seu. Num orquestrador, inclui os DAGs que ele dispara.
--
--   psql -v dag=varejo_diario -f examples/diagnostico.sql
--
-- Só leitura. O validate_all.sh o executa nos orquestradores dos três domínios.
-- ==============================================================================
\if :{?dag}
\else
    \echo 'Informe o DAG: psql -v dag=<nome> -f examples/diagnostico.sql'
    \quit
\endif

\echo '== DAG' :'dag'
SELECT dag_name, version, schedule, task_count, last_run_date, last_run_status
FROM conduit.dags WHERE dag_name = :'dag';

\echo '== Resumo de plantão da última run (conduit.report)'
SELECT dag_name, run_date, run_type, run_status, total_tasks, failed_tasks,
       upstream_failed_tasks, retried_tasks, wall_clock_ms, sla_breaches,
       failure_detail, sla_breach_detail, anomaly_detail
FROM conduit.report(:'dag');

\echo '== Perfil da última run (conduit.run_profile): onde o tempo foi gasto'
SELECT * FROM conduit.run_profile(:'dag');

\echo '== Saúde por task (conduit.health), piores primeiro'
SELECT * FROM conduit.health(:'dag') ORDER BY health_score, dag_name, task_name;

\echo '== Desempenho por versão (conduit.version_performance)'
SELECT * FROM conduit.version_performance(:'dag');

\echo '== Desempenho por task e versão (conduit.task_performance): chunks somados; wall = o que a run espera, work = trabalho total'
SELECT * FROM conduit.task_performance(:'dag');

\echo '== O que mudou na última versão (conduit.diff_versions)'
SELECT * FROM conduit.diff_versions(:'dag');

\echo '== Data contracts da última run (conduit.contract_results)'
SELECT c.dag_name, c.table_name, c.check_name, c.column_name, c.status, c.failing_rows, c.detail
FROM conduit.contract_results c
JOIN conduit.report(:'dag') f ON f.dag_name = c.dag_name   -- o DAG e os que ele dispara
WHERE c.run_id = (SELECT max(r.run_id) FROM conduit.runs r WHERE r.dag_name = c.dag_name)
ORDER BY c.dag_name, c.table_name, c.status DESC, c.check_name;

\echo '== dependencies × linhagem de tabelas (conduit.lineage_check)'
SELECT * FROM conduit.lineage_check(:'dag');

\echo '== Topologia (conduit.mermaid): cole em https://mermaid.live'
SELECT conduit.mermaid(:'dag');
