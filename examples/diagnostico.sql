-- ==============================================================================
-- Diagnóstico de um DAG pela API pública (pgflow.*): roda sobre qualquer DAG,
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
FROM pgflow.dags WHERE dag_name = :'dag';

\echo '== Resumo de plantão da última run (pgflow.report)'
SELECT dag_name, run_date, run_type, run_status, total_tasks, failed_tasks,
       upstream_failed_tasks, retried_tasks, wall_clock_ms, sla_breaches,
       failure_detail, sla_breach_detail, anomaly_detail
FROM pgflow.report(:'dag');

\echo '== Perfil da última run (pgflow.run_profile): onde o tempo foi gasto'
SELECT * FROM pgflow.run_profile(:'dag');

\echo '== Saúde por task (pgflow.health), piores primeiro'
SELECT * FROM pgflow.health(:'dag') ORDER BY health_score, dag_name, task_name;

\echo '== Desempenho por versão (pgflow.version_performance)'
SELECT * FROM pgflow.version_performance(:'dag');

\echo '== O que mudou na última versão (pgflow.diff_versions)'
SELECT * FROM pgflow.diff_versions(:'dag');

\echo '== Data contracts da última run (pgflow.contract_results)'
SELECT c.dag_name, c.table_name, c.check_name, c.column_name, c.status, c.failing_rows, c.detail
FROM pgflow.contract_results c
JOIN pgflow.report(:'dag') f ON f.dag_name = c.dag_name   -- o DAG e os que ele dispara
WHERE c.run_id = (SELECT max(r.run_id) FROM pgflow.runs r WHERE r.dag_name = c.dag_name)
ORDER BY c.dag_name, c.table_name, c.status DESC, c.check_name;

\echo '== dependencies × linhagem de tabelas (pgflow.lineage_check)'
SELECT * FROM pgflow.lineage_check(:'dag');

\echo '== Topologia (pgflow.mermaid): cole em https://mermaid.live'
SELECT pgflow.mermaid(:'dag');
