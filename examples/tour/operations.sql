-- ==============================================================================
-- Tour genérico — operação: concorrência, throughput, alertas e agendamentos
-- ==============================================================================
--   \set dag <nome>
-- ==============================================================================

-- running > 1 = paralelismo real; queued alto com running travado = gargalo
\echo '► Concorrência e fila ao longo da última run (conduit.concurrency)'
SELECT dag_name, offset_ms, trigger_task, running, queued, blocked_by_deps
FROM conduit.concurrency(:'dag');

\echo '► Pico de paralelismo e fila máxima por DAG na última run'
SELECT dag_name, max(running) AS peak_parallelism, max(queued) AS max_queue
FROM conduit.concurrency(:'dag') GROUP BY dag_name ORDER BY dag_name;

-- avg_parallelism < 1 = pipeline sequencial na prática; dod negativo = regressão no dia
\echo '► Throughput por dia (conduit.throughput)'
SELECT dag_name, run_date, tasks_total, tasks_failed, wall_min, avg_parallelism,
       tasks_per_hour, tasks_per_hour_7d_avg, tasks_per_hour_dod_pct
FROM conduit.throughput(:'dag') LIMIT 20;

-- Em produção o pg_cron avalia os alertas a cada 5 min (job dag_alert_check) e
-- notifica pelo canal dag_alerts (LISTEN dag_alerts); aqui a avaliação é manual
\echo '► Alertas: avaliação agora (conduit.check_alerts) e o que já disparou (conduit.alerts)'
SELECT conduit.check_alerts() AS alertas_disparados_agora;
SELECT dag_name, alert_type, task_name, run_date, health_label, health_score, sla_status, fired_at
FROM conduit.alerts(:'dag') LIMIT 20;

\echo '► Agendamentos no pg_cron (conduit.schedules)'
SELECT job, dag_name, schedule, scheduled, active, last_started_at, last_status
FROM conduit.schedules();
