-- ==============================================================================
-- Tour genérico — confiabilidade, histórico de saúde e anomalias
-- ==============================================================================
--   \set dag <nome>
-- Só runs INCREMENTAL entram nestes relatórios: um backfill tem outro volume.
-- ==============================================================================

\echo '► Confiabilidade por semana (contra as 4 anteriores) e por mês × SLA (conduit.reliability)'
SELECT dag_name, grain, period_start, total_runs, ok_runs, success_rate, success_rate_delta,
       pct_tasks_within_sla, signal
FROM conduit.reliability(:'dag');

-- last_32d: um bit por dia, o mais à direita é o dia mais recente (1 = saudável)
\echo '► Sequências de dias saudáveis/degradados por task (conduit.health_history)'
SELECT dag_name, task_name, version, health_state, streak_start, streak_end, streak_days, last_32d
FROM conduit.health_history(:'dag') WHERE is_current;

\echo '► Anomalias de duração e de volume, e incidentes classificados (conduit.anomalies)'
SELECT dag_name, run_date, kind, task_name, z_score, flag, detail
FROM conduit.anomalies(:'dag') LIMIT 20;
