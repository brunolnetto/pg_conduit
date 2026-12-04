-- ==============================================================================
-- Domínio varejo — tour/06_semantic_layer
-- ==============================================================================
-- Saúde cumulativa e relatórios da camada dag_semantic.
--
-- Pré-requisito: tour/05_chunking.sql (os passos são cumulativos)
-- ==============================================================================

-- ==============================================================================
-- CONSULTAS DE SAÚDE (bitmap, array mensal e streaks)
-- ==============================================================================
-- 1. Confirma que BACKFILL não contaminou as tabelas novas
-- SELECT COUNT(*) AS deve_ser_zero FROM dag_medallion.task_health_cumulative WHERE run_type = 'BACKFILL';

-- 2. Bitmap visual por task no snapshot mais recente
-- SELECT task_name, data_snapshot, total_dias_saudavel, bitmap_visual, healthy_d0, healthy_d1
-- FROM dag_medallion.gold_health_streak
-- WHERE data_snapshot = (SELECT MAX(data_snapshot) FROM dag_medallion.task_health_cumulative);

-- 3. Array posicional do mês corrente
-- SELECT task_name, mes_referencia, scores_diarios, score_minimo_mes, score_medio_mes
-- FROM dag_medallion.task_health_array_mensal ORDER BY task_name;

-- 4. Streaks correntes (Gap-and-Island)
-- SELECT task_name, health_state, streak_days, streak_start, version_id
-- FROM dag_medallion.gold_degradation_streaks WHERE is_current = TRUE ORDER BY task_name;

-- ==============================================================================
-- CAMADA SEMÂNTICA — Resultados Finais
-- ==============================================================================

-- ► Oncall Handoff: status do último run por DAG (visão do plantonista)
DO $$ BEGIN RAISE NOTICE ''; END $$;
DO $$ BEGIN RAISE NOTICE '══════════════════════════════════════════════'; END $$;
DO $$ BEGIN RAISE NOTICE ' SEMANTIC LAYER — Resultados Finais'; END $$;
DO $$ BEGIN RAISE NOTICE '══════════════════════════════════════════════'; END $$;

\echo '► 1. rpt_oncall_handoff — Último run por DAG'
SELECT
    dag_name,
    run_date,
    run_type,
    status_icon,
    total_tasks,
    ok_tasks,
    failed_tasks,
    retried_tasks,
    sla_breach_count,
    wall_clock_ms,
    COALESCE(failure_detail, '—')  AS failure_detail,
    COALESCE(anomaly_detail, '—')  AS anomaly_detail
FROM dag_semantic.rpt_oncall_handoff
ORDER BY dag_name;

\echo '► 2. rpt_weekly_reliability — Confiabilidade semanal (8 semanas)'
SELECT
    dag_name,
    week_start,
    total_runs,
    ok_runs,
    failed_runs,
    success_rate          AS "success%",
    prev_4w_avg_success_rate AS "prev_4w_avg%",
    success_rate_delta    AS "delta%",
    weekly_signal
FROM dag_semantic.rpt_weekly_reliability
ORDER BY dag_name, week_start DESC;

\echo '► 3. rpt_monthly_sla_delivery — Entrega mensal vs SLA'
SELECT
    dag_name,
    mes_referencia,
    total_runs,
    ok_runs,
    success_rate_mes      AS "success%",
    pct_tasks_dentro_sla  AS "tasks_ok_sla%",
    tasks_com_breach_sla,
    tasks_calibrating,
    avg_health_score,
    min_health_score,
    commitment_status
FROM dag_semantic.rpt_monthly_sla_delivery
ORDER BY dag_name, mes_referencia DESC;

\echo '► 4. rpt_version_impact — Impacto por versão deployada (rollup por logical task)'
SELECT
    task_name,
    is_chunk,
    chunk_count,
    version_tag,
    prev_version_tag,
    total_execs,
    success_rate          AS "success%",
    success_rate_delta    AS "sr_delta%",
    avg_exec_ms,
    avg_exec_ms_delta,
    effective_exec_ms,
    effective_exec_ms_delta,
    avg_queue_wait_ms,
    queue_improvement_ms,
    p95_ms,
    p95_ms_delta,
    impact_signal
FROM dag_semantic.rpt_version_impact
ORDER BY task_name, deployed_at DESC;

-- ==============================================================================
-- SEMANTIC LAYER — Validação de Infra (Block 6)
-- ==============================================================================

\echo '► 5. vw_master — amostra + colunas derivadas'
SELECT
    task_name,
    logical_task_name,
    is_chunk,
    chunk_index,
    year_week,
    day_of_week,
    is_weekend,
    is_month_end,
    total_elapsed_ms,
    run_age_days,
    is_latest_run,
    health_label,
    sla_status
FROM dag_semantic.vw_master
LIMIT 5;

\echo '► 6. vw_audit_trail — contagem de transições Bronze'
SELECT COUNT(*) AS transicoes, MIN(transition_ts) AS primeira, MAX(transition_ts) AS ultima
FROM dag_semantic.vw_audit_trail;

\echo '► 7. vw_anomaly_feed — anomalias Z-score detectadas'
SELECT run_date, dag_name, task_name, z_score, health_flag
FROM dag_semantic.vw_anomaly_feed
LIMIT 10;

\echo '► 8. vw_health_calendar — bitmap descompactado (agrupado por logical_task_name)'
SELECT logical_task_name, date_label, d0, d1, d7, week_num, day_of_week
FROM dag_semantic.vw_health_calendar
ORDER BY logical_task_name, date_label DESC
LIMIT 10;

\echo '► 9. dashboard_config — parâmetros atuais'
SELECT key, value, updated_at FROM dag_semantic.dashboard_config ORDER BY key;

\echo '► 10. vw_rows_throughput — volume informado pela task (pgflow.report_rows)'
SELECT run_date, task_name, rows_processed, rows_per_ms, rows_7d_avg, volume_z_score, volume_flag
FROM dag_semantic.vw_rows_throughput
WHERE task_name = 'ingestao_fato_vendas'
ORDER BY run_date DESC
LIMIT 10;

\echo '► 9b. rpt_historical_incidents — incidentes classificados por topologia'
SELECT run_date, dag_name, version_tag, task_count, max_z_score, incident_type, recommended_action
FROM dag_semantic.rpt_historical_incidents
LIMIT 10;

\echo '► 10. Plano de execução — vw_master usa mgold_sla_breach (não gold_sla_breach)'
EXPLAIN SELECT sla_status FROM dag_semantic.vw_master LIMIT 1;

-- ============================================================
