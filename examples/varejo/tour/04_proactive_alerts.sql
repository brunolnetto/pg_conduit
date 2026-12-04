-- ==============================================================================
-- Exemplo varejo_dw — tour/04_proactive_alerts
-- ==============================================================================
-- Queue depth timeline, throughput e alertas (fn_check_alerts + pg_cron).
--
-- Pré-requisito: tour/03_async_execution.sql (os passos são cumulativos)
-- ==============================================================================

-- ==============================================================================
-- 7.8. BACKLOG DEMO: OBSERVABILIDADE PROATIVA
-- ==============================================================================

-- Queue Depth Timeline
-- Seleciona a última run e mostra o perfil de concorrência ao longo do tempo.
-- concurrent_running > 1 = paralelismo real em ação.
-- queued_pending alto com concurrent_running travado = gargalo de capacidade.
SELECT
    trigger_task,
    transition_ts,
    concurrent_running,
    queued_pending,
    total_active,
    pct_queued
FROM dag_engine.v_queue_depth_timeline
WHERE run_id = (SELECT MAX(run_id) FROM dag_engine.dag_runs)
ORDER BY transition_ts;

-- Pico de paralelismo e gargalo máximo por run
SELECT
    run_id,
    run_date,
    MAX(concurrent_running) AS peak_parallelism,
    MAX(queued_pending)     AS max_queue_depth,
    ROUND(AVG(pct_queued), 2) AS avg_pct_queued
FROM dag_engine.v_queue_depth_timeline
GROUP BY run_id, run_date
ORDER BY run_date DESC;

-- Throughput Metrics
-- tasks/hora normalizado por wall time real — comparar runs de dias diferentes.
-- avg_parallelism < 1 = pipeline seqüencial na prática (desperdício de dblink).
-- throughput_dod_pct negativo = regressão de capacidade no dia.
SELECT
    run_date,
    tasks_succeeded,
    tasks_failed,
    ROUND(wall_min, 2)             AS wall_min,
    avg_parallelism,
    tasks_per_run_hour,
    throughput_7d_avg,
    throughput_dod_pct
FROM dag_engine.v_throughput_metrics
LIMIT 20;

-- Alertas Proativos
-- Dispara manualmente para verificar a lógica (em produção o pg_cron chama automaticamente)
SELECT dag_engine.fn_check_alerts();  -- retorna número de alertas disparados

-- Inspeciona o log de alertas
SELECT alert_type, task_name, run_date, health_label, health_score, breach_pct, sla_status, fired_at
FROM dag_engine.v_alert_log
LIMIT 20;

-- Confirma que o job pg_cron foi registrado (só executa se pg_cron estiver disponível)
DO $$
BEGIN
    IF EXISTS (SELECT 1 FROM pg_catalog.pg_extension WHERE extname = 'pg_cron') THEN
        RAISE NOTICE 'pg_cron jobs ativos: %',
            (SELECT string_agg(jobname || ' [' || schedule || ']', ', ')
             FROM cron.job WHERE jobname = 'dag_alert_check');
    ELSE
        RAISE NOTICE '⚠️  pg_cron não disponível neste ambiente.';
    END IF;
END $$;

-- Para ouvir alertas em tempo real em outro cliente:
-- (Execute dag_engine.fn_check_alerts() numa sessão e o LISTEN recebe o JSON)
