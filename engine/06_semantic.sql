-- ==============================================================================
-- pg_conduit engine — 06_semantic
-- ==============================================================================
-- Schema dag_semantic: relatórios (oncall, weekly, SLA mensal, version impact),
-- views complementares, vw_master e dashboard_config.
-- ==============================================================================

-- ==============================================================================
-- 7b. CAMADA SEMÂNTICA (dag_semantic) — Relatórios de Negócio Prontos
-- ==============================================================================
-- Propósito: abstrair a complexidade do modelo medallion em 4 relatórios
-- consumíveis diretamente por times de operação, confiabilidade e liderança.
--
--   rpt_oncall_handoff      → status do último run + falhas críticas + SLA (oncall)
--   rpt_weekly_reliability  → confiabilidade semanal (8 semanas, trend vs 4w anteriores)
--   rpt_monthly_sla_delivery→ entrega mensal vs SLA + health score (diretoria)
--   rpt_version_impact      → impacto por versão deployada (engenharia/retrospectiva)
--   proc_emit_reports       → publica rpt_oncall_handoff em pg_notify('dag_reports')
-- ==============================================================================

CREATE SCHEMA IF NOT EXISTS dag_semantic;

-- ============================================================
-- SEMANTIC 1: Oncall Handoff — status do último run por DAG
-- ============================================================
-- Grain: 1 linha por dag_name (último run).
-- Uso: painel de plantonista / alerta pós-run.
CREATE OR REPLACE VIEW dag_semantic.rpt_oncall_handoff AS
WITH last_run AS (
    SELECT DISTINCT ON (dag_name)
        run_id, dag_name, run_date, status, run_type, start_ts, end_ts
    FROM dag_engine.dag_runs
    ORDER BY dag_name, run_date DESC, run_id DESC
),
task_summary AS (
    SELECT
        f.run_id,
        COUNT(*)                                                        AS total_tasks,
        COUNT(*) FILTER (WHERE f.final_status = 'SUCCESS')              AS ok_tasks,
        COUNT(*) FILTER (WHERE f.final_status = 'FAILED')               AS failed_tasks,
        COUNT(*) FILTER (WHERE f.final_status = 'UPSTREAM_FAILED')      AS upstream_fail_tasks,
        COUNT(*) FILTER (WHERE f.had_retry = TRUE)                      AS retried_tasks,
        ROUND(AVG(f.duration_ms), 2)                                    AS avg_task_ms,
        ROUND(SUM(f.duration_ms), 2)                                    AS total_work_ms
    FROM dag_medallion.fato_task_exec f
    GROUP BY f.run_id
),
critical_failures AS (
    SELECT
        f.run_id,
        STRING_AGG(
            f.task_name || ': ' || COALESCE(LEFT(f.error_text, 120), 'sem detalhe'),
            E'\n' ORDER BY f.task_name
        ) AS failure_detail
    FROM dag_medallion.fato_task_exec f
    WHERE f.final_status = 'FAILED'
    GROUP BY f.run_id
),
sla_violations AS (
    SELECT
        f2.run_id,
        COUNT(*) FILTER (WHERE sb.sla_status != '🟢 DENTRO DO SLA')    AS sla_breach_count,
        STRING_AGG(
            sb.task_name || ' (' || sb.sla_status || ')',
            ', ' ORDER BY sb.breach_pct DESC
        ) FILTER (WHERE sb.sla_status != '🟢 DENTRO DO SLA')           AS sla_breach_detail
    FROM dag_medallion.mgold_sla_breach sb
    JOIN dag_medallion.fato_task_exec f2
        ON f2.dag_name IS NOT DISTINCT FROM sb.dag_name AND f2.task_name = sb.task_name AND f2.run_date = sb.run_date
    GROUP BY f2.run_id
),
anomalies AS (
    SELECT
        vh.run_id,
        STRING_AGG(
            vh.task_name || ' [z=' || vh.z_score::TEXT || '] ' || vh.health_flag,
            ', ' ORDER BY vh.z_score DESC
        ) AS anomaly_detail
    FROM dag_engine.v_task_health vh
    WHERE vh.health_flag != '🟢 OK / DENTRO DO NORMAL'
    GROUP BY vh.run_id
)
SELECT
    lr.dag_name,
    lr.run_date,
    lr.run_type,
    lr.status                                                    AS run_status,
    CASE
        WHEN lr.status = 'FAILED'                                  THEN '🔴 FALHOU'
        WHEN lr.status = 'SUCCESS'
         AND COALESCE(sv.sla_breach_count, 0) > 0                 THEN '🟡 OK c/ SLA BREACH'
        WHEN lr.status = 'SUCCESS'                                 THEN '✅ OK'
        ELSE                                                            '⏳ EM PROGRESSO'
    END                                                          AS status_icon,
    ts.total_tasks,
    ts.ok_tasks,
    ts.failed_tasks,
    ts.upstream_fail_tasks,
    ts.retried_tasks,
    ts.avg_task_ms,
    ts.total_work_ms,
    ROUND(EXTRACT(EPOCH FROM (lr.end_ts - lr.start_ts)) * 1000, 2) AS wall_clock_ms,
    COALESCE(sv.sla_breach_count, 0)                             AS sla_breach_count,
    sv.sla_breach_detail,
    cf.failure_detail,
    an.anomaly_detail,
    lr.start_ts                                                  AS run_start_ts,
    lr.end_ts                                                    AS run_end_ts
FROM last_run lr
LEFT JOIN task_summary ts       ON ts.run_id = lr.run_id
LEFT JOIN critical_failures cf  ON cf.run_id = lr.run_id
LEFT JOIN sla_violations sv     ON sv.run_id = lr.run_id
LEFT JOIN anomalies an          ON an.run_id = lr.run_id
ORDER BY lr.dag_name;

-- ============================================================
-- SEMANTIC 2: Weekly Reliability — 8 semanas deslizantes
-- ============================================================
-- Grain: 1 linha por (dag_name, semana ISO).
-- Uso: revisão semanal de SRE / relatório de confiabilidade.
CREATE OR REPLACE VIEW dag_semantic.rpt_weekly_reliability AS
WITH weekly AS (
    SELECT
        dag_name,
        DATE_TRUNC('week', run_date)::DATE                              AS week_start,
        COUNT(*)                                                        AS total_runs,
        COUNT(*) FILTER (WHERE status = 'SUCCESS')                      AS ok_runs,
        COUNT(*) FILTER (WHERE status = 'FAILED')                       AS failed_runs,
        ROUND(
            100.0 * COUNT(*) FILTER (WHERE status = 'SUCCESS') / COUNT(*), 2
        )                                                               AS success_rate,
        ROUND(AVG(EXTRACT(EPOCH FROM (end_ts - start_ts)) * 1000), 2)  AS avg_wall_clock_ms
    FROM dag_engine.dag_runs
    WHERE run_type = 'INCREMENTAL'
      AND run_date >= DATE_TRUNC('week',
              (SELECT MAX(run_date) FROM dag_engine.dag_runs) - INTERVAL '55 days'
          )::DATE
    GROUP BY dag_name, DATE_TRUNC('week', run_date)::DATE
    HAVING COUNT(*) > 0
),
trended AS (
    SELECT *,
        ROUND(AVG(success_rate) OVER (
            PARTITION BY dag_name
            ORDER BY week_start
            ROWS BETWEEN 3 PRECEDING AND 1 PRECEDING
        ), 2) AS prev_4w_avg_success_rate,
        ROUND(AVG(avg_wall_clock_ms) OVER (
            PARTITION BY dag_name
            ORDER BY week_start
            ROWS BETWEEN 3 PRECEDING AND 1 PRECEDING
        ), 2) AS prev_4w_avg_wall_ms
    FROM weekly
)
SELECT
    dag_name,
    week_start,
    total_runs,
    ok_runs,
    failed_runs,
    success_rate,
    avg_wall_clock_ms,
    prev_4w_avg_success_rate,
    prev_4w_avg_wall_ms,
    ROUND(success_rate - COALESCE(prev_4w_avg_success_rate, success_rate), 2)
                                                                        AS success_rate_delta,
    CASE
        WHEN success_rate >= 99 THEN '🟢 Excelente'
        WHEN success_rate >= 95 THEN '🟡 Aceitável'
        WHEN success_rate >= 85 THEN '🟠 Atenção'
        ELSE                         '🔴 Crítico'
    END                                                                 AS weekly_signal
FROM trended
ORDER BY dag_name, week_start DESC;

-- ============================================================
-- SEMANTIC 3: Monthly SLA Delivery — entrega mensal vs SLA
-- ============================================================
-- Grain: 1 linha por (dag_name, mês). SLA e saúde são agregados só com as tasks
-- do próprio DAG (o DAG vem da run, ou da versão no caso do array de saúde).
-- Uso: relatório mensal para diretoria / revisão de SLA contratual.
CREATE OR REPLACE VIEW dag_semantic.rpt_monthly_sla_delivery AS
WITH monthly_runs AS (
    SELECT
        dag_name,
        DATE_TRUNC('month', run_date)::DATE                             AS mes_referencia,
        COUNT(*)                                                        AS total_runs,
        COUNT(*) FILTER (WHERE status = 'SUCCESS')                      AS ok_runs,
        ROUND(
            100.0 * COUNT(*) FILTER (WHERE status = 'SUCCESS') / COUNT(*), 2
        )                                                               AS success_rate_mes
    FROM dag_engine.dag_runs
    WHERE run_type = 'INCREMENTAL'
    GROUP BY dag_name, DATE_TRUNC('month', run_date)::DATE
),
-- Contagem histórica total de runs por task — guarda min_runs_for_sla (10)
task_run_count AS (
    SELECT dr.dag_name, f.task_name, COUNT(*) AS total_historical_runs
    FROM dag_medallion.fato_task_exec f
    JOIN dag_engine.dag_runs dr ON dr.run_id = f.run_id
    WHERE f.run_type = 'INCREMENTAL'
    GROUP BY dr.dag_name, f.task_name
),
monthly_sla AS (
    SELECT
        dr.dag_name,
        DATE_TRUNC('month', sb.run_date)::DATE                          AS mes_referencia,
        sb.task_name,
        COUNT(*) FILTER (WHERE sb.sla_status != '🟢 DENTRO DO SLA')    AS breach_count,
        COUNT(*)                                                        AS total_checked,
        ROUND(
            100.0 * COUNT(*) FILTER (WHERE sb.sla_status != '🟢 DENTRO DO SLA') / COUNT(*), 2
        )                                                               AS breach_rate_pct
    FROM dag_medallion.mgold_sla_breach sb
    -- gold_sla_breach não tem run_id: a execução SUCCESS do mesmo (run_date, dag_name,
    -- task_name) é única (índice único de mgold_sla_breach) e leva à run
    JOIN dag_medallion.fato_task_exec f
      ON f.run_date = sb.run_date AND f.dag_name IS NOT DISTINCT FROM sb.dag_name
     AND f.task_name = sb.task_name AND f.final_status = 'SUCCESS'
    JOIN dag_engine.dag_runs dr ON dr.run_id = f.run_id
    GROUP BY dr.dag_name, DATE_TRUNC('month', sb.run_date)::DATE, sb.task_name
),
agg_sla AS (
    SELECT
        m.dag_name,
        m.mes_referencia,
        -- Apenas tasks com baseline estável (≥ 10 runs históricas em fato_task_exec)
        COUNT(DISTINCT m.task_name) FILTER (
            WHERE m.breach_count > 0
              AND COALESCE(trc.total_historical_runs, 0) >= 10
        )                                                               AS tasks_com_breach,
        COUNT(DISTINCT m.task_name) FILTER (
            WHERE COALESCE(trc.total_historical_runs, 0) < 10
        )                                                               AS tasks_calibrating,
        ROUND(AVG(m.breach_rate_pct) FILTER (
            WHERE COALESCE(trc.total_historical_runs, 0) >= 10
        ), 2)                                                           AS avg_breach_rate_pct,
        ROUND(
            100.0
            * COUNT(DISTINCT m.task_name) FILTER (
                WHERE m.breach_count = 0
                  AND COALESCE(trc.total_historical_runs, 0) >= 10
              )
            / NULLIF(COUNT(DISTINCT m.task_name) FILTER (
                WHERE COALESCE(trc.total_historical_runs, 0) >= 10
              ), 0), 2
        )                                                               AS tasks_dentro_sla_pct
    FROM monthly_sla m
    LEFT JOIN task_run_count trc ON trc.dag_name = m.dag_name AND trc.task_name = m.task_name
    GROUP BY m.dag_name, m.mes_referencia
),
agg_health AS (
    SELECT
        v.dag_name,
        h.mes_referencia,
        ROUND(AVG(h.score_medio_mes), 2)                                AS avg_health_score,
        ROUND(MIN(h.score_minimo_mes), 2)                               AS min_health_score,
        COUNT(DISTINCT h.task_name)                                     AS tasks_monitoradas
    FROM dag_medallion.task_health_array_mensal h
    JOIN dag_engine.dag_versions v ON v.version_id = h.version_id
    -- Exclui tasks em calibração; usa mview para performance
    JOIN dag_medallion.mgold_pipeline_health gph ON gph.dag_name = v.dag_name AND gph.task_name = h.task_name
    WHERE gph.health_label != '🔵 CALIBRANDO'
    GROUP BY v.dag_name, h.mes_referencia
)
SELECT
    mr.dag_name,
    mr.mes_referencia,
    mr.total_runs,
    mr.ok_runs,
    mr.success_rate_mes,
    COALESCE(asl.tasks_dentro_sla_pct, 100)                            AS pct_tasks_dentro_sla,
    COALESCE(asl.tasks_com_breach, 0)                                  AS tasks_com_breach_sla,
    COALESCE(asl.tasks_calibrating, 0)                                 AS tasks_calibrating,
    COALESCE(asl.avg_breach_rate_pct, 0)                               AS avg_breach_rate_pct,
    COALESCE(ah.avg_health_score, 0)                                   AS avg_health_score,
    COALESCE(ah.min_health_score, 0)                                   AS min_health_score,
    CASE
        WHEN mr.success_rate_mes >= 99.5
         AND COALESCE(asl.tasks_dentro_sla_pct, 100) >= 95             THEN '✅ SLA Cumprido'
        WHEN mr.success_rate_mes >= 97
         AND COALESCE(asl.tasks_dentro_sla_pct, 100) >= 80             THEN '⚠️ SLA Parcial'
        ELSE                                                                 '🔴 SLA Violado'
    END                                                                 AS commitment_status
FROM monthly_runs mr
LEFT JOIN agg_sla    asl ON asl.dag_name = mr.dag_name AND asl.mes_referencia = mr.mes_referencia
LEFT JOIN agg_health ah  ON ah.dag_name  = mr.dag_name AND ah.mes_referencia  = mr.mes_referencia
ORDER BY mr.dag_name, mr.mes_referencia DESC;

-- ============================================================
-- SEMANTIC 4: Version Impact — impacto de cada deploy (rollup por logical task)
-- ============================================================
-- Grain: 1 linha por (logical_task_name, version_tag). Só runs INCREMENTAL, como o
-- resto da camada semântica: um backfill tem outro volume e misturaria o sinal de
-- regressão (conduit.task_performance conta todas as runs). Chunks colapsados na task pai:
--   avg_exec_ms       = média de duração do chunk mais lento (execução pura, sem fila);
--   effective_exec_ms = wall médio da task lógica por run, do primeiro início ao último
--                       fim dos chunks (o que a run espera); só runs em que todos os
--                       pedaços terminaram em SUCCESS (#62);
--   avg_work_ms       = soma média das durações dos pedaços (o trabalho total).
DROP VIEW IF EXISTS dag_semantic.rpt_version_impact;
CREATE OR REPLACE VIEW dag_semantic.rpt_version_impact AS
WITH version_stats AS (
    -- Grain: task_name física × version
    SELECT
        dr.dag_name,
        f.task_name,
        regexp_replace(f.task_name, '_chunk_\d+$', '')                  AS logical_task_name,
        f.task_name ~ '_chunk_\d+$'                                     AS is_chunk,
        dv.version_id,
        dv.version_tag,
        dv.deployed_at,
        dv.change_summary,
        COUNT(*)                                                        AS total_execs,
        COUNT(*) FILTER (WHERE f.final_status = 'SUCCESS')             AS ok_execs,
        ROUND(
            100.0 * COUNT(*) FILTER (WHERE f.final_status = 'SUCCESS') / COUNT(*), 2
        )                                                               AS success_rate,
        -- avg_exec_ms: pure execution time; duration_ms IS the task exec time
        ROUND(AVG(f.duration_ms) FILTER (WHERE f.final_status = 'SUCCESS'), 2)
                                                                        AS avg_exec_ms,
        ROUND(AVG(f.queue_wait_ms) FILTER (WHERE f.final_status = 'SUCCESS'), 2)
                                                                        AS avg_queue_wait_ms,
        ROUND((PERCENTILE_CONT(0.95) WITHIN GROUP (
            ORDER BY f.duration_ms
        ) FILTER (WHERE f.final_status = 'SUCCESS'))::NUMERIC, 2)      AS p95_ms
    FROM dag_medallion.fato_task_exec f
    JOIN dag_engine.dag_runs dr     ON dr.run_id    = f.run_id
    JOIN dag_engine.dag_versions dv ON dv.version_id = dr.version_id
    WHERE f.run_type = 'INCREMENTAL'
    GROUP BY dr.dag_name, f.task_name, dv.version_id, dv.version_tag, dv.deployed_at, dv.change_summary
),
per_run AS (
    -- Grain: run × task lógica — wall e trabalho dos pedaços daquela run
    SELECT
        dr.dag_name,
        dr.version_id,
        regexp_replace(f.task_name, '_chunk_\d+$', '')                 AS logical_task_name,
        BOOL_AND(f.final_status = 'SUCCESS')                            AS ok,
        EXTRACT(EPOCH FROM (MAX(f.end_ts) - MIN(f.start_ts))) * 1000    AS wall_ms,
        SUM(f.duration_ms)                                              AS work_ms
    FROM dag_medallion.fato_task_exec f
    JOIN dag_engine.dag_runs dr ON dr.run_id = f.run_id
    WHERE f.run_type = 'INCREMENTAL'
    GROUP BY dr.run_id, dr.dag_name, dr.version_id, regexp_replace(f.task_name, '_chunk_\d+$', '')
),
wall_stats AS (
    SELECT dag_name, version_id, logical_task_name,
           ROUND((AVG(wall_ms) FILTER (WHERE ok))::NUMERIC, 2)          AS avg_wall_ms,
           ROUND((AVG(work_ms) FILTER (WHERE ok))::NUMERIC, 2)          AS avg_work_ms
    FROM per_run
    GROUP BY dag_name, version_id, logical_task_name
),
rolled_up AS (
    -- Grain: logical_task_name × version — chunks colapsados para a task pai
    SELECT
        vs.dag_name,
        vs.logical_task_name,
        vs.version_tag,
        MAX(deployed_at)                                               AS deployed_at,
        MAX(change_summary)                                            AS change_summary,
        BOOL_OR(is_chunk)                                              AS is_chunk,
        COUNT(DISTINCT task_name)                                      AS chunk_count,
        SUM(total_execs)                                               AS total_execs,
        SUM(ok_execs)                                                  AS ok_execs,
        ROUND(100.0 * SUM(ok_execs) / NULLIF(SUM(total_execs), 0), 2) AS success_rate,
        MAX(avg_exec_ms)                                               AS avg_exec_ms,
        MAX(ws.avg_wall_ms)                                            AS effective_exec_ms,
        MAX(ws.avg_work_ms)                                            AS avg_work_ms,
        ROUND(AVG(avg_queue_wait_ms), 2)                               AS avg_queue_wait_ms,
        MAX(p95_ms)                                                    AS p95_ms
    FROM version_stats vs
    LEFT JOIN wall_stats ws ON ws.dag_name = vs.dag_name AND ws.version_id = vs.version_id
                           AND ws.logical_task_name = vs.logical_task_name
    GROUP BY vs.dag_name, vs.logical_task_name, vs.version_id, vs.version_tag
),
compared AS (
    SELECT *,
        LAG(avg_exec_ms)       OVER (PARTITION BY dag_name, logical_task_name ORDER BY deployed_at)
                                                                        AS prev_avg_exec_ms,
        LAG(effective_exec_ms) OVER (PARTITION BY dag_name, logical_task_name ORDER BY deployed_at)
                                                                        AS prev_effective_exec_ms,
        LAG(avg_queue_wait_ms) OVER (PARTITION BY dag_name, logical_task_name ORDER BY deployed_at)
                                                                        AS prev_avg_queue_wait_ms,
        LAG(success_rate)      OVER (PARTITION BY dag_name, logical_task_name ORDER BY deployed_at)
                                                                        AS prev_success_rate,
        LAG(p95_ms)            OVER (PARTITION BY dag_name, logical_task_name ORDER BY deployed_at)
                                                                        AS prev_p95_ms,
        LAG(version_tag)       OVER (PARTITION BY dag_name, logical_task_name ORDER BY deployed_at)
                                                                        AS prev_version_tag
    FROM rolled_up
)
SELECT
    dag_name,
    logical_task_name                                                   AS task_name,
    is_chunk,
    chunk_count,
    version_tag,
    prev_version_tag,
    deployed_at,
    change_summary,
    total_execs,
    ok_execs,
    success_rate,
    prev_success_rate,
    ROUND(success_rate - COALESCE(prev_success_rate, success_rate), 2) AS success_rate_delta,
    -- avg_exec_ms = wall time do chunk mais lento (gargalo real); execução pura sem fila
    avg_exec_ms,
    prev_avg_exec_ms,
    ROUND(avg_exec_ms - COALESCE(prev_avg_exec_ms, avg_exec_ms), 2)    AS avg_exec_ms_delta,
    -- effective_exec_ms = wall médio da task lógica (o que a run espera por ela)
    effective_exec_ms,
    prev_effective_exec_ms,
    ROUND(effective_exec_ms - COALESCE(prev_effective_exec_ms, effective_exec_ms), 2)
                                                                        AS effective_exec_ms_delta,
    avg_queue_wait_ms,
    -- queue_improvement_ms: positivo = fila diminuiu (melhoria de scheduling)
    ROUND(COALESCE(prev_avg_queue_wait_ms, avg_queue_wait_ms)
          - avg_queue_wait_ms, 2)                                       AS queue_improvement_ms,
    p95_ms,
    prev_p95_ms,
    ROUND(p95_ms - COALESCE(prev_p95_ms, p95_ms), 2)                   AS p95_ms_delta,
    avg_work_ms,
    -- Veredicto baseado em effective_exec_ms (wall da task lógica)
    CASE
        WHEN prev_effective_exec_ms IS NULL
                                                                        THEN '🆕 Primeira Versão'
        WHEN success_rate < COALESCE(prev_success_rate, success_rate) - 5
                                                                        THEN '🟠 Queda de Confiabilidade'
        WHEN effective_exec_ms > COALESCE(prev_effective_exec_ms, effective_exec_ms) * 1.2
                                                                        THEN '🔴 Regressão de Performance'
        WHEN effective_exec_ms < COALESCE(prev_effective_exec_ms, effective_exec_ms) * 0.8
                                                                        THEN '🟢 Melhoria Significativa'
        ELSE                                                                 '✅ Estável'
    END                                                                 AS impact_signal
FROM compared
ORDER BY dag_name, logical_task_name, deployed_at DESC;

-- ============================================================
-- SEMANTIC PROC: Emite relatório oncall via pg_notify
-- ============================================================
-- Chamado automaticamente por proc_run_medallion ao final de cada run.
-- Consumidores: webhooks, alertas de Slack, dashboards reativos.
-- Canal: 'dag_reports' — payload JSON com event='oncall_handoff'.
CREATE OR REPLACE PROCEDURE dag_semantic.proc_emit_reports(p_run_id INT)
LANGUAGE plpgsql AS $$
DECLARE
    v_run_date DATE;
    v_dag_name VARCHAR(100);
    v_payload  JSONB;
BEGIN
    SELECT run_date, dag_name
    INTO v_run_date, v_dag_name
    FROM dag_engine.dag_runs
    WHERE run_id = p_run_id;

    SELECT jsonb_agg(row_to_json(r)::JSONB)
    INTO v_payload
    FROM dag_semantic.rpt_oncall_handoff r
    WHERE r.run_date = v_run_date
      AND r.dag_name = v_dag_name;

    PERFORM pg_notify(
        'dag_reports',
        jsonb_build_object(
            'event',    'oncall_handoff',
            'run_id',   p_run_id,
            'run_date', v_run_date,
            'dag_name', v_dag_name,
            'payload',  COALESCE(v_payload, '[]'::JSONB)
        )::TEXT
    );
END;
$$;

-- ==============================================================================
-- 7c. CAMADA SEMÂNTICA — Views Complementares (Blocos 2-5)
-- ==============================================================================

-- ============================================================
-- SEMANTIC 5: vw_health_calendar — Bitmap de Saúde Descompactado
-- ============================================================
-- Grain: 1 linha por (logical_task_name, data_snapshot) — chunks colapsados via BOOL_AND.
-- Uso: heat-map de calendário, detecção de padrão sazonal por dia-da-semana.
DROP VIEW IF EXISTS dag_semantic.vw_health_calendar;
CREATE OR REPLACE VIEW dag_semantic.vw_health_calendar AS
WITH expanded AS (
    SELECT
        v.dag_name,
        regexp_replace(h.task_name, '_chunk_\d+$', '')                 AS logical_task_name,
        data_snapshot,
        TO_CHAR(data_snapshot, 'YYYY-MM-DD')                           AS date_label,
        EXTRACT(WEEK FROM data_snapshot)::INT                          AS week_num,
        EXTRACT(DOW  FROM data_snapshot)::INT                          AS day_of_week,
        total_dias_saudavel,
        dag_medallion.was_healthy_on_day(health_bitmap_32d, 0)         AS d0_raw,
        dag_medallion.was_healthy_on_day(health_bitmap_32d, 1)         AS d1_raw,
        dag_medallion.was_healthy_on_day(health_bitmap_32d, 2)         AS d2_raw,
        dag_medallion.was_healthy_on_day(health_bitmap_32d, 3)         AS d3_raw,
        dag_medallion.was_healthy_on_day(health_bitmap_32d, 4)         AS d4_raw,
        dag_medallion.was_healthy_on_day(health_bitmap_32d, 5)         AS d5_raw,
        dag_medallion.was_healthy_on_day(health_bitmap_32d, 6)         AS d6_raw,
        dag_medallion.was_healthy_on_day(health_bitmap_32d, 7)         AS d7_raw,
        dag_medallion.was_healthy_on_day(health_bitmap_32d, 14)        AS d14_raw,
        dag_medallion.was_healthy_on_day(health_bitmap_32d, 21)        AS d21_raw,
        dag_medallion.was_healthy_on_day(health_bitmap_32d, 30)        AS d30_raw
    FROM dag_medallion.task_health_cumulative h
    JOIN dag_engine.dag_versions v ON v.version_id = h.version_id
    WHERE h.run_type = 'INCREMENTAL'
)
SELECT
    dag_name,
    logical_task_name,
    data_snapshot,
    date_label,
    week_num,
    day_of_week,
    SUM(total_dias_saudavel)                                           AS total_dias_saudavel,
    BOOL_AND(d0_raw)                                                   AS d0,
    BOOL_AND(d1_raw)                                                   AS d1,
    BOOL_AND(d2_raw)                                                   AS d2,
    BOOL_AND(d3_raw)                                                   AS d3,
    BOOL_AND(d4_raw)                                                   AS d4,
    BOOL_AND(d5_raw)                                                   AS d5,
    BOOL_AND(d6_raw)                                                   AS d6,
    BOOL_AND(d7_raw)                                                   AS d7,
    BOOL_AND(d14_raw)                                                  AS d14,
    BOOL_AND(d21_raw)                                                  AS d21,
    BOOL_AND(d30_raw)                                                  AS d30
FROM expanded
GROUP BY dag_name, logical_task_name, data_snapshot, date_label, week_num, day_of_week
ORDER BY dag_name, logical_task_name, data_snapshot DESC;

-- ============================================================
-- SEMANTIC 6: vw_audit_trail — Trilha de Auditoria Bronze
-- ============================================================
-- Grain: 1 linha por transição de estado (state_transitions).
-- Uso: debug de falhas, auditoria de conformidade, root cause analysis.
CREATE OR REPLACE VIEW dag_semantic.vw_audit_trail AS
SELECT
    dr.run_date,
    dr.dag_name,
    dv.version_tag,
    st.task_name,
    st.old_state,
    st.new_state,
    st.transition_ts,
    ti.status          AS final_status,
    ti.attempt,
    ti.duration_ms,
    ti.error_text
FROM dag_medallion.brnz_state_transitions_snap st
JOIN  dag_engine.dag_runs      dr ON dr.run_id    = st.run_id
LEFT JOIN dag_engine.dag_versions  dv ON dv.version_id = dr.version_id
LEFT JOIN dag_medallion.brnz_task_instances_snap ti
    ON ti.run_id = st.run_id AND ti.task_name = st.task_name
ORDER BY st.transition_ts;

-- ============================================================
-- SEMANTIC 7: vw_anomaly_feed — Feed de Anomalias Z-Score
-- ============================================================
-- Grain: 1 linha por (run_id, task_name) fora do normal.
-- Uso: alertas proativos antes do oncall; alimenta mgold_anomaly_feed.
CREATE OR REPLACE VIEW dag_semantic.vw_anomaly_feed AS
SELECT
    dr.run_date,
    dr.dag_name,
    dv.version_tag,
    vh.task_name,
    vh.run_id,
    vh.duration_ms,
    vh.media_ms,
    vh.stddev_ms,
    vh.z_score,
    vh.health_flag
FROM dag_engine.v_task_health vh
JOIN  dag_engine.dag_runs     dr ON dr.run_id    = vh.run_id
LEFT JOIN dag_engine.dag_versions dv ON dv.version_id = dr.version_id
WHERE vh.health_flag != '🟢 OK / DENTRO DO NORMAL'
ORDER BY dr.run_date DESC, vh.z_score DESC;

-- Materialized version: índice único em (run_id, task_name) para JOIN rápido
DROP MATERIALIZED VIEW IF EXISTS dag_medallion.mgold_anomaly_feed CASCADE;
CREATE MATERIALIZED VIEW dag_medallion.mgold_anomaly_feed AS
    SELECT * FROM dag_semantic.vw_anomaly_feed;
CREATE UNIQUE INDEX ON dag_medallion.mgold_anomaly_feed (run_id, task_name);

-- ============================================================
-- SEMANTIC 8: vw_blast_radius_historical — Blast Radius c/ Evidência Histórica
-- ============================================================
-- Grain: 1 linha por source_task.
-- Enriquece gold_blast_radius (topologia) com dados reais de vitimização.
CREATE OR REPLACE VIEW dag_semantic.vw_blast_radius_historical AS
-- Vítimas causadas PELA task fonte: fn_bgw_task grava "Propagado de: <fonte>" em todos
-- os descendentes (diretos e indiretos) que viraram UPSTREAM_FAILED por sua falha.
WITH historical_victims AS (
    SELECT
        f.dag_name,
        substring(f.error_text FROM '^Propagado de: (.+)$')            AS task_name,
        COUNT(*)                                                       AS historical_victim_count,
        MAX(f.run_date)                                                AS latest_victim_date
    FROM dag_medallion.fato_task_exec f
    WHERE f.is_upstream_victim = TRUE
      AND f.error_text LIKE 'Propagado de: %'
    GROUP BY 1, 2
)
SELECT
    gbr.source_task,
    gbr.downstream_count,
    gbr.downstream_chain,
    gbr.max_cascade_depth,
    gbr.historical_failures,
    gbr.risk_score,
    COALESCE(hv.historical_victim_count, 0)                            AS historical_victim_count,
    hv.latest_victim_date,
    ROUND(
        COALESCE(hv.historical_victim_count, 0)::NUMERIC
        / NULLIF(gbr.historical_failures, 0), 2
    )                                                                  AS avg_victims_per_failure,
    gbr.dag_name
FROM dag_medallion.gold_blast_radius gbr
LEFT JOIN historical_victims hv ON hv.dag_name IS NOT DISTINCT FROM gbr.dag_name AND hv.task_name = gbr.source_task;

-- ============================================================
-- SEMANTIC 9: vw_rows_throughput — Volume e Throughput por Task
-- ============================================================
-- Grain: 1 linha por (task_name, run_date) onde rows_processed IS NOT NULL.
-- Uso: detecção de anomalias de volume de dados (isolada de performance).
CREATE OR REPLACE VIEW dag_semantic.vw_rows_throughput AS
WITH base AS (
    SELECT
        f.run_date,
        f.task_name,
        dr.dag_name,
        dv.version_tag,
        f.rows_processed,
        f.duration_ms,
        ROUND(f.rows_processed::NUMERIC / NULLIF(f.duration_ms, 0), 4) AS rows_per_ms
    FROM dag_medallion.fato_task_exec f
    JOIN  dag_engine.dag_runs     dr ON dr.run_id    = f.run_id
    LEFT JOIN dag_engine.dag_versions dv ON dv.version_id = dr.version_id
    WHERE f.rows_processed IS NOT NULL
      AND f.final_status = 'SUCCESS'
),
with_stats AS (
    SELECT *,
        ROUND(AVG(rows_per_ms) OVER (
            PARTITION BY dag_name, task_name
            ORDER BY run_date
            RANGE BETWEEN INTERVAL '6 days' PRECEDING AND CURRENT ROW
        ), 4)                                                          AS rows_7d_avg,
        AVG(rows_processed)  OVER (PARTITION BY dag_name, task_name)  AS vol_avg,
        STDDEV(rows_processed) OVER (PARTITION BY dag_name, task_name) AS vol_stddev
    FROM base
)
SELECT
    run_date,
    task_name,
    dag_name,
    version_tag,
    rows_processed,
    duration_ms,
    rows_per_ms,
    rows_7d_avg,
    ROUND((rows_processed - vol_avg) / NULLIF(vol_stddev, 0), 2)      AS volume_z_score,
    CASE
        WHEN (rows_processed - vol_avg) / NULLIF(vol_stddev, 0) >  2.0 THEN '🔴 VOLUME ANOMALIA (Alto)'
        WHEN (rows_processed - vol_avg) / NULLIF(vol_stddev, 0) < -2.0 THEN '🔴 VOLUME ANOMALIA (Baixo)'
        WHEN (rows_processed - vol_avg) / NULLIF(vol_stddev, 0) >  1.0 THEN '🟡 VOLUME ELEVADO'
        ELSE                                                                 '🟢 VOLUME OK'
    END                                                                AS volume_flag
FROM with_stats
ORDER BY task_name, run_date DESC;

-- ============================================================
-- SEMANTIC 10: vw_master — Visão Denormalizada Completa
-- ============================================================
-- Grain: 1 linha por (run_id, task_name).
-- Base universal para BI, notebooks, dashboards ad-hoc.
-- Lê mgold_* para evitar recomputação de Gold em cada dashboard load.
DROP VIEW IF EXISTS dag_semantic.vw_master;
CREATE OR REPLACE VIEW dag_semantic.vw_master AS
WITH latest_run_per_dag AS (
    SELECT dag_name, MAX(run_date) AS latest_run_date
    FROM dag_engine.dag_runs
    GROUP BY dag_name
)
SELECT
    -- Run context
    f.run_id,
    dr.run_date,
    dr.dag_name,
    dr.run_type,
    dr.status                                                    AS run_status,
    -- Version context
    dv.version_tag,
    dv.schedule,
    -- Task context
    f.task_name,
    dt.topological_layer,
    dt.is_root,
    dt.is_leaf,
    dt.dependency_count,
    -- Status & error
    f.final_status,
    f.attempt,
    f.had_retry,
    f.is_upstream_victim,
    ec.error_class_name,
    -- Performance
    f.duration_ms,
    f.queue_wait_ms,
    f.rows_processed,
    gph.health_score,
    gph.health_label,
    gph.success_rate,
    gph.retry_rate,
    -- SLA (from pre-computed mview)
    msb.sla_status,
    msb.breach_pct,
    msb.sla_target_ms,
    -- Timestamps
    f.start_ts,
    f.end_ts,
    -- Derived columns
    regexp_replace(f.task_name, '_chunk_\d+$', '')               AS logical_task_name,
    (f.task_name ~ '_chunk_\d+$')                                AS is_chunk,
    (regexp_match(f.task_name, '_chunk_(\d+)$'))[1]::INT         AS chunk_index,
    f.duration_ms + COALESCE(f.queue_wait_ms, 0)                 AS total_elapsed_ms,
    TO_CHAR(dr.run_date, 'YYYY-MM')                              AS year_month,
    TO_CHAR(dr.run_date, 'IYYY-IW')                              AS year_week,
    TO_CHAR(dr.run_date, 'Day')                                  AS day_of_week,
    EXTRACT(DOW FROM dr.run_date) IN (0, 6)                      AS is_weekend,
    dr.run_date = (DATE_TRUNC('month', dr.run_date + 1))::DATE - 1 AS is_month_end,
    (SELECT MAX(run_date) FROM dag_engine.dag_runs) - dr.run_date AS run_age_days,
    dr.run_date = lrd.latest_run_date                            AS is_latest_run
FROM dag_medallion.fato_task_exec f
JOIN  dag_engine.dag_runs              dr  ON dr.run_id         = f.run_id
JOIN  dag_engine.dag_versions          dv  ON dv.version_id     = dr.version_id
LEFT JOIN dag_medallion.dim_task        dt  ON dt.task_sk        = f.task_sk
LEFT JOIN dag_medallion.dim_error_class ec  ON ec.error_class_sk = f.error_class_sk
LEFT JOIN dag_medallion.mgold_pipeline_health gph ON gph.dag_name IS NOT DISTINCT FROM f.dag_name
                                                  AND gph.task_name = f.task_name
LEFT JOIN dag_medallion.mgold_sla_breach      msb ON msb.dag_name IS NOT DISTINCT FROM f.dag_name
                                                  AND msb.task_name = f.task_name
                                                  AND msb.run_date  = f.run_date
LEFT JOIN latest_run_per_dag lrd ON lrd.dag_name = dr.dag_name;

-- ============================================================
-- SEMANTIC 11: dashboard_config — Parâmetros do Dashboard
-- ============================================================
CREATE TABLE IF NOT EXISTS dag_semantic.dashboard_config (
    key        TEXT PRIMARY KEY,
    value      TEXT,
    updated_at TIMESTAMP DEFAULT clock_timestamp()
);

INSERT INTO dag_semantic.dashboard_config (key, value) VALUES
    ('latest_run_date',  (SELECT MAX(run_date)::TEXT FROM dag_engine.dag_runs)),
    ('oldest_run_date',  (SELECT MIN(run_date)::TEXT FROM dag_engine.dag_runs)),
    ('default_dag_name', NULL),
    ('sla_min_runs',     '10'),
    ('health_threshold', '70'),
    ('calibration_runs', '10')
-- Reaplicar o motor só recalcula as datas: parâmetros ajustados pelo usuário ficam.
ON CONFLICT (key) DO UPDATE SET
    value      = EXCLUDED.value,
    updated_at = clock_timestamp()
WHERE dag_semantic.dashboard_config.key IN ('latest_run_date', 'oldest_run_date');

CREATE OR REPLACE PROCEDURE dag_semantic.proc_refresh_dashboard_config()
LANGUAGE plpgsql AS $$
BEGIN
    UPDATE dag_semantic.dashboard_config
    SET value = (SELECT MAX(run_date)::TEXT FROM dag_engine.dag_runs),
        updated_at = clock_timestamp()
    WHERE key = 'latest_run_date';

    UPDATE dag_semantic.dashboard_config
    SET value = (SELECT MIN(run_date)::TEXT FROM dag_engine.dag_runs),
        updated_at = clock_timestamp()
    WHERE key = 'oldest_run_date';
END;
$$;
