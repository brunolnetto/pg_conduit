-- ==============================================================================
-- pg_conduit engine — 06_semantic
-- ==============================================================================
-- Schema dag_semantic: relatórios (oncall, SLA mensal), views complementares.
-- Confiabilidade semanal e impacto por versão viraram métricas da camada semântica
-- (engine/18, #98): conduit.reliability e conduit.version_impact as consultam.
-- ==============================================================================

-- ==============================================================================
-- 7b. CAMADA SEMÂNTICA (dag_semantic) — Relatórios de Negócio Prontos
-- ==============================================================================
-- Propósito: abstrair a complexidade do modelo medallion em relatórios
-- consumíveis diretamente por times de operação, confiabilidade e liderança.
--
--   rpt_oncall_handoff      → status do último run + falhas críticas + SLA (oncall)
--   rpt_monthly_sla_delivery→ entrega mensal vs SLA + health score (diretoria)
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
    WHERE f.is_final_attempt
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
       AND f2.is_final_attempt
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
-- SEMANTIC 2: Weekly Reliability — removida (#98)
-- ============================================================
-- A confiabilidade semanal é calculada por conduit.reliability (engine/18) sobre a
-- métrica engine_run_success_rate da camada semântica.
DROP VIEW IF EXISTS dag_semantic.rpt_weekly_reliability;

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
    WHERE f.run_type = 'INCREMENTAL' AND f.is_final_attempt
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
-- Tasks fora de calibração: ao menos 10 execuções finais no cubo de execução, a regra do
-- rótulo de conduit.health (era a materializada mgold_pipeline_health, #142)
calibrated AS (
    SELECT c.dag_name, c.task_name
    FROM dag_medallion.gold_execution_cube c
    WHERE c.is_final_attempt
    GROUP BY c.dag_name, c.task_name
    HAVING COUNT(*) >= 10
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
    -- Exclui tasks em calibração
    JOIN calibrated cal ON cal.dag_name = v.dag_name AND cal.task_name = h.task_name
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

-- Saúde por task (#142): as views gold_pipeline_health e mgold_pipeline_health saem (a
-- saúde é dag_semantic.fn_engine_health, sobre o cubo de execução). Aqui, depois de
-- rpt_monthly_sla_delivery, a última que dependia da materializada; sem CASCADE: uma view
-- do usuário sobre elas faz a carga falhar com o erro de dependência, em vez de sumir.
DROP MATERIALIZED VIEW IF EXISTS dag_medallion.mgold_pipeline_health;
DROP VIEW IF EXISTS dag_medallion.gold_pipeline_health;

-- ============================================================
-- SEMANTIC 4: Version Impact — removida (#98)
-- ============================================================
-- O impacto por versão é calculado por conduit.version_impact (engine/18) sobre as
-- métricas engine_task_* da camada semântica.
DROP VIEW IF EXISTS dag_semantic.rpt_version_impact;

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

-- vw_master e dashboard_config foram removidas (#67). vw_master desnormalizava na leitura,
-- misturava grãos (agregados atuais da task em cada execução histórica) e tinha colunas
-- que dependiam do momento da consulta; o lugar dela é dag_medallion.gold_execution_cube,
-- lido por conduit.executions(dag). dashboard_config não era lida por nenhuma rotina.
DROP VIEW IF EXISTS dag_semantic.vw_master;
DROP PROCEDURE IF EXISTS dag_semantic.proc_refresh_dashboard_config();
DROP TABLE IF EXISTS dag_semantic.dashboard_config;
