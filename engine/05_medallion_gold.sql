-- ==============================================================================
-- pg_conduit engine — 05_medallion_gold
-- ==============================================================================
-- Views Gold (health score, SLA, critical path, blast radius, regressão...),
-- materialized views, particionamento e proc_run_medallion.
-- ==============================================================================

-- ============================================================
-- GOLD 1: Health score por task (era a view gold_pipeline_health, #142)
-- ============================================================
-- A saúde por task é lida das métricas do motor sobre o cubo de execução: conduit.health
-- e os leitores fora da run usam dag_semantic.fn_engine_health (engine/18, a consulta do
-- motor health). As views gold_pipeline_health e mgold_pipeline_health saem em engine/06,
-- depois que rpt_monthly_sla_delivery deixa de depender da materializada.
--
-- Score composto e rótulo, os mesmos para todos os leitores (arredondamentos de 2 casas
-- antes, como na view):
--   score = (sucesso × 0,6 + (100 − retry) × 0,2 + estabilidade) × min(execuções / 10, 1)
--   estabilidade = 20 se o desvio ≤ p50/2 (ou NULL: uma execução só), senão
--                  20 / (1 + (desvio − p50/2) / p50)
--   rótulo: < 10 execuções CALIBRANDO; ≥ 95 SAUDÁVEL; ≥ 70 ATENÇÃO; senão CRÍTICO
CREATE OR REPLACE FUNCTION dag_medallion.fn_health_score(p_total_runs BIGINT, p_success_rate NUMERIC,
                                                          p_retry_rate NUMERIC, p_p50_ms NUMERIC, p_stddev_ms NUMERIC)
RETURNS NUMERIC LANGUAGE plpgsql IMMUTABLE AS $$
BEGIN
    RETURN round(
        ( (p_success_rate * 0.60)
          + ((100 - p_retry_rate) * 0.20)
          + CASE WHEN COALESCE(p_stddev_ms, 0) > (p_p50_ms * 0.5)
                 THEN (100 * 0.20 / (1 + (p_stddev_ms - (p_p50_ms * 0.5)) / NULLIF(p_p50_ms, 0)))
                 ELSE 20.00 END
        ) * CASE WHEN p_total_runs < 10 THEN (p_total_runs::NUMERIC / 10) ELSE 1.0 END
    , 2);
END;
$$;

CREATE OR REPLACE FUNCTION dag_medallion.fn_health_label(p_total_runs BIGINT, p_health_score NUMERIC)
RETURNS TEXT LANGUAGE plpgsql IMMUTABLE AS $$
BEGIN
    RETURN CASE WHEN p_total_runs < 10     THEN '🔵 CALIBRANDO'
                WHEN p_health_score >= 95 THEN '🟢 SAUDÁVEL'
                WHEN p_health_score >= 70 THEN '🟡 ATENÇÃO'
                ELSE                           '🔴 CRÍTICO' END;
END;
$$;

-- Saúde por task de um DAG dentro da run (bitmap e array mensal de saúde, engine/07): a
-- consulta do motor health escrita em SQL estático sobre o cubo de execução, com o plano
-- em cache. A forma dinâmica (fn_engine_health: SQL compilado da camada semântica,
-- planejado a cada chamada) custava o dobro por run. Mesmas medidas que as métricas
-- engine_executions, engine_execution_success_rate, engine_execution_retry_rate e
-- engine_execution_duration_*_ms (execuções finais, todas as tasks com execução);
-- tests/test_health_readers.sh compara as duas.
CREATE OR REPLACE FUNCTION dag_medallion.fn_task_health(p_dag TEXT)
RETURNS TABLE (dag_name TEXT, task_name TEXT, total_runs BIGINT, success_rate NUMERIC, retry_rate NUMERIC,
               p50_ms NUMERIC, p95_ms NUMERIC, stddev_ms NUMERIC, health_score NUMERIC, health_label TEXT)
LANGUAGE plpgsql STABLE ROWS 20 AS $$
BEGIN
    RETURN QUERY
    WITH m AS (
        SELECT p_dag AS dag_name, c.task_name::TEXT AS task_name, count(*) AS total_runs,
               round(100.0 * count(*) FILTER (WHERE c.outcome = 'SUCCESS') / count(*), 2) AS success_rate,
               round(100.0 * count(*) FILTER (WHERE c.had_retry) / count(*), 2)           AS retry_rate,
               round((percentile_cont(0.5) WITHIN GROUP (ORDER BY c.duration_ms))::NUMERIC, 2)  AS p50_ms,
               round((percentile_cont(0.95) WITHIN GROUP (ORDER BY c.duration_ms))::NUMERIC, 2) AS p95_ms,
               round(stddev_samp(c.duration_ms), 2)                                          AS stddev_ms
        FROM dag_medallion.gold_execution_cube c
        WHERE c.dag_name = p_dag AND c.is_final_attempt
        GROUP BY c.task_name
    ),
    scored AS (
        SELECT m.*, dag_medallion.fn_health_score(m.total_runs, m.success_rate, m.retry_rate, m.p50_ms, m.stddev_ms) AS health_score
        FROM m
    )
    SELECT s.dag_name, s.task_name, s.total_runs, s.success_rate, s.retry_rate, s.p50_ms, s.p95_ms, s.stddev_ms,
           s.health_score, dag_medallion.fn_health_label(s.total_runs, s.health_score)
    FROM scored s;
END;
$$;

COMMENT ON FUNCTION dag_medallion.fn_task_health(TEXT) IS
    'Saúde por task de um DAG (execuções finais do cubo de execução, em SQL estático): a mesma de '
    'dag_semantic.fn_engine_health, para os leitores dentro da run (bitmap e array mensal de saúde, #142).';

-- ============================================================
-- GOLD 2: SLA Breach Detection (Contrato de P95)
-- ============================================================
DROP VIEW IF EXISTS dag_medallion.gold_sla_breach CASCADE;
CREATE OR REPLACE VIEW dag_medallion.gold_sla_breach AS
WITH sla_calc AS (
    SELECT
        dag_name,
        task_name,
        -- Sem arredondar: o alvo arredondado para baixo faria a duração logo abaixo
        -- do p95 contar como breach. O arredondamento é só na saída (sla_target_ms).
        PERCENTILE_CONT(0.95) WITHIN GROUP (ORDER BY duration_ms)::NUMERIC AS sla_p95_ms
    FROM dag_medallion.fato_task_exec
    WHERE final_status = 'SUCCESS'
    GROUP BY dag_name, task_name
),
sla_final AS (
    SELECT 
        dt.task_sk,
        dt.dag_name,
        dt.task_name,
        COALESCE(t.sla_ms_override, sc.sla_p95_ms) AS sla_limit_ms,
        CASE WHEN t.sla_ms_override IS NOT NULL THEN TRUE ELSE FALSE END AS is_manual
    -- dim_task tem uma linha por versão: uma por task basta aqui
    FROM (SELECT DISTINCT ON (dag_name, task_name) * FROM dag_medallion.dim_task
          ORDER BY dag_name, task_name, version_id DESC NULLS LAST) dt
    LEFT JOIN dag_engine.tasks t ON t.dag_name IS NOT DISTINCT FROM dt.dag_name AND t.task_name = dt.task_name
    LEFT JOIN sla_calc sc ON sc.dag_name IS NOT DISTINCT FROM dt.dag_name AND sc.task_name = dt.task_name
)
SELECT
    f.run_date,
    f.task_name,
    f.duration_ms           AS actual_ms,
    CASE WHEN sf.is_manual THEN sf.sla_limit_ms ELSE ROUND(sf.sla_limit_ms, 2) END AS sla_target_ms,
    sf.is_manual            AS is_manual_sla,
    ROUND(f.duration_ms - sf.sla_limit_ms, 2)              AS breach_ms,
    ROUND((f.duration_ms / NULLIF(sf.sla_limit_ms, 0) - 1) * 100, 2) AS breach_pct,
    CASE
        WHEN f.duration_ms > sf.sla_limit_ms * 2.0 THEN '🔴 SLA CRÍTICO (>2x)'
        WHEN f.duration_ms > sf.sla_limit_ms * 1.5 THEN '🟠 SLA SEVERO (>1.5x)'
        WHEN f.duration_ms > sf.sla_limit_ms       THEN '🟡 SLA BREACH'
        ELSE                                           '🟢 DENTRO DO SLA'
    END AS sla_status,
    f.dag_name
FROM dag_medallion.fato_task_exec f
JOIN sla_final sf ON sf.dag_name IS NOT DISTINCT FROM f.dag_name AND sf.task_name = f.task_name
WHERE f.final_status = 'SUCCESS'
ORDER BY f.run_date DESC, breach_pct DESC;

-- ============================================================
-- GOLD 3: Taxonomia de Erros (Blast Analysis)
-- ============================================================
CREATE OR REPLACE VIEW dag_medallion.gold_error_taxonomy AS
SELECT
    ec.error_class_name,
    ec.description,
    COUNT(*)                                                   AS total_failures,
    COUNT(DISTINCT (f.dag_name, f.task_name))                  AS tasks_afetadas,
    COUNT(DISTINCT f.run_date)                                 AS runs_afetadas,
    MAX(f.run_date)                                            AS ultima_ocorrencia,
    STRING_AGG(DISTINCT f.task_name, ', ' ORDER BY f.task_name) AS tasks_lista,
    ROUND(100.0 * COUNT(*) / SUM(COUNT(*)) OVER (), 2)         AS pct_do_total
FROM dag_medallion.fato_task_exec f
JOIN dag_medallion.dim_error_class ec ON ec.error_class_sk = f.error_class_sk
WHERE f.final_status IN ('FAILED', 'UPSTREAM_FAILED')
GROUP BY ec.error_class_name, ec.description
ORDER BY total_failures DESC;

-- ============================================================
-- GOLD 4: Critical Path Analysis
-- Grão por DAG: pct_pipeline_time e critical_flag são relativos às tasks do mesmo
-- DAG (o DAG vem da run, então tasks já removidas do spec continuam no seu DAG).
-- ============================================================
DROP VIEW IF EXISTS dag_medallion.gold_critical_path CASCADE;
CREATE OR REPLACE VIEW dag_medallion.gold_critical_path AS
WITH per_run AS (
    SELECT
        dr.dag_name,
        f.run_date,
        f.task_name,
        dt.topological_layer,
        dt.is_leaf,
        f.duration_ms,
        f.queue_wait_ms,
        f.queue_wait_ms + f.duration_ms                         AS cumulative_ms
    FROM dag_medallion.fato_task_exec f
    JOIN dag_engine.dag_runs dr    ON dr.run_id = f.run_id
    JOIN dag_medallion.dim_task dt ON dt.task_sk = f.task_sk
    WHERE f.final_status = 'SUCCESS'
),
aggregated AS (
    SELECT
        dag_name,
        task_name,
        topological_layer,
        is_leaf,
        ROUND(AVG(duration_ms), 2)       AS avg_duration_ms,
        ROUND(AVG(queue_wait_ms), 2)     AS avg_queue_wait_ms,
        ROUND(AVG(cumulative_ms), 2)     AS avg_cumulative_ms,
        ROUND(AVG(duration_ms) / NULLIF(SUM(AVG(duration_ms)) OVER (PARTITION BY dag_name), 0) * 100, 2)
                                         AS pct_pipeline_time
    FROM per_run
    GROUP BY dag_name, task_name, topological_layer, is_leaf
)
SELECT *,
    CASE WHEN pct_pipeline_time = MAX(pct_pipeline_time) OVER (PARTITION BY dag_name)
         THEN '⭐ CRITICAL PATH' ELSE '' END AS critical_flag
FROM aggregated
ORDER BY dag_name, topological_layer, avg_duration_ms DESC;

-- ============================================================
-- GOLD 5: Blast Radius cascades down (Topologia Corrente)
-- NOTA: Esta visão utiliza a topologia de tarefas ATUAL (viva) do motor para
-- calcular o impacto, não retrata necessariamente a topologia histórica da época de falha.
CREATE OR REPLACE VIEW dag_medallion.gold_blast_radius AS
WITH RECURSIVE downstream AS (
    SELECT
        t_root.dag_name,
        t_root.task_name  AS source_task,
        t_child.task_name AS affected_task,
        1                 AS hops
    FROM dag_engine.tasks t_root
    JOIN dag_engine.tasks t_child ON t_child.dag_name IS NOT DISTINCT FROM t_root.dag_name
                                 AND t_root.task_name = ANY(t_child.dependencies)
    UNION ALL
    SELECT ds.dag_name, ds.source_task, t.task_name, ds.hops + 1
    FROM downstream ds
    JOIN dag_engine.tasks t ON t.dag_name IS NOT DISTINCT FROM ds.dag_name
                           AND ds.affected_task = ANY(t.dependencies)
    WHERE ds.hops < 100
)
SELECT
    source_task,
    COUNT(DISTINCT affected_task)                               AS downstream_count,
    STRING_AGG(DISTINCT affected_task, ' → ' ORDER BY affected_task) AS downstream_chain,
    MAX(hops)                                                   AS max_cascade_depth,
    COALESCE(f.total_failures, 0)                               AS historical_failures,
    ROUND(COALESCE(f.total_failures, 0) * COUNT(DISTINCT affected_task), 2)
                                                                AS risk_score,
    downstream.dag_name
FROM downstream
LEFT JOIN (
    SELECT dag_name, task_name, COUNT(*) AS total_failures
    FROM dag_medallion.fato_task_exec
    WHERE final_status = 'FAILED'
    GROUP BY dag_name, task_name
) f ON f.dag_name IS NOT DISTINCT FROM downstream.dag_name AND f.task_name = source_task
GROUP BY downstream.dag_name, source_task, f.total_failures
ORDER BY risk_score DESC;

-- ============================================================
-- GOLD 8: Step Duration Timelapse (Trend Analítico Preditivo)
-- ============================================================
CREATE OR REPLACE VIEW dag_medallion.gold_performance_timelapse AS
SELECT 
    f.run_date,
    f.task_name,
    dt.topological_layer,
    f.duration_ms AS actual_duration,
    -- Média móvel dos últimos 7 dias para visualizar a linha de tendência suave
    ROUND(AVG(f.duration_ms) OVER(
        PARTITION BY f.dag_name, f.task_name
        ORDER BY f.run_date::TIMESTAMP
        RANGE BETWEEN INTERVAL '6 days' PRECEDING AND CURRENT ROW
    ), 2) AS moving_avg_7d,
    -- Variação percentual versus a execução de ontem (Rápida detecção de saltos em tempo real)
    ROUND((f.duration_ms / NULLIF(LAG(f.duration_ms) OVER(PARTITION BY f.dag_name, f.task_name ORDER BY f.run_date), 0) - 1) * 100, 2) AS day_over_day_pct,
    f.dag_name
FROM dag_medallion.fato_task_exec f
JOIN dag_medallion.dim_task dt ON dt.task_sk = f.task_sk
WHERE f.final_status = 'SUCCESS';

-- ============================================================
-- GOLD 9: Regressão de Performance por Versão (Detecção Estatística)
-- ============================================================
-- Compara avg_ms entre versões consecutivas da mesma task usando σ como régua.
-- regression_sigma > 2 após deploy = regressão crítica: rollback candidato.
-- regression_sigma < -2 = melhoria estatisticamente significativa: validação de otimização.
CREATE OR REPLACE VIEW dag_medallion.gold_version_regression AS
WITH per_version AS (
    SELECT
        dv.version_tag,
        dv.version_id,
        dv.dag_name,
        f.task_name,
        COUNT(*)                          AS run_count,
        ROUND(AVG(f.duration_ms),    2)   AS avg_ms,
        ROUND(STDDEV(f.duration_ms), 2)   AS stddev_ms
    FROM dag_medallion.fato_task_exec f
    JOIN dag_engine.dag_runs     dr ON dr.run_id     = f.run_id
    JOIN dag_engine.dag_versions dv ON dv.version_id = dr.version_id
    WHERE f.final_status  = 'SUCCESS'
      AND dr.version_id  IS NOT NULL
    GROUP BY dv.version_tag, dv.version_id, dv.dag_name, f.task_name
),
versioned AS (
    SELECT *,
        LAG(version_tag) OVER (PARTITION BY dag_name, task_name ORDER BY version_id) AS prev_version_tag,
        LAG(avg_ms)      OVER (PARTITION BY dag_name, task_name ORDER BY version_id) AS prev_avg_ms,
        LAG(stddev_ms)   OVER (PARTITION BY dag_name, task_name ORDER BY version_id) AS prev_stddev_ms
    FROM per_version
)
SELECT
    task_name,
    prev_version_tag                                                        AS prev_version,
    version_tag                                                             AS curr_version,
    run_count                                                               AS curr_run_count,
    prev_avg_ms,
    avg_ms                                                                  AS curr_avg_ms,
    ROUND((avg_ms - prev_avg_ms) / NULLIF(prev_avg_ms,    0) * 100, 2)     AS delta_pct,
    ROUND((avg_ms - prev_avg_ms) / NULLIF(prev_stddev_ms, 0),       2)     AS regression_sigma,
    CASE
        WHEN prev_version_tag IS NULL                                       THEN '🔵 PRIMEIRA VERSÃO'
        WHEN run_count < 3                                                  THEN '🔵 CALIBRANDO'
        WHEN (avg_ms - prev_avg_ms) / NULLIF(prev_stddev_ms, 0) >  2.0    THEN '🔴 REGRESSÃO CRÍTICA (>2σ)'
        WHEN (avg_ms - prev_avg_ms) / NULLIF(prev_stddev_ms, 0) >  1.0    THEN '🟡 REGRESSÃO LEVE (>1σ)'
        WHEN (avg_ms - prev_avg_ms) / NULLIF(prev_stddev_ms, 0) < -2.0    THEN '🚀 MELHORIA SIGNIFICATIVA'
        WHEN (avg_ms - prev_avg_ms) / NULLIF(prev_stddev_ms, 0) < -1.0    THEN '🟢 MELHORIA'
        ELSE                                                                     '⬜ ESTÁVEL'
    END                                                                     AS regression_label,
    dag_name
FROM versioned
WHERE prev_version_tag IS NOT NULL
ORDER BY ABS(COALESCE((avg_ms - prev_avg_ms) / NULLIF(prev_stddev_ms, 0), 0)) DESC;

-- ============================================================
-- GOLD 10: Aderência ao Agendamento (Schedule Adherence)
-- ============================================================
-- Compara start_ts real vs horário esperado pelo cron (parseado de dag_versions.schedule).
-- delay_minutes > 30 = contention no servidor de BD, não problema de lógica de pipeline.
CREATE OR REPLACE VIEW dag_medallion.gold_schedule_adherence AS
WITH scheduled AS (
    SELECT
        dr.run_id,
        dr.run_date,
        dr.dag_name,
        dr.start_ts,
        dv.schedule,
        dag_engine.fn_cron_field_int(dv.schedule, 2) AS sched_hour,
        dag_engine.fn_cron_field_int(dv.schedule, 1) AS sched_minute
    FROM dag_engine.dag_runs dr
    JOIN dag_engine.dag_versions dv ON dv.version_id = dr.version_id
    WHERE dr.start_ts IS NOT NULL
      AND dv.schedule  IS NOT NULL
),
with_planned AS (
    SELECT *,
        CASE WHEN sched_hour IS NOT NULL THEN
            (run_date + INTERVAL '1 day'
                + (sched_hour::TEXT                      || ' hours'  )::INTERVAL
                + (COALESCE(sched_minute, 0)::TEXT       || ' minutes')::INTERVAL
            )::TIMESTAMP
        END AS planned_start_ts
    FROM scheduled
)
SELECT
    run_date,
    dag_name,
    start_ts                                                                AS actual_start,
    planned_start_ts,
    schedule,
    ROUND(EXTRACT(EPOCH FROM (start_ts - planned_start_ts)) / 60, 2)       AS delay_minutes,
    CASE
        WHEN planned_start_ts IS NULL               THEN '🔵 SEM AGENDAMENTO'
        WHEN start_ts < planned_start_ts            THEN '⚡ INÍCIO ANTECIPADO'
        WHEN start_ts <= planned_start_ts + INTERVAL '5 minutes'  THEN '🟢 NO PRAZO (≤5min)'
        WHEN start_ts <= planned_start_ts + INTERVAL '30 minutes' THEN '🟡 ATRASADO (≤30min)'
        ELSE                                             '🔴 ATRASADO CRÍTICO (>30min)'
    END                                                                     AS adherence_status
FROM with_planned
ORDER BY run_date DESC;

-- ============================================================
-- GOLD 11: Frescor dos Dados (Data Freshness SLA)
-- ============================================================
-- data_ready_ts = end_ts da última leaf task = momento em que o dado ficou disponível.
-- sla_deadline_ts = horário agendado (cron) + janela de 2h de processamento.
-- sla_breach_minutes > 0 = dado ficou disponível depois do prazo contratual.
CREATE OR REPLACE VIEW dag_medallion.gold_data_freshness AS
WITH leaf_done AS (
    SELECT
        f.run_id,
        f.run_date,
        dr.dag_name,
        dr.start_ts                                                         AS run_start_ts,
        MAX(f.end_ts)                                                       AS data_ready_ts,
        dv.schedule
    FROM dag_medallion.fato_task_exec f
    JOIN dag_medallion.dim_task      dt ON dt.task_sk    = f.task_sk
    JOIN dag_engine.dag_runs         dr ON dr.run_id     = f.run_id
    JOIN dag_engine.dag_versions     dv ON dv.version_id = dr.version_id
    WHERE dt.is_leaf = TRUE
      AND f.final_status = 'SUCCESS'
      AND f.end_ts IS NOT NULL
    GROUP BY f.run_id, f.run_date, dr.dag_name, dr.start_ts, dv.schedule
),
with_sla AS (
    SELECT *,
        dag_engine.fn_cron_field_int(schedule, 2)                          AS sched_hour,
        CASE WHEN dag_engine.fn_cron_field_int(schedule, 2) IS NOT NULL THEN
            (run_date + INTERVAL '1 day'
                + dag_engine.fn_cron_field_int(schedule, 2) * INTERVAL '1 hour'
                + INTERVAL '2 hours'
            )::TIMESTAMP
        END                                                                 AS sla_deadline_ts
    FROM leaf_done
)
SELECT
    run_date,
    dag_name,
    data_ready_ts,
    run_start_ts,
    ROUND(EXTRACT(EPOCH FROM (data_ready_ts - run_start_ts)) / 60, 2)      AS pipeline_duration_minutes,
    sla_deadline_ts,
    ROUND(EXTRACT(EPOCH FROM (data_ready_ts - sla_deadline_ts)) / 60, 2)   AS sla_breach_minutes,
    CASE
        WHEN sla_deadline_ts IS NULL               THEN '🔵 SEM SLA'
        WHEN data_ready_ts  <= sla_deadline_ts     THEN '🟢 DENTRO DO SLA'
        ELSE                                            '🔴 SLA VIOLADO'
    END                                                                     AS freshness_status
FROM with_sla
ORDER BY run_date DESC;

-- ============================================================
-- GOLD 12: Correlação Cross-Run entre Tasks (Inteligência Preditiva)
-- ============================================================
-- pearson_r > 0.8 entre task A e B = gargalo de infra compartilhado (CPU/IO/lock).
-- r_vs_pipeline_total > 0.7 = indicador antecipado: task lenta → run toda será lenta.
-- Requer ≥ 5 runs em comum para calcular correlação estável.
-- Grão: pares de tasks do mesmo DAG, comparadas run a run (run_id). Tasks de DAGs
-- diferentes que rodam no mesmo dia não formam par, e o total do pipeline é o da run.
-- dag_name entrou como 1ª coluna: CREATE OR REPLACE não reordena colunas (o CASCADE
-- leva mgold_cross_run_correlation, recriada logo abaixo).
DROP VIEW IF EXISTS dag_medallion.gold_cross_run_correlation CASCADE;
CREATE VIEW dag_medallion.gold_cross_run_correlation AS
WITH run_matrix AS (
    SELECT
        r.dag_name,
        f.run_id,
        f.task_name,
        f.duration_ms
    FROM dag_medallion.fato_task_exec f
    JOIN dag_engine.dag_runs r ON r.run_id = f.run_id
    WHERE f.final_status = 'SUCCESS'
      AND f.duration_ms  IS NOT NULL
),
pipeline_total AS (
    SELECT run_id, SUM(duration_ms) AS total_ms
    FROM run_matrix
    GROUP BY run_id
),
pairs AS (
    SELECT
        a.dag_name,
        a.task_name                                                         AS task_a,
        b.task_name                                                         AS task_b,
        ROUND(CORR(a.duration_ms, b.duration_ms)::NUMERIC, 4)              AS pearson_r,
        COUNT(*)                                                            AS shared_runs
    FROM run_matrix a
    JOIN run_matrix b
      ON b.run_id     = a.run_id
     AND b.task_name  > a.task_name
    GROUP BY a.dag_name, a.task_name, b.task_name
    HAVING COUNT(*) >= 5
),
task_vs_total AS (
    SELECT
        rm.dag_name,
        rm.task_name,
        ROUND(CORR(rm.duration_ms, pt.total_ms)::NUMERIC, 4)               AS r_vs_pipeline_total
    FROM run_matrix rm
    JOIN pipeline_total pt ON pt.run_id = rm.run_id
    GROUP BY rm.dag_name, rm.task_name
    HAVING COUNT(*) >= 5
)
SELECT
    p.dag_name,
    p.task_a,
    p.task_b,
    p.pearson_r,
    p.shared_runs,
    tvt_a.r_vs_pipeline_total                                               AS task_a_r_vs_total,
    tvt_b.r_vs_pipeline_total                                               AS task_b_r_vs_total,
    CASE
        WHEN p.pearson_r >  0.8 THEN '🔴 ACOPLAMENTO FORTE (r>0.8)'
        WHEN p.pearson_r >  0.5 THEN '🟡 CORRELAÇÃO MODERADA (r>0.5)'
        WHEN p.pearson_r < -0.5 THEN '🔵 CORRELAÇÃO NEGATIVA (r<-0.5)'
        ELSE                         '⬜ SEM CORRELAÇÃO'
    END                                                                     AS correlation_label
FROM pairs p
LEFT JOIN task_vs_total tvt_a ON tvt_a.dag_name IS NOT DISTINCT FROM p.dag_name AND tvt_a.task_name = p.task_a
LEFT JOIN task_vs_total tvt_b ON tvt_b.dag_name IS NOT DISTINCT FROM p.dag_name AND tvt_b.task_name = p.task_b
ORDER BY ABS(p.pearson_r) DESC NULLS LAST;

-- ============================================================
-- MATERIALIZED VIEWS GOLD (Melhoria 6: refresh incremental por run)
-- CONCURRENTLY não bloqueia leituras durante refresh.
-- Unique index obrigatório para CONCURRENTLY funcionar.
-- ============================================================
DROP MATERIALIZED VIEW IF EXISTS dag_medallion.mgold_sla_breach CASCADE;
CREATE MATERIALIZED VIEW dag_medallion.mgold_sla_breach AS
    SELECT * FROM dag_medallion.gold_sla_breach
WITH DATA;
CREATE UNIQUE INDEX ON dag_medallion.mgold_sla_breach (run_date, dag_name, task_name);

DROP MATERIALIZED VIEW IF EXISTS dag_medallion.mgold_version_regression CASCADE;
CREATE MATERIALIZED VIEW dag_medallion.mgold_version_regression AS
    SELECT * FROM dag_medallion.gold_version_regression
WITH DATA;
CREATE UNIQUE INDEX ON dag_medallion.mgold_version_regression (dag_name, task_name, curr_version);

DROP MATERIALIZED VIEW IF EXISTS dag_medallion.mgold_cross_run_correlation CASCADE;
CREATE MATERIALIZED VIEW dag_medallion.mgold_cross_run_correlation AS
    SELECT * FROM dag_medallion.gold_cross_run_correlation
WITH DATA;
CREATE UNIQUE INDEX ON dag_medallion.mgold_cross_run_correlation (dag_name, task_a, task_b);

CREATE OR REPLACE PROCEDURE dag_medallion.proc_refresh_gold_views()
LANGUAGE plpgsql AS $$
BEGIN
    REFRESH MATERIALIZED VIEW CONCURRENTLY dag_medallion.mgold_sla_breach;
    REFRESH MATERIALIZED VIEW CONCURRENTLY dag_medallion.mgold_version_regression;
    REFRESH MATERIALIZED VIEW CONCURRENTLY dag_medallion.mgold_cross_run_correlation;
    REFRESH MATERIALIZED VIEW CONCURRENTLY dag_medallion.mgold_anomaly_feed;   -- Block 5.2
END;
$$;

-- fato_task_exec_partitioned e proc_ensure_partition foram removidas: a tabela
-- particionada nunca era alimentada (a fato é fato_task_exec, uma linha por task por
-- run) e criar partições a cada run só acrescentava DDL concorrente. Migração:
DROP PROCEDURE IF EXISTS dag_medallion.proc_ensure_partition(DATE);
DROP TABLE IF EXISTS dag_medallion.fato_task_exec_partitioned CASCADE;   -- leva as partições

-- ============================================================
-- GOLD: gold_execution_cube — o cubo de execução (#67)
-- ============================================================
-- Uma linha por run × task × tentativa, com as dimensões desnormalizadas (DAG, versão,
-- data e calendário, tipo de run, camada topológica, raiz/folha, chunk, classe de erro) e
-- as medidas daquela execução (resultado, duração, fila, volume, SLA). Carregado por run
-- em proc_run_medallion, também em BACKFILL. Sem colunas que dependem do momento da
-- consulta: uma linha histórica não muda quando o histórico cresce.
--
-- Métricas acumuladas *até aquela run* (point-in-time), sobre as execuções finais da task:
--   days_*: as dos últimos N dias até a run_date (dag_engine.analytics_window_days, 30);
--   runs_*: as últimas N execuções até aquela, inclusive (dag_engine.analytics_window_runs, 20).
-- Execuções, taxa de sucesso e de retry; p50 e p95 das que terminaram em SUCCESS.
-- SLA: sla_ms_override da versão; sem ele, o p95 das execuções anteriores com sucesso na
-- janela por execuções (sem histórico, sem alvo). sla_breached só vale para SUCCESS.
CREATE TABLE IF NOT EXISTS dag_medallion.gold_execution_cube (
    run_id              INT          NOT NULL,
    task_name           VARCHAR(100) NOT NULL,
    attempt             INT          NOT NULL,
    dag_name            VARCHAR(100),
    version_id          INT,
    version_tag         VARCHAR(50),
    run_date            DATE         NOT NULL,
    run_type            VARCHAR(20),
    day_of_week         INT,           -- 0 = domingo
    month               DATE,
    logical_task_name   VARCHAR(100),
    is_chunk            BOOLEAN,
    chunk_index         INT,
    topological_layer   INT,
    is_root             BOOLEAN,
    is_leaf             BOOLEAN,
    outcome             VARCHAR(20),   -- SUCCESS, FAILED, RETRY, UPSTREAM_FAILED, SKIPPED
    is_final_attempt    BOOLEAN,
    had_retry           BOOLEAN,
    is_upstream_victim  BOOLEAN,
    error_class         VARCHAR(50),
    error_text          TEXT,
    start_ts            TIMESTAMP,
    end_ts              TIMESTAMP,
    duration_ms         NUMERIC,
    queue_wait_ms       NUMERIC,
    rows_processed      BIGINT,
    sla_target_ms       NUMERIC,
    sla_breached        BOOLEAN,
    window_days         INT,
    days_executions     INT,
    days_success_rate   NUMERIC,
    days_retry_rate     NUMERIC,
    days_p50_ms         NUMERIC,
    days_p95_ms         NUMERIC,
    window_runs         INT,
    runs_executions     INT,
    runs_success_rate   NUMERIC,
    runs_retry_rate     NUMERIC,
    runs_p50_ms         NUMERIC,
    runs_p95_ms         NUMERIC,
    loaded_at           TIMESTAMP DEFAULT clock_timestamp(),
    PRIMARY KEY (run_id, task_name, attempt)
);
CREATE INDEX IF NOT EXISTS idx_gold_execution_cube_dag_date ON dag_medallion.gold_execution_cube (dag_name, run_date);

CREATE OR REPLACE PROCEDURE dag_medallion.proc_upsert_execution_cube(p_run_id INT)
LANGUAGE plpgsql AS $$
DECLARE
    v_days INT := GREATEST(COALESCE(NULLIF(current_setting('dag_engine.analytics_window_days', true), '')::INT, 30), 1);
    v_runs INT := GREATEST(COALESCE(NULLIF(current_setting('dag_engine.analytics_window_runs', true), '')::INT, 20), 1);
BEGIN
    DELETE FROM dag_medallion.gold_execution_cube WHERE run_id = p_run_id;

    INSERT INTO dag_medallion.gold_execution_cube (
        run_id, task_name, attempt, dag_name, version_id, version_tag, run_date, run_type,
        day_of_week, month, logical_task_name, is_chunk, chunk_index, topological_layer, is_root, is_leaf,
        outcome, is_final_attempt, had_retry, is_upstream_victim, error_class, error_text,
        start_ts, end_ts, duration_ms, queue_wait_ms, rows_processed, sla_target_ms, sla_breached,
        window_days, days_executions, days_success_rate, days_retry_rate, days_p50_ms, days_p95_ms,
        window_runs, runs_executions, runs_success_rate, runs_retry_rate, runs_p50_ms, runs_p95_ms
    )
    WITH cur AS (
        SELECT DISTINCT f.dag_name, f.task_name, f.run_date
        FROM dag_medallion.fato_task_exec f WHERE f.run_id = p_run_id
    ),
    hist AS (
        -- execuções finais da task até esta run, da mais recente (n = 1 é a desta run)
        SELECT c.task_name, h.final_status, h.had_retry, h.duration_ms,
               h.run_date > c.run_date - v_days                                         AS in_days,
               row_number() OVER (PARTITION BY c.task_name ORDER BY h.run_date DESC, h.run_id DESC) AS n
        FROM cur c
        JOIN dag_medallion.fato_task_exec h
          ON h.dag_name IS NOT DISTINCT FROM c.dag_name AND h.task_name = c.task_name AND h.is_final_attempt
         AND (h.run_date < c.run_date OR (h.run_date = c.run_date AND h.run_id <= p_run_id))
    ),
    win AS (
        SELECT task_name,
               count(*) FILTER (WHERE in_days)                                                    AS d_n,
               round(100.0 * count(*) FILTER (WHERE in_days AND final_status = 'SUCCESS')
                     / NULLIF(count(*) FILTER (WHERE in_days), 0), 2)                            AS d_ok,
               round(100.0 * count(*) FILTER (WHERE in_days AND had_retry)
                     / NULLIF(count(*) FILTER (WHERE in_days), 0), 2)                            AS d_retry,
               round((percentile_cont(0.5) WITHIN GROUP (ORDER BY duration_ms)
                      FILTER (WHERE in_days AND final_status = 'SUCCESS'))::NUMERIC, 2)          AS d_p50,
               round((percentile_cont(0.95) WITHIN GROUP (ORDER BY duration_ms)
                      FILTER (WHERE in_days AND final_status = 'SUCCESS'))::NUMERIC, 2)          AS d_p95,
               count(*) FILTER (WHERE n <= v_runs)                                                AS r_n,
               round(100.0 * count(*) FILTER (WHERE n <= v_runs AND final_status = 'SUCCESS')
                     / NULLIF(count(*) FILTER (WHERE n <= v_runs), 0), 2)                        AS r_ok,
               round(100.0 * count(*) FILTER (WHERE n <= v_runs AND had_retry)
                     / NULLIF(count(*) FILTER (WHERE n <= v_runs), 0), 2)                        AS r_retry,
               round((percentile_cont(0.5) WITHIN GROUP (ORDER BY duration_ms)
                      FILTER (WHERE n <= v_runs AND final_status = 'SUCCESS'))::NUMERIC, 2)      AS r_p50,
               round((percentile_cont(0.95) WITHIN GROUP (ORDER BY duration_ms)
                      FILTER (WHERE n <= v_runs AND final_status = 'SUCCESS'))::NUMERIC, 2)      AS r_p95,
               round((percentile_cont(0.95) WITHIN GROUP (ORDER BY duration_ms)
                      FILTER (WHERE n BETWEEN 2 AND v_runs + 1 AND final_status = 'SUCCESS'))::NUMERIC, 2) AS prev_p95
        FROM hist
        GROUP BY task_name
    )
    SELECT
        f.run_id, f.task_name, f.attempt, f.dag_name, dr.version_id, dv.version_tag, f.run_date, f.run_type,
        EXTRACT(DOW FROM f.run_date)::INT, date_trunc('month', f.run_date)::DATE,
        f.logical_task_name, f.is_chunk, f.chunk_index, dt.topological_layer, dt.is_root, dt.is_leaf,
        f.final_status, f.is_final_attempt, f.had_retry, f.is_upstream_victim, ec.error_class_name, f.error_text,
        f.start_ts, f.end_ts, f.duration_ms, f.queue_wait_ms, f.rows_processed,
        COALESCE(dt.sla_ms_override::NUMERIC, w.prev_p95),
        CASE WHEN f.final_status = 'SUCCESS' AND COALESCE(dt.sla_ms_override::NUMERIC, w.prev_p95) IS NOT NULL
             THEN f.duration_ms > COALESCE(dt.sla_ms_override::NUMERIC, w.prev_p95) END,
        v_days, w.d_n, w.d_ok, w.d_retry, w.d_p50, w.d_p95,
        v_runs, w.r_n, w.r_ok, w.r_retry, w.r_p50, w.r_p95
    FROM dag_medallion.fato_task_exec f
    JOIN dag_engine.dag_runs dr                ON dr.run_id = f.run_id
    LEFT JOIN dag_engine.dag_versions dv       ON dv.version_id = dr.version_id
    LEFT JOIN dag_medallion.dim_task dt        ON dt.task_sk = f.task_sk
    LEFT JOIN dag_medallion.dim_error_class ec ON ec.error_class_sk = f.error_class_sk
    LEFT JOIN win w                            ON w.task_name = f.task_name
    WHERE f.run_id = p_run_id;
END;
$$;

-- ============================================================
-- GOLD: gold_run_cube — o cubo de run (#91, parte 2 do #67)
-- ============================================================
-- Snapshot acumulativo: uma linha por run, com os marcos da vida dela (criada, primeira
-- task, última task, fim, carga do Gold). Carregado por run em proc_run_medallion, também
-- em BACKFILL, a partir do Silver (fato_task_exec, dim_task) e de dag_runs; um marco que
-- a run não atingiu (nenhuma task começou) fica NULL.
--
-- Dimensões: DAG, versão, data e calendário, tipo de run, status, origem (direct ou
-- orchestrator, com a run e o DAG pai) e trigger_source (dag_runs; NULL nas runs antigas,
-- de antes da coluna). Medidas, que não saem do cubo de execução porque wall e
-- paralelismo não somam (o erro corrigido no #62):
--   wall_ms          = fim − criação da run (o duration_ms de conduit.runs);
--   tasks_wall_ms    = última task − primeira task (o wall de conduit.task_performance);
--   startup_ms       = primeira task − criação;
--   work_ms          = soma das durações de todas as tentativas;
--   avg_parallelism  = work_ms / tasks_wall_ms;
--   critical_path_ms = a cadeia de dependências (topologia da versão da run) com a maior
--                      soma de durações, todas as tentativas de cada task;
--   queue_ms         = soma de queue_wait_ms das execuções finais;
--   tasks por status (execução final), retries (tentativas intermediárias) e volume.
CREATE TABLE IF NOT EXISTS dag_medallion.gold_run_cube (
    run_id                INT          PRIMARY KEY,
    dag_name              VARCHAR(100),
    version_id            INT,
    version_tag           VARCHAR(50),
    run_date              DATE         NOT NULL,
    day_of_week           INT,           -- 0 = domingo
    month                 DATE,
    run_type              VARCHAR(20),
    run_status            VARCHAR(20),
    origin                VARCHAR(20),   -- direct | orchestrator
    parent_run_id         INT,
    parent_dag_name       VARCHAR(100),
    trigger_source        VARCHAR(20),   -- manual | cron | catchup | orchestrator | recovery | NULL
    created_at            TIMESTAMP,     -- marco 1: a run foi criada
    first_task_start_at   TIMESTAMP,     -- marco 2: a primeira task começou
    last_task_end_at      TIMESTAMP,     -- marco 3: a última task terminou
    finished_at           TIMESTAMP,     -- a run fechou
    loaded_at             TIMESTAMP,     -- marco 4: carga do Gold
    wall_ms               NUMERIC,
    startup_ms            NUMERIC,
    tasks_wall_ms         NUMERIC,
    work_ms               NUMERIC,
    avg_parallelism       NUMERIC,
    critical_path_ms      NUMERIC,
    queue_ms              NUMERIC,
    tasks_total           INT,
    tasks_succeeded       INT,
    tasks_failed          INT,
    tasks_upstream_failed INT,
    tasks_skipped         INT,
    tasks_pending         INT,
    retries               INT,
    rows_processed        BIGINT
);
CREATE INDEX IF NOT EXISTS idx_gold_run_cube_dag_date ON dag_medallion.gold_run_cube (dag_name, run_date);

CREATE OR REPLACE PROCEDURE dag_medallion.proc_upsert_run_cube(p_run_id INT)
LANGUAGE plpgsql AS $$
DECLARE
    v_finish JSONB := '{}';   -- task → maior soma de durações de uma cadeia que termina nela
    v_next   JSONB;
    v_tasks  INT;
    v_path   NUMERIC;
BEGIN
    DELETE FROM dag_medallion.gold_run_cube WHERE run_id = p_run_id;

    -- Caminho crítico: relaxação sobre a topologia da versão da run (dim_task). Converge
    -- em (profundidade + 1) passadas; o número de tasks é o teto.
    SELECT count(DISTINCT task_name) INTO v_tasks FROM dag_medallion.fato_task_exec WHERE run_id = p_run_id;
    FOR i IN 1 .. v_tasks + 1 LOOP
        SELECT COALESCE(jsonb_object_agg(t.task_name,
                   t.dur + COALESCE((SELECT max((v_finish->>dep)::NUMERIC) FROM unnest(t.deps) dep), 0)), '{}')
        INTO v_next
        FROM (SELECT f.task_name, COALESCE(sum(f.duration_ms), 0) AS dur,
                     max(dt.dependencies) AS deps   -- a mesma linha da dim_task em toda tentativa
              FROM dag_medallion.fato_task_exec f
              LEFT JOIN dag_medallion.dim_task dt ON dt.task_sk = f.task_sk
              WHERE f.run_id = p_run_id
              GROUP BY f.task_name) t;
        EXIT WHEN v_next = v_finish;
        v_finish := v_next;
    END LOOP;
    SELECT max(e.value::NUMERIC) INTO v_path FROM jsonb_each_text(v_finish) e;

    INSERT INTO dag_medallion.gold_run_cube (
        run_id, dag_name, version_id, version_tag, run_date, day_of_week, month, run_type, run_status,
        origin, parent_run_id, parent_dag_name, trigger_source,
        created_at, first_task_start_at, last_task_end_at, finished_at, loaded_at,
        wall_ms, startup_ms, tasks_wall_ms, work_ms, avg_parallelism, critical_path_ms, queue_ms,
        tasks_total, tasks_succeeded, tasks_failed, tasks_upstream_failed, tasks_skipped, tasks_pending,
        retries, rows_processed
    )
    SELECT
        dr.run_id, dr.dag_name, dr.version_id, dv.version_tag, dr.run_date,
        EXTRACT(DOW FROM dr.run_date)::INT, date_trunc('month', dr.run_date)::DATE, dr.run_type, dr.status,
        CASE WHEN dr.parent_run_id IS NULL THEN 'direct' ELSE 'orchestrator' END, dr.parent_run_id, pr.dag_name,
        dr.trigger_source,
        dr.start_ts, f.first_start, f.last_end, dr.end_ts, clock_timestamp(),
        EXTRACT(EPOCH FROM (dr.end_ts - dr.start_ts)) * 1000,
        EXTRACT(EPOCH FROM (f.first_start - dr.start_ts)) * 1000,
        EXTRACT(EPOCH FROM (f.last_end - f.first_start)) * 1000,
        f.work,
        round(f.work / NULLIF(EXTRACT(EPOCH FROM (f.last_end - f.first_start)) * 1000, 0), 2),
        v_path, f.queue,
        COALESCE(f.n_total, 0), COALESCE(f.n_ok, 0), COALESCE(f.n_failed, 0), COALESCE(f.n_upstream, 0),
        COALESCE(f.n_skipped, 0), COALESCE(f.n_pending, 0), COALESCE(f.n_retries, 0), COALESCE(f.n_rows, 0)
    FROM dag_engine.dag_runs dr
    LEFT JOIN dag_engine.dag_versions dv ON dv.version_id = dr.version_id
    LEFT JOIN dag_engine.dag_runs pr     ON pr.run_id = dr.parent_run_id
    LEFT JOIN LATERAL (
        SELECT min(x.start_ts)                                                    AS first_start,
               max(x.end_ts)                                                      AS last_end,
               sum(x.duration_ms)                                                 AS work,
               sum(x.queue_wait_ms) FILTER (WHERE x.is_final_attempt)             AS queue,
               count(*) FILTER (WHERE x.is_final_attempt)                         AS n_total,
               count(*) FILTER (WHERE x.is_final_attempt AND x.final_status = 'SUCCESS')         AS n_ok,
               count(*) FILTER (WHERE x.is_final_attempt AND x.final_status = 'FAILED')          AS n_failed,
               count(*) FILTER (WHERE x.is_final_attempt AND x.final_status = 'UPSTREAM_FAILED') AS n_upstream,
               count(*) FILTER (WHERE x.is_final_attempt AND x.final_status = 'SKIPPED')         AS n_skipped,
               count(*) FILTER (WHERE x.is_final_attempt AND x.final_status IN ('PENDING', 'RUNNING')) AS n_pending,
               count(*) FILTER (WHERE NOT x.is_final_attempt)                     AS n_retries,
               sum(x.rows_processed) FILTER (WHERE x.is_final_attempt)            AS n_rows
        FROM dag_medallion.fato_task_exec x WHERE x.run_id = dr.run_id
    ) f ON TRUE
    WHERE dr.run_id = p_run_id;
END;
$$;

-- ============================================================
-- O META-DAG PROCESSOR (Chamado Autônomo pelo Motor Principal da DAG)
-- ============================================================
CREATE OR REPLACE PROCEDURE dag_medallion.proc_run_medallion(p_run_id INT)
LANGUAGE plpgsql AS $$
DECLARE
    v_run_type   TEXT;
    v_version_id INT;
BEGIN
    SELECT run_type, version_id INTO v_run_type, v_version_id FROM dag_engine.dag_runs WHERE run_id = p_run_id;

    CALL dag_medallion.proc_ingest_bronze(p_run_id);
    IF v_version_id IS NOT NULL THEN
        CALL dag_medallion.proc_upsert_dim_task(v_version_id);    -- topologia da versão da run
    END IF;
    CALL dag_medallion.proc_upsert_fato_task_exec(p_run_id);
    CALL dag_medallion.proc_upsert_execution_cube(p_run_id);     -- cubo de execução (#67)
    CALL dag_medallion.proc_upsert_quality_cube(p_run_id);       -- cubo de qualidade (#92, engine/14)
    CALL dag_medallion.proc_upsert_run_cube(p_run_id);           -- cubo de run (#91)
    CALL dag_medallion.proc_upsert_health_cumulative(p_run_id);  -- NOVO (DATINT)
    CALL dag_medallion.proc_upsert_health_array(p_run_id);       -- NOVO (DATINT)
    CALL dag_medallion.proc_upsert_dim_run(p_run_id);             -- dim_run Silver

    -- Backfill: as partes globais (arestas, views gold sobre todo o histórico)
    -- são refeitas uma vez no fim do catchup (proc_refresh_global_telemetry), não a cada
    -- dia; o relatório de plantão não se aplica a dias históricos.
    IF v_run_type = 'BACKFILL' THEN
        RETURN;
    END IF;
    CALL dag_medallion.proc_refresh_global_telemetry();
    CALL dag_semantic.proc_emit_reports(p_run_id);               -- Semantic: emite relatório oncall
END;
$$;

-- Cubos de execução e de run das runs que estão no fato e não estão no cubo: o histórico
-- de uma instalação atualizada de uma versão sem os cubos (#90, #91), que as funções por
-- DAG leem desde a #126. Chamada na carga do motor (engine/99, depois de todos os objetos:
-- o cubo de execução lê dim_task). Idempotente: sem run faltando, não grava nada.
CREATE OR REPLACE PROCEDURE dag_medallion.proc_load_missing_cubes()
LANGUAGE plpgsql AS $$
DECLARE
    v_run INT;
BEGIN
    FOR v_run IN
        SELECT DISTINCT f.run_id FROM dag_medallion.fato_task_exec f
        JOIN dag_engine.dag_runs dr ON dr.run_id = f.run_id
        WHERE NOT EXISTS (SELECT 1 FROM dag_medallion.gold_execution_cube c WHERE c.run_id = f.run_id)
        ORDER BY f.run_id
    LOOP
        CALL dag_medallion.proc_upsert_execution_cube(v_run);
    END LOOP;
    FOR v_run IN
        SELECT DISTINCT f.run_id FROM dag_medallion.fato_task_exec f
        JOIN dag_engine.dag_runs dr ON dr.run_id = f.run_id
        WHERE NOT EXISTS (SELECT 1 FROM dag_medallion.gold_run_cube c WHERE c.run_id = f.run_id)
        ORDER BY f.run_id
    LOOP
        CALL dag_medallion.proc_upsert_run_cube(v_run);
    END LOOP;
END;
$$;

-- Partes da telemetria que não dependem de uma run: arestas de dependência, views gold
-- materializadas, a carga incremental do cubo de ocupação e as consultas salvas materializadas. Chamada por proc_run_medallion (runs não-BACKFILL)
-- e uma vez no fim de proc_catchup.
CREATE OR REPLACE PROCEDURE dag_medallion.proc_refresh_global_telemetry()
LANGUAGE plpgsql AS $$
BEGIN
    CALL dag_medallion.proc_populate_dim_dependency_edge();       -- dim_dependency_edge Silver
    CALL dag_medallion.proc_refresh_gold_views();                -- refresh das mat views gold
    CALL dag_medallion.proc_upsert_occupancy_cube();             -- cubo de ocupação (#94): só os minutos novos
    CALL dag_medallion.proc_upsert_incident_cube();              -- cubo de incidentes (#93): só os novos e os abertos
    CALL dag_semantic.proc_refresh_materializations();            -- consultas salvas materializadas (#97, engine/17)
END;
$$;

-- ============================================================
-- GOLD: gold_occupancy_cube — o cubo de ocupação (#94, parte da #67)
-- ============================================================
-- Snapshot periódico: uma linha por minuto × DAG com atividade, reconstruída das
-- transições de estado (dag_engine.state_transitions). Para dimensionar workers e
-- janelas de agendamento.
--
--   rodando: a task entre a entrada em RUNNING e a saída (ainda RUNNING: até o fim da
--            janela carregada; a run encerrada fecha o que ficou aberto);
--   na fila: PENDING e pronta para despachar: as dependências já em SUCCESS e, num
--            retry, passado o atraso (retry_delay_seconds × (tentativa + 1), como em
--            fn_task_failed). A espera por dependência ou pelo atraso não é fila.
--
-- Medidas por minuto: segundos-task rodando e na fila (a média é segundos / 60), pico
-- de cada uma, tempo com fila, e tempo com fila sem slot livre (todas as tasks rodando
-- no cluster, de qualquer DAG, ocupam os worker_slots). Os slots vêm do GUC
-- dag_engine.worker_slots. Sem ele a capacidade é desconhecida (o motor não limita o
-- paralelismo: cada task é uma sessão dblink), e slots, ocupação e saturação ficam NULL
-- (#110); as medidas absolutas continuam. O valor do momento da carga fica na linha. Minuto sem atividade não é gravado: conduit.occupancy o mostra
-- com zero.
--
-- Carga incremental no refresh global (proc_refresh_global_telemetry): da marca d'água
-- até o último minuto fechado, com um minuto de folga para transações que ainda não
-- fizeram commit. A tabela é LOGGED; as transições são UNLOGGED e somem com a run em
-- clear_run, por isso clear_run carrega os minutos fechados antes de limpar, e a
-- ocupação passada fica (os workers estiveram ocupados). reset_dag apaga a do DAG.
CREATE TABLE IF NOT EXISTS dag_medallion.gold_occupancy_cube (
    bucket_start         TIMESTAMP    NOT NULL,   -- início do minuto
    dag_name             VARCHAR(100) NOT NULL,
    running_task_seconds NUMERIC      NOT NULL,   -- soma, sobre as tasks, do tempo rodando no minuto
    running_peak         INT          NOT NULL,
    queued_task_seconds  NUMERIC      NOT NULL,
    queued_peak          INT          NOT NULL,
    queued_seconds       NUMERIC      NOT NULL,   -- tempo do minuto com fila
    saturated_seconds    NUMERIC,                 -- tempo do minuto com fila e sem slot livre (NULL sem slots)
    worker_slots         INT,                     -- dag_engine.worker_slots na carga (NULL sem o GUC)
    occupancy_pct        NUMERIC,                 -- 100 × média rodando / worker_slots
    loaded_at            TIMESTAMP DEFAULT clock_timestamp(),
    PRIMARY KEY (dag_name, bucket_start)
);
-- Migração (#110): sem worker_slots configurado, slots e saturação são NULL
ALTER TABLE dag_medallion.gold_occupancy_cube ALTER COLUMN worker_slots DROP NOT NULL;
ALTER TABLE dag_medallion.gold_occupancy_cube ALTER COLUMN saturated_seconds DROP NOT NULL;
CREATE INDEX IF NOT EXISTS idx_gold_occupancy_cube_bucket ON dag_medallion.gold_occupancy_cube (bucket_start);

-- Até onde a carga incremental já foi (uma linha, criada na primeira carga)
CREATE TABLE IF NOT EXISTS dag_medallion.gold_occupancy_watermark (
    id           BOOLEAN PRIMARY KEY DEFAULT TRUE CHECK (id),
    loaded_until TIMESTAMP NOT NULL,
    updated_at   TIMESTAMP DEFAULT clock_timestamp()
);

-- Slots de worker para a ocupação: o GUC dag_engine.worker_slots; NULL sem ele (#110)
CREATE OR REPLACE FUNCTION dag_medallion.fn_worker_slots()
RETURNS INT LANGUAGE plpgsql STABLE AS $$
DECLARE
    v_slots INT := NULLIF(current_setting('dag_engine.worker_slots', true), '')::INT;
BEGIN
    IF v_slots IS NULL THEN
        RETURN NULL;
    END IF;
    RETURN GREATEST(v_slots, 1);
END;
$$;

-- Grava os minutos de [p_from, p_to) (alinhados ao minuto) a partir das transições que
-- existem: apaga os da janela e regrava, então é idempotente.
CREATE OR REPLACE PROCEDURE dag_medallion.proc_load_occupancy_window(p_from TIMESTAMP, p_to TIMESTAMP)
LANGUAGE plpgsql AS $$
DECLARE
    v_slots INT := dag_medallion.fn_worker_slots();
BEGIN
    DELETE FROM dag_medallion.gold_occupancy_cube WHERE bucket_start >= p_from AND bucket_start < p_to;

    INSERT INTO dag_medallion.gold_occupancy_cube (
        bucket_start, dag_name, running_task_seconds, running_peak, queued_task_seconds, queued_peak,
        queued_seconds, saturated_seconds, worker_slots, occupancy_pct
    )
    WITH runs AS (
        SELECT r.run_id, r.dag_name, r.end_ts FROM dag_engine.dag_runs r
        WHERE r.start_ts < p_to AND (r.end_ts IS NULL OR r.end_ts > p_from)
    ),
    tr AS (
        SELECT st.run_id, r.dag_name, r.end_ts AS run_end, st.task_name, st.old_state, st.new_state,
               st.attempt, st.error_text, st.transition_ts AS ts,
               lead(st.transition_ts) OVER (PARTITION BY st.run_id, st.task_name
                                            ORDER BY st.transition_ts, st.transition_id) AS next_ts
        FROM runs r
        JOIN dag_engine.state_transitions st ON st.run_id = r.run_id AND st.task_name IS NOT NULL
        WHERE st.transition_ts < p_to
    ),
    ok AS (   -- quando cada task terminou em SUCCESS (libera as dependentes)
        SELECT run_id, task_name, min(ts) AS ok_ts FROM tr WHERE new_state = 'SUCCESS' GROUP BY run_id, task_name
    ),
    seg AS (
        SELECT tr.dag_name, TRUE AS is_running, tr.ts AS s,
               LEAST(COALESCE(tr.next_ts, p_to), COALESCE(tr.run_end, p_to), p_to) AS e
        FROM tr WHERE tr.new_state = 'RUNNING'
        UNION ALL
        SELECT tr.dag_name, FALSE,
               CASE WHEN tr.old_state = 'RUNNING' AND COALESCE(tr.error_text, '') NOT LIKE 'Failover | %'
                    -- retry: pronta depois do atraso (fn_task_failed)
                    THEN tr.ts + COALESCE(ti.retry_delay_seconds, 5) * (COALESCE(tr.attempt, 1) + 1) * INTERVAL '1 second'
                    WHEN COALESCE(d.blocked, FALSE) THEN NULL
                    ELSE GREATEST(tr.ts, d.ready) END,
               LEAST(COALESCE(tr.next_ts, p_to), COALESCE(tr.run_end, p_to), p_to)
        FROM tr
        LEFT JOIN dag_engine.task_instances ti ON ti.run_id = tr.run_id AND ti.task_name = tr.task_name
        LEFT JOIN LATERAL (
            SELECT bool_or(ok.ok_ts IS NULL) AS blocked, max(ok.ok_ts) AS ready
            FROM unnest(ti.dependencies) dep
            LEFT JOIN ok ON ok.run_id = tr.run_id AND ok.task_name = dep) d ON TRUE
        WHERE tr.new_state = 'PENDING'
    ),
    segc AS (   -- recortado à janela
        SELECT dag_name, is_running, GREATEST(s, p_from) AS s, e FROM seg
        WHERE s IS NOT NULL AND GREATEST(s, p_from) < e
    ),
    ev AS (
        SELECT dag_name, s AS ts, is_running::INT AS dr, (NOT is_running)::INT AS dq FROM segc
        UNION ALL
        SELECT dag_name, e, -is_running::INT, -(NOT is_running)::INT FROM segc
    ),
    -- Pontos de quebra: todo evento de qualquer DAG (o slot livre é do cluster) e as
    -- viradas de minuto dentro dos trechos com atividade
    brk AS (
        SELECT ts FROM ev
        UNION
        SELECT generate_series(date_trunc('minute', s), e, INTERVAL '1 minute') FROM segc
    ),
    pts AS (
        SELECT x.dag_name, x.ts, sum(x.dr) AS dr, sum(x.dq) AS dq
        FROM (SELECT dag_name, ts, dr, dq FROM ev
              UNION ALL
              SELECT d.dag_name, b.ts, 0, 0 FROM (SELECT DISTINCT dag_name FROM segc) d CROSS JOIN brk b) x
        GROUP BY x.dag_name, x.ts
    ),
    lvl AS (   -- nível de cada DAG em [ts, ts_next)
        SELECT dag_name, ts, lead(ts) OVER w AS ts_next,
               sum(dr) OVER w AS running, sum(dq) OVER w AS queued
        FROM pts WINDOW w AS (PARTITION BY dag_name ORDER BY ts)
    ),
    piece AS (
        SELECT l.dag_name, date_trunc('minute', l.ts) AS bucket_start, l.running, l.queued,
               sum(l.running) OVER (PARTITION BY l.ts) AS cluster_running,
               EXTRACT(EPOCH FROM l.ts_next - l.ts) AS secs
        FROM lvl l
        WHERE l.ts_next IS NOT NULL AND l.ts_next > l.ts AND l.ts >= p_from AND l.ts < p_to
    )
    SELECT bucket_start, dag_name,
           round(sum(running * secs), 3),
           max(running),
           round(sum(queued * secs), 3),
           max(queued),
           round(COALESCE(sum(secs) FILTER (WHERE queued > 0), 0), 3),
           CASE WHEN v_slots IS NOT NULL
                THEN round(COALESCE(sum(secs) FILTER (WHERE queued > 0 AND cluster_running >= v_slots), 0), 3) END,
           v_slots,
           round(100 * sum(running * secs) / (60 * v_slots), 2)
    FROM piece
    GROUP BY bucket_start, dag_name
    HAVING max(running) > 0 OR max(queued) > 0;
END;
$$;

-- Carga do cubo de ocupação. Sem argumentos (refresh global): incremental, da marca
-- d'água até o último minuto fechado, menos um minuto de folga; só os intervalos novos.
-- Com p_from e p_to: reprocessa essa janela (com as transições que ainda existem) sem
-- mexer na marca d'água. O tempo ocioso (sem run) é pulado; o resto, de hora em hora.
CREATE OR REPLACE PROCEDURE dag_medallion.proc_upsert_occupancy_cube(p_from TIMESTAMP DEFAULT NULL, p_to TIMESTAMP DEFAULT NULL)
LANGUAGE plpgsql AS $$
DECLARE
    v_from        TIMESTAMP;
    v_to          TIMESTAMP;
    v_next        TIMESTAMP;
    v_incremental BOOLEAN := p_from IS NULL AND p_to IS NULL;
BEGIN
    IF v_incremental THEN
        v_to := date_trunc('minute', clock_timestamp()) - INTERVAL '1 minute';
        IF NOT EXISTS (SELECT 1 FROM dag_medallion.gold_occupancy_watermark) THEN
            INSERT INTO dag_medallion.gold_occupancy_watermark (loaded_until)
            SELECT COALESCE(LEAST(date_trunc('minute', min(transition_ts)), v_to), v_to)
            FROM dag_engine.state_transitions
            ON CONFLICT (id) DO NOTHING;
        END IF;
        -- serializa cargas concorrentes (DAGs que terminam juntos)
        SELECT loaded_until INTO v_from FROM dag_medallion.gold_occupancy_watermark FOR UPDATE;
        IF v_from >= v_to THEN RETURN; END IF;
    ELSE
        IF p_from IS NULL OR p_to IS NULL OR p_to <= p_from THEN
            RAISE EXCEPTION 'Janela inválida: informe início e fim posterior ao início (veio % a %)', p_from, p_to;
        END IF;
        v_from := date_trunc('minute', p_from);
        v_to   := date_trunc('minute', p_to);
        DELETE FROM dag_medallion.gold_occupancy_cube WHERE bucket_start >= v_from AND bucket_start < v_to;
    END IF;

    WHILE v_from < v_to LOOP
        SELECT min(GREATEST(r.start_ts, v_from)) INTO v_next FROM dag_engine.dag_runs r
        WHERE r.start_ts < v_to AND (r.end_ts IS NULL OR r.end_ts > v_from);
        EXIT WHEN v_next IS NULL;
        v_from := date_trunc('minute', v_next);
        CALL dag_medallion.proc_load_occupancy_window(v_from, LEAST(v_from + INTERVAL '1 hour', v_to));
        v_from := LEAST(v_from + INTERVAL '1 hour', v_to);
    END LOOP;

    IF v_incremental THEN
        UPDATE dag_medallion.gold_occupancy_watermark SET loaded_until = v_to, updated_at = clock_timestamp();
    END IF;
END;
$$;
