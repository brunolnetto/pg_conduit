-- ==============================================================================
-- pgflow engine — 05_medallion_gold
-- ==============================================================================
-- Views Gold (health score, SLA, critical path, blast radius, regressão...),
-- materialized views, particionamento e proc_run_medallion.
-- ==============================================================================

-- ============================================================
-- GOLD 1: Pipeline Health Score Z-Score Composto
-- ============================================================
-- DROP CASCADE pois CREATE OR REPLACE VIEW não pode renomear colunas
DROP VIEW IF EXISTS dag_medallion.gold_pipeline_health CASCADE;
CREATE OR REPLACE VIEW dag_medallion.gold_pipeline_health AS
WITH base AS (
    SELECT
        f.task_name,
        MAX(dt.topological_layer)                                        AS topological_layer,
        COUNT(*)                                                         AS total_runs,
        ROUND(100.0 * SUM(CASE WHEN f.final_status = 'SUCCESS' THEN 1 ELSE 0 END) / COUNT(*), 2)
                                                                         AS success_rate,
        ROUND(100.0 * SUM(CASE WHEN f.had_retry THEN 1 ELSE 0 END) / COUNT(*), 2)
                                                                         AS retry_rate,
        ROUND(AVG(f.duration_ms), 2)                                     AS avg_ms,
        ROUND(PERCENTILE_CONT(0.50) WITHIN GROUP (ORDER BY f.duration_ms)::NUMERIC, 2)
                                                                         AS p50_ms,
        ROUND(STDDEV(f.duration_ms), 2)                                  AS stddev_ms,
        ROUND(PERCENTILE_CONT(0.95) WITHIN GROUP (ORDER BY f.duration_ms)::NUMERIC, 2)
                                                                         AS p95_ms
    FROM dag_medallion.fato_task_exec f
    JOIN dag_medallion.dim_task dt ON dt.task_sk = f.task_sk
    GROUP BY f.task_name
),
scored AS (
    SELECT *,
        ROUND(
            ( (success_rate * 0.60)
              + ((100 - retry_rate) * 0.20)
              + CASE 
                  WHEN COALESCE(stddev_ms, 0) > (p50_ms * 0.5) THEN 
                      (100 * 0.20 / (1 + (stddev_ms - (p50_ms * 0.5)) / NULLIF(p50_ms, 0)))
                  ELSE 20.00 
                END
            ) * CASE WHEN total_runs < 10 THEN (total_runs::NUMERIC / 10) ELSE 1.0 END
        , 2) AS health_score
    FROM base
)
SELECT *,
    CASE
        WHEN total_runs < 10    THEN '🔵 CALIBRANDO'
        WHEN health_score >= 95 THEN '🟢 SAUDÁVEL'
        WHEN health_score >= 70 THEN '🟡 ATENÇÃO'
        ELSE                        '🔴 CRÍTICO'
    END AS health_label
FROM scored
ORDER BY topological_layer ASC;

-- ============================================================
-- GOLD 2: SLA Breach Detection (Contrato de P95)
-- ============================================================
DROP VIEW IF EXISTS dag_medallion.gold_sla_breach CASCADE;
CREATE OR REPLACE VIEW dag_medallion.gold_sla_breach AS
WITH sla_calc AS (
    SELECT
        task_name,
        -- Sem arredondar: o alvo arredondado para baixo faria a duração logo abaixo
        -- do p95 contar como breach. O arredondamento é só na saída (sla_target_ms).
        PERCENTILE_CONT(0.95) WITHIN GROUP (ORDER BY duration_ms)::NUMERIC AS sla_p95_ms
    FROM dag_medallion.fato_task_exec
    WHERE final_status = 'SUCCESS'
    GROUP BY task_name
),
sla_final AS (
    SELECT 
        dt.task_sk,
        dt.task_name,
        COALESCE(t.sla_ms_override, sc.sla_p95_ms) AS sla_limit_ms,
        CASE WHEN t.sla_ms_override IS NOT NULL THEN TRUE ELSE FALSE END AS is_manual
    FROM dag_medallion.dim_task dt
    LEFT JOIN dag_engine.tasks t ON t.task_name = dt.task_name
    LEFT JOIN sla_calc sc ON sc.task_name = dt.task_name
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
    END AS sla_status
FROM dag_medallion.fato_task_exec f
JOIN sla_final sf ON sf.task_name = f.task_name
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
    COUNT(DISTINCT f.task_name)                                AS tasks_afetadas,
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
-- ============================================================
DROP VIEW IF EXISTS dag_medallion.gold_critical_path CASCADE;
CREATE OR REPLACE VIEW dag_medallion.gold_critical_path AS
WITH per_run AS (
    SELECT
        f.run_date,
        f.task_name,
        dt.topological_layer,
        dt.is_leaf,
        f.duration_ms,
        f.queue_wait_ms,
        f.queue_wait_ms + f.duration_ms                         AS cumulative_ms
    FROM dag_medallion.fato_task_exec f
    JOIN dag_medallion.dim_task dt ON dt.task_sk = f.task_sk
    WHERE f.final_status = 'SUCCESS'
),
aggregated AS (
    SELECT
        task_name,
        topological_layer,
        is_leaf,
        ROUND(AVG(duration_ms), 2)       AS avg_duration_ms,
        ROUND(AVG(queue_wait_ms), 2)     AS avg_queue_wait_ms,
        ROUND(AVG(cumulative_ms), 2)     AS avg_cumulative_ms,
        ROUND(AVG(duration_ms) / NULLIF(SUM(AVG(duration_ms)) OVER (), 0) * 100, 2)
                                         AS pct_pipeline_time
    FROM per_run
    GROUP BY task_name, topological_layer, is_leaf
)
SELECT *,
    CASE WHEN pct_pipeline_time = MAX(pct_pipeline_time) OVER ()
         THEN '⭐ CRITICAL PATH' ELSE '' END AS critical_flag
FROM aggregated
ORDER BY topological_layer, avg_duration_ms DESC;

-- ============================================================
-- GOLD 5: Blast Radius cascades down (Topologia Corrente)
-- NOTA: Esta visão utiliza a topologia de tarefas ATUAL (viva) do motor para
-- calcular o impacto, não retrata necessariamente a topologia histórica da época de falha.
CREATE OR REPLACE VIEW dag_medallion.gold_blast_radius AS
WITH RECURSIVE downstream AS (
    SELECT
        t_root.task_name  AS source_task,
        t_child.task_name AS affected_task,
        1                 AS hops
    FROM dag_engine.tasks t_root
    JOIN dag_engine.tasks t_child ON t_root.task_name = ANY(t_child.dependencies)
    UNION ALL
    SELECT ds.source_task, t.task_name, ds.hops + 1
    FROM downstream ds
    JOIN dag_engine.tasks t ON ds.affected_task = ANY(t.dependencies)
    WHERE ds.hops < 100
)
SELECT
    source_task,
    COUNT(DISTINCT affected_task)                               AS downstream_count,
    STRING_AGG(DISTINCT affected_task, ' → ' ORDER BY affected_task) AS downstream_chain,
    MAX(hops)                                                   AS max_cascade_depth,
    COALESCE(f.total_failures, 0)                               AS historical_failures,
    ROUND(COALESCE(f.total_failures, 0) * COUNT(DISTINCT affected_task), 2)
                                                                AS risk_score
FROM downstream
LEFT JOIN (
    SELECT task_name, COUNT(*) AS total_failures
    FROM dag_medallion.fato_task_exec
    WHERE final_status = 'FAILED'
    GROUP BY task_name
) f ON f.task_name = source_task
GROUP BY source_task, f.total_failures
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
        PARTITION BY f.task_name 
        ORDER BY f.run_date::TIMESTAMP
        RANGE BETWEEN INTERVAL '6 days' PRECEDING AND CURRENT ROW
    ), 2) AS moving_avg_7d,
    -- Variação percentual versus a execução de ontem (Rápida detecção de saltos em tempo real)
    ROUND((f.duration_ms / NULLIF(LAG(f.duration_ms) OVER(PARTITION BY f.task_name ORDER BY f.run_date), 0) - 1) * 100, 2) AS day_over_day_pct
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
        f.task_name,
        COUNT(*)                          AS run_count,
        ROUND(AVG(f.duration_ms),    2)   AS avg_ms,
        ROUND(STDDEV(f.duration_ms), 2)   AS stddev_ms
    FROM dag_medallion.fato_task_exec f
    JOIN dag_engine.dag_runs     dr ON dr.run_id     = f.run_id
    JOIN dag_engine.dag_versions dv ON dv.version_id = dr.version_id
    WHERE f.final_status  = 'SUCCESS'
      AND dr.version_id  IS NOT NULL
    GROUP BY dv.version_tag, dv.version_id, f.task_name
),
versioned AS (
    SELECT *,
        LAG(version_tag) OVER (PARTITION BY task_name ORDER BY version_id) AS prev_version_tag,
        LAG(avg_ms)      OVER (PARTITION BY task_name ORDER BY version_id) AS prev_avg_ms,
        LAG(stddev_ms)   OVER (PARTITION BY task_name ORDER BY version_id) AS prev_stddev_ms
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
    END                                                                     AS regression_label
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
CREATE OR REPLACE VIEW dag_medallion.gold_cross_run_correlation AS
WITH run_matrix AS (
    SELECT
        f.run_date,
        f.task_name,
        f.duration_ms
    FROM dag_medallion.fato_task_exec f
    WHERE f.final_status = 'SUCCESS'
      AND f.duration_ms  IS NOT NULL
),
pipeline_total AS (
    SELECT run_date, SUM(duration_ms) AS total_ms
    FROM run_matrix
    GROUP BY run_date
),
pairs AS (
    SELECT
        a.task_name                                                         AS task_a,
        b.task_name                                                         AS task_b,
        ROUND(CORR(a.duration_ms, b.duration_ms)::NUMERIC, 4)              AS pearson_r,
        COUNT(*)                                                            AS shared_runs
    FROM run_matrix a
    JOIN run_matrix b
      ON b.run_date   = a.run_date
     AND b.task_name  > a.task_name
    GROUP BY a.task_name, b.task_name
    HAVING COUNT(*) >= 5
),
task_vs_total AS (
    SELECT
        rm.task_name,
        ROUND(CORR(rm.duration_ms, pt.total_ms)::NUMERIC, 4)               AS r_vs_pipeline_total
    FROM run_matrix rm
    JOIN pipeline_total pt ON pt.run_date = rm.run_date
    GROUP BY rm.task_name
    HAVING COUNT(*) >= 5
)
SELECT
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
LEFT JOIN task_vs_total tvt_a ON tvt_a.task_name = p.task_a
LEFT JOIN task_vs_total tvt_b ON tvt_b.task_name = p.task_b
ORDER BY ABS(p.pearson_r) DESC NULLS LAST;

-- ============================================================
-- MATERIALIZED VIEWS GOLD (Melhoria 6: refresh incremental por run)
-- CONCURRENTLY não bloqueia leituras durante refresh.
-- Unique index obrigatório para CONCURRENTLY funcionar.
-- ============================================================
DROP MATERIALIZED VIEW IF EXISTS dag_medallion.mgold_pipeline_health CASCADE;
CREATE MATERIALIZED VIEW dag_medallion.mgold_pipeline_health AS
    SELECT * FROM dag_medallion.gold_pipeline_health
WITH DATA;
CREATE UNIQUE INDEX ON dag_medallion.mgold_pipeline_health (task_name);

DROP MATERIALIZED VIEW IF EXISTS dag_medallion.mgold_sla_breach CASCADE;
CREATE MATERIALIZED VIEW dag_medallion.mgold_sla_breach AS
    SELECT * FROM dag_medallion.gold_sla_breach
WITH DATA;
CREATE UNIQUE INDEX ON dag_medallion.mgold_sla_breach (run_date, task_name);

DROP MATERIALIZED VIEW IF EXISTS dag_medallion.mgold_version_regression CASCADE;
CREATE MATERIALIZED VIEW dag_medallion.mgold_version_regression AS
    SELECT * FROM dag_medallion.gold_version_regression
WITH DATA;
CREATE UNIQUE INDEX ON dag_medallion.mgold_version_regression (task_name, curr_version);

DROP MATERIALIZED VIEW IF EXISTS dag_medallion.mgold_cross_run_correlation CASCADE;
CREATE MATERIALIZED VIEW dag_medallion.mgold_cross_run_correlation AS
    SELECT * FROM dag_medallion.gold_cross_run_correlation
WITH DATA;
CREATE UNIQUE INDEX ON dag_medallion.mgold_cross_run_correlation (task_a, task_b);

CREATE OR REPLACE PROCEDURE dag_medallion.proc_refresh_gold_views()
LANGUAGE plpgsql AS $$
BEGIN
    REFRESH MATERIALIZED VIEW CONCURRENTLY dag_medallion.mgold_pipeline_health;
    REFRESH MATERIALIZED VIEW CONCURRENTLY dag_medallion.mgold_sla_breach;
    REFRESH MATERIALIZED VIEW CONCURRENTLY dag_medallion.mgold_version_regression;
    REFRESH MATERIALIZED VIEW CONCURRENTLY dag_medallion.mgold_cross_run_correlation;
    REFRESH MATERIALIZED VIEW CONCURRENTLY dag_medallion.mgold_anomaly_feed;   -- Block 5.2
END;
$$;

-- ============================================================
-- PARTICIONAMENTO (Melhoria 4: fato_task_exec por run_date)
-- Em produção, migrar com:
--   INSERT INTO dag_medallion.fato_task_exec_partitioned SELECT * FROM dag_medallion.fato_task_exec;
--   DROP TABLE dag_medallion.fato_task_exec;
--   ALTER TABLE dag_medallion.fato_task_exec_partitioned RENAME TO fato_task_exec;
-- ============================================================
CREATE TABLE IF NOT EXISTS dag_medallion.fato_task_exec_partitioned (
    exec_sk             SERIAL,
    run_id              INT NOT NULL,
    run_date            DATE NOT NULL,
    task_name           VARCHAR(100) NOT NULL,
    task_sk             INT REFERENCES dag_medallion.dim_task(task_sk),
    error_class_sk      INT REFERENCES dag_medallion.dim_error_class(error_class_sk),
    attempt             INT,
    final_status        VARCHAR(20),
    duration_ms         NUMERIC,
    queue_wait_ms       NUMERIC,
    had_retry           BOOLEAN,
    is_upstream_victim  BOOLEAN,
    run_type            VARCHAR(20),
    rows_processed      BIGINT,
    error_text          TEXT,
    start_ts            TIMESTAMP,
    end_ts              TIMESTAMP,
    PRIMARY KEY (run_id, task_name, run_date)  -- partition key run_date deve fazer parte do PK
) PARTITION BY RANGE (run_date);

-- Procedure que cria a partição mensal automaticamente antes de cada run
CREATE OR REPLACE PROCEDURE dag_medallion.proc_ensure_partition(p_date DATE)
LANGUAGE plpgsql AS $$
DECLARE
    v_start      DATE := DATE_TRUNC('month', p_date)::DATE;
    v_end        DATE := (DATE_TRUNC('month', p_date) + INTERVAL '1 month')::DATE;
    v_part_name  TEXT := 'fato_task_exec_' || TO_CHAR(p_date, 'YYYY_MM');
BEGIN
    -- Runs que terminam juntas (DAGs concorrentes, pgflow.trigger_dag) criariam a mesma
    -- partição ao mesmo tempo ("already exists"): serializa a verificação + criação.
    PERFORM pg_advisory_xact_lock(hashtext('dag_medallion.proc_ensure_partition'));
    IF NOT EXISTS (
        SELECT 1 FROM pg_class c
        JOIN pg_namespace n ON n.oid = c.relnamespace
        WHERE n.nspname = 'dag_medallion' AND c.relname = v_part_name
    ) THEN
        EXECUTE format(
            'CREATE TABLE dag_medallion.%I PARTITION OF dag_medallion.fato_task_exec_partitioned
             FOR VALUES FROM (%L) TO (%L)',
            v_part_name, v_start, v_end
        );
        RAISE DEBUG '📦 Partição % criada (% → %)', v_part_name, v_start, v_end;
    END IF;
END;
$$;

-- ============================================================
-- O META-DAG PROCESSOR (Chamado Autônomo pelo Motor Principal da DAG)
-- ============================================================
CREATE OR REPLACE PROCEDURE dag_medallion.proc_run_medallion(p_run_id INT)
LANGUAGE plpgsql AS $$
DECLARE
    v_run_date DATE;
    v_run_type TEXT;
BEGIN
    SELECT run_date, run_type INTO v_run_date, v_run_type FROM dag_engine.dag_runs WHERE run_id = p_run_id;

    -- Melhoria 4: garante partição do mês antes de qualquer escrita
    CALL dag_medallion.proc_ensure_partition(v_run_date);
    CALL dag_medallion.proc_ingest_bronze(p_run_id);
    CALL dag_medallion.proc_upsert_dim_task();
    CALL dag_medallion.proc_upsert_fato_task_exec(p_run_id);
    CALL dag_medallion.proc_upsert_health_cumulative(p_run_id);  -- NOVO (DATINT)
    CALL dag_medallion.proc_upsert_health_array(p_run_id);       -- NOVO (DATINT)
    CALL dag_medallion.proc_upsert_dim_run(p_run_id);             -- dim_run Silver

    -- Backfill: as partes globais (arestas, views gold sobre todo o histórico, dashboard)
    -- são refeitas uma vez no fim do catchup (proc_refresh_global_telemetry), não a cada
    -- dia; o relatório de plantão não se aplica a dias históricos.
    IF v_run_type = 'BACKFILL' THEN
        RETURN;
    END IF;
    CALL dag_medallion.proc_refresh_global_telemetry();
    CALL dag_semantic.proc_emit_reports(p_run_id);               -- Semantic: emite relatório oncall
END;
$$;

-- Partes da telemetria que não dependem de uma run: arestas de dependência, views gold
-- materializadas e datas do dashboard. Chamada por proc_run_medallion (runs não-BACKFILL)
-- e uma vez no fim de proc_catchup.
CREATE OR REPLACE PROCEDURE dag_medallion.proc_refresh_global_telemetry()
LANGUAGE plpgsql AS $$
BEGIN
    CALL dag_medallion.proc_populate_dim_dependency_edge();       -- dim_dependency_edge Silver
    CALL dag_medallion.proc_refresh_gold_views();                -- refresh das mat views gold
    CALL dag_semantic.proc_refresh_dashboard_config();           -- datas do dashboard
END;
$$;
