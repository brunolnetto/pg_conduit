-- ==============================================================================
-- pgflow engine — 03_runner_helpers
-- ==============================================================================
-- fn_prev_scheduled_date, v_task_health, v_task_percentiles,
-- fn_validate_single_graph (validação de conectividade do spec).
-- ==============================================================================

-- 4. O MOTOR RESOLVEDOR DE DEPENDÊNCIAS (DAG RUNNER)
-- Utilitário de Cadência: Retorna a data de execução agendada imediatamente anterior
CREATE OR REPLACE FUNCTION dag_engine.fn_prev_scheduled_date(
    p_schedule TEXT,
    p_date     DATE
) RETURNS DATE LANGUAGE sql AS $$
    SELECT CASE
        WHEN p_schedule LIKE '% * * 1-5' THEN
            CASE EXTRACT(DOW FROM p_date)
                WHEN 1 THEN p_date - 3
                ELSE p_date - 1
            END
        ELSE p_date - 1
    END;
$$;

-- ==============================================================================
-- NOVO: 4.2. VIEW DE ANOMALIAS E CRITICAL PATH (Health & Performance Z-Score)
-- ==============================================================================
CREATE OR REPLACE VIEW dag_engine.v_task_health AS
WITH stats AS (
    SELECT
        task_name, run_id, duration_ms,
        ROUND(AVG(duration_ms)    OVER (PARTITION BY task_name), 2) AS media_ms,
        ROUND(STDDEV(duration_ms) OVER (PARTITION BY task_name), 2) AS stddev_ms
    FROM dag_engine.task_instances
    WHERE status = 'SUCCESS'
),
scored AS (
    SELECT *,
        ROUND((duration_ms - media_ms) / NULLIF(stddev_ms, 0), 2) AS z_score
    FROM stats
)
SELECT *,
    CASE
        WHEN z_score > 2.0 THEN '🔴 ANOMALIA ESTATISTICA (Lento)'
        WHEN z_score > 1.0 THEN '🟡 DEGRADACAO LENTA'
        ELSE                    '🟢 OK / DENTRO DO NORMAL'
    END AS health_flag
FROM scored;

-- ==============================================================================
-- 4.3 VIEW DE PERCENTIS DE PERFORMANCE (Distribuição e Rolagem Total)
-- ==============================================================================
-- DROP CASCADE pois CREATE OR REPLACE VIEW não pode alterar tipo de coluna (ex: text → varchar)
DROP VIEW IF EXISTS dag_engine.v_task_percentiles CASCADE;
CREATE OR REPLACE VIEW dag_engine.v_task_percentiles AS
SELECT 
    COALESCE(dr.dag_name, 'unknown') AS pipeline_name,
    COALESCE(ti.task_name, '--- TOTAL DAG (Soma) ---') AS step_name,
    COUNT(*) as num_execucoes,
    ROUND(SUM(ti.duration_ms), 2) as sum_ms,
    ROUND((SUM(ti.duration_ms) / (NULLIF(SUM(SUM(ti.duration_ms)) OVER(PARTITION BY COALESCE(dr.dag_name, 'unknown')), 0) / 2)) * 100, 2) as pct_total,
    ROUND(PERCENTILE_CONT(0.25) WITHIN GROUP (ORDER BY ti.duration_ms)::NUMERIC, 2) AS p25_ms,
    ROUND(PERCENTILE_CONT(0.50) WITHIN GROUP (ORDER BY ti.duration_ms)::NUMERIC, 2) AS p50_mediana_ms,
    ROUND(PERCENTILE_CONT(0.75) WITHIN GROUP (ORDER BY ti.duration_ms)::NUMERIC, 2) AS p75_ms,
    ROUND(PERCENTILE_CONT(0.90) WITHIN GROUP (ORDER BY ti.duration_ms)::NUMERIC, 2) AS p90_ms,
    ROUND(PERCENTILE_CONT(0.95) WITHIN GROUP (ORDER BY ti.duration_ms)::NUMERIC, 2) AS p95_ms,
    ROUND(PERCENTILE_CONT(0.99) WITHIN GROUP (ORDER BY ti.duration_ms)::NUMERIC, 2) AS p99_ms
FROM dag_engine.task_instances ti
JOIN dag_engine.dag_runs dr ON dr.run_id = ti.run_id
WHERE ti.status = 'SUCCESS'
GROUP BY dr.dag_name, ROLLUP(ti.task_name)
ORDER BY pipeline_name, step_name;

-- ==============================================================================
-- 4.3 PROCEDURES DE DEPLOYMENT (DAG SPEC AS JSON)
-- ==============================================================================
-- Permite carregar a topologia do DAG via um payload JSON (estilo dbt/Airflow configs).

CREATE OR REPLACE FUNCTION dag_engine.fn_validate_single_graph(
    p_spec JSONB
) RETURNS VOID
LANGUAGE plpgsql AS $$
DECLARE
    v_tasks     JSONB := COALESCE(p_spec->'tasks', p_spec);
    v_total     INT;
    v_reachable INT;
    v_start     TEXT;
    v_isolated  TEXT;
BEGIN
    v_total := jsonb_array_length(v_tasks);

    -- Grafo com 0 ou 1 nó é trivialmente conexo
    IF v_total <= 1 THEN RETURN; END IF;

    -- Ponto de partida: qualquer task (BFS não-dirigido é agnóstico à origem)
    SELECT elem->>'task_name'
    INTO v_start
    FROM jsonb_array_elements(v_tasks) AS elem
    LIMIT 1;

    -- BFS sobre grafo não-dirigido: cada dependência A→B gera arcos A↔B
    WITH RECURSIVE
    edges(a, b) AS (
        SELECT elem->>'task_name' AS a, dep AS b
        FROM jsonb_array_elements(v_tasks) AS elem,
             jsonb_array_elements_text(elem->'dependencies') AS dep
        UNION ALL
        SELECT dep AS a, elem->>'task_name' AS b
        FROM jsonb_array_elements(v_tasks) AS elem,
             jsonb_array_elements_text(elem->'dependencies') AS dep
    ),
    bfs(task_name) AS (
        SELECT v_start
        UNION                   -- UNION (não ALL) garante visita única por nó
        SELECT e.b
        FROM bfs
        JOIN edges e ON e.a = bfs.task_name
    )
    SELECT COUNT(*) INTO v_reachable FROM bfs;

    IF v_reachable < v_total THEN
        WITH RECURSIVE
        edges(a, b) AS (
            SELECT elem->>'task_name' AS a, dep AS b
            FROM jsonb_array_elements(v_tasks) AS elem,
                 jsonb_array_elements_text(elem->'dependencies') AS dep
            UNION ALL
            SELECT dep AS a, elem->>'task_name' AS b
            FROM jsonb_array_elements(v_tasks) AS elem,
                 jsonb_array_elements_text(elem->'dependencies') AS dep
        ),
        bfs(task_name) AS (
            SELECT v_start
            UNION
            SELECT e.b FROM bfs JOIN edges e ON e.a = bfs.task_name
        )
        SELECT string_agg(elem->>'task_name', ', ' ORDER BY elem->>'task_name')
        INTO v_isolated
        FROM jsonb_array_elements(v_tasks) AS elem
        WHERE (elem->>'task_name') NOT IN (SELECT task_name FROM bfs);

        RAISE EXCEPTION
            'DAG Connectivity Error: spec contém componentes desconexos. Tasks isoladas: %',
            v_isolated;
    END IF;
END;
$$;
