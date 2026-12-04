-- ==============================================================================
-- pgflow engine — 03_runner_helpers
-- ==============================================================================
-- fn_prev_scheduled_date, v_task_health, v_task_percentiles,
-- fn_validate_single_graph (conectividade) e fn_validate_spec (validação completa do spec).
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

-- fn_validate_spec: validação completa de um manifest ANTES de qualquer escrita.
-- Chamada por proc_deploy_dag e proc_load_dag_spec. Recusa, com mensagem explícita:
--   - task sem task_name/call_fn, task_name duplicado no spec
--   - dependência que não é uma task do próprio spec (typo, outro DAG)
--   - chunk_config inválido (chaves, column, buckets, method) ou call_args sem o
--     token do método (senão cada chunk processaria TODOS os dados)
--   - task_name (inclusive sub-tasks _chunk_N) que já pertence a OUTRO DAG
-- Por fim valida que o grafo é único e conexo (fn_validate_single_graph).
CREATE OR REPLACE FUNCTION dag_engine.fn_validate_spec(p_spec JSONB)
RETURNS VOID LANGUAGE plpgsql AS $$
DECLARE
    v_tasks    JSONB := COALESCE(p_spec->'tasks', p_spec);
    v_dag_name TEXT  := COALESCE(p_spec->>'name', 'default');
    v_names    TEXT[];
    v_all      TEXT[];
    v_task     JSONB;
    v_cfg      JSONB;
    v_method   TEXT;
    v_buckets  INT;
    v_args     TEXT;
    v_bad      TEXT;
BEGIN
    IF jsonb_typeof(v_tasks) IS DISTINCT FROM 'array' OR jsonb_array_length(v_tasks) = 0 THEN
        RAISE EXCEPTION 'DAG Spec Error: "tasks" deve ser um array não vazio.';
    END IF;

    SELECT string_agg(COALESCE(t->>'task_name', '<sem task_name>'), ', ') INTO v_bad
    FROM jsonb_array_elements(v_tasks) t
    WHERE t->>'task_name' IS NULL OR t->>'call_fn' IS NULL;
    IF v_bad IS NOT NULL THEN
        RAISE EXCEPTION 'DAG Spec Error: "task_name" e "call_fn" são obrigatórios (tasks: %).', v_bad;
    END IF;

    SELECT array_agg(t->>'task_name') INTO v_names FROM jsonb_array_elements(v_tasks) t;

    SELECT string_agg(n, ', ') INTO v_bad
    FROM (SELECT n FROM unnest(v_names) n GROUP BY n HAVING COUNT(*) > 1) d;
    IF v_bad IS NOT NULL THEN
        RAISE EXCEPTION 'DAG Spec Error: task_name duplicado no DAG "%": %.', v_dag_name, v_bad;
    END IF;

    -- Dependências: precisam ser tasks do próprio spec
    FOR v_task IN SELECT * FROM jsonb_array_elements(v_tasks) LOOP
        IF v_task ? 'dependencies' AND jsonb_typeof(v_task->'dependencies') <> 'array' THEN
            RAISE EXCEPTION 'DAG Spec Error: "dependencies" da task "%" deve ser um array.',
                v_task->>'task_name';
        END IF;
        SELECT string_agg(d, ', ') INTO v_bad
        FROM jsonb_array_elements_text(COALESCE(v_task->'dependencies', '[]')) d
        WHERE d <> ALL (v_names);
        IF v_bad IS NOT NULL THEN
            RAISE EXCEPTION 'DAG Spec Error: a task "%" depende de "%", que não existe no DAG "%".',
                v_task->>'task_name', v_bad, v_dag_name
                USING HINT = 'Tasks declaradas: ' || array_to_string(v_names, ', ');
        END IF;
    END LOOP;

    -- chunk_config
    v_all := v_names;
    FOR v_task IN SELECT * FROM jsonb_array_elements(v_tasks) WHERE value ? 'chunk_config' LOOP
        v_cfg := v_task->'chunk_config';
        IF jsonb_typeof(v_cfg) <> 'object' THEN
            RAISE EXCEPTION 'DAG Spec Error: chunk_config da task "%" deve ser um objeto.', v_task->>'task_name';
        END IF;

        SELECT string_agg(k, ', ') INTO v_bad
        FROM jsonb_object_keys(v_cfg) k WHERE k NOT IN ('column', 'buckets', 'method');
        IF v_bad IS NOT NULL THEN
            RAISE EXCEPTION 'DAG Spec Error: chave(s) desconhecida(s) em chunk_config da task "%": %.',
                v_task->>'task_name', v_bad USING HINT = 'Chaves aceitas: column, buckets, method.';
        END IF;

        IF jsonb_typeof(v_cfg->'column') IS DISTINCT FROM 'string' OR btrim(v_cfg->>'column') = '' THEN
            RAISE EXCEPTION 'DAG Spec Error: chunk_config da task "%" exige "column" (texto).', v_task->>'task_name';
        END IF;

        IF v_cfg ? 'buckets' AND (jsonb_typeof(v_cfg->'buckets') <> 'number'
                                  OR (v_cfg->>'buckets') !~ '^\d+$') THEN
            RAISE EXCEPTION 'DAG Spec Error: chunk_config.buckets da task "%" deve ser inteiro (recebido: %).',
                v_task->>'task_name', v_cfg->'buckets';
        END IF;
        v_buckets := COALESCE((v_cfg->>'buckets')::INT, 4);
        IF v_buckets NOT BETWEEN 2 AND 64 THEN
            RAISE EXCEPTION 'DAG Spec Error: chunk_config.buckets da task "%" deve estar entre 2 e 64 (recebido: %).',
                v_task->>'task_name', v_buckets;
        END IF;

        v_method := COALESCE(v_cfg->>'method', 'range');
        IF v_method NOT IN ('hash', 'range') THEN
            RAISE EXCEPTION 'DAG Spec Error: chunk_config.method da task "%" inválido: "%".',
                v_task->>'task_name', v_method USING HINT = 'Métodos aceitos: hash, range (padrão).';
        END IF;

        -- Sem o token, todos os chunks recebem os mesmos argumentos e processam tudo.
        v_args := COALESCE(v_task->'call_args', '["$1"]')::TEXT;
        IF v_method = 'hash' AND strpos(v_args, '$chunk_filter') = 0 THEN
            RAISE EXCEPTION 'DAG Spec Error: task "%" usa chunking hash mas call_args não contém "$chunk_filter".',
                v_task->>'task_name';
        END IF;
        IF v_method = 'range' AND (strpos(v_args, '$range_start') = 0 OR strpos(v_args, '$range_end') = 0) THEN
            RAISE EXCEPTION 'DAG Spec Error: task "%" usa chunking range mas call_args não contém "$range_start" e "$range_end".',
                v_task->>'task_name';
        END IF;

        v_all := v_all || ARRAY(SELECT (v_task->>'task_name') || '_chunk_' || i
                                FROM generate_series(0, v_buckets - 1) i);
    END LOOP;

    -- Nomes já usados por outro DAG (task_name é único no motor)
    SELECT string_agg(format('%s (DAG "%s")', t.task_name, t.dag_name), ', ') INTO v_bad
    FROM dag_engine.tasks t
    WHERE t.task_name = ANY (v_all)
      AND t.dag_name IS DISTINCT FROM v_dag_name;
    IF v_bad IS NOT NULL THEN
        RAISE EXCEPTION 'DAG Spec Error: task_name já pertence a outro DAG: %.', v_bad
            USING HINT = 'task_name é único em todo o motor. Renomeie a task (ex.: prefixe com o nome do DAG).';
    END IF;

    PERFORM dag_engine.fn_validate_single_graph(p_spec);
END;
$$;
