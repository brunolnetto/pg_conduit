-- ==============================================================================
-- pg_conduit engine — 04_medallion_bronze_silver
-- ==============================================================================
-- Schema dag_medallion: bitmaps de saúde, tabelas cumulativas,
-- Bronze (snapshots) e Silver (dim_task, dim_run, fato_task_exec, analytics).
-- ==============================================================================

-- ==============================================================================
-- 5. MEDALLION DAG ENGINE OBSERVABILITY (O "DAG DO DAG")
-- ==============================================================================
-- O Motor agora se observa! Ele processa eventos crus do próprio fluxo de execução
-- para criar um DW próprio de observabilidade topológica, utilizando dimensões e score!

CREATE SCHEMA IF NOT EXISTS dag_medallion;

-- Funções Bitmap Escalares para monitoramento de saúde histórica compacta
CREATE OR REPLACE FUNCTION dag_medallion.shift_health_bitmap(
    p_bitmap  BIGINT,
    p_healthy BOOLEAN
) RETURNS BIGINT LANGUAGE sql IMMUTABLE AS $$
    SELECT (COALESCE(p_bitmap, 0::BIGINT) >> 1)
         | CASE WHEN p_healthy THEN (1::BIGINT << 31) ELSE 0::BIGINT END;
$$;

CREATE OR REPLACE FUNCTION dag_medallion.was_healthy_on_day(
    p_bitmap   BIGINT,
    p_days_ago INT
) RETURNS BOOLEAN LANGUAGE sql IMMUTABLE AS $$
    SELECT (p_bitmap & (1::BIGINT << (31 - p_days_ago))) > 0;
$$;

-- 8.2.1 Tabelas de Saúde Cumulativa (requerem dag_versions como FK)
-- DROP necessário apenas se a PK mudou (migração de schema):
-- a PK agora é tripla (task_name, version_id, data_snapshot)
CREATE TABLE IF NOT EXISTS dag_medallion.task_health_cumulative (
    task_name           VARCHAR(100) NOT NULL,
    version_id          INT          NOT NULL REFERENCES dag_engine.dag_versions(version_id),
    data_snapshot       DATE         NOT NULL,
    run_type            VARCHAR(20)  NOT NULL DEFAULT 'INCREMENTAL',
    health_bitmap_32d   BIGINT       NOT NULL DEFAULT 0,
    datas_saudavel      DATE[]       NOT NULL DEFAULT '{}',
    total_dias_saudavel INT GENERATED ALWAYS AS (CARDINALITY(datas_saudavel)) STORED,
    PRIMARY KEY (task_name, version_id, data_snapshot)
);

CREATE INDEX IF NOT EXISTS idx_health_cumul_version_snapshot
    ON dag_medallion.task_health_cumulative (version_id, data_snapshot);

CREATE TABLE IF NOT EXISTS dag_medallion.task_health_array_mensal (
    task_name        VARCHAR(100) NOT NULL,
    version_id       INT          NOT NULL REFERENCES dag_engine.dag_versions(version_id),
    mes_referencia   DATE         NOT NULL,
    scores_diarios   NUMERIC[]    NOT NULL DEFAULT '{}',
    score_minimo_mes NUMERIC      NOT NULL DEFAULT 100,
    score_medio_mes  NUMERIC      NOT NULL DEFAULT 0,
    PRIMARY KEY (task_name, version_id, mes_referencia)
);



-- ============================================================
-- BRONZE: Snapshots point-in-time raw preservados para auditoria
-- ============================================================

CREATE TABLE IF NOT EXISTS dag_medallion.brnz_task_instances_snap (
    snap_id      SERIAL PRIMARY KEY,
    snapped_at   TIMESTAMP DEFAULT clock_timestamp(),
    run_id       INT,
    task_name    VARCHAR(100),
    status       VARCHAR(20),
    attempt      INT,
    duration_ms  NUMERIC,
    error_text   TEXT,
    retry_after_ts TIMESTAMP
);

CREATE TABLE IF NOT EXISTS dag_medallion.brnz_state_transitions_snap (
    snap_id       SERIAL PRIMARY KEY,
    snapped_at    TIMESTAMP DEFAULT clock_timestamp(),
    transition_id INT,
    run_id        INT,
    task_name     VARCHAR(100),
    old_state     VARCHAR(20),
    new_state     VARCHAR(20),
    transition_ts TIMESTAMP
);
ALTER TABLE dag_medallion.brnz_state_transitions_snap
    ADD COLUMN IF NOT EXISTS attempt    INT,
    ADD COLUMN IF NOT EXISTS error_text TEXT;

-- Procedure de ingestão Bronze (idempotente)
CREATE OR REPLACE PROCEDURE dag_medallion.proc_ingest_bronze(p_run_id INT)
LANGUAGE plpgsql AS $$
BEGIN
    DELETE FROM dag_medallion.brnz_task_instances_snap   WHERE run_id = p_run_id;
    DELETE FROM dag_medallion.brnz_state_transitions_snap WHERE run_id = p_run_id;

    INSERT INTO dag_medallion.brnz_task_instances_snap
        (run_id, task_name, status, attempt, duration_ms, error_text, retry_after_ts)
    SELECT run_id, task_name, status, attempt, duration_ms, error_text, retry_after_ts
    FROM dag_engine.task_instances WHERE run_id = p_run_id;

    INSERT INTO dag_medallion.brnz_state_transitions_snap
        (transition_id, run_id, task_name, old_state, new_state, transition_ts, attempt, error_text)
    SELECT transition_id, run_id, task_name, old_state, new_state, transition_ts, attempt, error_text
    FROM dag_engine.state_transitions WHERE run_id = p_run_id;
END;
$$;

-- ============================================================
-- SILVER: dim_task — a topologia de cada versão como dimensão
-- ============================================================
-- Uma linha por versão × task (#67). Era SCD tipo 1 (uma linha por DAG e task,
-- sobrescrita a cada deploy), e uma execução antiga apontava para a camada e as
-- dependências da versão atual. A topologia de uma versão é imutável, então cada
-- versão entra uma vez e a fato aponta para a linha da versão da run.
CREATE TABLE IF NOT EXISTS dag_medallion.dim_task (
    task_sk              SERIAL PRIMARY KEY,
    task_name            VARCHAR(100) NOT NULL,
    procedure_call       TEXT,
    dependencies         VARCHAR(100)[],
    dependency_count     INT,
    topological_layer    INT,        
    max_retries          INT,
    retry_delay_seconds  INT,
    is_root              BOOLEAN,    
    is_leaf              BOOLEAN,    
    updated_at           TIMESTAMP DEFAULT clock_timestamp()
);

-- task_name tem escopo de DAG (#28): a dimensão é por (dag_name, task_name). Em bancos
-- antigos (UNIQUE(task_name), nomes únicos no motor) o DAG vem da task viva ou das runs.
ALTER TABLE dag_medallion.dim_task ADD COLUMN IF NOT EXISTS dag_name VARCHAR(100);
DO $$ BEGIN
    IF EXISTS (SELECT 1 FROM pg_constraint WHERE conname = 'dim_task_task_name_key') THEN
        UPDATE dag_medallion.dim_task dt SET dag_name = t.dag_name
        FROM dag_engine.tasks t WHERE t.task_name = dt.task_name AND dt.dag_name IS NULL;
        IF to_regclass('dag_medallion.fato_task_exec') IS NOT NULL THEN
            UPDATE dag_medallion.dim_task dt SET dag_name = x.dag_name
            FROM (SELECT DISTINCT ON (f.task_sk) f.task_sk, dr.dag_name
                  FROM dag_medallion.fato_task_exec f JOIN dag_engine.dag_runs dr ON dr.run_id = f.run_id
                  ORDER BY f.task_sk, f.run_id DESC) x
            WHERE x.task_sk = dt.task_sk AND dt.dag_name IS NULL;
        END IF;
        ALTER TABLE dag_medallion.dim_task DROP CONSTRAINT dim_task_task_name_key;
    END IF;
END $$;

-- Versão (#67): a chave passa a ser (version_id, task_name). Linhas antigas, sem versão,
-- são migradas depois de fn_spec_task_rows existir (10_async_workers).
ALTER TABLE dag_medallion.dim_task
    ADD COLUMN IF NOT EXISTS version_id      INT,
    ADD COLUMN IF NOT EXISTS sla_ms_override BIGINT;
ALTER TABLE dag_medallion.dim_task DROP CONSTRAINT IF EXISTS dim_task_dag_name_task_name_key;
DO $$ BEGIN
    IF NOT EXISTS (SELECT 1 FROM pg_constraint WHERE conname = 'dim_task_version_id_task_name_key') THEN
        ALTER TABLE dag_medallion.dim_task ADD CONSTRAINT dim_task_version_id_task_name_key UNIQUE (version_id, task_name);
    END IF;
END $$;

-- Grava a topologia das versões que ainda não estão na dimensão (p_version_id: só
-- essa). A topologia vem do spec da versão (fn_spec_task_rows, com chunks e tasks-portão
-- de contrato), não da tabela viva dag_engine.tasks. Uma versão cujo spec não se resolve
-- mais (rotina removida, por exemplo) fica de fora com um WARNING, e as execuções dela
-- ficam sem task_sk.
DROP PROCEDURE IF EXISTS dag_medallion.proc_upsert_dim_task();
CREATE OR REPLACE PROCEDURE dag_medallion.proc_upsert_dim_task(p_version_id INT DEFAULT NULL)
LANGUAGE plpgsql AS $$
DECLARE
    v RECORD;
BEGIN
    FOR v IN
        SELECT dv.version_id, dv.dag_name, dv.spec FROM dag_engine.dag_versions dv
        WHERE (p_version_id IS NULL OR dv.version_id = p_version_id)
          AND NOT EXISTS (SELECT 1 FROM dag_medallion.dim_task d WHERE d.version_id = dv.version_id)
        ORDER BY dv.version_id
    LOOP
        BEGIN
            INSERT INTO dag_medallion.dim_task (
                dag_name, version_id, task_name, procedure_call, dependencies, dependency_count,
                topological_layer, max_retries, retry_delay_seconds, sla_ms_override, is_root, is_leaf
            )
            WITH RECURSIVE spec_rows AS (
                SELECT r.* FROM dag_engine.fn_spec_task_rows(v.spec) r
            ),
            topo AS (
                SELECT s.task_name, 0 AS lvl FROM spec_rows s
                WHERE COALESCE(array_length(s.dependencies, 1), 0) = 0
                UNION ALL
                SELECT s.task_name, t.lvl + 1 FROM spec_rows s
                JOIN topo t ON t.task_name = ANY(s.dependencies)
                WHERE t.lvl < 100
            )
            SELECT
                v.dag_name,
                v.version_id,
                s.task_name,
                CASE WHEN s.call_fn IS NOT NULL THEN
                    'CALL ' || s.call_fn || '(' ||
                    COALESCE((SELECT string_agg(a #>> '{}', ', ' ORDER BY o)
                              FROM jsonb_array_elements(COALESCE(s.call_args, '["$1"]'::JSONB)) WITH ORDINALITY AS x(a, o)), '')
                    || ')'
                END,
                s.dependencies,
                COALESCE(array_length(s.dependencies, 1), 0),
                (SELECT max(t.lvl) FROM topo t WHERE t.task_name = s.task_name),
                COALESCE(s.max_retries, 0),
                COALESCE(s.retry_delay_seconds, 5),
                s.sla_ms_override,
                COALESCE(array_length(s.dependencies, 1), 0) = 0,
                NOT EXISTS (SELECT 1 FROM spec_rows s2 WHERE s.task_name = ANY(s2.dependencies))
            FROM spec_rows s
            ON CONFLICT (version_id, task_name) DO NOTHING;
        EXCEPTION WHEN OTHERS THEN
            RAISE WARNING 'dim_task: a versão % de "%" ficou de fora: %', v.version_id, v.dag_name, SQLERRM;
        END;
    END LOOP;
END;
$$;

-- ============================================================
-- SILVER: dim_error_class (Regex Taxonomy Dimension)
-- ============================================================
CREATE TABLE IF NOT EXISTS dag_medallion.dim_error_class (
    error_class_sk   SERIAL PRIMARY KEY,
    error_class_name VARCHAR(50) UNIQUE NOT NULL,
    error_pattern    TEXT,   
    description      TEXT
);

-- Seed Extensível. Chaves fixas (#104/#110): a semente é igual em todos os nós, para que a
-- replicação entre primários não traga a mesma classe com outra chave. A sequência fica
-- acima delas (classes acrescentadas à mão seguem a sequência, intercalada por nó).
INSERT INTO dag_medallion.dim_error_class (error_class_sk, error_class_name, error_pattern, description) VALUES
    (1, 'DEADLOCK',         'deadlock detected',               'Conflito de lock entre transações'),
    (2, 'TIMEOUT',          'timeout|canceling statement',     'Execução excedeu tempo limite'),
    (3, 'FK_VIOLATION',     'foreign key|violates.*constraint','Violação de integridade referencial'),
    (4, 'RELATION_MISSING', 'relation.*does not exist',        'Tabela/view não encontrada'),
    (5, 'NULL_VIOLATION',   'null value.*column',              'Violação de NOT NULL'),
    (6, 'SYNTAX_ERROR',     'syntax error',                    'Erro de sintaxe na procedure'),
    (7, 'UNKNOWN',          '.*',                              'Erro não classificado (fallback)')
ON CONFLICT DO NOTHING;
-- A sequência nunca volta (não desfaz o intercalamento de conduit.configure_node)
DO $$
BEGIN
    PERFORM setval('dag_medallion.dim_error_class_error_class_sk_seq',
                   GREATEST((SELECT max(error_class_sk) FROM dag_medallion.dim_error_class),
                            (SELECT last_value FROM dag_medallion.dim_error_class_error_class_sk_seq)), TRUE);
END $$;

-- ============================================================
-- SILVER: fato_task_exec (Grain Universal: run × task × attempt)
-- ============================================================
CREATE TABLE IF NOT EXISTS dag_medallion.fato_task_exec (
    exec_sk             SERIAL PRIMARY KEY,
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
    run_type            VARCHAR(20), -- NOVO: BACKFILL / INCREMENTAL
    rows_processed      BIGINT,      -- NOVO: Telemetria de volume
    error_text          TEXT,
    start_ts            TIMESTAMP,
    end_ts              TIMESTAMP,
    UNIQUE (run_id, task_name, attempt)
);

-- DAG da execução (#28: task_name só é único dentro do DAG). Vem da run.
ALTER TABLE dag_medallion.fato_task_exec ADD COLUMN IF NOT EXISTS dag_name VARCHAR(100);
UPDATE dag_medallion.fato_task_exec f SET dag_name = dr.dag_name
FROM dag_engine.dag_runs dr WHERE dr.run_id = f.run_id AND f.dag_name IS NULL;
CREATE INDEX IF NOT EXISTS idx_fato_task_exec_dag_task ON dag_medallion.fato_task_exec (dag_name, task_name);

-- Uma linha por tentativa (#67): run × task × tentativa, com is_final_attempt na última
-- (a execução que os relatórios contam). Uma tentativa intermediária tem final_status
-- RETRY, a própria duração e o próprio erro. Chunk: task lógica e índice na própria fato.
ALTER TABLE dag_medallion.fato_task_exec
    ADD COLUMN IF NOT EXISTS is_final_attempt  BOOLEAN NOT NULL DEFAULT TRUE,
    ADD COLUMN IF NOT EXISTS logical_task_name VARCHAR(100),
    ADD COLUMN IF NOT EXISTS is_chunk          BOOLEAN NOT NULL DEFAULT FALSE,
    ADD COLUMN IF NOT EXISTS chunk_index       INT;
UPDATE dag_medallion.fato_task_exec
SET logical_task_name = regexp_replace(task_name, '_chunk_\d+$', ''),
    is_chunk          = task_name ~ '_chunk_\d+$',
    chunk_index       = (regexp_match(task_name, '_chunk_(\d+)$'))[1]::INT
WHERE logical_task_name IS NULL;
ALTER TABLE dag_medallion.fato_task_exec DROP CONSTRAINT IF EXISTS fato_task_exec_run_id_task_name_key;
DO $$ BEGIN
    IF NOT EXISTS (SELECT 1 FROM pg_constraint WHERE conname = 'fato_task_exec_run_id_task_name_attempt_key') THEN
        ALTER TABLE dag_medallion.fato_task_exec
            ADD CONSTRAINT fato_task_exec_run_id_task_name_attempt_key UNIQUE (run_id, task_name, attempt);
    END IF;
END $$;

-- Recarrega as linhas da run: a tentativa final vem de task_instances (como antes); as
-- intermediárias, das transições (entra em RUNNING → sai de RUNNING), numeradas na ordem.
CREATE OR REPLACE PROCEDURE dag_medallion.proc_upsert_fato_task_exec(p_run_id INT)
LANGUAGE plpgsql AS $$
BEGIN
    DELETE FROM dag_medallion.fato_task_exec WHERE run_id = p_run_id;

    INSERT INTO dag_medallion.fato_task_exec (
        run_id, run_date, task_name, task_sk, error_class_sk,
        attempt, final_status, duration_ms, queue_wait_ms,
        had_retry, is_upstream_victim, run_type, rows_processed,
        error_text, start_ts, end_ts, dag_name,
        is_final_attempt, logical_task_name, is_chunk, chunk_index
    )
    WITH tries AS (
        SELECT e.task_name,
               row_number() OVER (PARTITION BY e.task_name ORDER BY e.transition_ts, e.transition_id)::INT AS attempt,
               e.transition_ts AS start_ts, x.transition_ts AS end_ts, x.error_text
        FROM dag_engine.state_transitions e
        LEFT JOIN LATERAL (
            SELECT s.transition_ts, s.error_text FROM dag_engine.state_transitions s
            WHERE s.run_id = e.run_id AND s.task_name = e.task_name AND s.old_state = 'RUNNING'
              AND (s.transition_ts, s.transition_id) > (e.transition_ts, e.transition_id)
            ORDER BY s.transition_ts, s.transition_id LIMIT 1) x ON TRUE
        WHERE e.run_id = p_run_id AND e.task_name IS NOT NULL AND e.new_state = 'RUNNING'
    ),
    execs AS (
        -- tentativas intermediárias
        SELECT ti.run_id, ti.task_name, tr.attempt, 'RETRY'::VARCHAR(20) AS status,
               EXTRACT(EPOCH FROM (tr.end_ts - tr.start_ts)) * 1000 AS duration_ms,
               TRUE AS had_retry, NULL::BIGINT AS rows_processed, tr.error_text,
               tr.start_ts, tr.end_ts, FALSE AS is_final,
               ti.parent_task, ti.is_chunk, ti.chunk_index
        FROM dag_engine.task_instances ti
        JOIN tries tr ON tr.task_name = ti.task_name AND tr.attempt < ti.attempt
        WHERE ti.run_id = p_run_id
        UNION ALL
        -- a tentativa final
        SELECT ti.run_id, ti.task_name, ti.attempt, ti.status, ti.duration_ms,
               ti.attempt > 1, ti.rows_processed, ti.error_text,
               ti.start_ts, ti.end_ts, TRUE,
               ti.parent_task, ti.is_chunk, ti.chunk_index
        FROM dag_engine.task_instances ti
        WHERE ti.run_id = p_run_id
    )
    SELECT
        x.run_id,
        dr.run_date,
        x.task_name,
        dt.task_sk,
        (SELECT ec.error_class_sk
         FROM dag_medallion.dim_error_class ec
         WHERE x.error_text ~* ec.error_pattern
         ORDER BY ec.error_class_sk
         LIMIT 1),
        x.attempt,
        x.status,
        x.duration_ms,
        EXTRACT(EPOCH FROM (x.start_ts - dr.start_ts)) * 1000,
        x.had_retry,
        x.status = 'UPSTREAM_FAILED',
        dr.run_type,
        x.rows_processed,
        x.error_text,
        x.start_ts,
        x.end_ts,
        dr.dag_name,
        x.is_final,
        COALESCE(x.parent_task, x.task_name),
        COALESCE(x.is_chunk, FALSE),
        x.chunk_index
    FROM execs x
    JOIN dag_engine.dag_runs dr ON dr.run_id = x.run_id
    -- a topologia da versão da run; sem versão (runs antigas), a versão mais recente
    LEFT JOIN LATERAL (
        SELECT d.task_sk FROM dag_medallion.dim_task d
        WHERE d.dag_name = dr.dag_name AND d.task_name = x.task_name
        ORDER BY (d.version_id = dr.version_id) DESC NULLS LAST, d.version_id DESC NULLS LAST
        LIMIT 1) dt ON TRUE;
END;
$$;


-- BITMAP & ARRAY HEALTH TRACKING (DATINT)
-- As tabelas de saúde (task_health_cumulative, task_health_array_mensal) e as
-- procedures que as alimentam (proc_upsert_health_cumulative, proc_upsert_health_array)
-- são criadas na seção 8.2, após dag_runs.version_id existir, respeitando a FK.

-- ============================================================
-- SILVER: dim_run (Dimensão de Execução Enriquecida)
-- ============================================================
-- Promove dag_runs de tabela operacional para dimensão Silver com atributos derivados.
-- Habilita: detecção de sazonalidade (segunda-feira acumula final de semana),
-- comparação incremental vs backfill, e join temporal em qualquer Gold view.
CREATE TABLE IF NOT EXISTS dag_medallion.dim_run (
    run_sk       SERIAL PRIMARY KEY,
    run_id       INT UNIQUE NOT NULL,
    run_date     DATE NOT NULL,
    dag_name     VARCHAR(100),
    version_id   INT,
    version_tag  VARCHAR(50),
    run_type     VARCHAR(20),
    day_of_week  INT,          -- 0=Domingo .. 6=Sábado (EXTRACT(DOW))
    day_of_month INT,
    mes_ref      DATE,
    week_segment VARCHAR(20)   -- 'Monday' | 'Friday' | 'Midweek'
);

CREATE OR REPLACE PROCEDURE dag_medallion.proc_upsert_dim_run(p_run_id INT)
LANGUAGE plpgsql AS $$
BEGIN
    INSERT INTO dag_medallion.dim_run (
        run_id, run_date, dag_name, version_id, version_tag,
        run_type, day_of_week, day_of_month, mes_ref, week_segment
    )
    SELECT
        dr.run_id,
        dr.run_date,
        dr.dag_name,
        dr.version_id,
        dv.version_tag,
        dr.run_type,
        EXTRACT(DOW  FROM dr.run_date)::INT,
        EXTRACT(DAY  FROM dr.run_date)::INT,
        DATE_TRUNC('month', dr.run_date)::DATE,
        CASE EXTRACT(DOW FROM dr.run_date)::INT
            WHEN 1 THEN 'Monday'
            WHEN 5 THEN 'Friday'
            ELSE       'Midweek'
        END
    FROM dag_engine.dag_runs dr
    LEFT JOIN dag_engine.dag_versions dv ON dv.version_id = dr.version_id
    WHERE dr.run_id = p_run_id
    ON CONFLICT (run_id) DO UPDATE SET
        version_tag  = EXCLUDED.version_tag,
        run_type     = EXCLUDED.run_type,
        week_segment = EXCLUDED.week_segment;
END;
$$;

-- ============================================================
-- SILVER: dim_dependency_edge (Grafo de Dependências Normalizado)
-- ============================================================
-- Materializa dependências por versão como tabela de arestas (parent → child).
-- Habilita: betweenness centrality, fan-out/fan-in por task,
-- diff estrutural completo entre versões além do fn_diff_versions atual.
CREATE TABLE IF NOT EXISTS dag_medallion.dim_dependency_edge (
    parent_task  VARCHAR(100) NOT NULL,
    child_task   VARCHAR(100) NOT NULL,
    dag_name     VARCHAR(100) NOT NULL,
    version_id   INT          NOT NULL,
    PRIMARY KEY  (parent_task, child_task, version_id)
);

-- Arestas de cada DAG com sua própria versão ativa (antes: só o DAG deployado por último)
CREATE OR REPLACE PROCEDURE dag_medallion.proc_populate_dim_dependency_edge()
LANGUAGE plpgsql AS $$
BEGIN
    INSERT INTO dag_medallion.dim_dependency_edge (parent_task, child_task, dag_name, version_id)
    SELECT
        dep          AS parent_task,
        t.task_name  AS child_task,
        v.dag_name,
        v.version_id
    FROM dag_engine.dag_versions v
    JOIN dag_engine.tasks t ON t.dag_name = v.dag_name
    CROSS JOIN LATERAL UNNEST(t.dependencies) AS dep
    WHERE v.is_active
      AND array_length(t.dependencies, 1) > 0
    ON CONFLICT (parent_task, child_task, version_id) DO NOTHING;
END;
$$;

-- ============================================================
-- SILVER ANALYTICS: Custo de Retries (Tempo Desperdiçado)
-- ============================================================
-- Para tasks com retry, estima ms desperdiçados em tentativas frustradas.
-- Baseline: avg_ms de execuções limpas (sem retry).
-- estimated_wasted_ms = (num_retries) × baseline — quanto wall time a instabilidade custou.
CREATE OR REPLACE VIEW dag_medallion.silver_retry_waste AS
WITH task_baseline AS (
    SELECT
        dag_name,
        task_name,
        ROUND(AVG(duration_ms) FILTER (WHERE NOT had_retry), 2) AS clean_avg_ms
    FROM dag_medallion.fato_task_exec
    WHERE final_status = 'SUCCESS'
    GROUP BY dag_name, task_name
)
SELECT
    f.run_date,
    f.task_name,
    f.run_id,
    f.attempt - 1                                                         AS num_retries,
    f.duration_ms                                                         AS final_attempt_ms,
    tb.clean_avg_ms                                                       AS baseline_ms,
    ROUND((f.attempt - 1) * COALESCE(tb.clean_avg_ms, f.duration_ms), 2) AS estimated_wasted_ms,
    ROUND(f.duration_ms - COALESCE(tb.clean_avg_ms, f.duration_ms), 2)   AS final_overhead_ms,
    f.error_text,
    f.dag_name
FROM dag_medallion.fato_task_exec f
LEFT JOIN task_baseline tb ON tb.dag_name IS NOT DISTINCT FROM f.dag_name AND tb.task_name = f.task_name
WHERE f.had_retry = TRUE AND f.is_final_attempt;

-- ============================================================
-- SILVER ANALYTICS: Eficiência de Paralelismo por Wave
-- ============================================================
-- dispatch_spread_ms = gap entre 1º e último início na mesma wave (≈0 = paralelo perfeito).
-- parallelism_pct = max_task_ms / sum_task_ms × 100 (100% = totalmente paralelo, baixo = serializado).
CREATE OR REPLACE VIEW dag_medallion.silver_wave_efficiency AS
SELECT
    f.run_id,
    f.run_date,
    dt.topological_layer                                                   AS wave,
    COUNT(*)                                                               AS tasks_in_wave,
    MIN(f.start_ts)                                                        AS first_task_started,
    MAX(f.start_ts)                                                        AS last_task_started,
    ROUND(EXTRACT(EPOCH FROM (MAX(f.start_ts) - MIN(f.start_ts))) * 1000, 2)
                                                                           AS dispatch_spread_ms,
    ROUND(AVG(f.duration_ms), 2)                                           AS avg_task_ms,
    ROUND(MAX(f.duration_ms), 2)                                           AS max_task_ms,
    ROUND(SUM(f.duration_ms), 2)                                           AS sum_task_ms,
    ROUND(
        MAX(f.duration_ms) / NULLIF(SUM(f.duration_ms), 0) * 100
    , 2)                                                                   AS parallelism_pct,
    f.dag_name
FROM dag_medallion.fato_task_exec f
JOIN dag_medallion.dim_task dt ON dt.task_sk = f.task_sk
WHERE f.final_status = 'SUCCESS'
  AND f.start_ts IS NOT NULL
GROUP BY f.run_id, f.run_date, dt.topological_layer, f.dag_name
HAVING COUNT(*) > 1;

-- ============================================================
-- SILVER ANALYTICS: Recorrência de Erros (Impressão Digital)
-- ============================================================
-- Janela deslizante de 7 runs por (task, error_class).
-- recurrence_last_7_runs ≥ 5 → sistemático (infra); < 3 → transiente (dado).
CREATE OR REPLACE VIEW dag_medallion.silver_error_recurrence AS
SELECT
    f.run_date,
    f.task_name,
    ec.error_class_name,
    COUNT(*) OVER (
        PARTITION BY f.dag_name, f.task_name, f.error_class_sk
        ORDER BY f.run_date
        ROWS BETWEEN 6 PRECEDING AND CURRENT ROW
    )                                                                       AS recurrence_last_7_runs,
    COUNT(*) OVER (
        PARTITION BY f.dag_name, f.task_name, f.error_class_sk
    )                                                                       AS total_occurrences,
    CASE
        WHEN COUNT(*) OVER (
                 PARTITION BY f.dag_name, f.task_name, f.error_class_sk
                 ORDER BY f.run_date ROWS BETWEEN 6 PRECEDING AND CURRENT ROW
             ) >= 5 THEN '🔴 SISTEMÁTICO'
        WHEN COUNT(*) OVER (
                 PARTITION BY f.dag_name, f.task_name, f.error_class_sk
                 ORDER BY f.run_date ROWS BETWEEN 6 PRECEDING AND CURRENT ROW
             ) >= 3 THEN '🟡 RECORRENTE'
        ELSE              '🟢 ESPORÁDICO'
    END                                                                     AS recurrence_label,
    f.dag_name
FROM dag_medallion.fato_task_exec f
JOIN dag_medallion.dim_error_class ec ON ec.error_class_sk = f.error_class_sk
WHERE f.final_status IN ('FAILED', 'UPSTREAM_FAILED')
  AND f.error_class_sk IS NOT NULL;

-- ============================================================
-- SILVER ANALYTICS: Atribuição de Culpa Upstream
-- ============================================================
-- Para cada task raiz de falha, conta: runs afetadas, vítimas downstream, last incident.
-- Permite priorizar hardening: falhar X custa N tasks e M ms de fila perdida.
CREATE OR REPLACE VIEW dag_medallion.silver_upstream_blame AS
WITH blamed AS (
    SELECT
        v.run_id,
        v.run_date,
        v.dag_name,
        v.task_name   AS victim_task,
        dep           AS blamed_task
    FROM dag_medallion.fato_task_exec v
    JOIN dag_medallion.dim_task dt ON dt.task_sk = v.task_sk
    CROSS JOIN LATERAL UNNEST(dt.dependencies) AS dep
    WHERE v.is_upstream_victim = TRUE
      AND EXISTS (
          SELECT 1 FROM dag_medallion.fato_task_exec f2
          WHERE f2.run_id     = v.run_id
            AND f2.task_name  = dep
            AND f2.final_status = 'FAILED'
      )
)
SELECT
    blamed_task,
    COUNT(DISTINCT run_id)                                                  AS runs_as_root_cause,
    COUNT(*)                                                                AS total_downstream_victims,
    COUNT(DISTINCT victim_task)                                             AS distinct_victims,
    MAX(run_date)                                                           AS last_incident,
    STRING_AGG(DISTINCT victim_task, ', ' ORDER BY victim_task)            AS victim_tasks,
    dag_name
FROM blamed
GROUP BY dag_name, blamed_task
ORDER BY total_downstream_victims DESC;

-- ============================================================
-- SILVER ANALYTICS: Throughput e Anomalia de Volume
-- ============================================================
-- rows_per_ms = throughput operacional da task.
-- volume_zscore > 2σ = sinal de qualidade de dado upstream, não problema de performance.
CREATE OR REPLACE VIEW dag_medallion.silver_throughput AS
WITH stats AS (
    SELECT
        dag_name,
        task_name,
        AVG(rows_processed)    AS avg_rows,
        STDDEV(rows_processed) AS stddev_rows
    FROM dag_medallion.fato_task_exec
    WHERE rows_processed IS NOT NULL
      AND final_status = 'SUCCESS'
    GROUP BY dag_name, task_name
)
SELECT
    f.run_date,
    f.task_name,
    f.rows_processed,
    f.duration_ms,
    ROUND(f.rows_processed::NUMERIC / NULLIF(f.duration_ms, 0), 4)        AS rows_per_ms,
    ROUND(
        (f.rows_processed - s.avg_rows) / NULLIF(s.stddev_rows, 0)
    , 2)                                                                   AS volume_zscore,
    CASE
        WHEN ABS((f.rows_processed - s.avg_rows) / NULLIF(s.stddev_rows, 0)) > 3
            THEN '🔴 ANOMALIA DE VOLUME (>3σ)'
        WHEN ABS((f.rows_processed - s.avg_rows) / NULLIF(s.stddev_rows, 0)) > 2
            THEN '🟡 VOLUME ALTO (>2σ)'
        ELSE '🟢 NORMAL'
    END                                                                    AS volume_status,
    f.dag_name
FROM dag_medallion.fato_task_exec f
JOIN stats s ON s.dag_name IS NOT DISTINCT FROM f.dag_name AND s.task_name = f.task_name
WHERE f.rows_processed IS NOT NULL
  AND f.final_status = 'SUCCESS';
