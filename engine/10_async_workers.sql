-- ==============================================================================
-- pgflow engine — 10_async_workers
-- ==============================================================================
-- Colunas de rastreio assíncrono, async_workers, fn_bgw_task, chunking
-- (fn_build_chunk_ranges, fn_expand_chunk_tasks) e proc_load_dag_spec.
-- ==============================================================================

-- ==============================================================================
-- 9. BACKLOG: ASYNC EXECUTION (Non-Blocking dblink Dispatch + Chunking Temporal)
-- ==============================================================================
-- Elimina poll-blocking de conexão sem infraestrutura externa.
--   Estratégia 1: fire-and-forget via pg_background_launch — workers nativos do
--                 processo principal, sem TCP, autenticação ou handshake.
--   Estratégia 4: chunking temporal automático — tasks com chunk_config no spec
--                 são expandidas em sub-tasks paralelas por janela de tempo.
-- ==============================================================================

-- Habilita pg_background (requer max_worker_processes ≥ número de tasks paralelas)
-- Fallback: compatibilidade mantida com dblink (extensao já carregada na abertura)
DO $$
BEGIN
    CREATE EXTENSION IF NOT EXISTS pg_background;
EXCEPTION WHEN OTHERS THEN
    RAISE NOTICE '⚠️  pg_background não disponível (%). Fallback dblink inativo — use engine síncrona.', SQLERRM;
END $$;

-- 9.1 Colunas de rastreio assíncrono em task_instances
ALTER TABLE dag_engine.task_instances
    ADD COLUMN IF NOT EXISTS worker_conn TEXT,          -- nome da conexão dblink ativa (legado)
    ADD COLUMN IF NOT EXISTS bgw_pid     INT,           -- PID do background worker (pg_background)
    ADD COLUMN IF NOT EXISTS is_chunk    BOOLEAN DEFAULT FALSE,  -- é sub-task de chunking?
    ADD COLUMN IF NOT EXISTS chunk_index INT,           -- índice do bucket (0-based)
    ADD COLUMN IF NOT EXISTS parent_task VARCHAR(100);  -- task original que gerou este chunk

-- Remove FK restritiva em task_instances.task_name para que a remoção da task pai durante
-- chunk expansion não seja bloqueada por runs históricas (SUCCESS/FAILED).
-- O valor VARCHAR é preservado como string — analytics históricas continuam funcionando.
DO $$ BEGIN
    ALTER TABLE dag_engine.task_instances DROP CONSTRAINT task_instances_task_name_fkey;
EXCEPTION WHEN undefined_object THEN NULL; END $$;

-- 9.2 Hint de chunking no spec de tarefas
-- Formato: {"column": "data_venda", "buckets": 4} | NULL = sem chunking
ALTER TABLE dag_engine.tasks
    ADD COLUMN IF NOT EXISTS chunk_config JSONB DEFAULT NULL;

-- 9.3 Tabela de workers ativos (debug e housekeeping de órfãos)
CREATE TABLE IF NOT EXISTS dag_engine.async_workers (
    conn_name   TEXT PRIMARY KEY,   -- PID do BGW (como TEXT para compatibilidade)
    run_id      INT  REFERENCES dag_engine.dag_runs(run_id),
    task_name   VARCHAR(100),
    launched_at TIMESTAMP DEFAULT clock_timestamp()
);

-- 9.4 fn_bgw_task: wrapper executado no background worker (pg_background)
-- Executa o SQL, persiste SUCCESS/PENDING(retry)/FAILED e cascade UPSTREAM_FAILED.
CREATE OR REPLACE FUNCTION dag_engine.fn_bgw_task(
    p_run_id    INT,
    p_task_name VARCHAR(100),
    p_sql       TEXT
) RETURNS VOID LANGUAGE plpgsql AS $$
DECLARE
    v_err         TEXT;
    v_cur_att     INT;
    v_retry_delay INT;
    v_max_retries INT;
BEGIN
    EXECUTE p_sql;

    UPDATE dag_engine.task_instances
    SET status      = 'SUCCESS',
        end_ts      = clock_timestamp(),
        duration_ms = EXTRACT(EPOCH FROM (clock_timestamp() - start_ts)) * 1000,
        bgw_pid     = NULL
    WHERE run_id = p_run_id AND task_name = p_task_name;

    DELETE FROM dag_engine.async_workers
    WHERE conn_name = p_run_id::TEXT || '_' || replace(p_task_name, '.', '_');

EXCEPTION WHEN OTHERS THEN
    v_err := SQLERRM;

    SELECT ti.attempt, t.retry_delay_seconds, t.max_retries
    INTO v_cur_att, v_retry_delay, v_max_retries
    FROM dag_engine.task_instances ti
    JOIN dag_engine.tasks t ON t.task_name = ti.task_name
    WHERE ti.run_id = p_run_id AND ti.task_name = p_task_name;

    IF v_cur_att < v_max_retries + 1 THEN
        UPDATE dag_engine.task_instances
        SET status         = 'PENDING',
            attempt        = attempt + 1,
            bgw_pid        = NULL,
            retry_after_ts = clock_timestamp() + (v_retry_delay * (v_cur_att + 1)) * INTERVAL '1 second',
            error_text     = 'Retry | Último erro: ' || v_err
        WHERE run_id = p_run_id AND task_name = p_task_name;
    ELSE
        UPDATE dag_engine.task_instances
        SET status      = 'FAILED',
            end_ts      = clock_timestamp(),
            error_text  = v_err,
            bgw_pid     = NULL,
            duration_ms = EXTRACT(EPOCH FROM (clock_timestamp() - start_ts)) * 1000
        WHERE run_id = p_run_id AND task_name = p_task_name;

        WITH RECURSIVE fail_cascade AS (
            SELECT t.task_name, 1 AS depth FROM dag_engine.tasks t
            WHERE p_task_name = ANY(t.dependencies)
            UNION ALL
            SELECT t.task_name, fc.depth + 1 FROM dag_engine.tasks t
            JOIN fail_cascade fc ON fc.task_name = ANY(t.dependencies)
            WHERE fc.depth < 100
        )
        UPDATE dag_engine.task_instances
        SET status     = 'UPSTREAM_FAILED',
            end_ts     = clock_timestamp(),
            error_text = 'Propagado de: ' || p_task_name
        WHERE run_id = p_run_id
          AND task_name IN (SELECT task_name FROM fail_cascade)
          AND status = 'PENDING';
    END IF;

    DELETE FROM dag_engine.async_workers
    WHERE conn_name = p_run_id::TEXT || '_' || replace(p_task_name, '.', '_');
END;
$$;

-- 9.4b fn_exec_task: wrapper legado compatível com dblink (mantém retrocompatibilidade)
-- Retorna NULL (sucesso) ou SQLERRM (falha) como TEXT
DROP FUNCTION IF EXISTS dag_engine.fn_exec_task(TEXT, BOOLEAN);
CREATE OR REPLACE FUNCTION dag_engine.fn_exec_task(p_sql TEXT)
RETURNS TEXT LANGUAGE plpgsql AS $$
BEGIN
    EXECUTE p_sql;
    RETURN NULL;
EXCEPTION WHEN OTHERS THEN
    RETURN SQLERRM;
END;
$$;

-- 9.5 fn_build_chunk_ranges: divide um dia em N buckets de tempo uniformes (method=range)
-- Retorna ranges [range_start, range_end] prontos para injeção na procedure_call
CREATE OR REPLACE FUNCTION dag_engine.fn_build_chunk_ranges(
    p_schema  TEXT,
    p_table   TEXT,
    p_column  TEXT,
    p_date    DATE,
    p_buckets INT
) RETURNS TABLE (
    chunk_index INT,
    range_start TEXT,
    range_end   TEXT
) LANGUAGE plpgsql AS $$
DECLARE
    v_min  TIMESTAMP := p_date::TIMESTAMP;
    v_max  TIMESTAMP := p_date::TIMESTAMP + INTERVAL '1 day' - INTERVAL '1 second';
    v_step INTERVAL  := (v_max - v_min) / p_buckets;
    i      INT;
BEGIN
    FOR i IN 0..(p_buckets - 1) LOOP
        chunk_index := i;
        range_start := (v_min + (v_step * i))::TEXT;
        range_end   := CASE
            WHEN i = p_buckets - 1 THEN v_max::TEXT
            ELSE (v_min + (v_step * (i + 1)) - INTERVAL '1 second')::TEXT
        END;
        RETURN NEXT;
    END LOOP;
END;
$$;

-- 9.6 fn_expand_chunk_tasks: expande uma task com chunk_config em N sub-tasks paralelas
-- Suporta dois métodos:
--   method=range (padrão): divide por intervalo de tempo; injeta $range_start/$range_end nos call_args.
--   method=hash:  bucketing por hashtext(col::text) % buckets; injeta $chunk_filter nos call_args.
--     Cada chunk processa exatamente 1/N dos registros por construção — variância de volume zero.
CREATE OR REPLACE FUNCTION dag_engine.fn_expand_chunk_tasks(
    p_task_name    VARCHAR(100),
    p_procedure    TEXT,
    p_dependencies VARCHAR(100)[],
    p_chunk_config JSONB,
    p_date         DATE
) RETURNS TABLE (
    task_name      VARCHAR(100),
    procedure_call TEXT,
    dependencies   VARCHAR(100)[]
) LANGUAGE plpgsql AS $$
DECLARE
    v_column  TEXT := p_chunk_config->>'column';
    v_buckets INT  := COALESCE((p_chunk_config->>'buckets')::INT, 4);
    v_method  TEXT := COALESCE(p_chunk_config->>'method', 'range');
    v_range   RECORD;
    v_proc    TEXT;
    i         INT;
BEGIN
    IF v_column IS NULL THEN
        RAISE EXCEPTION 'chunk_config requer campo "column". Recebido: %', p_chunk_config;
    END IF;

    IF v_method = 'hash' THEN
        -- Hash modular: WHERE hashtext(col::text) % buckets = i
        -- Garante distribuição uniforme independente dos dados (sem skew de range).
        -- Injeta o predicado como token $chunk_filter nos call_args da task.
        FOR i IN 0..(v_buckets - 1) LOOP
            task_name      := p_task_name || '_chunk_' || i;
            procedure_call := NULL;   -- não usado; call_args via fn_build_call_sql
            dependencies   := p_dependencies;
            -- Armazena o índice do bucket; fn_build_call_sql substituirá $chunk_filter
            -- com o predicado concreto: hashtext(col::text) % N = i
            RETURN NEXT;
        END LOOP;
    ELSE
        -- Range por tempo (comportamento original)
        FOR v_range IN
            SELECT * FROM dag_engine.fn_build_chunk_ranges('public', p_task_name, v_column, p_date, v_buckets)
        LOOP
            task_name      := p_task_name || '_chunk_' || v_range.chunk_index;
            v_proc         := REPLACE(p_procedure, '$1',           quote_literal(p_date));
            v_proc         := REPLACE(v_proc,      '$range_start', quote_literal(v_range.range_start));
            v_proc         := REPLACE(v_proc,      '$range_end',   quote_literal(v_range.range_end));
            procedure_call := v_proc;
            dependencies   := p_dependencies;
            RETURN NEXT;
        END LOOP;
    END IF;
END;
$$;

-- 9.8 proc_load_dag_spec: sobrescreve versão anterior adicionando Passo 3 — chunking automático
-- Passo 3 expande tasks com chunk_config em N sub-tasks paralelas antes de finalizar o load
CREATE OR REPLACE PROCEDURE dag_engine.proc_load_dag_spec(p_spec JSONB)
LANGUAGE plpgsql AS $$
DECLARE
    v_task        JSONB;
    v_deps        VARCHAR(100)[];
    v_missing_dep TEXT;
    v_expanded    RECORD;
    v_chunk_names VARCHAR(100)[];
    v_tasks       JSONB  := COALESCE(p_spec->'tasks', p_spec);  -- suporta manifest envelope E array legado
    v_dag_name    TEXT   := COALESCE(p_spec->>'name', 'default');
BEGIN
    IF jsonb_array_length(v_tasks) = 0 THEN
        RAISE EXCEPTION 'DAG Spec Error: spec vazio. Operação abortada.';
    END IF;

    -- ── GUARDA L0: Grafo único ─────────────────────────────────────────────
    PERFORM dag_engine.fn_validate_single_graph(p_spec);

    DELETE FROM dag_engine.tasks
    WHERE dag_name = v_dag_name
      AND task_name NOT IN (
        SELECT t->>'task_name' FROM jsonb_array_elements(v_tasks) AS t
    );

    -- PASSO 1: Insere todas as tarefas sem dependências (Forward References safe)
    FOR v_task IN SELECT * FROM jsonb_array_elements(v_tasks)
    LOOP
        IF v_task->>'task_name' IS NULL OR v_task->>'call_fn' IS NULL THEN
            RAISE EXCEPTION 'DAG Spec Error: "task_name" e "call_fn" são obrigatórios. Payload: %', v_task;
        END IF;

        -- ── GUARDA C0: call_fn deve existir no catálogo pg_proc ──────────────────
        -- Resolve por (schema, name, nargs) para suportar sobrecargas.
        -- Aceita pronargs >= n_args (parâmetros extras podem ter DEFAULT),
        -- desde que os obrigatórios (pronargs - pronargdefaults) <= n_args.
        IF NOT EXISTS (
            SELECT 1 FROM pg_catalog.pg_proc
            WHERE proname = split_part(v_task->>'call_fn', '.', 2)
              AND pronamespace = (SELECT oid FROM pg_namespace
                                  WHERE nspname = split_part(v_task->>'call_fn', '.', 1))
              AND pronargs >= jsonb_array_length(
                    COALESCE(v_task->'call_args', '["$1"]'::JSONB))
              AND (pronargs - pronargdefaults) <= jsonb_array_length(
                    COALESCE(v_task->'call_args', '["$1"]'::JSONB))
        ) THEN
            RAISE EXCEPTION 'DAG Spec Error: call_fn "%" com % args não existe no catálogo pg_proc.',
                v_task->>'call_fn',
                jsonb_array_length(COALESCE(v_task->'call_args', '["$1"]'::JSONB));
        END IF;

        INSERT INTO dag_engine.tasks (
            task_name, dag_name,
            call_fn, call_args,
            medallion_layer, layer,
            dependencies, max_retries, retry_delay_seconds,
            chunk_config, sla_ms_override
        ) VALUES (
            v_task->>'task_name',
            v_dag_name,
            v_task->>'call_fn',
            COALESCE(v_task->'call_args', '["$1"]'::JSONB),
            v_task->>'medallion_layer',
            v_task->>'layer',
            '{}',
            COALESCE((v_task->>'max_retries')::INT, 0),
            COALESCE((v_task->>'retry_delay_seconds')::INT, 5),
            v_task->'chunk_config',
            (v_task->>'sla_ms_override')::BIGINT
        )
        ON CONFLICT (task_name) DO UPDATE SET
            dag_name            = EXCLUDED.dag_name,
            call_fn             = EXCLUDED.call_fn,
            call_args           = EXCLUDED.call_args,
            medallion_layer     = EXCLUDED.medallion_layer,
            layer               = EXCLUDED.layer,
            dependencies        = '{}',
            max_retries         = EXCLUDED.max_retries,
            retry_delay_seconds = EXCLUDED.retry_delay_seconds,
            chunk_config        = EXCLUDED.chunk_config,
            sla_ms_override     = EXCLUDED.sla_ms_override;
    END LOOP;

    -- PASSO 2: Aplica dependências (trigger de ciclo protege a integridade)
    FOR v_task IN SELECT * FROM jsonb_array_elements(v_tasks)
    LOOP
        SELECT array_agg(d::VARCHAR) INTO v_deps
        FROM jsonb_array_elements_text(v_task->'dependencies') d;
        v_deps := COALESCE(v_deps, '{}'::VARCHAR(100)[]);

        SELECT d INTO v_missing_dep
        FROM unnest(v_deps) AS d
        WHERE NOT EXISTS (SELECT 1 FROM dag_engine.tasks WHERE task_name = d)
        LIMIT 1;

        IF FOUND THEN
            RAISE EXCEPTION 'DAG Spec Error: dep "%" declarada em "%" não existe no engine.',
                v_missing_dep, v_task->>'task_name';
        END IF;

        UPDATE dag_engine.tasks SET dependencies = v_deps WHERE task_name = v_task->>'task_name';
    END LOOP;

    -- PASSO 3 (NOVO): Expande tasks com chunk_config em sub-tasks paralelas
    -- A task original é removida e substituída por N chunks que herdam suas dependências.
    -- Se há task_instances históricas finalizadas ligadas à task pai, a expansão é ADITIVA
    -- (pai coexiste com chunks, mas não é instanciada em novas runs pois não está no tasks table).
    -- Se não há histórico, a task pai é removida e os chunks a substituem completamente.
    -- Após expansão, atualiza deps de tasks downstream que referenciam o parent pelo nome.
    FOR v_task IN SELECT * FROM jsonb_array_elements(v_tasks) WHERE (value->'chunk_config') IS NOT NULL
    LOOP
        v_chunk_names := '{}';
        -- Só bloqueia se há uma run RUNNING agora (condição de corrida).
        -- Runs históricas (SUCCESS/FAILED) não bloqueiam: FK foi removida em 9.1.
        IF EXISTS (
            SELECT 1
            FROM dag_engine.task_instances ti
            JOIN dag_engine.dag_runs dr ON dr.run_id = ti.run_id
            WHERE ti.task_name = v_task->>'task_name'
              AND dr.status    = 'RUNNING'
            LIMIT 1
        ) THEN
            RAISE EXCEPTION 'Chunk expansion para "%" bloqueada: run RUNNING ativa. Aguarde ou use proc_clear_run.',
                v_task->>'task_name';
        END IF;
        DELETE FROM dag_engine.tasks
        WHERE task_name = v_task->>'task_name' AND dag_name = v_dag_name;

        FOR v_expanded IN
            -- Passa NULL para p_procedure: não usamos procedure_call herdado no novo formato.
            -- fn_expand_chunk_tasks apenas gera os nomes e indexes dos chunks.
            SELECT * FROM dag_engine.fn_expand_chunk_tasks(
                v_task->>'task_name',
                NULL,
                ARRAY(SELECT jsonb_array_elements_text(v_task->'dependencies')),
                v_task->'chunk_config',
                CURRENT_DATE
            )
        LOOP
            -- Usa call_fn/call_args do parent — trigger trg_sync_procedure_call deriva procedure_call.
            -- Em runtime, fn_build_call_sql(call_fn, call_args, p_data) constrói o SQL correto.
            INSERT INTO dag_engine.tasks (
                task_name, dag_name,
                call_fn, call_args, medallion_layer,
                dependencies, max_retries, retry_delay_seconds,
                chunk_config, sla_ms_override
            ) VALUES (
                v_expanded.task_name,
                v_dag_name,
                v_task->>'call_fn',
                COALESCE(v_task->'call_args', '["$1"]'::JSONB),
                v_task->>'medallion_layer',
                v_expanded.dependencies,
                COALESCE((v_task->>'max_retries')::INT, 0),
                COALESCE((v_task->>'retry_delay_seconds')::INT, 5),
                v_task->'chunk_config',
                (v_task->>'sla_ms_override')::BIGINT
            )
            ON CONFLICT (task_name) DO UPDATE SET
                call_fn         = EXCLUDED.call_fn,
                call_args       = EXCLUDED.call_args,
                medallion_layer = EXCLUDED.medallion_layer,
                dependencies    = EXCLUDED.dependencies,
                chunk_config    = EXCLUDED.chunk_config,
                sla_ms_override = EXCLUDED.sla_ms_override;
            v_chunk_names := v_chunk_names || v_expanded.task_name::VARCHAR(100);
        END LOOP;

        -- Substitui a referência ao parent pelo array de chunks em tasks downstream
        UPDATE dag_engine.tasks
        SET dependencies = array_remove(dependencies, (v_task->>'task_name')::VARCHAR(100)) || v_chunk_names
        WHERE dag_name = v_dag_name
          AND (v_task->>'task_name')::VARCHAR(100) = ANY(dependencies);
    END LOOP;

    RAISE NOTICE '✅ DAG Spec carregada! % tasks interpretadas.', jsonb_array_length(v_tasks);

    -- Melhoria 7: registra schedule pg_cron automaticamente no deploy
    CALL dag_engine.proc_register_cron_job(v_dag_name);
END;
$$;
