-- ==============================================================================
-- pg_conduit engine — 10_async_workers
-- ==============================================================================
-- Colunas de rastreio assíncrono, async_workers, fn_bgw_task, topologia executável
-- de um spec (fn_spec_task_rows, com chunking) e proc_load_dag_spec.
-- ==============================================================================

-- ==============================================================================
-- 9. BACKLOG: ASYNC EXECUTION (Non-Blocking dblink Dispatch + Chunking Temporal)
-- ==============================================================================
-- Execução paralela sem infraestrutura externa:
--   - dispatch fire-and-forget via dblink_send_query (proc_dispatch_task); cada task
--     roda numa sessão própria e fn_bgw_task grava o resultado. Sem conexão dblink
--     disponível, a task roda de forma síncrona (worker_conn = 'SYNC_FALLBACK');
--   - chunking: tasks com chunk_config são expandidas em sub-tasks paralelas.
-- ==============================================================================

-- 9.1 Colunas de rastreio assíncrono em task_instances
ALTER TABLE dag_engine.task_instances
    ADD COLUMN IF NOT EXISTS worker_conn TEXT,          -- nome da conexão dblink ativa (legado)
    ADD COLUMN IF NOT EXISTS bgw_pid     INT,           -- legado (não usado pelo dispatch via dblink)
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
-- Task num executor remoto (#77): a conexão é do executor, e a coleta lê o resultado
-- dela (o executor não tem as tabelas de estado). remote_mode: 'helper' (a chamada
-- passa por conduit_executor.run_task, que devolve {"rows": n}), 'plain_rows' (função
-- que devolve um inteiro: ele é o volume) ou 'plain' (procedure ou outra função).
ALTER TABLE dag_engine.async_workers
    ADD COLUMN IF NOT EXISTS executor    TEXT,
    ADD COLUMN IF NOT EXISTS remote_mode TEXT;
-- Backend da task no executor (#88): pid e início da sessão de lá (pg_stat_activity),
-- lidos no despacho. Num failover do coordenador, conduit.recover_runs cancela esse
-- backend antes de reenviar a task (fn_cancel_remote_tasks); o início da sessão evita
-- cancelar outro backend que tenha herdado o pid.
ALTER TABLE dag_engine.async_workers
    ADD COLUMN IF NOT EXISTS remote_pid           INT,
    ADD COLUMN IF NOT EXISTS remote_backend_start TIMESTAMPTZ;

-- 9.3.0 Executores remotos (#77): servidores onde tasks com "executor" rodam. O
-- coordenador abre a conexão com o DSN registrado (conduit.set_executor), chama a
-- rotina lá e grava o resultado pela própria conexão. O nome entra no nome da conexão
-- do pool (dag_pool_<run>_<n>@<executor>) e na linhagem ("<executor>:schema.tabela").
CREATE TABLE IF NOT EXISTS dag_engine.executors (
    name       TEXT PRIMARY KEY CHECK (name ~ '^[a-z_][a-z0-9_]*$'),
    dsn        TEXT NOT NULL,
    created_at TIMESTAMP NOT NULL DEFAULT clock_timestamp(),
    updated_at TIMESTAMP NOT NULL DEFAULT clock_timestamp()
);
-- (dag_engine.tasks.executor e task_instances.executor: engine/01 e engine/02)

-- 9.3.0.0 Aridade de rotinas remotas (#88): call_args de uma task remota que não os
-- declara, resolvidos no catálogo do executor pelo deploy (fn_refresh_remote_arity) com a
-- regra local (fn_default_call_args). A normalização do spec lê daqui, sem consultar o
-- executor: o resultado não muda com o executor fora do ar (fica o último conhecido, ou
-- ["$1"] se nunca foi lido).
CREATE TABLE IF NOT EXISTS dag_engine.executor_routines (
    executor   TEXT NOT NULL REFERENCES dag_engine.executors (name) ON DELETE CASCADE,
    call_fn    TEXT NOT NULL,
    call_args  JSONB NOT NULL,
    checked_at TIMESTAMP NOT NULL DEFAULT clock_timestamp(),
    PRIMARY KEY (executor, call_fn)
);

-- 9.3.0.1 Remotos (#79): outras instalações do pg_conduit, alvo de {"trigger": "dag",
-- "remote": "<nome>"} e fonte de conduit.federated_runs. pg_conduit_version: extversion
-- do remoto no registro (NULL se instalado por script).
CREATE TABLE IF NOT EXISTS dag_engine.remotes (
    name               TEXT PRIMARY KEY CHECK (name ~ '^[a-z_][a-z0-9_]*$'),
    dsn                TEXT NOT NULL,
    pg_conduit_version TEXT,
    created_at         TIMESTAMP NOT NULL DEFAULT clock_timestamp(),
    updated_at         TIMESTAMP NOT NULL DEFAULT clock_timestamp()
);

-- Runs disparadas em remotos (#79): o vínculo da task do orquestrador com a run filha
-- no outro cluster (a forma remota de parent_run_id). Gravada por uma conexão própria
-- (fn_note_remote_child): sobrevive ao rollback da tentativa que falha.
CREATE TABLE IF NOT EXISTS dag_engine.remote_child_runs (
    parent_run_id INT  NOT NULL REFERENCES dag_engine.dag_runs(run_id) ON DELETE CASCADE,
    task_name     VARCHAR(100) NOT NULL,
    remote        TEXT NOT NULL,
    dag_name      TEXT NOT NULL,
    run_date      DATE NOT NULL,
    remote_run_id INT,
    status        TEXT NOT NULL,
    first_error   TEXT,
    started_at    TIMESTAMP NOT NULL DEFAULT clock_timestamp(),
    finished_at   TIMESTAMP,
    PRIMARY KEY (parent_run_id, task_name)
);

-- 9.3.1 fn_relax_commit (#54): commits intermediários da run sem esperar o fsync.
-- Cada task faz três commits (despacho, resultado no worker, coleta); com fsync de
-- ~10 ms eles dominavam o custo de uma task curta. O commit que fecha a run (status
-- final) continua síncrono e, como o WAL é sequencial, torna duráveis todos os
-- anteriores: uma run concluída está inteira em disco. Numa queda no meio da run,
-- os últimos commits podem se perder junto com ela (que fica RUNNING e é refeita com
-- clear_run). dag_engine.synchronous_task_commit = on mantém cada commit síncrono.
CREATE OR REPLACE FUNCTION dag_engine.fn_relax_commit()
RETURNS VOID LANGUAGE sql AS $$
    SELECT set_config('synchronous_commit', 'off', true)
    WHERE COALESCE(NULLIF(current_setting('dag_engine.synchronous_task_commit', true), ''), 'off')
          NOT IN ('on', 'true', '1');
$$;

-- fn_run_schedule: o schedule que vale para uma run: o da versão que ela executa ou,
-- num DAG sem schedule (filho de um DAG de DAGs), o do orquestrador que o disparou
-- (parent_run_id, subindo enquanto não houver schedule). NULL sem schedule em nenhum
-- nível. conduit.prev_run_date e o contexto da task (fn_task_context) o usam.
CREATE OR REPLACE FUNCTION dag_engine.fn_run_schedule(p_run_id INT)
RETURNS TEXT LANGUAGE plpgsql STABLE AS $$
DECLARE
    v_schedule TEXT;
BEGIN
    WITH RECURSIVE chain AS (
        SELECT r.run_id, r.parent_run_id, v.spec->>'schedule' AS schedule, 1 AS depth
        FROM dag_engine.dag_runs r
        LEFT JOIN dag_engine.dag_versions v ON v.version_id = r.version_id
        WHERE r.run_id = p_run_id
        UNION ALL
        SELECT r.run_id, r.parent_run_id, v.spec->>'schedule', c.depth + 1
        FROM chain c
        JOIN dag_engine.dag_runs r ON r.run_id = c.parent_run_id
        LEFT JOIN dag_engine.dag_versions v ON v.version_id = r.version_id
        WHERE c.schedule IS NULL AND c.depth < 32
    )
    SELECT schedule INTO v_schedule FROM chain WHERE schedule IS NOT NULL ORDER BY depth LIMIT 1;
    RETURN v_schedule;
END;
$$;

-- 9.4 Contexto e desfecho de uma task, comuns à execução local e à remota (#77)
-- fn_task_context: as configurações de sessão que a task enxerga (conduit.run_id,
-- conduit.run_date, conduit.prev_run_date, conduit.dag_name, conduit.in_chunk,
-- conduit.chunk_window, conduit.report_rows). fn_bgw_task as aplica na sessão do worker; num executor
-- remoto, conduit_executor.run_task as recebe prontas, porque lá não há dag_runs.
CREATE OR REPLACE FUNCTION dag_engine.fn_task_context(p_run_id INT, p_task_name TEXT)
RETURNS JSONB LANGUAGE sql STABLE AS $$
    SELECT jsonb_build_object(
        'conduit.current_run_id',     ti.run_id::TEXT,
        'conduit.current_task',       ti.task_name::TEXT,
        'conduit.current_run_date',   r.run_date::TEXT,
        'conduit.current_dag_name',   COALESCE(r.dag_name::TEXT, ''),
        -- conduit.prev_run_date (#88): calculado aqui, onde estão as versões e as runs
        -- pai; o schedule vai junto para prev_run_date(d) com outra data
        'conduit.current_schedule',   COALESCE(s.schedule, ''),
        'conduit.prev_run_date',      dag_engine.fn_prev_scheduled_date(s.schedule, r.run_date)::TEXT,
        'conduit.rows_processed',     '',      -- acumulado por conduit.report_rows
        -- Chunk corrente (conduit.in_chunk, conduit.chunk_window), da topologia fixada na run
        'conduit.chunk_index',        COALESCE(ti.chunk_index::TEXT, ''),
        'conduit.chunk_buckets',      COALESCE(ti.chunk_config->>'buckets', ''),
        'conduit.chunk_method',       COALESCE(ti.chunk_config->>'method', ''),
        -- Só em chunk hash (#78): conduit.in_chunk lê estas, sem CASE (ver o comentário dela)
        'conduit.chunk_hash_buckets', CASE WHEN ti.chunk_config->>'method' = 'hash'
                                           THEN COALESCE(ti.chunk_config->>'buckets', '') ELSE '' END,
        'conduit.chunk_hash_index',   CASE WHEN ti.chunk_config->>'method' = 'hash'
                                           THEN COALESCE(ti.chunk_index::TEXT, '') ELSE '' END)
    FROM dag_engine.task_instances ti
    JOIN dag_engine.dag_runs r ON r.run_id = ti.run_id
    CROSS JOIN LATERAL (SELECT dag_engine.fn_run_schedule(ti.run_id) AS schedule) s
    WHERE ti.run_id = p_run_id AND ti.task_name = p_task_name;
$$;

-- fn_task_succeeded: SUCCESS com o volume (NULL mantém o que a task gravou na coluna)
CREATE OR REPLACE FUNCTION dag_engine.fn_task_succeeded(p_run_id INT, p_task_name TEXT, p_rows BIGINT)
RETURNS VOID LANGUAGE sql AS $$
    UPDATE dag_engine.task_instances
    SET status         = 'SUCCESS',
        end_ts         = clock_timestamp(),
        duration_ms    = EXTRACT(EPOCH FROM (clock_timestamp() - start_ts)) * 1000,
        rows_processed = COALESCE(p_rows, rows_processed),
        bgw_pid        = NULL
    WHERE run_id = p_run_id AND task_name = p_task_name;
$$;

-- fn_task_failed: falha de uma tentativa. Com tentativas sobrando, volta a PENDING
-- com o atraso do retry; sem, FAILED e UPSTREAM_FAILED nas dependentes. Retries e
-- cascata vêm da topologia fixada na run (task_instances), não de dag_engine.tasks:
-- um deploy no meio da run não muda o que ela executa.
CREATE OR REPLACE FUNCTION dag_engine.fn_task_failed(p_run_id INT, p_task_name TEXT, p_error TEXT)
RETURNS VOID LANGUAGE plpgsql AS $$
DECLARE
    v_cur_att     INT;
    v_retry_delay INT;
    v_max_retries INT;
BEGIN
    SELECT ti.attempt, COALESCE(ti.retry_delay_seconds, 5), COALESCE(ti.max_retries, 0)
    INTO v_cur_att, v_retry_delay, v_max_retries
    FROM dag_engine.task_instances ti
    WHERE ti.run_id = p_run_id AND ti.task_name = p_task_name;

    IF v_cur_att < v_max_retries + 1 THEN
        UPDATE dag_engine.task_instances
        SET status         = 'PENDING',
            attempt        = attempt + 1,
            bgw_pid        = NULL,
            retry_after_ts = clock_timestamp() + (v_retry_delay * (v_cur_att + 1)) * INTERVAL '1 second',
            error_text     = 'Retry | Último erro: ' || p_error
        WHERE run_id = p_run_id AND task_name = p_task_name;
        RETURN;
    END IF;

    UPDATE dag_engine.task_instances
    SET status      = 'FAILED',
        end_ts      = clock_timestamp(),
        error_text  = p_error,
        bgw_pid     = NULL,
        duration_ms = EXTRACT(EPOCH FROM (clock_timestamp() - start_ts)) * 1000
    WHERE run_id = p_run_id AND task_name = p_task_name;

    WITH RECURSIVE fail_cascade AS (
        SELECT t.task_name, 1 AS depth FROM dag_engine.task_instances t
        WHERE t.run_id = p_run_id AND p_task_name = ANY(t.dependencies)
        UNION ALL
        SELECT t.task_name, fc.depth + 1 FROM dag_engine.task_instances t
        JOIN fail_cascade fc ON fc.task_name = ANY(t.dependencies)
        WHERE t.run_id = p_run_id AND fc.depth < 100
    )
    UPDATE dag_engine.task_instances
    SET status     = 'UPSTREAM_FAILED',
        end_ts     = clock_timestamp(),
        error_text = 'Propagado de: ' || p_task_name
    WHERE run_id = p_run_id
      AND task_name IN (SELECT task_name FROM fail_cascade)
      AND status = 'PENDING';
END;
$$;

-- 9.4.1 fn_bgw_task: wrapper executado na sessão do worker (dblink) ou inline (fallback síncrono)
-- Executa o SQL e grava o desfecho (fn_task_succeeded / fn_task_failed).
-- Volume (task_instances.rows_processed), na ordem de precedência:
--   1. o total informado pela task com conduit.report_rows(n);
--   2. o retorno da task, quando ela é uma função que retorna smallint/integer/bigint;
--   3. o valor que a própria task gravou na coluna (mantido).
-- Tentativas que falham não contam: o EXCEPTION desfaz também a configuração local.
CREATE OR REPLACE FUNCTION dag_engine.fn_bgw_task(
    p_run_id    INT,
    p_task_name VARCHAR(100),
    p_sql       TEXT
) RETURNS VOID LANGUAGE plpgsql AS $$
DECLARE
    v_err      TEXT;
    v_ret_type TEXT;
    v_ret      TEXT;
    v_rows     BIGINT;
    v_state    TEXT;
    v_detail   TEXT;
BEGIN
    -- Contexto da run visível para a task (conduit.trigger_dag liga a run filha a ela)
    PERFORM dag_engine.fn_relax_commit();
    PERFORM set_config(c.key, c.value, true)
    FROM jsonb_each_text(dag_engine.fn_task_context(p_run_id, p_task_name)) c;
    IF p_sql LIKE 'SELECT %' THEN
        -- Função: o tipo do retorno decide se ele é uma contagem de linhas
        EXECUTE format('SELECT pg_typeof(r)::TEXT, r::TEXT FROM (%s) AS q(r)', p_sql)
        INTO v_ret_type, v_ret;
    ELSE
        EXECUTE p_sql;
    END IF;
    v_rows := COALESCE(
        NULLIF(current_setting('conduit.rows_processed', true), '')::BIGINT,
        CASE WHEN v_ret_type IN ('smallint', 'integer', 'bigint') THEN v_ret::BIGINT END);

    PERFORM dag_engine.fn_task_succeeded(p_run_id, p_task_name, v_rows);
    -- async_workers pertence ao coordenador (proc_run_dag): ele drena o resultado,
    -- desconecta e só então remove a linha. O worker não a apaga.

EXCEPTION WHEN OTHERS THEN
    v_err := SQLERRM;
    PERFORM dag_engine.fn_relax_commit();   -- o rollback do bloco desfez o SET LOCAL acima
    -- Task-portão de contrato violado (engine/14): os resultados vêm no DETAIL e são
    -- gravados aqui, depois que o EXCEPTION desfez a tentativa
    GET STACKED DIAGNOSTICS v_state = RETURNED_SQLSTATE, v_detail = PG_EXCEPTION_DETAIL;
    IF v_state = 'PFC01' THEN
        PERFORM dag_engine.fn_record_contract_results(p_run_id, p_task_name,
            v_detail::JSONB->>'table', v_detail::JSONB->'results');
    END IF;
    PERFORM dag_engine.fn_task_failed(p_run_id, p_task_name, v_err);
END;
$$;

-- fn_exec_task (wrapper legado) foi removida: não era usada pelo motor.
DROP FUNCTION IF EXISTS dag_engine.fn_exec_task(TEXT);

-- 9.5 fn_spec_task_rows: topologia executável de um spec — as linhas de task que o
-- deploy grava em dag_engine.tasks e que cada run fixa em task_instances. Lê o spec
-- normalizado (fn_normalize_spec), com as tasks-portão de contracts (fn_tasks_with_contracts),
-- e expande chunk_config em N sub-tasks "<task>_chunk_<i>"
-- (mesmos call_fn/call_args/chunk_config; o índice sai do sufixo em fn_build_call_sql);
-- uma dependência de uma task particionada vira dependência de todos os seus chunks.
-- Única expansão do motor: deploy e run produzem a mesma topologia para o mesmo spec.
DROP FUNCTION IF EXISTS dag_engine.fn_expand_chunk_tasks(VARCHAR, TEXT, VARCHAR[], JSONB, DATE);
DROP FUNCTION IF EXISTS dag_engine.fn_build_chunk_ranges(TEXT, TEXT, TEXT, DATE, INT);
-- Sem a coluna medallion_layer (sinônimo de layer no spec normalizado): o tipo de
-- retorno mudou, então a função é recriada.
DROP FUNCTION IF EXISTS dag_engine.fn_spec_task_rows(JSONB);
CREATE OR REPLACE FUNCTION dag_engine.fn_spec_task_rows(p_spec JSONB)
RETURNS TABLE (
    task_order          INT,
    task_name           VARCHAR(100),
    call_fn             TEXT,
    call_args           JSONB,
    dependencies        VARCHAR(100)[],
    chunk_config        JSONB,
    max_retries         INT,
    retry_delay_seconds INT,
    layer               TEXT,
    sla_ms_override     BIGINT,
    parent_task         VARCHAR(100),
    chunk_index         INT,
    executor            TEXT
) LANGUAGE sql STABLE ROWS 20
-- jit = off: inlined na consulta que a chama, as estimativas das funções JSONB passavam do
-- jit_above_cost e o JIT compilava a consulta a cada run e a cada deploy (~300 ms, contra
-- < 1 ms sem JIT; issue #45). O SET também impede o inlining: a função roda como function
-- scan, com o próprio plano. ROWS 20: estimativa realista para o tamanho de um DAG.
SET jit = off
AS $$
    WITH normalized AS (
        SELECT dag_engine.fn_normalize_spec(p_spec) AS s
    ),
    spec_tasks AS (
        SELECT x.o, x.e
        FROM normalized n, jsonb_array_elements(dag_engine.fn_tasks_with_contracts(n.s)) WITH ORDINALITY AS x(e, o)
    ),
    expanded AS (
        SELECT st.o, st.e,
               CASE WHEN st.e ? 'chunk_config' THEN i END AS chunk_index
        FROM spec_tasks st
        CROSS JOIN LATERAL generate_series(
            0, CASE WHEN st.e ? 'chunk_config' THEN (st.e->'chunk_config'->>'buckets')::INT - 1 ELSE 0 END) AS i
    ),
    named AS (
        SELECT x.*,
               (x.e->>'task_name') || COALESCE('_chunk_' || x.chunk_index, '') AS name
        FROM expanded x
    ),
    chunk_names AS (
        SELECT e->>'task_name' AS parent, array_agg(name ORDER BY chunk_index) AS names
        FROM named WHERE chunk_index IS NOT NULL
        GROUP BY e->>'task_name'
    )
    SELECT
        (ROW_NUMBER() OVER (ORDER BY n.o, n.chunk_index))::INT,
        n.name::VARCHAR(100),
        n.e->>'call_fn',
        n.e->'call_args',
        ARRAY(SELECT u.dep::VARCHAR(100)
              FROM jsonb_array_elements_text(n.e->'dependencies') WITH ORDINALITY AS d(dep, k)
              CROSS JOIN LATERAL unnest(COALESCE((SELECT c.names FROM chunk_names c WHERE c.parent = d.dep),
                                                 ARRAY[d.dep])) WITH ORDINALITY AS u(dep, j)
              ORDER BY d.k, u.j),
        n.e->'chunk_config',
        (n.e->>'max_retries')::INT,
        (n.e->>'retry_delay_seconds')::INT,
        n.e->>'layer',
        (n.e->>'sla_ms_override')::BIGINT,
        CASE WHEN n.chunk_index IS NOT NULL THEN (n.e->>'task_name')::VARCHAR(100) END,
        n.chunk_index,
        n.e->>'executor'
    FROM named n
    ORDER BY n.o, n.chunk_index;
$$;

-- Migração da dim_task versionada (#67), aqui porque precisa de fn_spec_task_rows: grava
-- a topologia de cada versão, aponta as execuções antigas para a linha da versão da run
-- e apaga as linhas sem versão que ficaram sem uso.
DO $$
BEGIN
    IF EXISTS (SELECT 1 FROM dag_medallion.dim_task WHERE version_id IS NULL) THEN
        CALL dag_medallion.proc_upsert_dim_task();
        UPDATE dag_medallion.fato_task_exec f SET task_sk = d.task_sk
        FROM dag_engine.dag_runs r, dag_medallion.dim_task d
        WHERE r.run_id = f.run_id AND d.version_id = r.version_id AND d.task_name = f.task_name;
        DELETE FROM dag_medallion.dim_task d
        WHERE d.version_id IS NULL
          AND NOT EXISTS (SELECT 1 FROM dag_medallion.fato_task_exec f WHERE f.task_sk = d.task_sk);
    END IF;
END $$;

-- 9.8 proc_load_dag_spec: grava em dag_engine.tasks a topologia da versão ativa
-- (fn_spec_task_rows: chunks expandidos). dag_engine.tasks é só a vista da versão ativa
-- (diagramas, telemetria, validação entre DAGs): as runs executam a topologia que fixam
-- em task_instances a partir do spec da própria versão, então gravar aqui durante uma
-- run em andamento não a afeta.
CREATE OR REPLACE PROCEDURE dag_engine.proc_load_dag_spec(p_spec JSONB)
LANGUAGE plpgsql AS $$
DECLARE
    v_tasks       JSONB;
    v_dag_name    TEXT   := COALESCE(p_spec->>'name', 'default');
BEGIN
    -- Spec normalizado: atalho "trigger" expandido e defaults explícitos (fn_normalize_spec).
    -- Suporta manifest envelope E array legado.
    p_spec  := dag_engine.fn_normalize_spec(p_spec);
    v_tasks := COALESCE(p_spec->'tasks', p_spec);

    IF jsonb_array_length(v_tasks) = 0 THEN
        RAISE EXCEPTION 'DAG Spec Error: spec vazio. Operação abortada.';
    END IF;

    -- ── GUARDA L0: spec válido (dependências, chunking, nomes, grafo único) ──
    PERFORM dag_engine.fn_validate_spec(p_spec, FALSE);

    DELETE FROM dag_engine.tasks
    WHERE dag_name = v_dag_name
      AND task_name NOT IN (SELECT r.task_name FROM dag_engine.fn_spec_task_rows(p_spec) r);

    -- PASSO 1: tasks sem dependências (referências adiante são seguras)
    INSERT INTO dag_engine.tasks (
        task_name, dag_name,
        call_fn, call_args,
        medallion_layer, layer,
        dependencies, max_retries, retry_delay_seconds,
        chunk_config, sla_ms_override, executor
    )
    SELECT r.task_name, v_dag_name, r.call_fn, r.call_args, r.layer, r.layer,
           '{}', r.max_retries, r.retry_delay_seconds, r.chunk_config, r.sla_ms_override, r.executor
    FROM dag_engine.fn_spec_task_rows(p_spec) r
    ORDER BY r.task_order
    ON CONFLICT (dag_name, task_name) DO UPDATE SET
        call_fn             = EXCLUDED.call_fn,
        call_args           = EXCLUDED.call_args,
        medallion_layer     = EXCLUDED.medallion_layer,
        layer               = EXCLUDED.layer,
        dependencies        = '{}',
        max_retries         = EXCLUDED.max_retries,
        retry_delay_seconds = EXCLUDED.retry_delay_seconds,
        chunk_config        = EXCLUDED.chunk_config,
        sla_ms_override     = EXCLUDED.sla_ms_override,
        executor            = EXCLUDED.executor;

    -- PASSO 2: dependências (o trigger de ciclo protege a integridade)
    UPDATE dag_engine.tasks t SET dependencies = r.dependencies
    FROM dag_engine.fn_spec_task_rows(p_spec) r
    WHERE t.dag_name = v_dag_name AND t.task_name = r.task_name AND cardinality(r.dependencies) > 0;

    RAISE NOTICE '✅ DAG Spec carregada! % tasks interpretadas.', jsonb_array_length(v_tasks);

    -- Melhoria 7: registra schedule pg_cron automaticamente no deploy
    CALL dag_engine.proc_register_cron_job(v_dag_name);
END;
$$;
