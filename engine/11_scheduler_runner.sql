-- ==============================================================================
-- pg_conduit engine — 11_scheduler_runner
-- ==============================================================================
-- proc_register_cron_job, pool de conexões de worker, proc_dispatch_task (dblink), coleta de workers,
-- advisory locks, proc_run_dag (final), limpeza de órfãos, proc_clear_run, proc_reset_dag.
-- ==============================================================================

-- 8.4 proc_register_cron_job: sincroniza o job pg_cron com o schedule da versão ativa
-- Idempotente: remove o job anterior antes de recriar (redeploy seguro), inclusive
-- quando o schedule sai do manifest (o DAG deixa de ser agendado).
-- Requer pg_cron no shared_preload_libraries. Silencia graciosamente se não disponível.
CREATE OR REPLACE PROCEDURE dag_engine.proc_register_cron_job(p_dag_name TEXT)
LANGUAGE plpgsql AS $$
DECLARE
    v_schedule TEXT;
    v_job_name TEXT := 'dag_run_' || p_dag_name;
    v_sql      TEXT;
    v_removed  BOOLEAN := FALSE;
BEGIN
    -- Verifica se pg_cron está disponível
    IF NOT EXISTS (SELECT 1 FROM pg_catalog.pg_extension WHERE extname = 'pg_cron') THEN
        RAISE NOTICE '⚠️  pg_cron não disponível. Job "dag_run_%" não agendado.', p_dag_name;
        RETURN;
    END IF;

    SELECT schedule INTO v_schedule
    FROM dag_engine.dag_versions
    WHERE dag_name = p_dag_name AND is_active = TRUE;

    -- Remove o job anterior antes de olhar o schedule: sem isso, tirar o schedule
    -- num redeploy deixaria o job da versão anterior disparando.
    IF EXISTS (SELECT 1 FROM cron.job WHERE jobname = v_job_name) THEN
        PERFORM cron.unschedule(v_job_name);
        v_removed := TRUE;
    END IF;

    IF v_schedule IS NULL THEN
        IF v_removed THEN
            RAISE NOTICE '🗑️  DAG "%" sem schedule: job pg_cron "%" removido.', p_dag_name, v_job_name;
        ELSE
            RAISE NOTICE '⚠️  DAG "%" sem schedule definido. Job pg_cron não registrado.', p_dag_name;
        END IF;
        RETURN;
    END IF;

    -- Agenda: schedule do manifest é literalmente a cron expression
    -- Convenção D-1: passa CURRENT_DATE - 1 para processar o dia anterior.
    -- proc_scheduled_run (engine/13) só age no primário e no nó de controle (#102).
    v_sql := format('CALL dag_engine.proc_scheduled_run(%L, CURRENT_DATE - 1)', p_dag_name);

    PERFORM cron.schedule(v_job_name, v_schedule, v_sql);

    RAISE NOTICE '⏰ pg_cron job "%" registrado: %', v_job_name, v_schedule;
END;
$$;

-- ------------------------------------------------------------------------------
-- Origem da run (#91): dag_runs.trigger_source
-- ------------------------------------------------------------------------------
-- fn_trigger_source: a origem de uma run que está sendo criada. Vem do GUC de sessão
-- conduit.trigger_source, que cada ponto de entrada define (conduit.run, o job do
-- pg_cron, conduit.catchup, conduit.trigger_dag, conduit.recover_runs). Sem ele (chamada
-- direta a proc_run_dag): orchestrator se a run tem pai, catchup se é BACKFILL, manual
-- nos demais casos.
CREATE OR REPLACE FUNCTION dag_engine.fn_trigger_source(p_run_type TEXT)
RETURNS TEXT LANGUAGE plpgsql STABLE AS $$
DECLARE
    v_source TEXT := NULLIF(current_setting('conduit.trigger_source', true), '');
BEGIN
    IF v_source IS NOT NULL AND v_source NOT IN ('manual', 'cron', 'catchup', 'orchestrator', 'recovery') THEN
        RAISE EXCEPTION 'conduit.trigger_source "%" inválido', v_source
            USING HINT = 'Use manual, cron, catchup, orchestrator ou recovery.';
    END IF;
    RETURN COALESCE(v_source,
                    CASE WHEN NULLIF(current_setting('conduit.parent_run_id', true), '') IS NOT NULL THEN 'orchestrator'
                         WHEN p_run_type = 'BACKFILL' THEN 'catchup'
                         ELSE 'manual' END);
END;
$$;

-- fn_worker_dsn: DSN das sessões de worker (dispatch de tasks e conduit.trigger_dag).
-- Configurável: ALTER DATABASE ... SET dag_engine.worker_dsn = 'host=... dbname=... user=...';
-- Sem configuração, usa o socket Unix local (caminho explícito: a libpq no processo
-- servidor não usa o default de socket).
CREATE OR REPLACE FUNCTION dag_engine.fn_worker_dsn()
RETURNS TEXT LANGUAGE sql STABLE AS $$
    SELECT COALESCE(NULLIF(current_setting('dag_engine.worker_dsn', true), ''),
                    format('host=%s port=%s dbname=%s user=%s',
                           split_part(current_setting('unix_socket_directories'), ',', 1),
                           current_setting('port'), current_database(), current_user));
$$;

-- fn_executor_dsn (#77): DSN de um executor registrado (conduit.set_executor)
CREATE OR REPLACE FUNCTION dag_engine.fn_executor_dsn(p_executor TEXT)
RETURNS TEXT LANGUAGE plpgsql STABLE AS $$
DECLARE
    v_dsn TEXT;
BEGIN
    SELECT e.dsn INTO v_dsn FROM dag_engine.executors e WHERE e.name = p_executor;
    IF v_dsn IS NULL THEN
        RAISE EXCEPTION 'executor "%" não está registrado', p_executor
            USING HINT = 'Registre-o com conduit.set_executor(name, dsn); veja conduit.executors.';
    END IF;
    RETURN v_dsn;
END;
$$;

-- fn_remote_routine (#77): as rotinas "schema.nome" no catálogo do executor, como array
-- JSON (prokind, aridade, tipo do 1º parâmetro, retorno, corpo e definição), [] se não há nenhuma. Erro se o
-- executor não responde: o deploy o transforma em aviso.
CREATE OR REPLACE FUNCTION dag_engine.fn_remote_routine(p_executor TEXT, p_call_fn TEXT)
RETURNS JSONB LANGUAGE plpgsql AS $$
DECLARE
    v_out JSONB;
BEGIN
    SELECT r.j::JSONB INTO v_out
    FROM dblink(dag_engine.fn_executor_dsn(p_executor), format(
        $q$SELECT COALESCE(json_agg(json_build_object(
                   'kind', p.prokind, 'nargs', p.pronargs, 'ndefaults', p.pronargdefaults,
                   'returns', format_type(p.prorettype, NULL), 'src', p.prosrc,
                   'args', pg_get_function_arguments(p.oid),
                   'arg0', format_type(p.proargtypes[0], NULL),
                   'def', CASE WHEN p.prokind IN ('f', 'p') THEN pg_get_functiondef(p.oid) END)
                   ORDER BY p.oid), '[]')::TEXT
           FROM pg_catalog.pg_proc p
           WHERE p.proname = %L AND p.pronamespace = to_regnamespace(%L)$q$,
        split_part(p_call_fn, '.', 2), split_part(p_call_fn, '.', 1))) AS r(j TEXT);
    RETURN v_out;
END;
$$;

-- fn_refresh_remote_arity (#88): lê no executor as rotinas de uma task remota sem
-- call_args e grava em dag_engine.executor_routines os call_args pela regra local
-- (fn_default_call_args). Devolve as rotinas lidas; NULL se o executor não responde
-- (fica o valor anterior). Rotina inexistente não grava nada (o deploy a recusa). Numa
-- transação somente leitura (réplica, validate_spec num standby) só lê.
CREATE OR REPLACE FUNCTION dag_engine.fn_refresh_remote_arity(p_executor TEXT, p_call_fn TEXT)
RETURNS JSONB LANGUAGE plpgsql AS $$
DECLARE
    v_routines JSONB;
BEGIN
    BEGIN
        v_routines := dag_engine.fn_remote_routine(p_executor, p_call_fn);
    EXCEPTION WHEN OTHERS THEN
        RETURN NULL;
    END;
    IF jsonb_array_length(v_routines) > 0 AND NOT pg_is_in_recovery()
       AND current_setting('transaction_read_only') = 'off' THEN
        INSERT INTO dag_engine.executor_routines AS er (executor, call_fn, call_args)
        VALUES (p_executor, p_call_fn, dag_engine.fn_default_call_args(p_call_fn, p_executor, v_routines))
        ON CONFLICT (executor, call_fn) DO UPDATE
        SET call_args = EXCLUDED.call_args, checked_at = clock_timestamp();
    END IF;
    RETURN v_routines;
END;
$$;

-- fn_executor_pool_dsn (#88): o DSN de uma conexão do pool num executor, com as opções
-- de sessão de dag_engine.executor_conn_options (padrão: client_connection_check_interval
-- e tcp_keepalives_*). Assim o backend remoto percebe sozinho que o coordenador caiu: a
-- consulta em andamento é abortada na checagem seguinte da conexão (PostgreSQL 14+), em
-- vez de rodar até o fim. As opções entram no "options" da conexão (valor de sessão, que
-- o DISCARD ALL do pool preserva). DSN que já declara "options", ou em forma de URI,
-- fica como está; dag_engine.executor_conn_options = '' desliga.
CREATE OR REPLACE FUNCTION dag_engine.fn_executor_pool_dsn(p_executor TEXT)
RETURNS TEXT LANGUAGE plpgsql STABLE AS $$
DECLARE
    v_dsn  TEXT := dag_engine.fn_executor_dsn(p_executor);
    v_opts TEXT := COALESCE(current_setting('dag_engine.executor_conn_options', true),
                            '-c client_connection_check_interval=10s -c tcp_keepalives_idle=60 '
                            '-c tcp_keepalives_interval=10 -c tcp_keepalives_count=6');
BEGIN
    IF btrim(v_opts) = '' OR v_dsn ~* '(^|\s)options\s*=' OR v_dsn ~* '^postgres(ql)?://' THEN
        RETURN v_dsn;
    END IF;
    RETURN v_dsn || ' options=''' || replace(replace(v_opts, '\', '\\'), '''', '\''') || '''';
END;
$$;

-- 9.8 Pool de conexões de worker por run (#54)
-- Abrir uma conexão dblink custa dezenas de ms (backend novo, autenticação, caches
-- frios). Cada run mantém, na sessão do coordenador, conexões dag_pool_<run_id>_<n>:
-- uma task usa uma conexão ociosa da run ou abre outra, e a coleta a devolve ao pool
-- depois de DISCARD ALL (search_path, SETs de sessão, tabelas temporárias, locks e
-- planos preparados da task anterior não vazam para a seguinte). O pool cresce até o
-- paralelismo máximo da run e é fechado ao fim dela. Worker que estoura o timeout é
-- cancelado e desconectado, nunca devolvido.
-- Executor remoto (#77): as conexões dele são dag_pool_<run_id>_<n>@<executor>, abertas
-- com o DSN registrado (mais as opções de fn_executor_pool_dsn, #88), e só servem a
-- tasks do mesmo executor.
DROP FUNCTION IF EXISTS dag_engine.fn_pool_acquire(INT);
CREATE OR REPLACE FUNCTION dag_engine.fn_pool_acquire(p_run_id INT, p_executor TEXT DEFAULT NULL)
RETURNS TEXT LANGUAGE plpgsql AS $$
DECLARE
    v_prefix TEXT := 'dag_pool_' || p_run_id || '_';
    v_suffix TEXT := COALESCE('@' || p_executor, '');
    v_conn   TEXT;
BEGIN
    SELECT c INTO v_conn
    FROM unnest(COALESCE(dblink_get_connections(), '{}')) c
    WHERE c ~ ('^' || v_prefix || '[0-9]+' || v_suffix || '$')
      AND NOT EXISTS (SELECT 1 FROM dag_engine.async_workers aw WHERE aw.conn_name = c)
    ORDER BY c LIMIT 1;
    IF v_conn IS NULL THEN
        SELECT v_prefix || (COALESCE(max(split_part(substr(c, length(v_prefix) + 1), '@', 1)::INT), 0) + 1)
               || v_suffix
        INTO v_conn
        FROM unnest(COALESCE(dblink_get_connections(), '{}')) c
        WHERE starts_with(c, v_prefix);
        PERFORM dblink_connect(v_conn, CASE WHEN p_executor IS NULL THEN dag_engine.fn_worker_dsn()
                                            ELSE dag_engine.fn_executor_pool_dsn(p_executor) END);
    END IF;
    RETURN v_conn;
END;
$$;

-- Devolve ao pool a conexão de um worker coletado; se o reset falha, descarta a conexão
CREATE OR REPLACE FUNCTION dag_engine.fn_pool_release(p_conn TEXT)
RETURNS VOID LANGUAGE plpgsql AS $$
BEGIN
    BEGIN
        -- Drena o resultado da query (fn_bgw_task devolve uma coluna void) e o vazio que
        -- encerra o envio. Sem a lista de colunas, dblink_get_result falha ("function
        -- returning record called in context that cannot accept type record") e a
        -- conexão, ainda ocupada, não aceitaria o DISCARD ALL.
        PERFORM count(*) FROM dblink_get_result(p_conn, false) AS r(v TEXT);
        PERFORM count(*) FROM dblink_get_result(p_conn, false) AS r(v TEXT);
        PERFORM dblink_exec(p_conn, 'DISCARD ALL');
    EXCEPTION WHEN OTHERS THEN
        BEGIN PERFORM dblink_disconnect(p_conn); EXCEPTION WHEN OTHERS THEN NULL; END;
    END;
END;
$$;

-- Fecha as conexões do pool de uma run nesta sessão. Sem run: as de runs que não estão
-- mais RUNNING (sobras de uma run que abortou com erro nesta mesma sessão).
CREATE OR REPLACE FUNCTION dag_engine.fn_pool_close(p_run_id INT DEFAULT NULL)
RETURNS INT LANGUAGE plpgsql AS $$
DECLARE
    v_conn   TEXT;
    v_closed INT := 0;
BEGIN
    FOR v_conn IN
        SELECT c FROM unnest(COALESCE(dblink_get_connections(), '{}')) c
        WHERE c ~ '^dag_pool_[0-9]+_[0-9]+(@[a-z0-9_]+)?$'
          AND CASE WHEN p_run_id IS NOT NULL THEN split_part(c, '_', 3)::INT = p_run_id
                   ELSE NOT EXISTS (SELECT 1 FROM dag_engine.dag_runs r
                                    WHERE r.run_id = split_part(c, '_', 3)::INT AND r.status = 'RUNNING') END
    LOOP
        BEGIN
            IF dblink_is_busy(v_conn) = 1 THEN PERFORM dblink_cancel_query(v_conn); END IF;
        EXCEPTION WHEN OTHERS THEN NULL; END;
        BEGIN PERFORM dblink_disconnect(v_conn); EXCEPTION WHEN OTHERS THEN NULL; END;
        v_closed := v_closed + 1;
    END LOOP;
    RETURN v_closed;
END;
$$;

-- 9.9 proc_dispatch_task: fire-and-forget via dblink quando disponível, fallback síncrono caso contrário.
-- Tenta abrir conexão dblink real (DSN configurável via dag_engine.worker_dsn).
-- Se o DSN não é acessível, executa inline e registra worker_conn='SYNC_FALLBACK' para auditoria.
DROP PROCEDURE IF EXISTS dag_engine.proc_dispatch_task(INT, TEXT, TEXT);
DROP PROCEDURE IF EXISTS dag_engine.proc_dispatch_task(INT, TEXT, TEXT, BOOLEAN);
DROP PROCEDURE IF EXISTS dag_engine.proc_dispatch_task(INT, VARCHAR, TEXT);
DROP PROCEDURE IF EXISTS dag_engine.proc_dispatch_task(INT, VARCHAR, TEXT, BOOLEAN);
CREATE OR REPLACE PROCEDURE dag_engine.proc_dispatch_task(
    p_run_id    INT,
    p_task_name VARCHAR(100),
    p_sql       TEXT
)
LANGUAGE plpgsql AS $$
DECLARE
    v_conn_name    TEXT;
    v_sync_fallback BOOLEAN := FALSE;
    v_final_status TEXT;
BEGIN
    -- Conexão do pool da run (fn_pool_acquire): uma ociosa ou uma nova, com o DSN de
    -- fn_worker_dsn (GUC dag_engine.worker_dsn ou o socket Unix local).
    -- COMMIT não pode estar dentro de um bloco EXCEPTION (viola "invalid transaction
    -- termination"), por isso usamos flag e tratamos o fallback fora do handler.
    BEGIN
        v_conn_name := dag_engine.fn_pool_acquire(p_run_id);
    EXCEPTION WHEN OTHERS THEN
        RAISE NOTICE '⚠️  dblink indisponível (%). Executando [%] de forma síncrona.',
            SQLERRM, p_task_name;
        v_sync_fallback := TRUE;
    END;

    -- Fallback síncrono: COMMIT aqui é legal porque estamos fora do bloco EXCEPTION.
    IF v_sync_fallback THEN
        UPDATE dag_engine.task_instances
        SET status      = 'RUNNING',
            start_ts    = clock_timestamp(),
            worker_conn = 'SYNC_FALLBACK'
        WHERE run_id = p_run_id AND task_name = p_task_name;
        PERFORM dag_engine.fn_relax_commit();
        COMMIT;

        PERFORM dag_engine.fn_bgw_task(p_run_id, p_task_name, p_sql);

        SELECT status INTO v_final_status
        FROM dag_engine.task_instances
        WHERE run_id = p_run_id AND task_name = p_task_name;
        IF v_final_status = 'SUCCESS' THEN
            RAISE NOTICE '  ✅ [%] concluído (sync).', p_task_name;
        ELSE
            RAISE WARNING '  ❌ [%] falhou (sync): %', p_task_name,
                (SELECT error_text FROM dag_engine.task_instances
                 WHERE run_id = p_run_id AND task_name = p_task_name);
        END IF;
        RETURN;
    END IF;

    -- dblink disponível: fire-and-forget real
    PERFORM dblink_send_query(v_conn_name,
        format('SELECT dag_engine.fn_bgw_task(%s, %L, %L)', p_run_id, p_task_name, p_sql));

    UPDATE dag_engine.task_instances
    SET status      = 'RUNNING',
        start_ts    = clock_timestamp(),
        worker_conn = v_conn_name
    WHERE run_id = p_run_id AND task_name = p_task_name;

    INSERT INTO dag_engine.async_workers (conn_name, run_id, task_name)
    VALUES (v_conn_name, p_run_id, p_task_name)
    ON CONFLICT (conn_name) DO UPDATE SET launched_at = clock_timestamp();
END;
$$;

-- 9.9.1 fn_dispatch_remote (#77): despacha uma task para o executor dela. Uma consulta
-- no catálogo do executor decide como chamar a rotina:
--   - com o helper (conduit.install_executor): SELECT conduit_executor.run_task(...),
--     que aplica o contexto da run (fn_task_context) e devolve {"rows": n};
--   - sem o helper: CALL/SELECT direto, e o retorno inteiro de uma função é o volume.
-- O envio é assíncrono, como no despacho local; a coleta (fn_collect_remote) grava o
-- desfecho pela conexão do coordenador. Executor fora do ar ou rotina que não existe lá
-- é uma falha da tentativa (fn_task_failed: retry e depois FAILED), sem fallback local:
-- a rotina não existe neste banco.
CREATE OR REPLACE FUNCTION dag_engine.fn_dispatch_remote(
    p_run_id    INT,
    p_task_name TEXT,
    p_executor  TEXT,
    p_call_fn   TEXT,
    p_args      TEXT
) RETURNS VOID LANGUAGE plpgsql AS $$
DECLARE
    v_conn   TEXT;
    v_helper BOOLEAN;
    v_kind   TEXT;
    v_ret    TEXT;
    v_mode   TEXT;
    v_sql    TEXT;
    v_err    TEXT;
    v_pid    INT;
    v_started TIMESTAMPTZ;
BEGIN
    UPDATE dag_engine.task_instances
    SET status = 'RUNNING', start_ts = clock_timestamp(), worker_conn = NULL
    WHERE run_id = p_run_id AND task_name = p_task_name;

    BEGIN
        v_conn := dag_engine.fn_pool_acquire(p_run_id, p_executor);
    EXCEPTION WHEN OTHERS THEN
        PERFORM dag_engine.fn_task_failed(p_run_id, p_task_name,
            format('executor "%s" indisponível: %s', p_executor, SQLERRM));
        RETURN;
    END;

    BEGIN
        -- pid e início da sessão do backend de lá (#88): recover_runs o cancela num failover
        SELECT r.helper, r.kind, r.ret, r.pid, r.started INTO v_helper, v_kind, v_ret, v_pid, v_started
        FROM dblink(v_conn, format(
            $q$SELECT to_regprocedure('conduit_executor.run_task(text,text,jsonb)') IS NOT NULL,
                      p.prokind::TEXT, format_type(p.prorettype, NULL), pg_backend_pid(),
                      (SELECT a.backend_start FROM pg_stat_activity a WHERE a.pid = pg_backend_pid())
               FROM (SELECT 1) one
               LEFT JOIN LATERAL (SELECT prokind, prorettype FROM pg_catalog.pg_proc
                                  WHERE proname = %L AND pronamespace = to_regnamespace(%L)
                                  ORDER BY oid LIMIT 1) p ON TRUE$q$,
            split_part(p_call_fn, '.', 2), split_part(p_call_fn, '.', 1)))
            AS r(helper BOOLEAN, kind TEXT, ret TEXT, pid INT, started TIMESTAMPTZ);
        IF v_kind IS NULL THEN
            RAISE EXCEPTION 'call_fn "%" não existe no executor "%"', p_call_fn, p_executor;
        END IF;

        IF v_helper THEN
            v_mode := 'helper';
            v_sql  := format('SELECT conduit_executor.run_task(%L, %L, %L::JSONB)', p_call_fn, p_args,
                             dag_engine.fn_task_context(p_run_id, p_task_name)::TEXT);
        ELSIF v_kind = 'p' THEN
            v_mode := 'plain';
            v_sql  := format('CALL %s(%s)', p_call_fn, p_args);
        ELSE
            v_mode := CASE WHEN v_ret IN ('smallint', 'integer', 'bigint') THEN 'plain_rows' ELSE 'plain' END;
            v_sql  := format('SELECT (%s(%s))::TEXT', p_call_fn, p_args);
        END IF;
        PERFORM dblink_send_query(v_conn, v_sql);
    EXCEPTION WHEN OTHERS THEN
        v_err := SQLERRM;
    END;

    IF v_err IS NOT NULL THEN
        BEGIN PERFORM dblink_disconnect(v_conn); EXCEPTION WHEN OTHERS THEN NULL; END;
        PERFORM dag_engine.fn_task_failed(p_run_id, p_task_name, format('executor "%s": %s', p_executor, v_err));
        RETURN;
    END IF;

    UPDATE dag_engine.task_instances SET worker_conn = v_conn
    WHERE run_id = p_run_id AND task_name = p_task_name;
    INSERT INTO dag_engine.async_workers (conn_name, run_id, task_name, executor, remote_mode,
                                          remote_pid, remote_backend_start)
    VALUES (v_conn, p_run_id, p_task_name, p_executor, v_mode, v_pid, v_started)
    ON CONFLICT (conn_name) DO UPDATE SET
        run_id = EXCLUDED.run_id, task_name = EXCLUDED.task_name, executor = EXCLUDED.executor,
        remote_mode = EXCLUDED.remote_mode, remote_pid = EXCLUDED.remote_pid,
        remote_backend_start = EXCLUDED.remote_backend_start, launched_at = clock_timestamp();
END;
$$;

-- fn_collect_remote (#77): lê o resultado de uma task remota que terminou, grava o
-- desfecho e devolve a conexão ao pool (DISCARD ALL). Erro da rotina no executor:
-- a mensagem remota vira o erro da tentativa. Conexão em estado ruim é descartada.
CREATE OR REPLACE FUNCTION dag_engine.fn_collect_remote(
    p_run_id    INT,
    p_task_name TEXT,
    p_conn      TEXT,
    p_mode      TEXT
) RETURNS VOID LANGUAGE plpgsql AS $$
DECLARE
    v_res TEXT;
    v_err TEXT;
    v_ok  BOOLEAN := FALSE;
BEGIN
    BEGIN
        SELECT r.v INTO v_res FROM dblink_get_result(p_conn, true) AS r(v TEXT);
        v_ok := TRUE;
    EXCEPTION WHEN OTHERS THEN
        v_err := SQLERRM;
    END;
    BEGIN
        -- O vazio que encerra o envio; depois, a sessão volta limpa ao pool
        PERFORM count(*) FROM dblink_get_result(p_conn, false) AS r(v TEXT);
        PERFORM dblink_exec(p_conn, 'DISCARD ALL');
    EXCEPTION WHEN OTHERS THEN
        BEGIN PERFORM dblink_disconnect(p_conn); EXCEPTION WHEN OTHERS THEN NULL; END;
    END;

    IF v_ok THEN
        PERFORM dag_engine.fn_task_succeeded(p_run_id, p_task_name,
            CASE p_mode WHEN 'helper'     THEN (v_res::JSONB->>'rows')::BIGINT
                        WHEN 'plain_rows' THEN v_res::BIGINT END);
    ELSE
        PERFORM dag_engine.fn_task_failed(p_run_id, p_task_name, v_err);
    END IF;
END;
$$;

-- 9.10 proc_collect_workers: recuperação de workers dblink travados
-- A coleta normal acontece inline no loop de proc_run_dag (FASE 1); proc_run_dag
-- chama este procedimento enquanto espera. Ele só intervém em workers que excederam
-- o timeout (GUC dag_engine.worker_timeout, padrão '30 minutes'): cancela a query
-- remota, desconecta, marca a task FAILED e propaga UPSTREAM_FAILED aos dependentes.
CREATE OR REPLACE PROCEDURE dag_engine.proc_collect_workers(
    p_run_id  INT,
    p_verbose BOOLEAN DEFAULT FALSE
)
LANGUAGE plpgsql AS $$
DECLARE
    v_worker  RECORD;
    v_timeout INTERVAL := COALESCE(NULLIF(current_setting('dag_engine.worker_timeout', true), ''),
                                   '30 minutes')::INTERVAL;
BEGIN
    FOR v_worker IN
        SELECT aw.conn_name, aw.task_name, ti.start_ts
        FROM dag_engine.async_workers aw
        JOIN dag_engine.task_instances ti
          ON ti.run_id = aw.run_id AND ti.task_name = aw.task_name
        WHERE aw.run_id = p_run_id
    LOOP
        CONTINUE WHEN (clock_timestamp() - v_worker.start_ts) <= v_timeout;

        IF p_verbose THEN
            RAISE WARNING '⚠️ Worker [%] excedeu o timeout (%). Cancelando e aplicando FAILED.',
                v_worker.task_name, v_timeout;
        END IF;

        -- O resultado drenado é o erro remoto 57014 (query_canceled), que WHEN OTHERS
        -- não captura: precisa ser tratado explicitamente, senão aborta o coordenador.
        BEGIN
            PERFORM dblink_cancel_query(v_worker.conn_name);
            PERFORM dblink_get_result(v_worker.conn_name, false);
        EXCEPTION WHEN query_canceled OR OTHERS THEN NULL; END;
        BEGIN
            PERFORM dblink_disconnect(v_worker.conn_name);
        EXCEPTION WHEN OTHERS THEN NULL; END;

        DELETE FROM dag_engine.async_workers WHERE conn_name = v_worker.conn_name;

        UPDATE dag_engine.task_instances
        SET status      = 'FAILED',
            end_ts      = clock_timestamp(),
            worker_conn = NULL,
            error_text  = format('Worker timeout: cancelado após %s', v_timeout)
        WHERE run_id = p_run_id AND task_name = v_worker.task_name AND status = 'RUNNING';

        WITH RECURSIVE fail_cascade AS (
            SELECT t.task_name, 1 AS depth FROM dag_engine.task_instances t
            WHERE t.run_id = p_run_id AND v_worker.task_name = ANY(t.dependencies)
            UNION ALL
            SELECT t.task_name, fc.depth + 1 FROM dag_engine.task_instances t
            JOIN fail_cascade fc ON fc.task_name = ANY(t.dependencies)
            WHERE t.run_id = p_run_id AND fc.depth < 100
        )
        UPDATE dag_engine.task_instances
        SET status     = 'UPSTREAM_FAILED',
            end_ts     = clock_timestamp(),
            error_text = 'Propagado de: ' || v_worker.task_name
        WHERE run_id = p_run_id
          AND task_name IN (SELECT task_name FROM fail_cascade)
          AND status = 'PENDING';

        COMMIT;
    END LOOP;
END;
$$;

-- fn_wait_for_task_done (espera via LISTEN para pg_background) foi removida: não era usada.
DROP FUNCTION IF EXISTS dag_engine.fn_wait_for_task_done(INT, INT);

-- 9.10c fn_try_acquire_task: advisory lock por (run_id, task_name)
-- Garante exclusividade mesmo com múltiplas sessões externas reiniciando a DAG.
-- Complementa SKIP LOCKED (que protege apenas dentro da mesma sessão).
CREATE OR REPLACE FUNCTION dag_engine.fn_try_acquire_task(
    p_run_id    INT,
    p_task_name VARCHAR(100)
) RETURNS BOOLEAN LANGUAGE sql AS $$
    -- pg_try_advisory_xact_lock(integer, integer): dois INTs de 32-bit como chave
    -- p_run_id é INT nativo; hashtext() retorna INT — sem cast necessário
    SELECT pg_try_advisory_xact_lock(p_run_id, hashtext(p_task_name));
$$;

-- 9.10d Lease de coordenador e fencing por timeline (#75)
-- Os locks acima são locais à instância: dois nós que se veem como primários (split-
-- brain num failover mal cercado) não os compartilham. O lease dá a cada run um dono
-- explícito, com prazo, e a timeline do nó serve de fencing: uma promoção muda a
-- timeline, e o coordenador que começou na anterior para.
--
-- fn_node_identity: (system_identifier, timeline) deste nó. A timeline vem do arquivo
-- de WAL corrente no primário (muda no instante da promoção) e do último checkpoint
-- numa réplica. Testes simulam outro nó ou outra timeline com os GUCs
-- dag_engine.test_system_identifier e dag_engine.test_timeline.
CREATE OR REPLACE FUNCTION dag_engine.fn_node_identity(
    OUT system_identifier BIGINT,
    OUT timeline          INT
) LANGUAGE plpgsql STABLE AS $$
BEGIN
    BEGIN
        SELECT s.system_identifier INTO fn_node_identity.system_identifier FROM pg_control_system() s;
    EXCEPTION WHEN insufficient_privilege THEN NULL;   -- sem acesso ao pg_control: sem nó
    END;
    BEGIN
        IF pg_is_in_recovery() THEN
            SELECT c.timeline_id INTO fn_node_identity.timeline FROM pg_control_checkpoint() c;
        ELSE
            fn_node_identity.timeline := ('x' || substr(pg_walfile_name(pg_current_wal_lsn()), 1, 8))::bit(32)::INT;
        END IF;
    EXCEPTION WHEN insufficient_privilege THEN NULL;
    END;
    fn_node_identity.system_identifier := COALESCE(
        NULLIF(current_setting('dag_engine.test_system_identifier', true), '')::BIGINT,
        fn_node_identity.system_identifier);
    fn_node_identity.timeline := COALESCE(
        NULLIF(current_setting('dag_engine.test_timeline', true), '')::INT, fn_node_identity.timeline);
END;
$$;

-- Prazo do lease (GUC dag_engine.lease_ttl, padrão 30 s). O coordenador renova quando
-- falta menos da metade; um coordenador que morre libera a run depois desse prazo.
CREATE OR REPLACE FUNCTION dag_engine.fn_lease_ttl()
RETURNS INTERVAL LANGUAGE sql STABLE AS $$
    SELECT COALESCE(NULLIF(current_setting('dag_engine.lease_ttl', true), ''), '30 seconds')::INTERVAL;
$$;

-- 9.10d2 Reivindicação de run por chave natural (#103, multi-primário #76)
-- O lease protege uma run que já existe; entre primários, duas sessões criariam duas
-- runs da mesma data (run_id intercalados, #101, não colidem). A reivindicação em
-- dag_engine.run_claims, replicada, dá cada (DAG, data) a um nó.
--
-- fn_claim_settle: janela de assentamento. O GUC dag_engine.claim_settle, quando
-- definido, vale sempre (0 desliga; testes usam um valor curto); sem ele, 2 s com
-- multi-primário (node_count > 1 em dag_engine.node_config, conduit.configure_node) e
-- zero num nó só: o caso comum não espera. A janela precisa passar o atraso de
-- replicação entre os primários.
CREATE OR REPLACE FUNCTION dag_engine.fn_claim_settle()
RETURNS INTERVAL LANGUAGE plpgsql STABLE AS $$
DECLARE
    v_guc TEXT := NULLIF(current_setting('dag_engine.claim_settle', true), '');
BEGIN
    IF v_guc IS NOT NULL THEN
        RETURN v_guc::INTERVAL;
    END IF;
    IF EXISTS (SELECT 1 FROM dag_engine.node_config c WHERE c.node_count > 1) THEN
        RETURN INTERVAL '2 seconds';
    END IF;
    RETURN INTERVAL '0';
END;
$$;

-- fn_claim_node: o nó numa reivindicação: o system_identifier, ou 0 sem acesso ao
-- pg_control (a coluna faz parte da chave e não aceita NULL)
CREATE OR REPLACE FUNCTION dag_engine.fn_claim_node()
RETURNS BIGINT LANGUAGE plpgsql STABLE AS $$
BEGIN
    RETURN COALESCE((SELECT n.system_identifier FROM dag_engine.fn_node_identity() n), 0);
END;
$$;

-- fn_claim_owner: a reivindicação dona de (DAG, data), a de menor (claimed_at,
-- system_identifier) entre as dos nós (#104); NULLs se não há nenhuma. Determinística:
-- depois que a replicação entrega as linhas, todo nó chega ao mesmo vencedor.
CREATE OR REPLACE FUNCTION dag_engine.fn_claim_owner(p_dag_name TEXT, p_run_date DATE,
    OUT system_identifier BIGINT, OUT claimed_at TIMESTAMP)
LANGUAGE plpgsql STABLE AS $$
BEGIN
    SELECT c.system_identifier, c.claimed_at INTO fn_claim_owner.system_identifier, fn_claim_owner.claimed_at
    FROM dag_engine.run_claims c
    WHERE c.dag_name = p_dag_name AND c.run_date = p_run_date
    ORDER BY c.claimed_at, c.system_identifier
    LIMIT 1;
END;
$$;

-- fn_claim_conflict: NULL se (DAG, data) está livre ou é deste nó; senão, de quem é
-- ("pertence ao nó N, reivindicada em T"), para compor as mensagens
CREATE OR REPLACE FUNCTION dag_engine.fn_claim_conflict(p_dag_name TEXT, p_run_date DATE)
RETURNS TEXT LANGUAGE plpgsql STABLE AS $$
DECLARE
    v_c RECORD := dag_engine.fn_claim_owner(p_dag_name, p_run_date);
BEGIN
    IF v_c.system_identifier IS NULL OR v_c.system_identifier = dag_engine.fn_claim_node() THEN
        RETURN NULL;
    END IF;
    RETURN format('pertence ao nó %s, reivindicada em %s',
                  COALESCE(NULLIF(v_c.system_identifier, 0)::TEXT, '?'), v_c.claimed_at);
END;
$$;

-- fn_claim_assert_free: erro claro se (DAG, data) é de outro nó
CREATE OR REPLACE FUNCTION dag_engine.fn_claim_assert_free(p_dag_name TEXT, p_run_date DATE)
RETURNS VOID LANGUAGE plpgsql STABLE AS $$
DECLARE
    v_conflict TEXT := dag_engine.fn_claim_conflict(p_dag_name, p_run_date);
BEGIN
    IF v_conflict IS NOT NULL THEN
        RAISE EXCEPTION 'pg_conduit: a run de % em % %', p_dag_name, p_run_date, v_conflict
            USING ERRCODE = 'lock_not_available',
                  HINT = format('Outro primário criou (ou está criando) esta run: veja conduit.run_claims. '
                             || 'Se aquele nó não existe mais, CALL conduit.clear_run(%L, %L) libera a data.',
                                p_dag_name, p_run_date);
    END IF;
END;
$$;

-- fn_claim_acquire: reivindica (DAG, data) para este nó; recusa a data que já é de
-- outro nó. Devolve quanto falta da janela de assentamento (zero sem janela, ou quando
-- a reivindicação deste nó já é mais antiga que ela).
CREATE OR REPLACE FUNCTION dag_engine.fn_claim_acquire(p_dag_name TEXT, p_run_date DATE)
RETURNS INTERVAL LANGUAGE plpgsql AS $$
DECLARE
    v_me BIGINT := dag_engine.fn_claim_node();
    v_at TIMESTAMP;
BEGIN
    PERFORM dag_engine.fn_claim_assert_free(p_dag_name, p_run_date);
    INSERT INTO dag_engine.run_claims (dag_name, run_date, system_identifier)
    VALUES (p_dag_name, p_run_date, v_me)
    ON CONFLICT (dag_name, run_date, system_identifier) DO NOTHING;
    SELECT c.claimed_at INTO v_at
    FROM dag_engine.run_claims c
    WHERE c.dag_name = p_dag_name AND c.run_date = p_run_date AND c.system_identifier = v_me;
    RETURN GREATEST(COALESCE(v_at + dag_engine.fn_claim_settle() - clock_timestamp()::TIMESTAMP, INTERVAL '0'),
                    INTERVAL '0');
END;
$$;

-- fn_claim_check: releitura no fim da janela de assentamento. Falha se a data passou a
-- outro nó (a reivindicação mais antiga dele chegou pela replicação na janela) ou se a
-- deste nó sumiu.
CREATE OR REPLACE FUNCTION dag_engine.fn_claim_check(p_dag_name TEXT, p_run_date DATE)
RETURNS VOID LANGUAGE plpgsql STABLE AS $$
BEGIN
    PERFORM dag_engine.fn_claim_assert_free(p_dag_name, p_run_date);
    IF NOT EXISTS (SELECT 1 FROM dag_engine.run_claims c
                   WHERE c.dag_name = p_dag_name AND c.run_date = p_run_date
                     AND c.system_identifier = dag_engine.fn_claim_node()) THEN
        RAISE EXCEPTION 'pg_conduit: a reivindicação da run de % em % foi removida durante a janela de assentamento; a run não foi criada',
            p_dag_name, p_run_date
            USING ERRCODE = 'lock_not_available',
                  HINT = 'Alguém limpou a data (conduit.clear_run) enquanto ela assentava: rode de novo.';
    END IF;
END;
$$;

-- fn_claim_take: a data passa a este nó (recuperação de uma run órfã, que pode ser de
-- outro primário que caiu): as reivindicações dos outros nós saem, e a deste fica
CREATE OR REPLACE FUNCTION dag_engine.fn_claim_take(p_dag_name TEXT, p_run_date DATE)
RETURNS VOID LANGUAGE plpgsql AS $$
DECLARE
    v_me BIGINT := dag_engine.fn_claim_node();
BEGIN
    DELETE FROM dag_engine.run_claims c
    WHERE c.dag_name = p_dag_name AND c.run_date = p_run_date AND c.system_identifier <> v_me;
    INSERT INTO dag_engine.run_claims (dag_name, run_date, system_identifier)
    VALUES (p_dag_name, p_run_date, v_me)
    ON CONFLICT (dag_name, run_date, system_identifier) DO NOTHING;
END;
$$;

-- fn_lease_acquire: torna esta sessão a coordenadora da run. Assume um lease vencido
-- (o dono anterior morreu ou travou) e renova o próprio; recusa, com erro, o lease
-- válido de outro coordenador. p_force assume mesmo assim (recuperação explícita).
CREATE OR REPLACE FUNCTION dag_engine.fn_lease_acquire(p_run_id INT, p_force BOOLEAN DEFAULT FALSE)
RETURNS BOOLEAN LANGUAGE plpgsql AS $$
DECLARE
    v_me    RECORD := dag_engine.fn_node_identity();
    v_ok    BOOLEAN;
    v_other RECORD;
BEGIN
    INSERT INTO dag_engine.coordinator_lease AS l (run_id, system_identifier, timeline, pid, expires_at)
    VALUES (p_run_id, v_me.system_identifier, v_me.timeline, pg_backend_pid(),
            clock_timestamp()::TIMESTAMP + dag_engine.fn_lease_ttl())
    ON CONFLICT (run_id) DO UPDATE SET
        system_identifier = EXCLUDED.system_identifier,
        timeline          = EXCLUDED.timeline,
        pid               = EXCLUDED.pid,
        acquired_at       = clock_timestamp(),
        renewed_at        = clock_timestamp(),
        expires_at        = EXCLUDED.expires_at
    WHERE p_force
       OR l.expires_at <= clock_timestamp()::TIMESTAMP
       OR (l.pid = EXCLUDED.pid AND l.system_identifier IS NOT DISTINCT FROM EXCLUDED.system_identifier)
    RETURNING TRUE INTO v_ok;

    IF v_ok IS NULL THEN
        SELECT * INTO v_other FROM dag_engine.coordinator_lease WHERE run_id = p_run_id;
        RAISE EXCEPTION 'pg_conduit: o lease da run % pertence a outro coordenador (nó %, timeline %, pid %) até %',
            p_run_id, COALESCE(v_other.system_identifier::TEXT, '?'), COALESCE(v_other.timeline::TEXT, '?'),
            v_other.pid, v_other.expires_at
            USING ERRCODE = 'lock_not_available',
                  HINT = 'Outro coordenador está executando esta run (conduit.coordinators). '
                      || 'Se ele morreu, o lease vence sozinho (dag_engine.lease_ttl).';
    END IF;
    RETURN TRUE;
END;
$$;

-- fn_lease_check: chamada a cada volta do loop do coordenador, antes de avançar a run.
-- Falha se o lease passou a outro coordenador ou se a timeline do nó mudou desde que
-- ele foi adquirido; renova o prazo quando falta menos da metade. Devolve TRUE quando
-- renovou: o chamador faz COMMIT para que os demais vejam o prazo novo.
CREATE OR REPLACE FUNCTION dag_engine.fn_lease_check(p_run_id INT)
RETURNS BOOLEAN LANGUAGE plpgsql AS $$
DECLARE
    v_me  RECORD := dag_engine.fn_node_identity();
    v_l   RECORD;
    v_c   RECORD;
    v_ttl INTERVAL := dag_engine.fn_lease_ttl();
BEGIN
    SELECT * INTO v_l FROM dag_engine.coordinator_lease WHERE run_id = p_run_id;
    IF NOT FOUND OR v_l.pid <> pg_backend_pid()
       OR v_l.system_identifier IS DISTINCT FROM v_me.system_identifier THEN
        RAISE EXCEPTION 'pg_conduit: este coordenador perdeu o lease da run %; o dono agora é %',
            p_run_id, CASE WHEN v_l.pid IS NULL THEN 'ninguém (lease removido)'
                           ELSE format('o nó %s, timeline %s, pid %s', COALESCE(v_l.system_identifier::TEXT, '?'),
                                       COALESCE(v_l.timeline::TEXT, '?'), v_l.pid) END
            USING ERRCODE = 'lock_not_available',
                  HINT = 'Outro coordenador assumiu a run; este para sem tocar no estado dela.';
    END IF;
    IF v_me.timeline IS DISTINCT FROM v_l.timeline THEN
        RAISE EXCEPTION 'pg_conduit: a timeline mudou de % para % (promoção ou failover); o coordenador da run % para',
            v_l.timeline, v_me.timeline, p_run_id
            USING ERRCODE = 'lock_not_available',
                  HINT = 'A run começou noutra era do cluster: retome-a no primário atual.';
    END IF;
    -- Reivindicação (#103): uma reivindicação mais antiga de outro primário, chegada
    -- depois da janela de assentamento, dá a data a ele; a run passa a ser dele. Run sem
    -- reivindicação (criada antes do #103): segue.
    SELECT o.system_identifier, r.dag_name, r.run_date INTO v_c
    FROM dag_engine.dag_runs r, dag_engine.fn_claim_owner(r.dag_name, r.run_date) o
    WHERE r.run_id = p_run_id;
    IF v_c.system_identifier IS NOT NULL AND v_c.system_identifier <> dag_engine.fn_claim_node() THEN
        RAISE EXCEPTION 'pg_conduit: a reivindicação da run % (% em %) passou ao nó %; o coordenador para',
            p_run_id, v_c.dag_name, v_c.run_date, COALESCE(NULLIF(v_c.system_identifier, 0)::TEXT, '?')
            USING ERRCODE = 'lock_not_available',
                  HINT = 'A reivindicação mais antiga de outro primário ficou com a data (conduit.run_claims): a run é dele.';
    END IF;
    IF v_l.expires_at - clock_timestamp()::TIMESTAMP < v_ttl / 2 THEN
        UPDATE dag_engine.coordinator_lease
        SET renewed_at = clock_timestamp(), expires_at = clock_timestamp()::TIMESTAMP + v_ttl
        WHERE run_id = p_run_id;
        RETURN TRUE;
    END IF;
    RETURN FALSE;
END;
$$;

-- fn_lease_guard: fn_lease_check no loop do coordenador. Quem perdeu o lease (ou a
-- timeline, ou a reivindicação) cancela os próprios workers e para sem tocar no estado
-- da run, que agora é do outro coordenador. Devolve TRUE quando renovou o prazo.
CREATE OR REPLACE FUNCTION dag_engine.fn_lease_guard(p_run_id INT)
RETURNS BOOLEAN LANGUAGE plpgsql AS $$
DECLARE
    v_error TEXT;
    v_hint  TEXT;
BEGIN
    RETURN dag_engine.fn_lease_check(p_run_id);
EXCEPTION WHEN lock_not_available THEN
    GET STACKED DIAGNOSTICS v_error = MESSAGE_TEXT, v_hint = PG_EXCEPTION_HINT;
    PERFORM dag_engine.fn_pool_close(p_run_id);
    RAISE EXCEPTION '%', v_error USING ERRCODE = 'lock_not_available', HINT = v_hint;
END;
$$;

-- 9.10e Runs órfãs e recuperação após failover (#73)
-- Num failover as sessões do primário antigo morrem com ele, e as runs que estavam em
-- andamento chegam RUNNING ao primário novo sem ninguém que as avance. Uma run RUNNING
-- é órfã quando:
--   - não tem lease (nunca teve, ou o coordenador o perdeu sem dono novo);
--   - o lease é de outra timeline (o coordenador era do primário anterior);
--   - o lease é deste nó e o pid do coordenador não existe mais (a sessão morreu);
--   - o lease venceu (coordenador de outro nó que parou de renová-lo).
CREATE OR REPLACE FUNCTION dag_engine.fn_orphaned_runs()
RETURNS TABLE (run_id INT, dag_name TEXT, run_date DATE, run_type TEXT,
               system_identifier BIGINT, timeline INT, pid INT, reason TEXT)
LANGUAGE plpgsql STABLE AS $$
DECLARE
    v_me RECORD := dag_engine.fn_node_identity();
BEGIN
    RETURN QUERY
    SELECT x.* FROM (
        SELECT r.run_id, r.dag_name::TEXT, r.run_date, r.run_type::TEXT,
               COALESCE(l.system_identifier, r.coordinator_system_identifier),
               COALESCE(l.timeline, r.coordinator_timeline),
               COALESCE(l.pid, r.coordinator_pid),
               CASE
                   WHEN l.run_id IS NULL THEN 'a run não tem lease de coordenador'
                   WHEN l.timeline IS DISTINCT FROM v_me.timeline THEN
                       format('o coordenador era da timeline %s; o nó está na timeline %s',
                              COALESCE(l.timeline::TEXT, '?'), COALESCE(v_me.timeline::TEXT, '?'))
                   WHEN l.system_identifier IS NOT DISTINCT FROM v_me.system_identifier
                        AND NOT EXISTS (SELECT 1 FROM pg_stat_activity a WHERE a.pid = l.pid) THEN
                       format('o coordenador (pid %s) não existe mais neste nó', l.pid)
                   WHEN l.expires_at <= clock_timestamp()::TIMESTAMP THEN
                       format('o lease venceu em %s', l.expires_at)
               END AS reason
        FROM dag_engine.dag_runs r
        LEFT JOIN dag_engine.coordinator_lease l ON l.run_id = r.run_id
        WHERE r.status = 'RUNNING'
          -- A data passou a outro nó (#103): a run perdeu a reivindicação e não é retomada
          AND NOT EXISTS (SELECT 1 FROM dag_engine.fn_claim_owner(r.dag_name, r.run_date) o
                          WHERE o.system_identifier <> COALESCE(r.coordinator_system_identifier, 0))
    ) x
    WHERE x.reason IS NOT NULL
    ORDER BY x.run_date, x.run_id;
END;
$$;

-- fn_cancel_remote_tasks (#88): cancela no executor as consultas das tasks remotas de uma
-- run que um coordenador morto deixou (async_workers: executor, pid e início da sessão
-- do backend de lá). Sem isso, a consulta antiga segue até o fim (o backend remoto só
-- percebe a conexão fechada quando tenta responder) enquanto a run retomada reenvia a
-- task: duas execuções da mesma task, disputando locks. Por uma conexão nova ao
-- executor: pg_cancel_backend e, se a consulta não para em
-- dag_engine.executor_cancel_wait (padrão 5 s), pg_terminate_backend. O início da sessão
-- confere que o pid ainda é o mesmo backend. Executor fora do ar: WARNING, segue.
-- Devolve uma entrada por task: {executor, task_name, pid, result}, com result
-- cancelled, terminated, gone (o backend já não existia) ou o erro.
CREATE OR REPLACE FUNCTION dag_engine.fn_cancel_remote_tasks(p_run_id INT)
RETURNS JSONB LANGUAGE plpgsql AS $$
DECLARE
    v_w      RECORD;
    v_conn   TEXT := 'conduit_cancel_' || pg_backend_pid();
    v_match  TEXT;
    v_found  BOOLEAN;
    v_active BOOLEAN;
    v_result TEXT;
    v_wait   INTERVAL := COALESCE(NULLIF(current_setting('dag_engine.executor_cancel_wait', true), ''),
                                  '5 seconds')::INTERVAL;
    v_until  TIMESTAMPTZ;
    v_out    JSONB := '[]';
BEGIN
    FOR v_w IN
        SELECT aw.executor, aw.task_name, aw.remote_pid, aw.remote_backend_start
        FROM dag_engine.async_workers aw
        WHERE aw.run_id = p_run_id AND aw.executor IS NOT NULL AND aw.remote_pid IS NOT NULL
        ORDER BY aw.executor, aw.task_name
    LOOP
        v_match := format('a.pid = %s AND (%L::TIMESTAMPTZ IS NULL OR a.backend_start = %L::TIMESTAMPTZ)',
                          v_w.remote_pid, v_w.remote_backend_start, v_w.remote_backend_start);
        BEGIN
            IF v_conn = ANY (COALESCE(dblink_get_connections(), '{}')) THEN
                PERFORM dblink_disconnect(v_conn);
            END IF;
            PERFORM dblink_connect(v_conn, dag_engine.fn_executor_dsn(v_w.executor));
            SELECT r.found INTO v_found
            FROM dblink(v_conn, format('SELECT count(pg_cancel_backend(a.pid)) > 0 FROM pg_stat_activity a WHERE %s',
                                       v_match)) AS r(found BOOLEAN);
            IF NOT v_found THEN
                v_result := 'gone';
            ELSE
                v_result := 'cancelled';
                v_until  := clock_timestamp() + v_wait;
                LOOP
                    SELECT r.active INTO v_active
                    FROM dblink(v_conn, format('SELECT count(*) > 0 FROM pg_stat_activity a WHERE %s AND a.state = ''active''',
                                               v_match)) AS r(active BOOLEAN);
                    EXIT WHEN NOT v_active;
                    IF clock_timestamp() >= v_until THEN
                        PERFORM * FROM dblink(v_conn, format('SELECT pg_terminate_backend(a.pid) FROM pg_stat_activity a WHERE %s',
                                                             v_match)) AS r(ok BOOLEAN);
                        v_result := 'terminated';
                        EXIT;
                    END IF;
                    PERFORM pg_sleep(0.05);
                END LOOP;
            END IF;
            PERFORM dblink_disconnect(v_conn);
        EXCEPTION WHEN OTHERS THEN
            v_result := SQLERRM;
            BEGIN PERFORM dblink_disconnect(v_conn); EXCEPTION WHEN OTHERS THEN NULL; END;
            RAISE WARNING 'Não foi possível cancelar a task "%" (pid %) no executor "%": %',
                v_w.task_name, v_w.remote_pid, v_w.executor, v_result
                USING HINT = 'A consulta antiga pode seguir no executor até terminar; a task é reenviada assim mesmo.';
        END;
        RAISE NOTICE '🛑 Task remota [%] (pid % no executor "%"): %', v_w.task_name, v_w.remote_pid, v_w.executor, v_result;
        v_out := v_out || jsonb_build_array(jsonb_build_object(
            'executor', v_w.executor, 'task_name', v_w.task_name, 'pid', v_w.remote_pid, 'result', v_result));
    END LOOP;
    RETURN v_out;
END;
$$;

-- fn_recover_run: assume uma run órfã nesta sessão e a prepara (não faz COMMIT).
--   requeue: as tasks RUNNING voltam a PENDING com tentativa nova; as SUCCESS ficam
--            (o contrato de task exige idempotência por data). O chamador
--            (proc_run_dag) retoma o loop.
--   fail:    as tasks RUNNING viram FAILED com o erro de failover, as PENDING
--            UPSTREAM_FAILED, e a run fecha FAILED.
-- Os workers da run que ainda existam neste nó são terminados (o resultado deles não
-- seria coletado), as consultas das tasks remotas são canceladas nos executores
-- (fn_cancel_remote_tasks, #88), e a recuperação vira um alerta FAILOVER_RECOVERY.
CREATE OR REPLACE FUNCTION dag_engine.fn_recover_run(p_run_id INT, p_mode TEXT, p_reason TEXT)
RETURNS VOID LANGUAGE plpgsql AS $$
DECLARE
    v_run     RECORD;
    v_old     RECORD;
    v_payload JSONB;
    v_cancelled JSONB;
BEGIN
    SELECT * INTO v_run FROM dag_engine.dag_runs WHERE run_id = p_run_id;
    SELECT * INTO v_old FROM dag_engine.coordinator_lease WHERE run_id = p_run_id;
    PERFORM dag_engine.fn_lease_acquire(p_run_id, TRUE);
    -- A data passa a este nó (#103): a órfã pode ser de outro primário que caiu
    PERFORM dag_engine.fn_claim_take(v_run.dag_name, v_run.run_date);

    BEGIN
        PERFORM pg_terminate_backend(a.pid) FROM pg_stat_activity a
        WHERE a.pid <> pg_backend_pid()
          AND a.query LIKE 'SELECT dag_engine.fn_bgw_task(' || p_run_id || ', %';
    EXCEPTION WHEN insufficient_privilege THEN NULL;
    END;
    -- Tasks remotas (#88): a consulta antiga no executor para antes do reenvio
    v_cancelled := dag_engine.fn_cancel_remote_tasks(p_run_id);
    -- Conexões do coordenador morto: os nomes não existem nesta sessão
    DELETE FROM dag_engine.async_workers WHERE run_id = p_run_id;

    IF p_mode = 'requeue' THEN
        UPDATE dag_engine.task_instances
        SET status         = 'PENDING',
            attempt        = attempt + 1,
            retry_after_ts = NULL,
            worker_conn    = NULL,
            error_text     = 'Failover | ' || p_reason
        WHERE run_id = p_run_id AND status = 'RUNNING';
    ELSE
        UPDATE dag_engine.task_instances
        SET status      = 'FAILED',
            end_ts      = clock_timestamp(),
            worker_conn = NULL,
            error_text  = 'Run interrompida por failover: ' || p_reason,
            duration_ms = EXTRACT(EPOCH FROM (clock_timestamp() - start_ts)) * 1000
        WHERE run_id = p_run_id AND status = 'RUNNING';
        UPDATE dag_engine.task_instances
        SET status = 'UPSTREAM_FAILED', end_ts = clock_timestamp(),
            error_text = 'Run encerrada por failover'
        WHERE run_id = p_run_id AND status = 'PENDING';
        UPDATE dag_engine.dag_runs SET status = 'FAILED', end_ts = clock_timestamp() WHERE run_id = p_run_id;
        DELETE FROM dag_engine.coordinator_lease WHERE run_id = p_run_id;
    END IF;

    v_payload := jsonb_build_object(
        'alert_type', 'FAILOVER_RECOVERY', 'run_id', p_run_id, 'dag_name', v_run.dag_name,
        'run_date', v_run.run_date, 'mode', p_mode, 'reason', p_reason,
        'previous_coordinator', jsonb_build_object(
            'system_identifier', COALESCE(v_old.system_identifier, v_run.coordinator_system_identifier),
            'timeline', COALESCE(v_old.timeline, v_run.coordinator_timeline),
            'pid', COALESCE(v_old.pid, v_run.coordinator_pid)),
        'cancelled_remote', v_cancelled,
        'ts', clock_timestamp());
    INSERT INTO dag_engine.alert_log (alert_type, dag_name, run_date, payload)
    VALUES ('FAILOVER_RECOVERY', v_run.dag_name, v_run.run_date, v_payload);
    PERFORM pg_notify('dag_alerts', v_payload::TEXT);
    RAISE NOTICE '♻️  Run % de "%" em % recuperada (%): %', p_run_id, v_run.dag_name, v_run.run_date, p_mode, p_reason;
END;
$$;

-- 9.11 proc_run_dag: substituição final — async dispatch + versionamento combinados
-- Loop de 4 fases: COLETA workers que terminaram → aguarda se ainda em voo →
-- DESPACHA tasks elegíveis → avalia estado final (deadlock/success/fail).
DROP PROCEDURE IF EXISTS dag_engine.proc_run_dag(DATE);
DROP PROCEDURE IF EXISTS dag_engine.proc_run_dag(DATE, BOOLEAN);
DROP PROCEDURE IF EXISTS dag_engine.proc_run_dag(TEXT, DATE, BOOLEAN);
DROP PROCEDURE IF EXISTS dag_engine.proc_run_dag(TEXT, DATE, BOOLEAN, VARCHAR);
DROP PROCEDURE IF EXISTS dag_engine.proc_run_dag(TEXT, DATE, BOOLEAN, VARCHAR, BOOLEAN);
-- p_raise_on_failure: run FAILED/DEADLOCK termina com ERROR (exit != 0 no psql, falha
-- visível em CI/cron). O estado da run e a telemetria são commitados antes do erro.
-- proc_catchup passa FALSE e agrega as falhas do intervalo.
-- p_version_id: versão que a run executa (NULL = ativa). A topologia da run (tasks,
-- call_fn/call_args, dependências, chunks, retries) é fixada em task_instances a partir
-- do spec dessa versão quando a run começa: deploys durante a run e catchups com versão
-- fixada (proc_catchup passa o id) não tocam nela, e a run fica carimbada com a versão
-- que de fato executou.
CREATE OR REPLACE PROCEDURE dag_engine.proc_run_dag(
    p_dag_name         TEXT,
    p_data             DATE,
    p_verbose          BOOLEAN     DEFAULT TRUE,
    p_run_type         VARCHAR(20) DEFAULT 'INCREMENTAL',
    p_raise_on_failure BOOLEAN     DEFAULT TRUE,
    p_version_id       INT         DEFAULT NULL
)
LANGUAGE plpgsql AS $$
DECLARE
    v_run_id        INT;
    v_task          RECORD;
    v_worker        RECORD;
    v_sql           TEXT;
    v_pending_count INT;
    v_dispatched    INT;
    v_collected     INT;
    -- Polling adaptativo (#54): 1 ms logo após uma mudança, dobrando até 10 ms; depois
    -- de 1 s sem nada terminar, até 50 ms. O fim de uma task curta é visto em poucos ms
    -- (com teto de 50 ms desde o início, uma task de ~17 ms só era vista aos ~35 ms),
    -- e uma task longa não mantém o coordenador acordado a cada 10 ms.
    v_sleep         NUMERIC := 0.001;
    v_idle_since    TIMESTAMPTZ := clock_timestamp();
    v_status        TEXT;
    v_error         TEXT;
    v_version_id    INT;
    v_spec          JSONB;
    v_renewed       BOOLEAN;
    v_hint          TEXT;
    v_me            RECORD;
    v_resume        BOOLEAN := FALSE;
    v_reason        TEXT;
    v_source        TEXT;
    v_settle        INTERVAL;
BEGIN
    PERFORM dag_engine.fn_assert_not_in_transaction('proc_run_dag');
    -- Pool de uma run que abortou com erro nesta sessão: não serve a ninguém
    PERFORM dag_engine.fn_pool_close();

    SELECT v.version_id, v.spec INTO v_version_id, v_spec
    FROM dag_engine.dag_versions v
    WHERE v.dag_name = p_dag_name
      AND (v.version_id = p_version_id OR (p_version_id IS NULL AND v.is_active));
    IF NOT FOUND THEN
        IF p_version_id IS NOT NULL
           AND EXISTS (SELECT 1 FROM dag_engine.dag_versions v WHERE v.dag_name = p_dag_name) THEN
            RAISE EXCEPTION 'Versão % não encontrada para o DAG "%" em dag_versions.', p_version_id, p_dag_name;
        END IF;
        RAISE EXCEPTION 'DAG "%" não encontrado: nenhuma task deployada com esse nome.', p_dag_name
            USING HINT = COALESCE('DAGs disponíveis: ' || (
                SELECT string_agg(DISTINCT dag_name, ', ') FROM dag_engine.dag_versions WHERE is_active),
                'nenhum DAG deployado.');
    END IF;

    IF p_verbose THEN
        RAISE NOTICE '=================================================';
        RAISE NOTICE '🚀 Iniciando DAG Async [%] para: %', p_dag_name, p_data;
    END IF;

    v_me := dag_engine.fn_node_identity();
    -- Origem da run (#91), lida antes da janela de assentamento: o COMMIT dela descarta
    -- o GUC local à transação (set_config(..., true) de conduit.run e catchup)
    v_source := dag_engine.fn_trigger_source(p_run_type);

    -- Reivindicação (#103): a run nova reivindica (DAG, data) para este nó antes de
    -- existir, e a reivindicação de outro nó é recusada. Com janela de assentamento
    -- (multi-primário), a reivindicação é commitada (e replicada), o coordenador espera
    -- e a relê: só cria a run, e despacha, se continuar dono. Uma run que já existe
    -- (retomada, ou já feita) segue o caminho de antes.
    IF NOT EXISTS (SELECT 1 FROM dag_engine.dag_runs r WHERE r.dag_name = p_dag_name AND r.run_date = p_data) THEN
        v_settle := dag_engine.fn_claim_acquire(p_dag_name, p_data);
        IF v_settle > INTERVAL '0' THEN
            COMMIT;
            IF p_verbose THEN
                RAISE NOTICE '⏳ Reivindicação de % em %: janela de assentamento de %', p_dag_name, p_data, v_settle;
            END IF;
            PERFORM pg_sleep(EXTRACT(EPOCH FROM v_settle));
            PERFORM dag_engine.fn_claim_check(p_dag_name, p_data);
        END IF;
    END IF;

    BEGIN
        -- conduit.parent_run_id: definido por conduit.trigger_dag na sessão que roda o
        -- filho, para a run já nascer ligada ao orquestrador (conduit.prev_run_date de
        -- um filho sem schedule usa o do orquestrador)
        INSERT INTO dag_engine.dag_runs (dag_name, run_date, run_type, version_id, parent_run_id,
                                         coordinator_system_identifier, coordinator_timeline,
                                         coordinator_addr, coordinator_pid, trigger_source)
        VALUES (p_dag_name, p_data, p_run_type, v_version_id,
                NULLIF(current_setting('conduit.parent_run_id', true), '')::INT,
                v_me.system_identifier, v_me.timeline, inet_server_addr(), pg_backend_pid(),
                v_source)
        RETURNING run_id INTO v_run_id;
    EXCEPTION WHEN unique_violation THEN
        v_resume := TRUE;
    END;

    IF v_resume THEN
        -- A run do dia já existe (#73). RUNNING sem coordenador vivo: é a órfã de um
        -- failover, retomada aqui (requeue). RUNNING com coordenador vivo, ou já
        -- terminada: recusa, como antes.
        SELECT r.run_id, r.status INTO v_run_id, v_status
        FROM dag_engine.dag_runs r WHERE r.dag_name = p_dag_name AND r.run_date = p_data;
        IF v_status = 'RUNNING' THEN
            SELECT o.reason INTO v_reason FROM dag_engine.fn_orphaned_runs() o WHERE o.run_id = v_run_id;
            IF v_reason IS NULL THEN
                RAISE EXCEPTION 'Run de "%" já está RUNNING em %, coordenada por %', p_dag_name, p_data,
                    COALESCE((SELECT format('nó %s, timeline %s, pid %s (lease até %s)',
                                            COALESCE(c.system_identifier::TEXT, '?'), COALESCE(c.timeline::TEXT, '?'),
                                            c.pid, c.expires_at)
                              FROM conduit.coordinators c WHERE c.run_id = v_run_id), 'outro coordenador')
                    USING ERRCODE = 'lock_not_available',
                          HINT = 'Outra sessão está executando esta run: espere-a terminar (conduit.coordinators).';
            END IF;
            PERFORM dag_engine.fn_recover_run(v_run_id, 'requeue', v_reason);
            -- A run retomada continua na versão que a criou
            SELECT v.version_id, v.spec INTO v_version_id, v_spec
            FROM dag_engine.dag_runs r JOIN dag_engine.dag_versions v ON v.version_id = r.version_id
            WHERE r.run_id = v_run_id;
            -- A run retomada passa a ter origem recovery (#91), quem quer que a retome
            -- (conduit.recover_runs ou conduit.run no mesmo dia)
            UPDATE dag_engine.dag_runs
            SET coordinator_system_identifier = v_me.system_identifier, coordinator_timeline = v_me.timeline,
                coordinator_addr = inet_server_addr(), coordinator_pid = pg_backend_pid(),
                trigger_source = 'recovery'
            WHERE run_id = v_run_id;
        ELSE
            RAISE EXCEPTION 'Run já existe para "%" em %.', p_dag_name, p_data
                USING HINT = format('Para reprocessar: CALL dag_engine.proc_clear_run(%L, %L);', p_dag_name, p_data);
        END IF;
    ELSE
        -- Esta sessão é a coordenadora da run (#75)
        PERFORM dag_engine.fn_lease_acquire(v_run_id);
    END IF;

    -- Topologia da run: o spec da versão carimbada, fixado nas instâncias. Numa run
    -- retomada elas já existem, a menos que tenham se perdido no failover
    -- (task_instances é UNLOGGED: não é replicada); aí são reconstruídas, PENDING.
    IF NOT EXISTS (SELECT 1 FROM dag_engine.task_instances WHERE run_id = v_run_id) THEN
        INSERT INTO dag_engine.task_instances (
            run_id, task_name, call_fn, call_args, dependencies, chunk_config,
            max_retries, retry_delay_seconds, task_order, is_chunk, chunk_index, parent_task, executor)
        SELECT v_run_id, r.task_name, r.call_fn, r.call_args, r.dependencies, r.chunk_config,
               r.max_retries, r.retry_delay_seconds, r.task_order,
               r.chunk_index IS NOT NULL, r.chunk_index, r.parent_task, r.executor
        FROM dag_engine.fn_spec_task_rows(v_spec) r
        ORDER BY r.task_order;
    END IF;
    PERFORM dag_engine.fn_relax_commit();
    COMMIT;

    LOOP
        -- FASE 0 (#75): a run só avança enquanto o lease for deste coordenador e a
        -- timeline do nó não mudar. Quem perde o lease cancela os próprios workers e
        -- para sem tocar no estado da run, que agora é do outro coordenador.
        v_renewed := dag_engine.fn_lease_guard(v_run_id);
        IF v_renewed THEN COMMIT; END IF;

        -- FASE 1: Coleta workers dblink que terminaram (dblink_is_busy = FALSE) e devolve
        -- a conexão ao pool da run (fn_pool_release drena o resultado e faz DISCARD ALL).
        v_collected := 0;
        FOR v_worker IN
            SELECT conn_name, task_name, remote_mode FROM dag_engine.async_workers WHERE run_id = v_run_id
        LOOP
            IF dblink_is_busy(v_worker.conn_name) = 0 THEN
                IF v_worker.remote_mode IS NOT NULL THEN
                    -- Executor remoto (#77): o resultado vem pela conexão, e o desfecho
                    -- é gravado aqui
                    PERFORM dag_engine.fn_collect_remote(v_run_id, v_worker.task_name,
                                                         v_worker.conn_name, v_worker.remote_mode);
                ELSE
                    PERFORM dag_engine.fn_pool_release(v_worker.conn_name);
                END IF;
                DELETE FROM dag_engine.async_workers WHERE conn_name = v_worker.conn_name;
                v_collected := v_collected + 1;

                IF p_verbose THEN
                    SELECT status, error_text INTO v_status, v_error
                    FROM dag_engine.task_instances
                    WHERE run_id = v_run_id AND task_name = v_worker.task_name;

                    IF v_status = 'SUCCESS' THEN
                        RAISE NOTICE '  ✅ [%] concluído (async).', v_worker.task_name;
                    ELSE
                        RAISE WARNING '  ❌ [%] falhou (async): %', v_worker.task_name, v_error;
                    END IF;
                END IF;
            END IF;
        END LOOP;
        IF v_collected > 0 THEN PERFORM dag_engine.fn_relax_commit(); COMMIT; v_sleep := 0.001; v_idle_since := clock_timestamp(); END IF;

        -- FASE 2: Há workers ainda em voo mas nenhum terminou — cancela os que
        -- excederam dag_engine.worker_timeout e aguarda 50ms
        IF v_collected = 0 AND EXISTS (
            SELECT 1 FROM dag_engine.async_workers WHERE run_id = v_run_id
        ) THEN
            CALL dag_engine.proc_collect_workers(v_run_id, p_verbose);
            PERFORM pg_sleep(v_sleep);
            v_sleep := LEAST(v_sleep * 2, CASE WHEN clock_timestamp() - v_idle_since < INTERVAL '1 second'
                                                THEN 0.01 ELSE 0.05 END);
            CONTINUE;
        END IF;

        -- FASE 3: Despacha todas as tasks elegíveis da wave atual
        -- (deps são SUCCESS pois workers terminados foram coletados na FASE 1)
        -- Uma task que terminou depois da FASE 0 pode ter sido a que tirou o lease
        -- deste coordenador (ou ele pode ter mudado de dono no meio): antes de
        -- despachar as dependentes que ela liberou, o lease é conferido de novo.
        IF v_collected > 0 THEN
            PERFORM dag_engine.fn_lease_guard(v_run_id);
        END IF;
        v_dispatched := 0;
        FOR v_task IN
            SELECT ti.task_name, ti.call_fn, ti.call_args, ti.chunk_config, ti.chunk_index, ti.executor
            FROM dag_engine.task_instances ti
            WHERE ti.run_id = v_run_id
              AND ti.status = 'PENDING'
              AND (ti.retry_after_ts IS NULL OR ti.retry_after_ts <= clock_timestamp())
              -- Toda dependência precisa ter instância SUCCESS NESTA run. Uma dependência
              -- sem instância (task fora do DAG) nunca libera a task → DEADLOCK explícito.
              AND NOT EXISTS (
                  SELECT 1 FROM unnest(ti.dependencies) AS dep
                  WHERE NOT EXISTS (
                      SELECT 1 FROM dag_engine.task_instances dep_ti
                      WHERE dep_ti.run_id = v_run_id
                        AND dep_ti.task_name = dep
                        AND dep_ti.status = 'SUCCESS')
              )
              AND dag_engine.fn_try_acquire_task(v_run_id, ti.task_name)
            ORDER BY ti.task_order
            FOR UPDATE OF ti SKIP LOCKED
        LOOP
            IF p_verbose THEN
                RAISE NOTICE '  --> 📤 Despachando: [%]%', v_task.task_name, COALESCE(' em ' || v_task.executor, '');
            END IF;
            IF v_task.executor IS NOT NULL THEN
                -- Executor remoto (#77): só os argumentos; CALL ou SELECT pelo catálogo de lá
                PERFORM dag_engine.fn_dispatch_remote(v_run_id, v_task.task_name, v_task.executor, v_task.call_fn,
                    dag_engine.fn_build_call_args(v_task.call_args, p_data, v_task.chunk_index, v_task.chunk_config));
            ELSE
                v_sql := dag_engine.fn_build_call_sql(
                    v_task.call_fn, v_task.call_args, p_data, v_task.chunk_index, v_task.chunk_config);
                CALL dag_engine.proc_dispatch_task(v_run_id, v_task.task_name, v_sql);
            END IF;
            v_dispatched := v_dispatched + 1;
        END LOOP;

        IF v_dispatched > 0 THEN
            PERFORM dag_engine.fn_relax_commit();
            COMMIT;
            v_sleep := 0.001; v_idle_since := clock_timestamp();
            CONTINUE;
        END IF;

        -- FASE 4: Nada coletado, nada despachado — avalia estado final
        IF EXISTS (SELECT 1 FROM dag_engine.async_workers WHERE run_id = v_run_id) THEN
            -- Workers ainda em voo (busy); aguarda próxima iteração
            PERFORM pg_sleep(v_sleep);
            v_sleep := LEAST(v_sleep * 2, CASE WHEN clock_timestamp() - v_idle_since < INTERVAL '1 second'
                                                THEN 0.01 ELSE 0.05 END);
            CONTINUE;
        END IF;

        SELECT COUNT(*) INTO v_pending_count FROM dag_engine.task_instances
        WHERE run_id = v_run_id AND status = 'PENDING';

        IF v_pending_count > 0 THEN
            IF EXISTS (
                SELECT 1 FROM dag_engine.task_instances
                WHERE run_id = v_run_id AND status = 'PENDING'
                  AND retry_after_ts > clock_timestamp()
            ) THEN
                PERFORM pg_sleep(1);
            ELSE
                UPDATE dag_engine.dag_runs SET status = 'DEADLOCK', end_ts = clock_timestamp()
                WHERE run_id = v_run_id;
                COMMIT;
                RAISE WARNING '💀 Deadlock Topológico: tasks pendentes irresolvíveis.';
                EXIT;
            END IF;
        ELSE
            IF EXISTS (
                SELECT 1 FROM dag_engine.task_instances
                WHERE run_id = v_run_id AND status IN ('FAILED', 'UPSTREAM_FAILED')
            ) THEN
                UPDATE dag_engine.dag_runs SET status = 'FAILED', end_ts = clock_timestamp()
                WHERE run_id = v_run_id;
                RAISE WARNING '❌ DAG % finalizada com falhas.', p_data;
            ELSE
                -- Commit síncrono (o padrão da sessão): torna durável a run inteira
                UPDATE dag_engine.dag_runs SET status = 'SUCCESS', end_ts = clock_timestamp()
                WHERE run_id = v_run_id;
                IF p_verbose THEN RAISE NOTICE '✅ DAG % finalizada com sucesso!', p_data; END IF;
            END IF;
            COMMIT;
            EXIT;
        END IF;
    END LOOP;

    PERFORM dag_engine.fn_pool_close(v_run_id);
    -- Run fechada: o lease sai de conduit.coordinators
    DELETE FROM dag_engine.coordinator_lease WHERE run_id = v_run_id AND pid = pg_backend_pid();

    CALL dag_medallion.proc_run_medallion(v_run_id);
    COMMIT;

    SELECT status INTO v_status FROM dag_engine.dag_runs WHERE run_id = v_run_id;
    IF v_status <> 'SUCCESS' AND p_raise_on_failure THEN
        RAISE EXCEPTION 'DAG "%" em %: run % terminou com status %.', p_dag_name, p_data, v_run_id, v_status
            USING HINT = format('Detalhes: SELECT task_name, status, error_text FROM dag_engine.task_instances WHERE run_id = %s;', v_run_id);
    END IF;
END;
$$;

-- 9.12 proc_cleanup_orphan_workers: drena e fecha conexões dblink órfãs
-- Chamado por proc_clear_run antes de deletar metadados do run.
CREATE OR REPLACE PROCEDURE dag_engine.proc_cleanup_orphan_workers(p_run_id INT)
LANGUAGE plpgsql AS $$
DECLARE
    v_worker RECORD;
BEGIN
    FOR v_worker IN
        SELECT conn_name FROM dag_engine.async_workers WHERE run_id = p_run_id
    LOOP
        BEGIN
            PERFORM dblink_get_result(v_worker.conn_name);
            PERFORM dblink_disconnect(v_worker.conn_name);
        EXCEPTION WHEN OTHERS THEN NULL; END;
    END LOOP;

    DELETE FROM dag_engine.async_workers WHERE run_id = p_run_id;
    PERFORM dag_engine.fn_pool_close(p_run_id);

    UPDATE dag_engine.task_instances
    SET status      = 'FAILED',
        worker_conn = NULL,
        error_text  = 'Worker órfão: conexão terminada pelo cleanup'
    WHERE run_id = p_run_id AND status = 'RUNNING';

    RAISE NOTICE '🧹 Workers órfãos do run_id % limpos.', p_run_id;
END;
$$;

-- 9.13 proc_clear_run: sobrescreve versão anterior — inclui cleanup de workers órfãos
DROP PROCEDURE IF EXISTS dag_engine.proc_clear_run(DATE);
DROP PROCEDURE IF EXISTS dag_engine.proc_clear_run(DATE, BOOLEAN);
CREATE OR REPLACE PROCEDURE dag_engine.proc_clear_run(p_dag_name TEXT, p_date DATE, p_verbose BOOLEAN DEFAULT TRUE)
LANGUAGE plpgsql AS $$
DECLARE
    v_run_id INT;
    v_child  RECORD;
BEGIN
    SELECT run_id INTO v_run_id FROM dag_engine.dag_runs
    WHERE dag_name = p_dag_name AND run_date = p_date;
    IF NOT FOUND THEN
        -- Reivindicação sem run (#103): de outro nó cuja run não chegou aqui, ou que caiu
        -- antes de criá-la. Limpar a data a libera.
        DELETE FROM dag_engine.run_claims WHERE dag_name = p_dag_name AND run_date = p_date;
        IF FOUND THEN
            IF p_verbose THEN RAISE NOTICE '🗑️ Reivindicação de % em % removida. Data livre.', p_dag_name, p_date; END IF;
            RETURN;
        END IF;
        RAISE EXCEPTION 'Nenhuma execução encontrada para o DAG "%" na data %', p_dag_name, p_date;
    END IF;

    IF EXISTS (SELECT 1 FROM dag_engine.dag_runs WHERE run_id = v_run_id AND status = 'RUNNING') THEN
        RAISE EXCEPTION '🚫 Run de % está RUNNING. Interrompa o worker antes de limpar.', p_date;
    END IF;

    -- DAG de DAGs: limpar a run de um orquestrador limpa também as runs que ele disparou
    FOR v_child IN SELECT dag_name, run_date FROM dag_engine.dag_runs WHERE parent_run_id = v_run_id LOOP
        CALL dag_engine.proc_clear_run(v_child.dag_name, v_child.run_date, p_verbose);
    END LOOP;

    -- Fecha conexões dblink órfãs antes de deletar metadados
    CALL dag_engine.proc_cleanup_orphan_workers(v_run_id);

    -- Cubo de ocupação (#94): carrega os minutos fechados antes que as transições sumam.
    -- A ocupação passada fica: os workers estiveram ocupados, e uma nova execução da
    -- data cai em outros minutos.
    CALL dag_medallion.proc_upsert_occupancy_cube();

    DELETE FROM dag_medallion.brnz_state_transitions_snap WHERE run_id = v_run_id;
    DELETE FROM dag_medallion.brnz_task_instances_snap    WHERE run_id = v_run_id;
    DELETE FROM dag_medallion.gold_execution_cube         WHERE run_id = v_run_id;
    DELETE FROM dag_medallion.gold_quality_cube           WHERE run_id = v_run_id;
    DELETE FROM dag_medallion.gold_run_cube               WHERE run_id = v_run_id;   -- #91
    -- #93: os incidentes cuja recuperação pode depender da run são recalculados no fim
    DELETE FROM dag_medallion.gold_incident_cube          WHERE dag_name = p_dag_name
        AND (recovered_at IS NULL OR recovered_at >= COALESCE((SELECT start_ts FROM dag_engine.dag_runs WHERE run_id = v_run_id), '-infinity'));
    DELETE FROM dag_medallion.fato_task_exec              WHERE run_id = v_run_id;
    DELETE FROM dag_medallion.dim_run                     WHERE run_id = v_run_id;

    DELETE FROM dag_engine.state_transitions WHERE run_id = v_run_id;
    DELETE FROM dag_engine.task_instances     WHERE run_id = v_run_id;
    DELETE FROM dag_engine.dag_runs           WHERE run_id = v_run_id;
    DELETE FROM dag_engine.run_claims         WHERE dag_name = p_dag_name AND run_date = p_date;   -- #103
    CALL dag_medallion.proc_upsert_incident_cube(p_dag_name);   -- #93

    IF p_verbose THEN RAISE NOTICE '🗑️ Run de % limpada. Pronto para re-execução.', p_date; END IF;
END;
$$;

-- 9.14 proc_reset_dag: remove TODO o estado de um único DAG (runs, versões, tasks,
-- telemetria medallion, alertas e job pg_cron), sem tocar nos demais DAGs.
-- Útil para recomeçar um exemplo do zero (version_id volta a ser a primeira do DAG).
-- Não remove dados de negócio: as tabelas escritas pelas tasks são do usuário.
CREATE OR REPLACE PROCEDURE dag_engine.proc_reset_dag(p_dag_name TEXT, p_verbose BOOLEAN DEFAULT TRUE)
LANGUAGE plpgsql AS $$
DECLARE
    v_runs     INT[];
    v_versions INT[];
    v_tasks    TEXT[];
BEGIN
    SELECT COALESCE(array_agg(run_id), '{}') INTO v_runs
    FROM dag_engine.dag_runs WHERE dag_name = p_dag_name;

    SELECT COALESCE(array_agg(version_id), '{}') INTO v_versions
    FROM dag_engine.dag_versions WHERE dag_name = p_dag_name;

    -- Nomes atuais + históricos (inclui sub-tasks de chunking já removidas do spec)
    SELECT COALESCE(array_agg(DISTINCT task_name), '{}') INTO v_tasks
    FROM (
        SELECT task_name FROM dag_engine.tasks WHERE dag_name = p_dag_name
        UNION
        SELECT task_name FROM dag_engine.task_instances WHERE run_id = ANY(v_runs)
    ) t;

    -- Conexões dblink ainda abertas para runs deste DAG
    FOR i IN 1 .. COALESCE(array_length(v_runs, 1), 0) LOOP
        CALL dag_engine.proc_cleanup_orphan_workers(v_runs[i]);
    END LOOP;

    -- Telemetria medallion (filhos antes dos pais)
    DELETE FROM dag_medallion.brnz_state_transitions_snap WHERE run_id = ANY(v_runs);
    DELETE FROM dag_medallion.brnz_task_instances_snap    WHERE run_id = ANY(v_runs);
    DELETE FROM dag_medallion.gold_execution_cube         WHERE run_id = ANY(v_runs);
    DELETE FROM dag_medallion.gold_quality_cube           WHERE run_id = ANY(v_runs);
    DELETE FROM dag_medallion.gold_occupancy_cube         WHERE dag_name = p_dag_name;
    DELETE FROM dag_medallion.gold_run_cube               WHERE run_id = ANY(v_runs);   -- #91
    DELETE FROM dag_medallion.gold_change_cube            WHERE dag_name = p_dag_name;  -- #93
    DELETE FROM dag_medallion.gold_incident_cube          WHERE dag_name = p_dag_name;  -- #93
    DELETE FROM dag_medallion.fato_task_exec              WHERE run_id = ANY(v_runs);
    DELETE FROM dag_medallion.dim_run                     WHERE dag_name = p_dag_name;
    DELETE FROM dag_medallion.dim_dependency_edge         WHERE dag_name = p_dag_name;
    DELETE FROM dag_medallion.task_health_cumulative      WHERE version_id = ANY(v_versions);
    DELETE FROM dag_medallion.task_health_array_mensal    WHERE version_id = ANY(v_versions);
    -- task_name só é único dentro do DAG (#28): linhas sem DAG são de bancos antigos
    DELETE FROM dag_medallion.dim_task  WHERE dag_name = p_dag_name OR (dag_name IS NULL AND task_name = ANY(v_tasks));
    DELETE FROM dag_engine.alert_log    WHERE dag_name = p_dag_name OR (dag_name IS NULL AND task_name = ANY(v_tasks));

    -- Estado operacional
    DELETE FROM dag_engine.async_workers     WHERE run_id = ANY(v_runs);
    DELETE FROM dag_engine.state_transitions WHERE run_id = ANY(v_runs);
    DELETE FROM dag_engine.task_instances    WHERE run_id = ANY(v_runs);
    DELETE FROM dag_engine.dag_runs          WHERE dag_name = p_dag_name;
    DELETE FROM dag_engine.run_claims        WHERE dag_name = p_dag_name;   -- #103
    UPDATE dag_engine.dag_versions SET parent_version = NULL WHERE dag_name = p_dag_name;
    DELETE FROM dag_engine.dag_versions      WHERE dag_name = p_dag_name;
    DELETE FROM dag_engine.tasks             WHERE dag_name = p_dag_name;

    -- Job pg_cron (se pg_cron estiver instalado)
    IF EXISTS (SELECT 1 FROM pg_extension WHERE extname = 'pg_cron') THEN
        BEGIN
            PERFORM cron.unschedule('dag_run_' || p_dag_name);
        EXCEPTION WHEN OTHERS THEN NULL;
        END;
    END IF;

    IF p_verbose THEN
        RAISE NOTICE '🧹 DAG "%" resetado: % run(s), % versão(ões), % task(s) removidas.',
            p_dag_name, COALESCE(array_length(v_runs, 1), 0),
            COALESCE(array_length(v_versions, 1), 0), COALESCE(array_length(v_tasks, 1), 0);
    END IF;
END;
$$;
