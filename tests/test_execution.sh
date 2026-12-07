#!/bin/bash
# ==============================================================================
# Execução: paralelismo async (dblink), ordem por dependências, transições de
# estado, retries, propagação de falha, fallback síncrono, timeout de worker,
# chunking hash/range com dados reais (cada linha processada exatamente uma vez), pelos
# tokens em call_args e por conduit.in_chunk / conduit.chunk_window (SQL estático),
# volume processado (conduit.report_rows e funções que retornam contagem)
# ==============================================================================
source "$(dirname "${BASH_SOURCE[0]}")/lib.sh"

DAGS=(ex_par ex_retry ex_retry_fail ex_fail ex_sync ex_timeout ex_hash ex_range ex_rows ex_hash_fn ex_range_fn ex_win)
reset_dags "${DAGS[@]}"

# Configuração por banco (vale para as próximas sessões: o coordenador lê o GUC)
set_db_guc()   { sql "DO \$\$ BEGIN EXECUTE format('ALTER DATABASE %I SET $1 = %L', current_database(), '$2'); END \$\$" >/dev/null; }
reset_db_guc() { sql "DO \$\$ BEGIN EXECUTE format('ALTER DATABASE %I RESET $1', current_database()); END \$\$" >/dev/null; }

sql_script >/dev/null <<'SQL'
DROP SCHEMA IF EXISTS t_ex CASCADE;
CREATE SCHEMA t_ex;
-- 200 itens com timestamps no dia, incluindo as bordas das janelas de 4 chunks
CREATE TABLE t_ex.items (id INT PRIMARY KEY, ts TIMESTAMP);
INSERT INTO t_ex.items
SELECT i, '2024-04-01'::timestamp + (i * interval '431.995 seconds') FROM generate_series(0, 199) i;
INSERT INTO t_ex.items VALUES
    (1000, '2024-04-01 05:59:59.999999'), (1001, '2024-04-01 06:00:00'),
    (1002, '2024-04-01 05:59:59.5'),      (1003, '2024-04-01 23:59:59.999999'),
    (1004, '2024-04-01 00:00:00');
CREATE TABLE t_ex.out_hash  (id INT, chunk TEXT);
CREATE TABLE t_ex.out_range (id INT);
CREATE PROCEDURE t_ex.process_hash(p DATE, f TEXT)
LANGUAGE plpgsql AS $$
DECLARE v_n BIGINT;
BEGIN
    EXECUTE format('INSERT INTO t_ex.out_hash SELECT id, %L FROM t_ex.items WHERE %s', f, f);
    GET DIAGNOSTICS v_n = ROW_COUNT;
    PERFORM conduit.report_rows(v_n);
END $$;
-- Volume: informado em partes, retornado por função, os dois juntos, retorno não numérico
CREATE PROCEDURE t_ex.rows_in_parts(p DATE)
LANGUAGE plpgsql AS $$
BEGIN
    PERFORM conduit.report_rows(3);
    PERFORM conduit.report_rows(4);
    PERFORM conduit.report_rows(NULL);
END $$;
CREATE FUNCTION t_ex.rows_returned(p DATE) RETURNS BIGINT
LANGUAGE sql AS $$ SELECT 42::BIGINT $$;
CREATE FUNCTION t_ex.rows_both(p DATE) RETURNS INT
LANGUAGE plpgsql AS $$ BEGIN PERFORM conduit.report_rows(5); RETURN 99; END $$;
CREATE FUNCTION t_ex.rows_text(p DATE) RETURNS TEXT
LANGUAGE sql AS $$ SELECT '123' $$;
CREATE PROCEDURE t_ex.process_range(p DATE, s TIMESTAMP, e TIMESTAMP)
LANGUAGE sql AS $$
    INSERT INTO t_ex.out_range SELECT id FROM t_ex.items WHERE ts BETWEEN s AND e
$$;
-- Chunking sem SQL dinâmico: a rotina mantém a assinatura (só a data) e filtra com as funções
CREATE TABLE t_ex.out_hash_fn  (id INT, idx TEXT, run_date DATE);
CREATE TABLE t_ex.out_range_fn (id INT, win TEXT);
CREATE TABLE t_ex.windows (task TEXT, win TEXT);
CREATE PROCEDURE t_ex.process_hash_fn(p DATE)
LANGUAGE plpgsql AS $$
DECLARE v_n BIGINT;
BEGIN
    INSERT INTO t_ex.out_hash_fn
    SELECT id, current_setting('conduit.chunk_index'), p FROM t_ex.items WHERE conduit.in_chunk(id);
    GET DIAGNOSTICS v_n = ROW_COUNT;
    PERFORM conduit.report_rows(v_n);
END $$;
CREATE PROCEDURE t_ex.process_range_fn(p DATE)
LANGUAGE sql AS $$
    INSERT INTO t_ex.out_range_fn SELECT id, conduit.chunk_window()::TEXT FROM t_ex.items WHERE ts <@ conduit.chunk_window()
$$;
-- Em quais dos 4 chunks hash um valor cai (simula o chunk corrente na sessão)
CREATE FUNCTION t_ex.chunks_of(v INT) RETURNS TEXT
LANGUAGE plpgsql AS $$
DECLARE v_out TEXT[] := '{}';
BEGIN
    PERFORM set_config('conduit.chunk_method', 'hash', true);
    PERFORM set_config('conduit.chunk_buckets', '4', true);
    PERFORM set_config('conduit.chunk_hash_buckets', '4', true);   -- o que fn_bgw_task define num chunk hash
    FOR i IN 0..3 LOOP
        PERFORM set_config('conduit.chunk_index', i::TEXT, true);
        PERFORM set_config('conduit.chunk_hash_index', i::TEXT, true);
        IF conduit.in_chunk(v) THEN v_out := v_out || i::TEXT; END IF;
        -- a forma escrita (Citus) escolhe o mesmo chunk
        IF v IS NOT NULL AND conduit.in_chunk(v) IS DISTINCT FROM ((hashtext(v::text) & 2147483647) % conduit.chunk_modulus() = conduit.chunk_slot()) THEN
            RAISE EXCEPTION 'chunk_modulus/chunk_slot divergem de in_chunk para %', v;
        END IF;
    END LOOP;
    RETURN array_to_string(v_out, ',');
END $$;
CREATE PROCEDURE t_ex.window_of(p DATE)
LANGUAGE sql AS $$
    INSERT INTO t_ex.windows VALUES ('window_of', conduit.chunk_window()::TEXT || '|' || conduit.in_chunk(42))
$$;
SQL

section "Paralelismo e ordem"
deploy "$(spec ex_par '[
  {"task_name":"ex_par_root","call_fn":"t.ok"},
  {"task_name":"ex_par_a","call_fn":"t.sleep","call_args":["$1",0.6],"dependencies":["ex_par_root"]},
  {"task_name":"ex_par_b","call_fn":"t.sleep","call_args":["$1",0.6],"dependencies":["ex_par_root"]},
  {"task_name":"ex_par_join","call_fn":"t.echo","call_args":["$1",{"literal":"join"}],"dependencies":["ex_par_a","ex_par_b"]}
]')"
expect_ok "run de DAG em losango" "CALL conduit.run('ex_par', '2024-04-01')"
expect_true "tasks irmãs rodam em paralelo (as janelas de sleep se sobrepõem)" \
    "SELECT MAX(at) FILTER (WHERE task = 'sleep_start') < MIN(at) FILTER (WHERE task = 'sleep_end')
     FROM t.log WHERE run_date = '2024-04-01' AND task LIKE 'sleep_%'"
expect_true "join só roda depois das duas dependências" \
    "SELECT (SELECT at FROM t.log WHERE task = 'echo' AND a = 'join' AND run_date = '2024-04-01')
          > (SELECT MAX(at) FROM t.log WHERE task = 'sleep_end' AND run_date = '2024-04-01')"
expect_true "root termina antes das irmãs começarem" \
    "SELECT (SELECT at FROM t.log WHERE task = 'ok' AND run_date = '2024-04-01')
          < (SELECT MIN(at) FROM t.log WHERE task = 'sleep_start' AND run_date = '2024-04-01')"
expect_value "run SUCCESS, INCREMENTAL, ligada à versão ativa" "SUCCESS|INCREMENTAL|true" \
    "SELECT r.status || '|' || r.run_type || '|' || (r.version_id = v.version_id)
     FROM dag_engine.dag_runs r JOIN dag_engine.dag_versions v ON v.dag_name = r.dag_name AND v.is_active
     WHERE r.dag_name = 'ex_par'"
expect_value "tasks executadas por workers dblink assíncronos" "4" \
    "SELECT COUNT(*) FROM conduit.run_status('ex_par') WHERE worker LIKE 'dag_pool_%'"
expect_value "transições registradas: NONE→PENDING→RUNNING→SUCCESS" "NONE>PENDING,PENDING>RUNNING,RUNNING>SUCCESS" \
    "SELECT string_agg(old_state || '>' || new_state, ',' ORDER BY transition_id)
     FROM dag_engine.state_transitions st JOIN dag_engine.dag_runs r USING (run_id)
     WHERE r.dag_name = 'ex_par' AND st.task_name = 'ex_par_root'"
expect_value "transições da run: NONE→RUNNING→SUCCESS" "NONE>RUNNING,RUNNING>SUCCESS" \
    "SELECT string_agg(old_state || '>' || new_state, ',' ORDER BY transition_id)
     FROM dag_engine.state_transitions st JOIN dag_engine.dag_runs r USING (run_id)
     WHERE r.dag_name = 'ex_par' AND st.task_name IS NULL"
expect_true "duração das tasks é registrada" \
    "SELECT bool_and(duration_ms >= 600) FROM conduit.run_status('ex_par') WHERE task_name IN ('ex_par_a', 'ex_par_b')"
expect_value "nenhum worker fica pendurado" "0" "SELECT COUNT(*) FROM dag_engine.async_workers"
expect_true "fn_try_acquire_task concede o lock consultivo" "SELECT dag_engine.fn_try_acquire_task(999999, 'ex_par_root')"

section "Retries"
deploy "$(spec ex_retry '[{"task_name":"ex_retry_a","call_fn":"t.flaky","call_args":["$1",2],"max_retries":2,"retry_delay_seconds":0}]')"
expect_ok "task com 2 falhas transitórias e max_retries 2 termina SUCCESS" "CALL conduit.run('ex_retry', '2024-04-02')"
expect_value "sucesso na 3ª tentativa" "SUCCESS|3" \
    "SELECT status || '|' || attempt FROM conduit.run_status('ex_retry')"
expect_value "a rotina rodou 3 vezes" "3" "SELECT n FROM t.attempts WHERE task = 'flaky' AND run_date = '2024-04-02'"
deploy "$(spec ex_retry_fail '[{"task_name":"ex_retry_fail_a","call_fn":"t.flaky","call_args":["$1",5],"max_retries":1,"retry_delay_seconds":0}]')"
expect_error "retries esgotados terminam a run em FAILED" 'terminou com status FAILED' \
    "CALL conduit.run('ex_retry_fail', '2024-04-03')"
expect_value "task FAILED após 2 tentativas, com o último erro" "FAILED|2|falha transitória 2 de 5" \
    "SELECT status || '|' || attempt || '|' || error FROM conduit.run_status('ex_retry_fail')"

section "Propagação de falha"
deploy "$(spec ex_fail '[
  {"task_name":"ex_fail_root","call_fn":"t.ok"},
  {"task_name":"ex_fail_bad","call_fn":"t.always_fail","dependencies":["ex_fail_root"]},
  {"task_name":"ex_fail_child","call_fn":"t.ok","dependencies":["ex_fail_bad"]},
  {"task_name":"ex_fail_grandchild","call_fn":"t.ok","dependencies":["ex_fail_child"]},
  {"task_name":"ex_fail_sibling","call_fn":"t.ok","dependencies":["ex_fail_root"]}
]')"
expect_ok "raise_on_failure => false só registra a falha" \
    "CALL conduit.run('ex_fail', '2024-04-04', raise_on_failure => false)"
expect_value "falha propaga UPSTREAM_FAILED a toda a descendência; ramo irmão segue" \
    "ex_fail_bad:FAILED,ex_fail_child:UPSTREAM_FAILED,ex_fail_grandchild:UPSTREAM_FAILED,ex_fail_root:SUCCESS,ex_fail_sibling:SUCCESS" \
    "SELECT string_agg(task_name || ':' || status, ',' ORDER BY task_name) FROM conduit.run_status('ex_fail')"
expect_value "erro propagado indica a origem" "Propagado de: ex_fail_bad" \
    "SELECT error FROM conduit.run_status('ex_fail') WHERE task_name = 'ex_fail_grandchild'"
expect_value "run FAILED com o erro original" "FAILED|ex_fail_bad: sempre falha (2024-04-04)" \
    "SELECT status || '|' || first_error FROM conduit.runs WHERE dag_name = 'ex_fail'"
expect_value "só root e irmão executaram (descendentes da falha não rodam)" "2" \
    "SELECT COUNT(*) FROM t.log WHERE run_date = '2024-04-04' AND task = 'ok'"

section "Fallback síncrono (dblink inacessível)"
deploy "$(spec ex_sync '[{"task_name":"ex_sync_a","call_fn":"t.ok"},{"task_name":"ex_sync_b","call_fn":"t.ok","dependencies":["ex_sync_a"]}]')"
set_db_guc dag_engine.worker_dsn "host=/nonexistent port=1 dbname=nada connect_timeout=1"
expect_ok "run com DSN de worker inválido executa inline" "CALL conduit.run('ex_sync', '2024-04-05')"
reset_db_guc dag_engine.worker_dsn
expect_value "tasks marcadas SYNC_FALLBACK e SUCCESS" "SYNC_FALLBACK:SUCCESS,SYNC_FALLBACK:SUCCESS" \
    "SELECT string_agg(worker || ':' || status, ',') FROM conduit.run_status('ex_sync')"
deploy "$(spec ex_sync '[{"task_name":"ex_sync_a","call_fn":"t.ok"},{"task_name":"ex_sync_b","call_fn":"t.always_fail","dependencies":["ex_sync_a"]}]')"
set_db_guc dag_engine.worker_dsn "host=/nonexistent port=1 dbname=nada connect_timeout=1"
expect_error "falha síncrona também termina a run em FAILED" 'terminou com status FAILED' \
    "CALL conduit.run('ex_sync', '2024-04-06')"
reset_db_guc dag_engine.worker_dsn

section "Timeout de worker travado"
deploy "$(spec ex_timeout '[
  {"task_name":"ex_timeout_slow","call_fn":"t.sleep","call_args":["$1",30]},
  {"task_name":"ex_timeout_after","call_fn":"t.ok","dependencies":["ex_timeout_slow"]}
]')"
set_db_guc dag_engine.worker_timeout "1s"
t0=$SECONDS
expect_error "worker acima do timeout é cancelado e a run falha" 'terminou com status FAILED' \
    "CALL conduit.run('ex_timeout', '2024-04-07')"
elapsed=$((SECONDS - t0))
reset_db_guc dag_engine.worker_timeout
if [[ $elapsed -lt 10 ]]; then pass "cancelamento acontece no timeout (${elapsed}s), sem esperar a task"
else fail "cancelamento demorou ${elapsed}s"; fi
expect_value "task FAILED por timeout e dependente UPSTREAM_FAILED" \
    "ex_timeout_after:UPSTREAM_FAILED,ex_timeout_slow:FAILED:Worker timeout: cancelado após 00:00:01" \
    "SELECT string_agg(task_name || ':' || status || COALESCE(':' || NULLIF(error, 'Propagado de: ex_timeout_slow'), ''), ','
                       ORDER BY task_name) FROM conduit.run_status('ex_timeout')"
sleep 1
expect_value "sessão remota do worker foi encerrada" "0" \
    "SELECT COUNT(*) FROM pg_stat_activity WHERE datname = current_database()
       AND query LIKE '%fn_bgw_task%ex_timeout_slow%' AND pid <> pg_backend_pid()"
expect_value "nenhum worker fica registrado" "0" "SELECT COUNT(*) FROM dag_engine.async_workers"

section "Chunking hash com dados (cada linha exatamente uma vez)"
deploy "$(spec ex_hash '[
  {"task_name":"ex_hash_prep","call_fn":"t.ok"},
  {"task_name":"ex_hash_proc","call_fn":"t_ex.process_hash","call_args":["$1","$chunk_filter"],
   "dependencies":["ex_hash_prep"],"chunk_config":{"column":"id","method":"hash","buckets":4}},
  {"task_name":"ex_hash_after","call_fn":"t.echo","call_args":["$1",{"literal":"after_hash"}],"dependencies":["ex_hash_proc"]}
]')"
expect_value "task pai é substituída por 4 sub-tasks com a dependência do pai" "ex_hash_proc_chunk_0,ex_hash_proc_chunk_1,ex_hash_proc_chunk_2,ex_hash_proc_chunk_3|{ex_hash_prep}" \
    "SELECT string_agg(task_name, ',' ORDER BY task_name) || '|' || MIN(dependencies::text)
     FROM dag_engine.tasks WHERE dag_name = 'ex_hash' AND task_name LIKE 'ex_hash_proc%'"
expect_value "task downstream passa a depender de todos os chunks" "4" \
    "SELECT cardinality(dependencies) FROM dag_engine.tasks WHERE task_name = 'ex_hash_after'"
expect_ok "run com chunking hash" "CALL conduit.run('ex_hash', '2024-04-01')"
expect_value "todas as 205 linhas processadas, nenhuma repetida" "205|205" \
    "SELECT COUNT(*) || '|' || COUNT(DISTINCT id) FROM t_ex.out_hash"
expect_value "cada chunk recebeu um predicado distinto" "4" "SELECT COUNT(DISTINCT chunk) FROM t_ex.out_hash"
expect_true "downstream roda depois de todos os chunks" \
    "SELECT (SELECT at FROM t.log WHERE a = 'after_hash') > ALL (
        SELECT ti.end_ts FROM dag_engine.task_instances ti JOIN dag_engine.dag_runs r USING (run_id)
        WHERE r.dag_name = 'ex_hash' AND ti.task_name LIKE 'ex_hash_proc_chunk_%')"

expect_value "cada chunk informa o próprio volume; a soma cobre todas as linhas" "4|205" \
    "SELECT COUNT(*) || '|' || SUM(rows_processed) FROM conduit.run_status('ex_hash', '2024-04-01')
     WHERE task_name LIKE 'ex_hash_proc_chunk_%' AND rows_processed > 0"

section "Chunking range com dados (bordas das janelas)"
deploy "$(spec ex_range '[{"task_name":"ex_range_proc","call_fn":"t_ex.process_range",
   "call_args":["$1","$range_start","$range_end"],"chunk_config":{"column":"ts","buckets":4}}]')"
expect_ok "run com chunking range" "CALL conduit.run('ex_range', '2024-04-01')"
expect_value "todas as linhas do dia processadas exatamente uma vez, inclusive nas bordas" "205|205" \
    "SELECT COUNT(*) || '|' || COUNT(DISTINCT id) FROM t_ex.out_range"
expect_value "borda 05:59:59.999999 / 06:00:00 / 23:59:59.999999 cobertas" "5" \
    "SELECT COUNT(*) FROM t_ex.out_range WHERE id BETWEEN 1000 AND 1004"

section "Chunking com conduit.in_chunk / conduit.chunk_window (SQL estático)"
deploy "$(spec ex_hash_fn '[{"task_name":"ex_hash_fn_proc","call_fn":"t_ex.process_hash_fn",
   "chunk_config":{"method":"hash","buckets":4}}]')"
expect_value "deploy aceita a rotina que chama conduit.in_chunk, sem tokens nem column" "4" \
    "SELECT COUNT(*) FROM dag_engine.tasks WHERE dag_name = 'ex_hash_fn'"
expect_ok "run com chunking hash por in_chunk" "CALL conduit.run('ex_hash_fn', '2024-04-01')"
expect_value "todas as 205 linhas processadas, nenhuma repetida" "205|205|4" \
    "SELECT COUNT(*) || '|' || COUNT(DISTINCT id) || '|' || COUNT(DISTINCT idx) FROM t_ex.out_hash_fn WHERE run_date = '2024-04-01'"
expect_value "in_chunk é o mesmo predicado do token \$chunk_filter (mesmo chunk para cada linha)" "205|0" \
    "SELECT COUNT(*) || '|' || COUNT(*) FILTER (WHERE right(h.chunk, 1) <> f.idx)
     FROM t_ex.out_hash h JOIN t_ex.out_hash_fn f USING (id) WHERE f.run_date = '2024-04-01'"
expect_value "cada chunk informa o próprio volume" "205" \
    "SELECT SUM(rows_processed) FROM conduit.run_status('ex_hash_fn', '2024-04-01')"
set_db_guc dag_engine.worker_dsn "host=/nonexistent port=1 dbname=nada connect_timeout=1"
expect_ok "chunking por in_chunk no fallback síncrono" "CALL conduit.run('ex_hash_fn', '2024-04-02')"
reset_db_guc dag_engine.worker_dsn
expect_value "fallback síncrono: o chunk de cada task não vaza para a próxima" "SYNC_FALLBACK|205|205|4" \
    "SELECT (SELECT MIN(worker) FROM conduit.run_status('ex_hash_fn', '2024-04-02')) || '|' ||
            COUNT(*) || '|' || COUNT(DISTINCT id) || '|' || COUNT(DISTINCT idx)
     FROM t_ex.out_hash_fn WHERE run_date = '2024-04-02'"

deploy "$(spec ex_range_fn '[{"task_name":"ex_range_fn_proc","call_fn":"t_ex.process_range_fn","chunk_config":{"buckets":4}}]')"
expect_ok "run com chunking range por chunk_window" "CALL conduit.run('ex_range_fn', '2024-04-01')"
expect_value "todas as linhas do dia exatamente uma vez, em 4 janelas" "205|205|4" \
    "SELECT COUNT(*) || '|' || COUNT(DISTINCT id) || '|' || COUNT(DISTINCT win) FROM t_ex.out_range_fn"
expect_value "bordas 05:59:59.999999 / 06:00:00 / 23:59:59.999999 cobertas" "5" \
    "SELECT COUNT(*) FROM t_ex.out_range_fn WHERE id BETWEEN 1000 AND 1004"
expect_value "janelas semiabertas [início, fim), contíguas, cobrindo o dia" \
    '["2024-04-01 00:00:00","2024-04-01 06:00:00"),["2024-04-01 06:00:00","2024-04-01 12:00:00"),["2024-04-01 12:00:00","2024-04-01 18:00:00"),["2024-04-01 18:00:00","2024-04-02 00:00:00")' \
    "SELECT string_agg(DISTINCT win, ',' ORDER BY win) FROM t_ex.out_range_fn"

deploy "$(spec ex_win '[{"task_name":"ex_win_a","call_fn":"t_ex.window_of"}]')"
expect_ok "task sem chunk_config chama as funções" "CALL conduit.run('ex_win', '2024-04-01')"
expect_value "fora de um chunk: chunk_window() = o dia da run, in_chunk() = true" \
    '["2024-04-01 00:00:00","2024-04-02 00:00:00")|true' "SELECT win FROM t_ex.windows"
expect_value "in_chunk() fora de uma run: true" "t" "SELECT conduit.in_chunk(42)"
expect_value "cada valor cai em exatamente um chunk; NULL cai no chunk 0" "1|0" \
    "SELECT (SELECT COUNT(*) FROM generate_series(1, 50) g WHERE t_ex.chunks_of(g) !~ '^[0-3]\$') + 1 || '|' || t_ex.chunks_of(NULL)"
expect_error "chunk_window() fora de uma run" "fora de uma run" "SELECT conduit.chunk_window()"
expect_error "hash com rotina que só chama chunk_window é recusado (a função tem de ser a do método)" \
    'usa chunking hash mas não recebe o chunk: o corpo de "t_ex.process_range_fn" não chama conduit.in_chunk' \
    "$(deploy_sql "$(spec ex_win '[{"task_name":"ex_win_a","call_fn":"t_ex.process_range_fn","chunk_config":{"method":"hash","buckets":2}}]')")"

section "Volume processado (rows_processed)"
deploy "$(spec ex_rows '[
  {"task_name":"ex_rows_parts","call_fn":"t_ex.rows_in_parts"},
  {"task_name":"ex_rows_returned","call_fn":"t_ex.rows_returned"},
  {"task_name":"ex_rows_both","call_fn":"t_ex.rows_both"},
  {"task_name":"ex_rows_text","call_fn":"t_ex.rows_text"},
  {"task_name":"ex_rows_none","call_fn":"t.ok"}
]' '"allow_disconnected": true')"
expect_ok "run com tasks que informam volume" "CALL conduit.run('ex_rows', '2024-04-02')"
expect_value "report_rows soma; retorno inteiro conta; report_rows tem precedência; sem volume = nulo" \
    "ex_rows_both:5,ex_rows_none:-,ex_rows_parts:7,ex_rows_returned:42,ex_rows_text:-" \
    "SELECT string_agg(task_name || ':' || COALESCE(rows_processed::TEXT, '-'), ',' ORDER BY task_name)
     FROM conduit.run_status('ex_rows', '2024-04-02')"
expect_value "o volume chega à fato da telemetria" "7|42" \
    "SELECT MAX(rows_processed) FILTER (WHERE task_name = 'ex_rows_parts') || '|' ||
            MAX(rows_processed) FILTER (WHERE task_name = 'ex_rows_returned')
     FROM dag_medallion.fato_task_exec f JOIN dag_engine.dag_runs r USING (run_id) WHERE r.dag_name = 'ex_rows'"
expect_value "report_rows fora de uma task só acumula na transação" "||10" \
    "SELECT conduit.report_rows(4), conduit.report_rows(6), current_setting('conduit.rows_processed')"
set_db_guc dag_engine.worker_dsn "host=/nonexistent port=1 dbname=nada connect_timeout=1"
expect_ok "volume também no fallback síncrono" "CALL conduit.run('ex_rows', '2024-04-03')"
reset_db_guc dag_engine.worker_dsn
expect_value "fallback síncrono: cada task com o próprio volume (a configuração não vaza entre tasks)" \
    "SYNC_FALLBACK|ex_rows_both:5,ex_rows_none:-,ex_rows_parts:7,ex_rows_returned:42,ex_rows_text:-" \
    "SELECT MIN(worker) || '|' || string_agg(task_name || ':' || COALESCE(rows_processed::TEXT, '-'), ',' ORDER BY task_name)
     FROM conduit.run_status('ex_rows', '2024-04-03')"

section "Custo fixo da run: sem JIT na topologia (#45)"
# fn_spec_task_rows monta a topologia em toda run e todo deploy. Inlined na consulta que a
# chamava, disparava o JIT (~300 ms por run). Com SET jit = off ela roda com o próprio plano.
expect_value "fn_spec_task_rows: jit=off na própria função" "{jit=off}" \
    "SELECT proconfig::TEXT FROM pg_proc WHERE oid = 'dag_engine.fn_spec_task_rows(jsonb)'::regprocedure"
expect_match "… e não é inlined: a chamada é um function scan" "Function Scan on fn_spec_task_rows" \
    "EXPLAIN SELECT * FROM dag_engine.fn_spec_task_rows('{\"tasks\": [{\"task_name\": \"a\", \"call_fn\": \"t.ok\"}]}')"

reset_dags "${DAGS[@]}"
sql "DROP SCHEMA IF EXISTS t_ex CASCADE" >/dev/null
finish
