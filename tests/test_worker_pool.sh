#!/bin/bash
# ==============================================================================
# Pool de conexões de worker por run (#54): reaproveitamento entre tasks, isolamento
# de estado de sessão (DISCARD ALL), fechamento no fim da run e de sobras de runs que
# abortaram, e commits intermediários assíncronos (dag_engine.synchronous_task_commit).
# ==============================================================================
source "$(dirname "${BASH_SOURCE[0]}")/lib.sh"

# expect_script <nome> <esperado>: roda o SQL do stdin numa sessão só (comando a
# comando, fora de bloco de transação) e compara a última linha da saída
expect_script() {
    local got
    got=$($PSQL -X -q -At -v ON_ERROR_STOP=1 2>&1 | tail -1)
    if [[ "$got" == "$2" ]]; then pass "$1"; else fail "$1" "esperado: $2"$'\n'"obtido:   $got"; fi
}

DAGS=(wp_chain wp_wide wp_state)
reset_dags "${DAGS[@]}"

sql_script >/dev/null <<'SQL'
DROP SCHEMA IF EXISTS t_wp CASCADE;
CREATE SCHEMA t_wp;
CREATE TABLE t_wp.seen (task TEXT, search_path TEXT, has_temp BOOLEAN, leaked TEXT, pid INT);
CREATE PROCEDURE t_wp.noop(p DATE) LANGUAGE sql AS $$ SELECT pg_sleep(0.01) $$;
-- Deixa estado de sessão para trás: search_path, GUC de sessão, tabela temporária
CREATE PROCEDURE t_wp.dirty(p DATE) LANGUAGE plpgsql AS $$
BEGIN
    PERFORM set_config('search_path', 't_wp, public', false);
    PERFORM set_config('t_wp.leak', 'sujo', false);
    CREATE TEMP TABLE IF NOT EXISTS leak (x INT);
    INSERT INTO t_wp.seen VALUES ('dirty', current_setting('search_path'), true,
                                  current_setting('t_wp.leak', true), pg_backend_pid());
END $$;
CREATE PROCEDURE t_wp.check(p DATE) LANGUAGE plpgsql AS $$
BEGIN
    INSERT INTO t_wp.seen VALUES ('check', current_setting('search_path'),
                                  to_regclass('pg_temp.leak') IS NOT NULL,
                                  COALESCE(current_setting('t_wp.leak', true), ''), pg_backend_pid());
END $$;
SQL

chain='[{"task_name":"wp_c1","call_fn":"t_wp.noop"},
        {"task_name":"wp_c2","call_fn":"t_wp.noop","dependencies":["wp_c1"]},
        {"task_name":"wp_c3","call_fn":"t_wp.noop","dependencies":["wp_c2"]}]'
wide='[{"task_name":"wp_w0","call_fn":"t_wp.noop"},
       {"task_name":"wp_w1","call_fn":"t_wp.noop","dependencies":["wp_w0"]},
       {"task_name":"wp_w2","call_fn":"t_wp.noop","dependencies":["wp_w0"]},
       {"task_name":"wp_w3","call_fn":"t_wp.noop","dependencies":["wp_w0"]},
       {"task_name":"wp_w4","call_fn":"t_wp.noop","dependencies":["wp_w1","wp_w2","wp_w3"]}]'
deploy "$(spec wp_chain "$chain" '"lineage_check": "off"')"
deploy "$(spec wp_wide "$wide" '"lineage_check": "off"')"
deploy "$(spec wp_state '[{"task_name":"wp_s_dirty","call_fn":"t_wp.dirty"},
                          {"task_name":"wp_s_check","call_fn":"t_wp.check","dependencies":["wp_s_dirty"]}]' '"lineage_check": "off"')"

section "Reaproveitamento"
expect_ok "run em cadeia" "CALL conduit.run('wp_chain', '2024-05-01')"
expect_value "tasks em série usam a mesma conexão do pool da run" "1|true" \
    "SELECT count(DISTINCT ti.worker_conn) || '|' || (min(ti.worker_conn) = 'dag_pool_' || r.run_id || '_1')
     FROM dag_engine.dag_runs r JOIN dag_engine.task_instances ti USING (run_id)
     WHERE r.dag_name = 'wp_chain' GROUP BY r.run_id"
expect_ok "run larga (1 → 3 em paralelo → 1)" "CALL conduit.run('wp_wide', '2024-05-01')"
expect_true "o pool cresce até o paralelismo da onda, não até o número de tasks" \
    "SELECT count(DISTINCT ti.worker_conn) BETWEEN 1 AND 3
        AND bool_and(ti.worker_conn ~ ('^dag_pool_' || r.run_id || '_[1-3]$'))
     FROM dag_engine.dag_runs r JOIN dag_engine.task_instances ti USING (run_id)
     WHERE r.dag_name = 'wp_wide' GROUP BY r.run_id"

section "Isolamento de estado entre tasks (DISCARD ALL)"
expect_ok "run que suja a sessão e depois confere" "CALL conduit.run('wp_state', '2024-05-01')"
expect_value "a mesma sessão (o mesmo backend) serviu as duas tasks" "1" "SELECT count(DISTINCT pid) FROM t_wp.seen"
default_path=$(value "SELECT current_setting('search_path')")
expect_value "a task seguinte não herda search_path, GUC de sessão nem tabela temporária" \
    "dirty|t_wp, public|t|sujo,check|$default_path|f|" \
    "SELECT string_agg(concat_ws('|', task, search_path, has_temp, leaked), ',' ORDER BY task DESC) FROM t_wp.seen"

section "Fechamento do pool"
expect_script "a run fecha as conexões do pool na sessão que a coordenou" "0" <<'SQL'
CALL conduit.run('wp_chain', '2024-05-02');
SELECT count(*) FROM unnest(COALESCE(dblink_get_connections(), '{}')) c WHERE c LIKE 'dag\_pool\_%';
SQL
expect_script "sobras de runs que não estão RUNNING são fechadas no início da run seguinte" "0" <<'SQL'
SELECT dblink_connect('dag_pool_' || max(run_id) || '_7', dag_engine.fn_worker_dsn()) FROM dag_engine.dag_runs WHERE dag_name = 'wp_chain';
SELECT dblink_connect('dag_pool_99999999_1', dag_engine.fn_worker_dsn());
CALL conduit.run('wp_chain', '2024-05-03');
SELECT count(*) FROM unnest(COALESCE(dblink_get_connections(), '{}')) c WHERE c LIKE 'dag\_pool\_%';
SQL
expect_script "fn_pool_close(run) fecha só as conexões daquela run" "1|keep" <<'SQL'
SELECT dblink_connect('dag_pool_424242_1', dag_engine.fn_worker_dsn()), dblink_connect('other_conn', dag_engine.fn_worker_dsn());
SELECT dag_engine.fn_pool_close(424242) || '|' || CASE WHEN 'other_conn' = ANY (dblink_get_connections()) THEN 'keep' ELSE 'gone' END;
SQL
expect_script "fn_pool_acquire reaproveita a ociosa e abre a próxima quando todas estão ocupadas" \
    "dag_pool_525252_1|dag_pool_525252_1|dag_pool_525252_2|2" <<'SQL'
SELECT dag_engine.fn_pool_acquire(525252) AS a1 \gset
SELECT dag_engine.fn_pool_acquire(525252) AS a2 \gset
INSERT INTO dag_engine.async_workers (conn_name, task_name) VALUES ('dag_pool_525252_1', 'wp_ocupada');
SELECT dag_engine.fn_pool_acquire(525252) AS a3 \gset
DELETE FROM dag_engine.async_workers WHERE conn_name = 'dag_pool_525252_1';
SELECT :'a1' || '|' || :'a2' || '|' || :'a3' || '|' || dag_engine.fn_pool_close(525252);
SQL
expect_script "fn_pool_release descarta a conexão que não aceita mais comandos" "0" <<'SQL'
SELECT dblink_connect('dag_pool_626262_1', dag_engine.fn_worker_dsn());
SELECT dblink_send_query('dag_pool_626262_1', 'SELECT pg_terminate_backend(pg_backend_pid())');
SELECT pg_sleep(0.2);
SELECT dag_engine.fn_pool_release('dag_pool_626262_1');
SELECT count(*) FROM unnest(COALESCE(dblink_get_connections(), '{}')) c WHERE c = 'dag_pool_626262_1';
SQL
expect_value "nenhum worker fica registrado" "0" "SELECT COUNT(*) FROM dag_engine.async_workers"

section "Commits intermediários assíncronos"
expect_script "fn_relax_commit desliga synchronous_commit só na transação" "off|on" <<'SQL'
BEGIN;
SELECT dag_engine.fn_relax_commit();
SELECT current_setting('synchronous_commit') AS dentro \gset
COMMIT;
SELECT :'dentro' || '|' || current_setting('synchronous_commit');
SQL
expect_script "dag_engine.synchronous_task_commit = on mantém o commit síncrono" "on" <<'SQL'
SET dag_engine.synchronous_task_commit = on;
BEGIN;
SELECT dag_engine.fn_relax_commit();
SELECT current_setting('synchronous_commit');
COMMIT;
SQL

reset_dags "${DAGS[@]}"
sql "DROP SCHEMA t_wp CASCADE" >/dev/null
finish
