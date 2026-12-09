#!/bin/bash
# ==============================================================================
# Executores remotos, acompanhamento (#88): o que a #77 deixou de fora.
#   - aridade de uma rotina remota sem call_args, resolvida no catálogo do executor
#   - conduit.prev_run_date() numa rotina remota (o coordenador calcula e envia)
#   - data contract sobre uma tabela do executor ("executor:schema.tabela"): o deploy
#     confere o catálogo de lá e a task-portão roda as checagens lá
#   - failover do coordenador: recover_runs cancela a consulta antiga no executor antes
#     de reenviar a task; a conexão do pool leva client_connection_check_interval e
#     tcp_keepalives_* para o backend órfão notar a queda sozinho
# O executor é outro banco do mesmo servidor, sem o pg_conduit (só as rotinas).
# ==============================================================================
source "$(dirname "${BASH_SOURCE[0]}")/lib.sh"

EXDB="$(value "SELECT current_database()")_ctx_exec"
EXQ="$PSQL -d $EXDB"          # o último -d vale
DSN="replace(dag_engine.fn_worker_dsn(), 'dbname=' || current_database(), 'dbname=$EXDB')"
exq() { $EXQ -X -q -At -v ON_ERROR_STOP=1 -c "$1" 2>&1; }

DAGS=(xc_arity xc_text xc_down xc_prev xc_ct xc_ct_down xc_opts xc_slow)
reset_dags "${DAGS[@]}"
sql "SELECT conduit.unset_executor(name) FROM conduit.executors WHERE name LIKE 'xc\_%'" >/dev/null 2>&1
sql "DROP DATABASE IF EXISTS $EXDB WITH (FORCE)" >/dev/null
sql "CREATE DATABASE $EXDB" >/dev/null

$EXQ -X -q -v ON_ERROR_STOP=1 >/dev/null <<'SQL'
CREATE SCHEMA t_xc;
CREATE TABLE t_xc.out (task TEXT, d DATE, run_date DATE, prev DATE, prev_of DATE);
CREATE PROCEDURE t_xc.noargs() LANGUAGE sql AS $$ INSERT INTO t_xc.out (task) VALUES ('noargs') $$;
CREATE PROCEDURE t_xc.dated(p DATE) LANGUAGE sql AS $$ INSERT INTO t_xc.out (task, d) VALUES ('dated', p) $$;
CREATE PROCEDURE t_xc.textual(p TEXT) LANGUAGE sql AS $$ INSERT INTO t_xc.out (task) VALUES (p) $$;
-- Contexto visto pela rotina remota: prev_run_date() e prev_run_date(d)
CREATE PROCEDURE t_xc.prev(p DATE) LANGUAGE plpgsql AS $$
BEGIN
    INSERT INTO t_xc.out VALUES ('prev', p, conduit.run_date(), conduit.prev_run_date(),
                                 conduit.prev_run_date(DATE '2024-04-15'));
END $$;
-- Tabela com contrato: em 2024-05-02 a carga grava um status fora do aceito
CREATE TABLE t_xc.fact (d DATE, id INT, status TEXT);
CREATE TABLE t_xc.dim (id INT);
INSERT INTO t_xc.dim VALUES (1), (2);
CREATE PROCEDURE t_xc.load_fact(p DATE) LANGUAGE plpgsql AS $$
BEGIN
    DELETE FROM t_xc.fact WHERE d = p;
    INSERT INTO t_xc.fact VALUES (p, 1, 'ok'), (p, 2, CASE WHEN p = DATE '2024-05-02' THEN 'bad' ELSE 'ok' END);
END $$;
-- Opções da conexão do pool, vistas de dentro da task
-- (tcp_keepalives_* não valem em socket Unix, como aqui: o job "executors" os confere)
CREATE TABLE t_xc.opts (check_interval TEXT);
CREATE PROCEDURE t_xc.opts(p DATE) LANGUAGE sql AS $$
    INSERT INTO t_xc.opts VALUES (current_setting('client_connection_check_interval'))
$$;
-- Task longa: a 1ª tentativa dorme segurando um advisory lock; se a consulta antiga
-- não for cancelada, a tentativa reenviada fica presa no lock até ela terminar
CREATE SEQUENCE t_xc.slow_tries;
CREATE PROCEDURE t_xc.slow(p DATE) LANGUAGE plpgsql AS $$
BEGIN
    PERFORM pg_advisory_xact_lock(8842);
    IF nextval('t_xc.slow_tries') = 1 THEN PERFORM pg_sleep(60); END IF;
    INSERT INTO t_xc.out (task, d) VALUES ('slow', p);
END $$;
SQL

sql "SELECT conduit.set_executor('xc_ex', $DSN)" >/dev/null
sql "SELECT conduit.set_executor('xc_down', 'host=/nao/existe port=1 dbname=x connect_timeout=2')" >/dev/null
sql "SELECT conduit.install_executor('xc_ex')" >/dev/null

# ------------------------------------------------------------------------------
section "aridade de rotina remota sem call_args"
deploy "$(spec xc_arity '[{"task_name":"n","call_fn":"t_xc.noargs","executor":"xc_ex"},
    {"task_name":"d","call_fn":"t_xc.dated","executor":"xc_ex","dependencies":["n"]}]')"
expect_value "resolvida no catálogo do executor: [] sem parâmetros, [\"\$1\"] com um de data" 'd:["$1"]|n:[]' \
    "SELECT string_agg(task_name || ':' || call_args::TEXT, '|' ORDER BY task_name) FROM dag_engine.tasks WHERE dag_name = 'xc_arity'"
expect_ok "run" "CALL conduit.run('xc_arity', '2024-04-02')"
expect_value "a rotina sem parâmetros rodou; a de data recebeu a data da run" "dated|2024-04-02,noargs|" \
    "SELECT string_agg(task || '|' || COALESCE(d::TEXT, ''), ',' ORDER BY task) FROM dblink($DSN,
        'SELECT task, d FROM t_xc.out WHERE task IN (''noargs'', ''dated'')') AS r(task TEXT, d DATE)"
out=$(sql "$(deploy_sql "$(spec xc_text '[{"task_name":"t","call_fn":"t_xc.textual","executor":"xc_ex"}]')")")
if grep -q 'recebe a data da run (\$1) num parâmetro text' <<<"$out"; then
    pass "um parâmetro único que não é data: WARNING, como numa rotina local"
else fail "um parâmetro único que não é data: WARNING, como numa rotina local" "$out"; fi
out=$(sql "$(deploy_sql "$(spec xc_down '[{"task_name":"z","call_fn":"t_xc.noargs","executor":"xc_down"}]')")")
if grep -q 'não foi possível conferir' <<<"$out"; then pass "executor fora do ar: aviso no deploy"
else fail "executor fora do ar: aviso no deploy" "$out"; fi
expect_value "executor fora do ar: fica o padrão [\"\$1\"]" '["$1"]' \
    "SELECT call_args::TEXT FROM dag_engine.tasks WHERE dag_name = 'xc_down'"

# ------------------------------------------------------------------------------
section "conduit.prev_run_date() numa rotina remota"
deploy "$(spec xc_prev '[{"task_name":"p","call_fn":"t_xc.prev","executor":"xc_ex"}]' '"schedule": "0 3 1 1 1-5"')"
expect_ok "run numa segunda (schedule de dias úteis)" "CALL conduit.run('xc_prev', '2024-04-08')"
expect_value "o contexto da run leva prev_run_date, calculado no coordenador" "2024-04-05" \
    "SELECT dag_engine.fn_task_context(r.run_id, 'p')->>'conduit.prev_run_date'
     FROM dag_engine.dag_runs r WHERE r.dag_name = 'xc_prev'"
expect_value "no executor: run_date, prev_run_date() (a sexta) e prev_run_date(d) pelo schedule" \
    "2024-04-08|2024-04-08|2024-04-05|2024-04-12" \
    "SELECT * FROM dblink($DSN, 'SELECT d || ''|'' || run_date || ''|'' || prev || ''|'' || prev_of
        FROM t_xc.out WHERE task = ''prev''') AS r(v TEXT)"

# ------------------------------------------------------------------------------
section "data contract sobre uma tabela do executor"
CT_TASKS='[{"task_name":"load","call_fn":"t_xc.load_fact","executor":"xc_ex"}]'
expect_error "tabela inexistente no executor" 'contrato de xc_ex:t_xc.nada: tabela inexistente no executor "xc_ex"' \
    "SELECT conduit.validate_spec('$(spec xc_ct "$CT_TASKS" '"contracts":[{"table":"xc_ex:t_xc.nada","tasks":["load"]}]')')"
expect_error "coluna inexistente na tabela do executor" 'coluna inexistente: nada' \
    "SELECT conduit.validate_spec('$(spec xc_ct "$CT_TASKS" '"contracts":[{"table":"xc_ex:t_xc.fact","columns":{"nada":{"not_null":true}}}]')')"
expect_error "tipo conferido no catálogo do executor" 'o contrato declara text, a coluna é integer' \
    "SELECT conduit.validate_spec('$(spec xc_ct "$CT_TASKS" '"contracts":[{"table":"xc_ex:t_xc.fact","columns":{"id":{"type":"text"}}}]')')"
expect_error "expressão compilada no executor" 'a expressão "e" não compila' \
    "SELECT conduit.validate_spec('$(spec xc_ct "$CT_TASKS" '"contracts":[{"table":"xc_ex:t_xc.fact","expressions":[{"name":"e","sql":"nada > 0"}]}]')')"
CONTRACT='{"table":"xc_ex:t_xc.fact","partition":"d","rows":{"min":2},
    "columns":{"id":{"type":"integer","not_null":true,"references":{"table":"t_xc.dim","column":"id"}},
               "status":{"accepted_values":["ok"]}},"expressions":[{"name":"id_pos","sql":"id > 0"}]}'
deploy "$(spec xc_ct "$CT_TASKS" "\"contracts\":[$CONTRACT]")"
expect_value "deploy: os escritores vêm da linhagem lida no executor" "xc_ex:t_xc.fact|{load}" \
    "SELECT table_name || '|' || writer_tasks::TEXT FROM conduit.contracts WHERE dag_name = 'xc_ct'"
expect_ok "run com dados válidos" "CALL conduit.run('xc_ct', '2024-05-01')"
expect_value "as checagens rodaram no executor e os resultados ficaram no coordenador" \
    "accepted_values:PASS,expression:PASS,not_null:PASS,references:PASS,rows:PASS,type:PASS" \
    "SELECT string_agg(check_name || ':' || status, ',' ORDER BY check_name, column_name)
     FROM conduit.contract_results WHERE dag_name = 'xc_ct' AND run_date = '2024-05-01'"
expect_error "dados que violam o contrato falham a run" "terminou com status FAILED" "CALL conduit.run('xc_ct', '2024-05-02')"
expect_value "a portão reprova accepted_values, com a linha violadora" "FAIL|1" \
    "SELECT status || '|' || failing_rows FROM conduit.contract_results
     WHERE dag_name = 'xc_ct' AND run_date = '2024-05-02' AND check_name = 'accepted_values'"
expect_value "check_contract avalia a tabela remota agora" "FAIL" \
    "SELECT status FROM conduit.check_contract('xc_ct', 'xc_ex:t_xc.fact', '2024-05-02') WHERE check_name = 'accepted_values'"
out=$(sql "$(deploy_sql "$(spec xc_ct_down '[{"task_name":"w","call_fn":"t_xc.load_fact","executor":"xc_down"}]' \
    '"contracts":[{"table":"xc_down:t_xc.fact","tasks":["w"]}]')")")
if grep -q 'não foi possível conferir o contrato de xc_down:t_xc.fact' <<<"$out"; then
    pass "executor fora do ar: o contrato não é conferido (aviso), o deploy segue"
else fail "executor fora do ar: o contrato não é conferido (aviso), o deploy segue" "$out"; fi

# ------------------------------------------------------------------------------
section "conexão do pool: o backend órfão percebe a queda do coordenador"
deploy "$(spec xc_opts '[{"task_name":"o","call_fn":"t_xc.opts","executor":"xc_ex"}]')"
expect_ok "run" "CALL conduit.run('xc_opts', '2024-04-03')"
expect_value "client_connection_check_interval na sessão do executor" "10s" \
    "SELECT * FROM dblink($DSN, 'SELECT check_interval FROM t_xc.opts') AS r(v TEXT)"

# ------------------------------------------------------------------------------
section "failover: recover_runs cancela a consulta antiga no executor"
# Sem as opções da conexão, o backend órfão só termina com o cancelamento
set_db_guc()   { sql "DO \$\$ BEGIN EXECUTE format('ALTER DATABASE %I SET $1 = %L', current_database(), '$2'); END \$\$" >/dev/null; }
reset_db_guc() { sql "DO \$\$ BEGIN EXECUTE format('ALTER DATABASE %I RESET $1', current_database()); END \$\$" >/dev/null; }
set_db_guc dag_engine.executor_conn_options ''
deploy "$(spec xc_slow '[{"task_name":"s","call_fn":"t_xc.slow","executor":"xc_ex"}]')"
$PSQL -X -q -c "CALL conduit.run('xc_slow', '2024-04-04')" >/dev/null 2>&1 &
BG=$!
PID=""
for _ in $(seq 1 100); do
    PID=$(value "SELECT remote_pid FROM dag_engine.async_workers aw JOIN dag_engine.dag_runs r USING (run_id)
                 WHERE r.dag_name = 'xc_slow' AND aw.executor = 'xc_ex'")
    [[ -n "$PID" ]] && [[ "$(exq "SELECT count(*) FROM pg_stat_activity WHERE pid = $PID AND query LIKE '%t_xc.slow%'")" == "1" ]] && break
    sleep 0.1
done
expect_match "async_workers guarda executor, task e o pid do backend remoto" "^xc_ex\|s\|[0-9]+$" \
    "SELECT aw.executor || '|' || aw.task_name || '|' || aw.remote_pid FROM dag_engine.async_workers aw
     JOIN dag_engine.dag_runs r USING (run_id) WHERE r.dag_name = 'xc_slow'"
value "SELECT pg_terminate_backend(pid) FROM conduit.coordinators WHERE dag_name = 'xc_slow'" >/dev/null
wait "$BG" 2>/dev/null
sleep 0.5
expect_value "o coordenador morreu, mas a consulta continua no executor" "active" \
    "SELECT * FROM dblink($DSN, 'SELECT state FROM pg_stat_activity WHERE pid = ${PID:-0}') AS r(s TEXT)"
t0=$SECONDS
expect_ok "recover_runs" "CALL conduit.recover_runs()"
if (( SECONDS - t0 < 30 )); then pass "a tentativa reenviada não esperou a antiga (lock liberado pelo cancelamento)"
else fail "a tentativa reenviada não esperou a antiga (lock liberado pelo cancelamento)" "$((SECONDS - t0)) s"; fi
expect_value "a consulta antiga não existe mais no executor" "0" \
    "SELECT * FROM dblink($DSN, 'SELECT count(*) FROM pg_stat_activity WHERE pid = ${PID:-0}') AS r(n BIGINT)"
expect_value "a run terminou SUCCESS, com a task na tentativa 2" "SUCCESS|2" \
    "SELECT r.status || '|' || ti.attempt FROM dag_engine.dag_runs r JOIN dag_engine.task_instances ti USING (run_id)
     WHERE r.dag_name = 'xc_slow'"
expect_value "o alerta FAILOVER_RECOVERY lista o backend cancelado" "xc_ex|s|${PID:-0}" \
    "SELECT c->>'executor' || '|' || (c->>'task_name') || '|' || (c->>'pid')
     FROM dag_engine.alert_log a, jsonb_array_elements(a.payload->'cancelled_remote') c
     WHERE a.dag_name = 'xc_slow' AND a.alert_type = 'FAILOVER_RECOVERY'"
reset_db_guc dag_engine.executor_conn_options

reset_dags "${DAGS[@]}"
sql "SELECT conduit.unset_executor(name) FROM conduit.executors WHERE name LIKE 'xc\_%'" >/dev/null
sql "DROP DATABASE IF EXISTS $EXDB WITH (FORCE)" >/dev/null
finish
