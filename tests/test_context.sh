#!/bin/bash
# ==============================================================================
# Contexto da run para a task: conduit.run_date(), conduit.prev_run_date(),
# conduit.run_id() e conduit.dag_name(), em worker assíncrono, no fallback síncrono,
# fora de uma run, com schedules diário, de dias úteis e ausente, num DAG filho
# (schedule do orquestrador) e em catchup.
# ==============================================================================
source "$(dirname "${BASH_SOURCE[0]}")/lib.sh"

DAGS=(cx_orch cx_child cx_daily cx_week cx_nosched cx_sync)
reset_dags "${DAGS[@]}"

set_db_guc()   { sql "DO \$\$ BEGIN EXECUTE format('ALTER DATABASE %I SET $1 = %L', current_database(), '$2'); END \$\$" >/dev/null; }
reset_db_guc() { sql "DO \$\$ BEGIN EXECUTE format('ALTER DATABASE %I RESET $1', current_database()); END \$\$" >/dev/null; }

sql_script >/dev/null <<'SQL'
DROP SCHEMA IF EXISTS t_ctx CASCADE;
CREATE SCHEMA t_ctx;
CREATE TABLE t_ctx.log (dag TEXT, p DATE, run_date DATE, prev DATE, run_id_ok BOOLEAN);
-- Registra o contexto visto pela task; p é a data recebida por $1
CREATE PROCEDURE t_ctx.ctx(p DATE)
LANGUAGE plpgsql AS $$
BEGIN
    INSERT INTO t_ctx.log
    SELECT conduit.dag_name(), p, conduit.run_date(), conduit.prev_run_date(),
           EXISTS (SELECT 1 FROM dag_engine.dag_runs r
                   WHERE r.run_id = conduit.run_id() AND r.dag_name = conduit.dag_name() AND r.run_date = p);
END $$;
SQL

# Schedules que não disparam durante a suíte com pg_cron: 1º de janeiro às 03:00.
# fn_prev_scheduled_date só olha o dia da semana (5º campo).
DAILY='0 3 1 1 *'
WEEKDAYS='0 3 1 1 1-5'
ctx_task() { printf '[{"task_name":"%s_a","call_fn":"t_ctx.ctx"}]' "$1"; }
row_of()   { echo "SELECT p || '|' || run_date || '|' || prev || '|' || run_id_ok FROM t_ctx.log WHERE dag = '$1' AND p = '$2'"; }

section "Fora de uma run"
expect_error "run_date() fora de uma run" "fora de uma run" "SELECT conduit.run_date()"
expect_value "run_id() fora de uma run é NULL" "" "SELECT conduit.run_id()"
expect_value "dag_name() fora de uma run é NULL" "" "SELECT conduit.dag_name()"
expect_value "prev_run_date(d) fora de uma run: d - 1" "2024-04-07" "SELECT conduit.prev_run_date('2024-04-08')"
expect_error "prev_run_date() sem data fora de uma run" "fora de uma run" "SELECT conduit.prev_run_date()"

section "Dentro de uma task"
deploy "$(spec cx_daily "$(ctx_task cx_daily)" "\"schedule\": \"$DAILY\"")"
expect_ok "run com schedule diário" "CALL conduit.run('cx_daily', '2024-04-08')"
expect_value "run_date() = \$1, prev_run_date() = dia anterior, run_id()/dag_name() da run" \
    "2024-04-08|2024-04-08|2024-04-07|true" "$(row_of cx_daily 2024-04-08)"
expect_true "a task rodou num worker assíncrono" "SELECT worker <> 'SYNC_FALLBACK' FROM conduit.run_status('cx_daily')"

deploy "$(spec cx_week "$(ctx_task cx_week)" "\"schedule\": \"$WEEKDAYS\"")"
expect_ok "run com schedule de dias úteis numa segunda" "CALL conduit.run('cx_week', '2024-04-08')"
expect_value "prev_run_date() de segunda é a sexta anterior" \
    "2024-04-08|2024-04-08|2024-04-05|true" "$(row_of cx_week 2024-04-08)"

deploy "$(spec cx_nosched "$(ctx_task cx_nosched)")"
expect_ok "run sem schedule" "CALL conduit.run('cx_nosched', '2024-04-08')"
expect_value "sem schedule: prev_run_date() = d - 1" \
    "2024-04-08|2024-04-08|2024-04-07|true" "$(row_of cx_nosched 2024-04-08)"

section "Fallback síncrono"
deploy "$(spec cx_sync "$(ctx_task cx_sync)" "\"schedule\": \"$WEEKDAYS\"")"
set_db_guc dag_engine.worker_dsn "host=/nonexistent port=1 dbname=nada connect_timeout=1"
expect_ok "run com DSN de worker inválido executa inline" "CALL conduit.run('cx_sync', '2024-04-08')"
reset_db_guc dag_engine.worker_dsn
expect_value "contexto inline igual ao do worker" \
    "2024-04-08|2024-04-08|2024-04-05|true" "$(row_of cx_sync 2024-04-08)"
expect_value "a task rodou inline, não num worker" "SYNC_FALLBACK" "SELECT worker FROM conduit.run_status('cx_sync')"

section "DAG filho de um orquestrador"
deploy "$(spec cx_child "$(ctx_task cx_child)")"
deploy "$(spec cx_orch '[{"task_name":"cx_orch_child","trigger":"cx_child"}]' "\"schedule\": \"$WEEKDAYS\"")"
expect_ok "orquestrador de dias úteis dispara o filho sem schedule" "CALL conduit.run('cx_orch', '2024-04-08')"
expect_value "o filho usa o schedule do orquestrador" \
    "2024-04-08|2024-04-08|2024-04-05|true" "$(row_of cx_child 2024-04-08)"
expect_true "a run filha nasce ligada ao orquestrador (parent_run_id)" \
    "SELECT c.parent_run_id = o.run_id FROM conduit.runs c, conduit.runs o
     WHERE c.dag_name = 'cx_child' AND o.dag_name = 'cx_orch' AND c.run_date = o.run_date AND c.run_date = '2024-04-08'"
expect_ok "o filho rodado sozinho" "CALL conduit.run('cx_child', '2024-04-09')"
expect_value "filho sem orquestrador: d - 1" \
    "2024-04-09|2024-04-09|2024-04-08|true" "$(row_of cx_child 2024-04-09)"

section "Catchup"
expect_ok "catchup de dias úteis" "CALL conduit.catchup('cx_week', '2024-04-09', '2024-04-10')"
expect_value "run_date() é o dia reprocessado; prev_run_date() pelo schedule" \
    "2024-04-09|2024-04-09|2024-04-08|true,2024-04-10|2024-04-10|2024-04-09|true" \
    "SELECT string_agg(p || '|' || run_date || '|' || prev || '|' || run_id_ok, ',' ORDER BY p)
     FROM t_ctx.log WHERE dag = 'cx_week' AND p > '2024-04-08'"
expect_value "runs do catchup são BACKFILL" "BACKFILL,BACKFILL" \
    "SELECT string_agg(run_type, ',') FROM conduit.runs WHERE dag_name = 'cx_week' AND run_date > '2024-04-08'"
expect_ok "catchup do orquestrador numa segunda" "CALL conduit.catchup('cx_orch', '2024-04-15', '2024-04-15')"
expect_value "num catchup, o filho segue o schedule do orquestrador" \
    "2024-04-15|2024-04-15|2024-04-12|true" "$(row_of cx_child 2024-04-15)"

reset_dags "${DAGS[@]}"
finish
