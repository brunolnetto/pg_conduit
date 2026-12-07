#!/bin/bash
# ==============================================================================
# Modelagem analítica, parte 1 (#67): tentativas no motor, Silver por tentativa e por
# versão, cubo de execução (gold_execution_cube) e conduit.executions.
#
#   an_retry : an_flaky (falha 2x, sucede na 3ª) → an_after
#   an_chunk : an_c com chunk_config (2 buckets)
#   an_ver   : v1 a → b ; v2 a → b → c (b deixa de ser folha)
#   an_cube  : an_x (falha em 2022-06-02, SLA fixo) e an_y, quatro datas seguidas
#   an_orq   : dispara an_kid (família do orquestrador em conduit.executions)
#   an_bf    : catchup (BACKFILL também carrega o cubo)
# ==============================================================================
source "$(dirname "${BASH_SOURCE[0]}")/lib.sh"

DAGS=(an_retry an_chunk an_ver an_cube an_orq an_kid an_bf)
cleanup() {
    reset_dags "${DAGS[@]}"
    sql "DELETE FROM t.attempts WHERE task = 'flaky' AND run_date BETWEEN '2022-05-01' AND '2022-08-31'" >/dev/null
}
cleanup
run_of() { echo "(SELECT run_id FROM dag_engine.dag_runs WHERE dag_name = '$1' AND run_date = '$2')"; }
set_db_guc()   { sql "DO \$\$ BEGIN EXECUTE format('ALTER DATABASE %I SET $1 = %L', current_database(), '$2'); END \$\$" >/dev/null; }
reset_db_guc() { sql "DO \$\$ BEGIN EXECUTE format('ALTER DATABASE %I RESET $1', current_database()); END \$\$" >/dev/null; }

# ------------------------------------------------------------------------------
section "Motor: tentativa e erro em state_transitions"
deploy "$(spec an_retry '[{"task_name":"an_flaky","call_fn":"t.flaky","call_args":["$1",2],"max_retries":2,"retry_delay_seconds":0},
    {"task_name":"an_after","call_fn":"t.ok","dependencies":["an_flaky"]}]')"
expect_ok "run com retries" "CALL conduit.run('an_retry', '2022-05-01')"
expect_value "cada transição leva a tentativa a que se refere" \
    "PENDING:1,RUNNING:1,PENDING:1,RUNNING:2,PENDING:2,RUNNING:3,SUCCESS:3" \
    "SELECT string_agg(new_state || ':' || attempt, ',' ORDER BY transition_id)
     FROM dag_engine.state_transitions WHERE run_id = $(run_of an_retry 2022-05-01) AND task_name = 'an_flaky'"
expect_match "a saída de RUNNING guarda o erro daquela tentativa, sem o prefixo de retry" \
    '^1:falha transitória 1 de 2[^|]*\|2:falha transitória 2 de 2' \
    "SELECT string_agg(attempt || ':' || error_text, '|' ORDER BY transition_id)
     FROM dag_engine.state_transitions WHERE run_id = $(run_of an_retry 2022-05-01) AND task_name = 'an_flaky'
       AND error_text IS NOT NULL"
expect_value "o sucesso não tem erro" "0" \
    "SELECT count(*) FROM dag_engine.state_transitions WHERE run_id = $(run_of an_retry 2022-05-01)
       AND new_state = 'SUCCESS' AND error_text IS NOT NULL"
expect_match "conduit.audit_trail mostra o erro de cada tentativa" \
    '^1:PENDING:falha transitória 1 de 2[^|]*\|2:PENDING:falha transitória 2 de 2' \
    "SELECT string_agg(attempt || ':' || new_state || ':' || error_text, '|' ORDER BY transition_ts)
     FROM conduit.audit_trail('an_retry', '2022-05-01') WHERE task_name = 'an_flaky' AND error_text IS NOT NULL"

# ------------------------------------------------------------------------------
section "Silver: fato_task_exec por tentativa"
expect_value "uma linha por tentativa, só a última é a final" "1|RETRY|false,2|RETRY|false,3|SUCCESS|true" \
    "SELECT string_agg(attempt || '|' || final_status || '|' || is_final_attempt, ',' ORDER BY attempt)
     FROM dag_medallion.fato_task_exec WHERE run_id = $(run_of an_retry 2022-05-01) AND task_name = 'an_flaky'"
expect_match "as tentativas intermediárias têm o próprio erro" '^falha transitória 1 de 2' \
    "SELECT error_text FROM dag_medallion.fato_task_exec
     WHERE run_id = $(run_of an_retry 2022-05-01) AND task_name = 'an_flaky' AND attempt = 1"
expect_true "toda tentativa tem duração, início e fim" \
    "SELECT bool_and(duration_ms >= 0 AND end_ts >= start_ts) FROM dag_medallion.fato_task_exec
     WHERE run_id = $(run_of an_retry 2022-05-01) AND task_name = 'an_flaky'"
expect_value "task sem retry: uma linha" "1|1|true" \
    "SELECT count(*) || '|' || max(attempt) || '|' || bool_and(is_final_attempt) FROM dag_medallion.fato_task_exec
     WHERE run_id = $(run_of an_retry 2022-05-01) AND task_name = 'an_after'"
expect_ok "proc_upsert_fato_task_exec reexecutado" "CALL dag_medallion.proc_upsert_fato_task_exec($(value "SELECT $(run_of an_retry 2022-05-01)"))"
expect_value "é idempotente" "4" \
    "SELECT count(*) FROM dag_medallion.fato_task_exec WHERE run_id = $(run_of an_retry 2022-05-01)"
expect_value "os relatórios contam a execução, não a tentativa" "1|100.00" \
    "SELECT total_runs || '|' || retry_rate FROM conduit.health('an_retry') WHERE task_name = 'an_flaky'"

deploy "$(spec an_chunk '[{"task_name":"an_c","call_fn":"t.with_filter","call_args":["$1","$chunk_filter"],
    "chunk_config":{"column":"id","method":"hash","buckets":2}}]')"
expect_ok "run com chunks" "CALL conduit.run('an_chunk', '2022-05-01')"
expect_value "chunk: task lógica, índice e marca na fato" "an_c_chunk_0|an_c|true|0,an_c_chunk_1|an_c|true|1" \
    "SELECT string_agg(task_name || '|' || logical_task_name || '|' || is_chunk || '|' || chunk_index, ',' ORDER BY task_name)
     FROM dag_medallion.fato_task_exec WHERE dag_name = 'an_chunk'"
expect_value "task sem chunk: a lógica é ela mesma" "an_after|false|" \
    "SELECT logical_task_name || '|' || is_chunk || '|' || COALESCE(chunk_index::TEXT, '')
     FROM dag_medallion.fato_task_exec WHERE dag_name = 'an_retry' AND task_name = 'an_after'"

# ------------------------------------------------------------------------------
section "Silver: dim_task por versão"
deploy "$(spec an_ver '[{"task_name":"a","call_fn":"t.ok"},{"task_name":"b","call_fn":"t.ok","dependencies":["a"]}]')"
expect_ok "run na v1" "CALL conduit.run('an_ver', '2022-05-01')"
deploy "$(spec an_ver '[{"task_name":"a","call_fn":"t.ok"},{"task_name":"b","call_fn":"t.ok","dependencies":["a"]},
    {"task_name":"c","call_fn":"t.ok","dependencies":["b"]}]')"
expect_ok "run na v2" "CALL conduit.run('an_ver', '2022-05-02')"
expect_value "uma linha por versão × task" "v1.0.0:a:0:f,v1.0.0:b:1:t,v1.1.0:a:0:f,v1.1.0:b:1:f,v1.1.0:c:2:t" \
    "SELECT string_agg(v.version_tag || ':' || d.task_name || ':' || d.topological_layer || ':' || left(d.is_leaf::TEXT, 1), ','
                       ORDER BY v.version_id, d.task_name)
     FROM dag_medallion.dim_task d JOIN dag_engine.dag_versions v ON v.version_id = d.version_id
     WHERE d.dag_name = 'an_ver'"
expect_value "a execução antiga aponta para a topologia da sua versão" "2022-05-01:v1.0.0:true,2022-05-02:v1.1.0:false" \
    "SELECT string_agg(f.run_date || ':' || v.version_tag || ':' || d.is_leaf, ',' ORDER BY f.run_date)
     FROM dag_medallion.fato_task_exec f
     JOIN dag_medallion.dim_task d ON d.task_sk = f.task_sk
     JOIN dag_engine.dag_versions v ON v.version_id = d.version_id
     WHERE f.dag_name = 'an_ver' AND f.task_name = 'b'"
expect_ok "proc_upsert_dim_task reexecutado" "CALL dag_medallion.proc_upsert_dim_task()"
expect_value "proc_upsert_dim_task é idempotente" "5" "SELECT count(*) FROM dag_medallion.dim_task WHERE dag_name = 'an_ver'"

# ------------------------------------------------------------------------------
section "Gold: gold_execution_cube"
deploy "$(spec an_cube '[{"task_name":"an_x","call_fn":"t.fail_on","call_args":["$1",{"literal":"2022-06-02"}],"sla_ms_override":100000},
    {"task_name":"an_y","call_fn":"t.ok"}]' '"allow_disconnected": true')"
for d in 01 02 03; do sql "CALL conduit.run('an_cube', '2022-06-$d', raise_on_failure => false)" >/dev/null; done
set_db_guc dag_engine.analytics_window_days 3
set_db_guc dag_engine.analytics_window_runs 2
expect_ok "janelas por GUC na run do dia 4" "CALL conduit.run('an_cube', '2022-06-04', raise_on_failure => false)"
reset_db_guc dag_engine.analytics_window_days
reset_db_guc dag_engine.analytics_window_runs
expect_value "uma linha por run × task × tentativa" "8" "SELECT count(*) FROM dag_medallion.gold_execution_cube WHERE dag_name = 'an_cube'"
expect_value "dimensões desnormalizadas" "an_cube|v1.0.0|INCREMENTAL|3|2022-06-01|0|t|t|an_x|f" \
    "SELECT concat_ws('|', dag_name, version_tag, run_type, day_of_week, month, topological_layer, is_root, is_leaf,
                      logical_task_name, is_chunk)
     FROM dag_medallion.gold_execution_cube WHERE dag_name = 'an_cube' AND task_name = 'an_x' AND run_date = '2022-06-01'"
expect_value "medidas da execução: resultado e classe de erro" "FAILED|UNKNOWN|true" \
    "SELECT outcome || '|' || error_class || '|' || is_final_attempt
     FROM dag_medallion.gold_execution_cube WHERE dag_name = 'an_cube' AND task_name = 'an_x' AND run_date = '2022-06-02'"
expect_value "janela por execuções: acumulada até aquela run (padrão 20)" \
    "2022-06-01:1:100.00:20,2022-06-02:2:50.00:20,2022-06-03:3:66.67:20,2022-06-04:2:100.00:2" \
    "SELECT string_agg(run_date || ':' || runs_executions || ':' || runs_success_rate || ':' || window_runs, ',' ORDER BY run_date)
     FROM dag_medallion.gold_execution_cube WHERE dag_name = 'an_cube' AND task_name = 'an_x'"
expect_value "janela por dias: acumulada até aquela run (padrão 30)" \
    "2022-06-01:1:100.00:30,2022-06-02:2:50.00:30,2022-06-03:3:66.67:30,2022-06-04:3:66.67:3" \
    "SELECT string_agg(run_date || ':' || days_executions || ':' || days_success_rate || ':' || window_days, ',' ORDER BY run_date)
     FROM dag_medallion.gold_execution_cube WHERE dag_name = 'an_cube' AND task_name = 'an_x'"
expect_true "p50 e p95 das execuções com sucesso na janela" \
    "SELECT bool_and(runs_p50_ms IS NOT NULL AND runs_p95_ms >= runs_p50_ms AND days_p95_ms >= days_p50_ms)
     FROM dag_medallion.gold_execution_cube WHERE dag_name = 'an_cube' AND task_name = 'an_y'"
expect_value "SLA: o override da versão vale desde a primeira execução" "100000|false" \
    "SELECT sla_target_ms || '|' || sla_breached
     FROM dag_medallion.gold_execution_cube WHERE dag_name = 'an_cube' AND task_name = 'an_x' AND run_date = '2022-06-01'"
expect_value "SLA sem override: p95 das execuções anteriores (sem histórico, sem alvo)" "t|t" \
    "SELECT (SELECT sla_target_ms IS NULL FROM dag_medallion.gold_execution_cube
             WHERE dag_name = 'an_cube' AND task_name = 'an_y' AND run_date = '2022-06-01'),
            (SELECT sla_target_ms IS NOT NULL FROM dag_medallion.gold_execution_cube
             WHERE dag_name = 'an_cube' AND task_name = 'an_y' AND run_date = '2022-06-03')"
expect_value "a linha histórica não muda quando o histórico cresce" "1|100.00" \
    "SELECT runs_executions || '|' || runs_success_rate FROM dag_medallion.gold_execution_cube
     WHERE dag_name = 'an_cube' AND task_name = 'an_x' AND run_date = '2022-06-01'"
expect_value "tentativas no cubo" "1:RETRY,2:RETRY,3:SUCCESS" \
    "SELECT string_agg(attempt || ':' || outcome, ',' ORDER BY attempt) FROM dag_medallion.gold_execution_cube
     WHERE dag_name = 'an_retry' AND task_name = 'an_flaky'"
expect_ok "proc_upsert_execution_cube reexecutado" "CALL dag_medallion.proc_upsert_execution_cube($(value "SELECT $(run_of an_cube 2022-06-02)"))"
expect_value "é idempotente" "8" "SELECT count(*) FROM dag_medallion.gold_execution_cube WHERE dag_name = 'an_cube'"

deploy "$(spec an_bf '[{"task_name":"an_b","call_fn":"t.ok"}]')"
expect_ok "catchup" "CALL conduit.catchup('an_bf', '2022-08-01', '2022-08-03')"
expect_value "BACKFILL também carrega o cubo" "3|BACKFILL" \
    "SELECT count(*) || '|' || max(run_type) FROM dag_medallion.gold_execution_cube WHERE dag_name = 'an_bf'"

# ------------------------------------------------------------------------------
section "API: conduit.executions"
expect_value "as execuções do DAG" "8" "SELECT count(*) FROM conduit.executions('an_cube')"
deploy "$(spec an_kid '[{"task_name":"k1","call_fn":"t.ok"}]')"
deploy "$(spec an_orq '[{"task_name":"go","trigger":"an_kid"}]')"
expect_ok "run do orquestrador" "CALL conduit.run('an_orq', '2022-07-01')"
expect_value "com a família do orquestrador, dag_name em cada linha" "an_kid:k1:SUCCESS,an_orq:go:SUCCESS" \
    "SELECT string_agg(dag_name || ':' || task_name || ':' || outcome, ',' ORDER BY dag_name) FROM conduit.executions('an_orq')"
expect_value "tentativas e janelas na saída" "3|true" \
    "SELECT count(*) || '|' || bool_or(is_final_attempt) FROM conduit.executions('an_retry') WHERE task_name = 'an_flaky'"

# ------------------------------------------------------------------------------
section "Remoções"
expect_value "vw_master, dashboard_config e proc_refresh_dashboard_config não existem mais" "true|true|true" \
    "SELECT (to_regclass('dag_semantic.vw_master') IS NULL) || '|' || (to_regclass('dag_semantic.dashboard_config') IS NULL)
            || '|' || (to_regprocedure('dag_semantic.proc_refresh_dashboard_config()') IS NULL)"

cleanup
finish
