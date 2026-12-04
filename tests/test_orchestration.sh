#!/bin/bash
# ==============================================================================
# DAG de DAGs: pgflow.trigger_dag (execução, herança de run_type, parent_run_id,
# falha do filho, reaproveitamento, clear_run em cascata) e validação no deploy
# (filho inexistente, autodisparo, ciclo entre DAGs)
# ==============================================================================
source "$(dirname "${BASH_SOURCE[0]}")/lib.sh"

DAGS=(or_main or_cyc_a or_cyc_b or_child_a or_child_b or_child_fail)
reset_dags "${DAGS[@]}"
sql "DELETE FROM t.log WHERE a LIKE 'or_%'" >/dev/null

trig() { printf '{"task_name":"%s","call_fn":"pgflow.trigger_dag","call_args":[{"literal":"%s"},"$1"]%s}' "$1" "$2" "${3:+,\"dependencies\":$3}"; }
runs_of() { echo "SELECT string_agg(dag_name || ':' || run_date || ':' || status || ':' || run_type, ',' ORDER BY dag_name, run_date) FROM pgflow.runs WHERE dag_name LIKE 'or_%' AND dag_name <> 'or_main'"; }

deploy "$(spec or_child_a '[{"task_name":"or_child_a_1","call_fn":"t.echo","call_args":["$1",{"literal":"or_a"}]}]')"
deploy "$(spec or_child_b '[{"task_name":"or_child_b_1","call_fn":"t.echo","call_args":["$1",{"literal":"or_b"}]}]')"
deploy "$(spec or_child_fail '[{"task_name":"or_child_fail_1","call_fn":"t.fail_on","call_args":["$1","'"'"'2024-10-03'"'"'"]}]')"

section "Deploy do orquestrador"
MAIN="[$(trig or_main_a or_child_a),$(trig or_main_b or_child_b),$(trig or_main_fail or_child_fail '["or_main_a"]'),
       {\"task_name\":\"or_main_end\",\"call_fn\":\"t.echo\",\"call_args\":[\"\$1\",{\"literal\":\"or_end\"}],\"dependencies\":[\"or_main_b\",\"or_main_fail\"]}]"
expect_ok "orquestrador com 3 DAGs filhos" "$(deploy_sql "$(spec or_main "$MAIN")")"

section "Execução"
expect_ok "run do orquestrador" "CALL pgflow.run('or_main', '2024-10-01')"
expect_value "cada filho rodou uma vez no mesmo dia, com o run_type da run mãe" \
    "or_child_a:2024-10-01:SUCCESS:INCREMENTAL,or_child_b:2024-10-01:SUCCESS:INCREMENTAL,or_child_fail:2024-10-01:SUCCESS:INCREMENTAL" \
    "$(runs_of)"
expect_value "runs filhas apontam para a run do orquestrador (parent_run_id)" "3" \
    "SELECT COUNT(*) FROM pgflow.runs c JOIN pgflow.runs p ON p.run_id = c.parent_run_id
     WHERE p.dag_name = 'or_main' AND p.run_date = '2024-10-01' AND c.run_date = '2024-10-01'"
# or_child_a e or_child_b rodam em paralelo: a ordem entre eles não é garantida
expect_value "a task final roda depois dos filhos" "or_a,or_b|or_end" \
    "SELECT string_agg(a, ',' ORDER BY a) FILTER (WHERE a <> 'or_end') || '|' || (array_agg(a ORDER BY id DESC))[1]
     FROM t.log WHERE run_date = '2024-10-01' AND a LIKE 'or_%'"
expect_ok "catchup do orquestrador" "CALL pgflow.catchup('or_main', '2024-10-01', '2024-10-02')"
expect_value "filhos de um catchup são BACKFILL" "BACKFILL,BACKFILL,BACKFILL" \
    "SELECT string_agg(run_type, ',' ORDER BY dag_name) FROM pgflow.runs WHERE dag_name LIKE 'or_child_%' AND run_date = '2024-10-02'"

section "Falha de um DAG filho"
expect_ok "run com filho falhando (raise_on_failure => false)" \
    "CALL pgflow.run('or_main', '2024-10-03', raise_on_failure => false)"
expect_value "task do orquestrador falha com o erro do filho" \
    'FAILED|DAG "or_child_fail" terminou FAILED em 2024-10-03: or_child_fail_1: falha proposital em 2024-10-03' \
    "SELECT status || '|' || error FROM pgflow.run_status('or_main', '2024-10-03') WHERE task_name = 'or_main_fail'"
expect_value "falha propaga no orquestrador; filho independente conclui" "FAILED|UPSTREAM_FAILED|SUCCESS" \
    "SELECT (SELECT status FROM pgflow.runs WHERE dag_name = 'or_main' AND run_date = '2024-10-03') || '|' ||
            (SELECT status FROM pgflow.run_status('or_main', '2024-10-03') WHERE task_name = 'or_main_end') || '|' ||
            (SELECT status FROM pgflow.runs WHERE dag_name = 'or_child_b' AND run_date = '2024-10-03')"
sql "CALL pgflow.clear_run('or_main', '2024-10-03')" >/dev/null
expect_error "pgflow.run do orquestrador falha com ERROR" 'terminou com status FAILED' \
    "CALL pgflow.run('or_main', '2024-10-03')"

section "Reprocessamento"
deploy "$(spec or_child_fail '[{"task_name":"or_child_fail_1","call_fn":"t.fail_on","call_args":["$1","'"'"'1999-01-01'"'"'"]}]')"
expect_ok "clear_run do orquestrador" "CALL pgflow.clear_run('or_main', '2024-10-03')"
expect_value "clear_run limpa em cascata as runs filhas" "0" \
    "SELECT COUNT(*) FROM pgflow.runs WHERE dag_name LIKE 'or_%' AND run_date = '2024-10-03'"
expect_ok "reexecução após a correção do filho" "CALL pgflow.run('or_main', '2024-10-03')"
expect_value "todas as runs do dia em SUCCESS" "SUCCESS,SUCCESS,SUCCESS,SUCCESS" \
    "SELECT string_agg(status, ',' ORDER BY dag_name) FROM pgflow.runs WHERE dag_name LIKE 'or_%' AND run_date = '2024-10-03'"
expect_ok "filho executado antes, sozinho" "CALL pgflow.run('or_child_a', '2024-10-05')"
expect_ok "orquestrador no mesmo dia" "CALL pgflow.run('or_main', '2024-10-05')"
expect_value "run filha em SUCCESS é reaproveitada (não reexecuta) e passa a apontar para o orquestrador" "1|true" \
    "SELECT (SELECT COUNT(*) FROM t.log WHERE a = 'or_a' AND run_date = '2024-10-05') || '|' ||
            (SELECT c.parent_run_id = p.run_id FROM pgflow.runs c, pgflow.runs p
             WHERE c.dag_name = 'or_child_a' AND p.dag_name = 'or_main' AND c.run_date = '2024-10-05' AND p.run_date = c.run_date)"
expect_ok "clear_run de um filho não afeta o orquestrador" "CALL pgflow.clear_run('or_child_b', '2024-10-05')"
expect_value "run do orquestrador preservada" "SUCCESS" \
    "SELECT status FROM pgflow.runs WHERE dag_name = 'or_main' AND run_date = '2024-10-05'"

section "Chamada direta"
expect_ok "trigger_dag fora de um DAG roda o filho" "CALL pgflow.trigger_dag('or_child_b', '2024-10-06')"
expect_value "sem run mãe: parent_run_id nulo, run INCREMENTAL" "SUCCESS|INCREMENTAL|true" \
    "SELECT status || '|' || run_type || '|' || (parent_run_id IS NULL) FROM pgflow.runs WHERE dag_name = 'or_child_b' AND run_date = '2024-10-06'"
expect_error "DAG inexistente" 'DAG "or_nada" não encontrado' "CALL pgflow.trigger_dag('or_nada', '2024-10-06')"
sql "UPDATE dag_engine.dag_runs SET status = 'RUNNING' WHERE dag_name = 'or_child_b' AND run_date = '2024-10-06'" >/dev/null
expect_error "filho RUNNING no mesmo dia é recusado" 'DAG "or_child_b" já está RUNNING em 2024-10-06' \
    "CALL pgflow.trigger_dag('or_child_b', '2024-10-06')"
sql "UPDATE dag_engine.dag_runs SET status = 'FAILED' WHERE dag_name = 'or_child_b' AND run_date = '2024-10-06'" >/dev/null
expect_ok "filho FAILED no dia é refeito" "CALL pgflow.trigger_dag('or_child_b', '2024-10-06')"
expect_value "run refeita termina SUCCESS" "SUCCESS|2" \
    "SELECT (SELECT status FROM pgflow.runs WHERE dag_name = 'or_child_b' AND run_date = '2024-10-06') || '|' ||
            (SELECT COUNT(*) FROM t.log WHERE a = 'or_b' AND run_date = '2024-10-06')"
expect_match "DSN dos workers (dag_engine.fn_worker_dsn)" 'dbname=' "SELECT dag_engine.fn_worker_dsn()"

section "Validação no deploy"
expect_error "DAG filho como SQL, não literal" 'chama pgflow.trigger_dag sem o nome do DAG como 1º argumento literal' \
    "$(deploy_sql "$(spec or_cyc_a '[{"task_name":"or_cyc_a_1","call_fn":"pgflow.trigger_dag","call_args":["'"'"'or_child_a'"'"'","$1"]}]')")"
expect_error "DAG filho inexistente" 'dispara o DAG "or_nada", que não existe' \
    "$(deploy_sql "$(spec or_cyc_a "[$(trig or_cyc_a_1 or_nada)]")")"
expect_error "autodisparo" 'a task "or_cyc_a_1" dispara o próprio DAG "or_cyc_a"' \
    "$(deploy_sql "$(spec or_cyc_a "[$(trig or_cyc_a_1 or_cyc_a)]")")"
deploy "$(spec or_cyc_b '[{"task_name":"or_cyc_b_1","call_fn":"t.ok"}]')"
deploy "$(spec or_cyc_a "[$(trig or_cyc_a_1 or_cyc_b)]")"
expect_error "ciclo entre DAGs" 'ciclo entre DAGs: or_cyc_b → or_cyc_a → or_cyc_b' \
    "$(deploy_sql "$(spec or_cyc_b "[$(trig or_cyc_b_1 or_cyc_a)]")")"
expect_error "argumento de data obrigatório" 'não aceita 1 argumento' \
    "$(deploy_sql "$(spec or_cyc_b '[{"task_name":"or_cyc_b_1","call_fn":"pgflow.trigger_dag","call_args":[{"literal":"or_child_a"}]}]')")"

reset_dags "${DAGS[@]}"
sql "DELETE FROM t.log WHERE a LIKE 'or_%'" >/dev/null
finish
