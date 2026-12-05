#!/bin/bash
# ==============================================================================
# DAG de DAGs: conduit.trigger_dag (execução, herança de run_type, parent_run_id,
# falha do filho, reaproveitamento, clear_run em cascata), validação no deploy
# (filho inexistente, autodisparo, ciclo entre DAGs) e o atalho "trigger" do manifest
# (equivalente à forma longa, sem versão nova ao trocar uma forma pela outra)
# ==============================================================================
source "$(dirname "${BASH_SOURCE[0]}")/lib.sh"

DAGS=(or_main or_short or_cyc_a or_cyc_b or_child_a or_child_b or_child_fail)
reset_dags "${DAGS[@]}"
sql "DELETE FROM t.log WHERE a LIKE 'or_%'" >/dev/null

trig() { printf '{"task_name":"%s","call_fn":"conduit.trigger_dag","call_args":[{"literal":"%s"},"$1"]%s}' "$1" "$2" "${3:+,\"dependencies\":$3}"; }
runs_of() { echo "SELECT string_agg(dag_name || ':' || run_date || ':' || status || ':' || run_type, ',' ORDER BY dag_name, run_date) FROM conduit.runs WHERE dag_name LIKE 'or_%' AND dag_name <> 'or_main'"; }

deploy "$(spec or_child_a '[{"task_name":"or_child_a_1","call_fn":"t.echo","call_args":["$1",{"literal":"or_a"}]}]')"
deploy "$(spec or_child_b '[{"task_name":"or_child_b_1","call_fn":"t.echo","call_args":["$1",{"literal":"or_b"}]}]')"
deploy "$(spec or_child_fail '[{"task_name":"or_child_fail_1","call_fn":"t.fail_on","call_args":["$1","'"'"'2024-10-03'"'"'"]}]')"

section "Deploy do orquestrador"
MAIN="[$(trig or_main_a or_child_a),$(trig or_main_b or_child_b),$(trig or_main_fail or_child_fail '["or_main_a"]'),
       {\"task_name\":\"or_main_end\",\"call_fn\":\"t.echo\",\"call_args\":[\"\$1\",{\"literal\":\"or_end\"}],\"dependencies\":[\"or_main_b\",\"or_main_fail\"]}]"
expect_ok "orquestrador com 3 DAGs filhos" "$(deploy_sql "$(spec or_main "$MAIN")")"

section "Execução"
expect_ok "run do orquestrador" "CALL conduit.run('or_main', '2024-10-01')"
expect_value "cada filho rodou uma vez no mesmo dia, com o run_type da run mãe" \
    "or_child_a:2024-10-01:SUCCESS:INCREMENTAL,or_child_b:2024-10-01:SUCCESS:INCREMENTAL,or_child_fail:2024-10-01:SUCCESS:INCREMENTAL" \
    "$(runs_of)"
expect_value "runs filhas apontam para a run do orquestrador (parent_run_id)" "3" \
    "SELECT COUNT(*) FROM conduit.runs c JOIN conduit.runs p ON p.run_id = c.parent_run_id
     WHERE p.dag_name = 'or_main' AND p.run_date = '2024-10-01' AND c.run_date = '2024-10-01'"
# or_child_a e or_child_b rodam em paralelo: a ordem entre eles não é garantida
expect_value "a task final roda depois dos filhos" "or_a,or_b|or_end" \
    "SELECT string_agg(a, ',' ORDER BY a) FILTER (WHERE a <> 'or_end') || '|' || (array_agg(a ORDER BY id DESC))[1]
     FROM t.log WHERE run_date = '2024-10-01' AND a LIKE 'or_%'"
expect_ok "catchup do orquestrador" "CALL conduit.catchup('or_main', '2024-10-01', '2024-10-02')"
expect_value "filhos de um catchup são BACKFILL" "BACKFILL,BACKFILL,BACKFILL" \
    "SELECT string_agg(run_type, ',' ORDER BY dag_name) FROM conduit.runs WHERE dag_name LIKE 'or_child_%' AND run_date = '2024-10-02'"

section "Falha de um DAG filho"
expect_ok "run com filho falhando (raise_on_failure => false)" \
    "CALL conduit.run('or_main', '2024-10-03', raise_on_failure => false)"
expect_value "task do orquestrador falha com o erro do filho" \
    'FAILED|DAG "or_child_fail" terminou FAILED em 2024-10-03: or_child_fail_1: falha proposital em 2024-10-03' \
    "SELECT status || '|' || error FROM conduit.run_status('or_main', '2024-10-03') WHERE task_name = 'or_main_fail'"
expect_value "falha propaga no orquestrador; filho independente conclui" "FAILED|UPSTREAM_FAILED|SUCCESS" \
    "SELECT (SELECT status FROM conduit.runs WHERE dag_name = 'or_main' AND run_date = '2024-10-03') || '|' ||
            (SELECT status FROM conduit.run_status('or_main', '2024-10-03') WHERE task_name = 'or_main_end') || '|' ||
            (SELECT status FROM conduit.runs WHERE dag_name = 'or_child_b' AND run_date = '2024-10-03')"
sql "CALL conduit.clear_run('or_main', '2024-10-03')" >/dev/null
expect_error "conduit.run do orquestrador falha com ERROR" 'terminou com status FAILED' \
    "CALL conduit.run('or_main', '2024-10-03')"

section "Reprocessamento"
deploy "$(spec or_child_fail '[{"task_name":"or_child_fail_1","call_fn":"t.fail_on","call_args":["$1","'"'"'1999-01-01'"'"'"]}]')"
expect_ok "clear_run do orquestrador" "CALL conduit.clear_run('or_main', '2024-10-03')"
expect_value "clear_run limpa em cascata as runs filhas" "0" \
    "SELECT COUNT(*) FROM conduit.runs WHERE dag_name LIKE 'or_%' AND run_date = '2024-10-03'"
expect_ok "reexecução após a correção do filho" "CALL conduit.run('or_main', '2024-10-03')"
expect_value "todas as runs do dia em SUCCESS" "SUCCESS,SUCCESS,SUCCESS,SUCCESS" \
    "SELECT string_agg(status, ',' ORDER BY dag_name) FROM conduit.runs WHERE dag_name LIKE 'or_%' AND run_date = '2024-10-03'"
expect_ok "filho executado antes, sozinho" "CALL conduit.run('or_child_a', '2024-10-05')"
expect_ok "orquestrador no mesmo dia" "CALL conduit.run('or_main', '2024-10-05')"
expect_value "run filha em SUCCESS é reaproveitada (não reexecuta) e passa a apontar para o orquestrador" "1|true" \
    "SELECT (SELECT COUNT(*) FROM t.log WHERE a = 'or_a' AND run_date = '2024-10-05') || '|' ||
            (SELECT c.parent_run_id = p.run_id FROM conduit.runs c, conduit.runs p
             WHERE c.dag_name = 'or_child_a' AND p.dag_name = 'or_main' AND c.run_date = '2024-10-05' AND p.run_date = c.run_date)"
expect_ok "clear_run de um filho não afeta o orquestrador" "CALL conduit.clear_run('or_child_b', '2024-10-05')"
expect_value "run do orquestrador preservada" "SUCCESS" \
    "SELECT status FROM conduit.runs WHERE dag_name = 'or_main' AND run_date = '2024-10-05'"

section "Chamada direta"
expect_ok "trigger_dag fora de um DAG roda o filho" "CALL conduit.trigger_dag('or_child_b', '2024-10-06')"
expect_value "sem run mãe: parent_run_id nulo, run INCREMENTAL" "SUCCESS|INCREMENTAL|true" \
    "SELECT status || '|' || run_type || '|' || (parent_run_id IS NULL) FROM conduit.runs WHERE dag_name = 'or_child_b' AND run_date = '2024-10-06'"
expect_error "DAG inexistente" 'DAG "or_nada" não encontrado' "CALL conduit.trigger_dag('or_nada', '2024-10-06')"
sql "UPDATE dag_engine.dag_runs SET status = 'RUNNING' WHERE dag_name = 'or_child_b' AND run_date = '2024-10-06'" >/dev/null
expect_error "filho RUNNING no mesmo dia é recusado" 'DAG "or_child_b" já está RUNNING em 2024-10-06' \
    "CALL conduit.trigger_dag('or_child_b', '2024-10-06')"
sql "UPDATE dag_engine.dag_runs SET status = 'FAILED' WHERE dag_name = 'or_child_b' AND run_date = '2024-10-06'" >/dev/null
expect_ok "filho FAILED no dia é refeito" "CALL conduit.trigger_dag('or_child_b', '2024-10-06')"
expect_value "run refeita termina SUCCESS" "SUCCESS|2" \
    "SELECT (SELECT status FROM conduit.runs WHERE dag_name = 'or_child_b' AND run_date = '2024-10-06') || '|' ||
            (SELECT COUNT(*) FROM t.log WHERE a = 'or_b' AND run_date = '2024-10-06')"
expect_match "DSN dos workers (dag_engine.fn_worker_dsn)" 'dbname=' "SELECT dag_engine.fn_worker_dsn()"

section "Validação no deploy"
expect_error "DAG filho como SQL, não literal" 'chama conduit.trigger_dag sem o nome do DAG como 1º argumento literal' \
    "$(deploy_sql "$(spec or_cyc_a '[{"task_name":"or_cyc_a_1","call_fn":"conduit.trigger_dag","call_args":["'"'"'or_child_a'"'"'","$1"]}]')")"
expect_error "DAG filho inexistente" 'dispara o DAG "or_nada", que não existe' \
    "$(deploy_sql "$(spec or_cyc_a "[$(trig or_cyc_a_1 or_nada)]")")"
expect_error "autodisparo" 'a task "or_cyc_a_1" dispara o próprio DAG "or_cyc_a"' \
    "$(deploy_sql "$(spec or_cyc_a "[$(trig or_cyc_a_1 or_cyc_a)]")")"
deploy "$(spec or_cyc_b '[{"task_name":"or_cyc_b_1","call_fn":"t.ok"}]')"
deploy "$(spec or_cyc_a "[$(trig or_cyc_a_1 or_cyc_b)]")"
expect_error "ciclo entre DAGs" 'ciclo entre DAGs: or_cyc_b → or_cyc_a → or_cyc_b' \
    "$(deploy_sql "$(spec or_cyc_b "[$(trig or_cyc_b_1 or_cyc_a)]")")"
expect_error "argumento de data obrigatório" 'não aceita 1 argumento' \
    "$(deploy_sql "$(spec or_cyc_b '[{"task_name":"or_cyc_b_1","call_fn":"conduit.trigger_dag","call_args":[{"literal":"or_child_a"}]}]')")"

section "Atalho \"trigger\""
short() { printf '{"task_name":"%s","trigger":"%s"%s}' "$1" "$2" "${3:+,\"dependencies\":$3}"; }
SHORT="[$(short or_short_a or_child_a),$(short or_short_b or_child_b '["or_short_a"]')]"
LONG="[$(trig or_short_a or_child_a),$(trig or_short_b or_child_b '["or_short_a"]')]"
expect_ok "deploy com \"trigger\"" "$(deploy_sql "$(spec or_short "$SHORT")")"
expect_value "tasks carregadas na forma longa" \
    'or_short_a|conduit.trigger_dag|[{"literal": "or_child_a"}, "$1"]|{}' \
    "SELECT task_name || '|' || call_fn || '|' || call_args || '|' || dependencies::TEXT FROM dag_engine.tasks WHERE task_name = 'or_short_a'"
expect_value "dag_versions.spec guarda o manifest como foi escrito" "or_child_a|" \
    "SELECT (spec->'tasks'->0->>'trigger') || '|' || COALESCE(spec->'tasks'->0->>'call_fn', '') FROM dag_engine.dag_versions WHERE dag_name = 'or_short' AND is_active"
expect_ok "run do orquestrador com \"trigger\"" "CALL conduit.run('or_short', '2024-10-20')"
expect_value "runs filhas apontam para o orquestrador com \"trigger\"" "or_child_a,or_child_b" \
    "SELECT string_agg(c.dag_name, ',' ORDER BY c.dag_name) FROM conduit.runs c JOIN conduit.runs p ON p.run_id = c.parent_run_id
     WHERE p.dag_name = 'or_short' AND c.run_date = '2024-10-20'"
expect_value "or_b (dependente) roda depois de or_a" "or_a,or_b" \
    "SELECT string_agg(a, ',' ORDER BY id) FROM t.log WHERE run_date = '2024-10-20' AND a LIKE 'or_%'"

OUT=$(sql "$(deploy_sql "$(spec or_short "$LONG")")")
if grep -q 'Spec equivalente ao ativo para "or_short"' <<<"$OUT"; then pass "trocar \"trigger\" pela forma longa não cria versão"
else fail "trocar \"trigger\" pela forma longa não cria versão" "$OUT"; fi
MIX="[$(trig or_short_a or_child_a),$(short or_short_b or_child_b '["or_short_a"]')]"
OUT=$(sql "$(deploy_sql "$(spec or_short "$MIX")")")
if grep -q 'Spec equivalente ao ativo para "or_short"' <<<"$OUT"; then pass "formas misturadas também são equivalentes"
else fail "formas misturadas também são equivalentes" "$OUT"; fi
expect_value "uma única versão" "1" "SELECT COUNT(*) FROM dag_engine.dag_versions WHERE dag_name = 'or_short'"

deploy "$(spec or_short "[$(short or_short_a or_child_a),$(short or_short_b or_child_fail '["or_short_a"]')]")"
VS1=$(value "SELECT MIN(version_id) FROM dag_engine.dag_versions WHERE dag_name = 'or_short'")
VS2=$(value "SELECT MAX(version_id) FROM dag_engine.dag_versions WHERE dag_name = 'or_short'")
expect_value "trocar o DAG disparado é mudança de call_args (MINOR)" "v1.1.0" \
    "SELECT version_tag FROM dag_engine.dag_versions WHERE version_id = $VS2"
expect_value "diff_versions mostra a chamada expandida" \
    'PROC_CHANGED|or_short_b|era: conduit.trigger_dag({"literal": "or_child_b"}, $1) → agora: conduit.trigger_dag({"literal": "or_child_fail"}, $1)' \
    "SELECT change_type, task_name, detail FROM conduit.diff_versions($VS1, $VS2)"
deploy "$(spec or_short "[$(trig or_short_a or_child_a '' ),$(trig or_short_b or_child_fail '["or_short_a"]')]" '"description": "forma longa"')"
VS3=$(value "SELECT MAX(version_id) FROM dag_engine.dag_versions WHERE dag_name = 'or_short'")
expect_value "diff entre versão curta e longa equivalentes: só a description" "0" \
    "SELECT COUNT(*) FROM conduit.diff_versions($VS2, $VS3)"
expect_value "Mermaid de versão histórica igual nas duas formas (fora o título)" "t" \
    "SELECT regexp_replace(conduit.mermaid('or_short', $VS2), '%%[^\n]*', '', 'g') = regexp_replace(conduit.mermaid('or_short', $VS3), '%%[^\n]*', '', 'g')"
expect_match "Mermaid histórico tem a aresta entre as tasks com \"trigger\"" 'or_short_a --> or_short_b' \
    "SELECT conduit.mermaid('or_short', $VS2)"

expect_error "\"trigger\" com call_fn" 'a task "or_cyc_a_1" usa "trigger" junto com "call_fn"' \
    "$(deploy_sql "$(spec or_cyc_a '[{"task_name":"or_cyc_a_1","trigger":"or_child_a","call_fn":"conduit.trigger_dag"}]')")"
expect_error "\"trigger\" com call_args e chunk_config" 'junto com "call_args", "chunk_config"' \
    "$(deploy_sql "$(spec or_cyc_a '[{"task_name":"or_cyc_a_1","trigger":"or_child_a","call_args":[],"chunk_config":{"column":"x"}}]')")"
expect_error "\"trigger\" que não é texto" '"trigger" da task "or_cyc_a_1" deve ser o nome de um DAG' \
    "$(deploy_sql "$(spec or_cyc_a '[{"task_name":"or_cyc_a_1","trigger":42}]')")"
expect_error "\"trigger\" vazio" '"trigger" da task "or_cyc_a_1" deve ser o nome de um DAG' \
    "$(deploy_sql "$(spec or_cyc_a '[{"task_name":"or_cyc_a_1","trigger":" "}]')")"
expect_error "\"trigger\": DAG filho inexistente" 'dispara o DAG "or_nada", que não existe' \
    "$(deploy_sql "$(spec or_cyc_a "[$(short or_cyc_a_1 or_nada)]")")"
expect_error "\"trigger\": autodisparo" 'a task "or_cyc_a_1" dispara o próprio DAG "or_cyc_a"' \
    "$(deploy_sql "$(spec or_cyc_a "[$(short or_cyc_a_1 or_cyc_a)]")")"
expect_error "\"trigger\": ciclo entre DAGs" 'ciclo entre DAGs: or_cyc_b → or_cyc_a → or_cyc_b' \
    "$(deploy_sql "$(spec or_cyc_b "[$(short or_cyc_b_1 or_cyc_a)]")")"
expect_value "validate_spec aceita o atalho (sem deploy)" "" \
    "SELECT conduit.validate_spec('$(spec or_x "[$(short or_x_1 or_child_a)]")')::TEXT"
expect_value "fn_normalize_spec é idempotente" "t" \
    "SELECT dag_engine.fn_normalize_spec(n) = n FROM dag_engine.fn_normalize_spec('$(spec or_x "[$(short or_x_1 or_child_a)]")') n"

reset_dags "${DAGS[@]}"
sql "DELETE FROM t.log WHERE a LIKE 'or_%'" >/dev/null
finish
