#!/bin/bash
# ==============================================================================
# Operações: clear_run, reset_dag, catchup (skip, falhas, reprocessamento,
# run fantasma), guarda de transação, redeploy (remoção de tasks), deploy durante uma
# run em andamento e catchup com versão fixada (concorrência e interrupção)
# ==============================================================================
source "$(dirname "${BASH_SOURCE[0]}")/lib.sh"

DAGS=(op_clear op_keep op_gone op_cu op_tx op_redeploy op_conc op_pin)
reset_dags "${DAGS[@]}"

runs_of() { echo "SELECT string_agg(run_date || ':' || status, ',' ORDER BY run_date) FROM conduit.runs WHERE dag_name = '$1'"; }

section "clear_run"
deploy "$(spec op_clear '[{"task_name":"op_clear_a","call_fn":"t.echo","call_args":["$1",{"literal":"op_clear"}]}]')"
expect_ok "primeira run" "CALL conduit.run('op_clear', '2024-05-01')"
expect_ok "clear_run remove a run" "CALL conduit.clear_run('op_clear', '2024-05-01')"
expect_value "run, instâncias, transições e telemetria removidas" "0|0|0|0" \
    "SELECT (SELECT COUNT(*) FROM dag_engine.dag_runs WHERE dag_name = 'op_clear') || '|' ||
            (SELECT COUNT(*) FROM dag_engine.task_instances WHERE task_name = 'op_clear_a') || '|' ||
            (SELECT COUNT(*) FROM dag_engine.state_transitions WHERE task_name = 'op_clear_a') || '|' ||
            (SELECT COUNT(*) FROM dag_medallion.fato_task_exec WHERE task_name = 'op_clear_a')"
expect_ok "reexecução após clear_run" "CALL conduit.run('op_clear', '2024-05-01')"
expect_value "dados de negócio não são revertidos (task deve ser idempotente)" "2" \
    "SELECT COUNT(*) FROM t.log WHERE a = 'op_clear' AND run_date = '2024-05-01'"
expect_error "clear_run de run inexistente falha" 'Nenhuma execução encontrada para o DAG "op_clear" na data 2024-05-09' \
    "CALL conduit.clear_run('op_clear', '2024-05-09')"
sql "UPDATE dag_engine.dag_runs SET status = 'RUNNING' WHERE dag_name = 'op_clear'" >/dev/null
expect_error "clear_run recusa run RUNNING" 'está RUNNING. Interrompa o worker antes de limpar' \
    "CALL conduit.clear_run('op_clear', '2024-05-01')"
sql "UPDATE dag_engine.dag_runs SET status = 'SUCCESS' WHERE dag_name = 'op_clear'" >/dev/null
expect_ok "clear_run com progresso (compatibilidade dag_engine)" \
    "CALL dag_engine.proc_clear_run('op_clear', '2024-05-01', true)"

section "reset_dag isola um DAG"
deploy "$(spec op_keep '[{"task_name":"op_keep_a","call_fn":"t.ok"}]')"
deploy "$(spec op_gone '[{"task_name":"op_gone_a","call_fn":"t.ok"},{"task_name":"op_gone_b","call_fn":"t.ok","dependencies":["op_gone_a"]}]')"
sql "CALL conduit.run('op_keep', '2024-05-02')" >/dev/null
sql "CALL conduit.run('op_gone', '2024-05-02')" >/dev/null
sql "CALL conduit.run('op_gone', '2024-05-03')" >/dev/null
expect_ok "reset_dag" "CALL conduit.reset_dag('op_gone')"
expect_value "estado do DAG removido (tasks, versões, runs, telemetria)" "0|0|0|0|0" \
    "SELECT (SELECT COUNT(*) FROM dag_engine.tasks WHERE dag_name = 'op_gone') || '|' ||
            (SELECT COUNT(*) FROM dag_engine.dag_versions WHERE dag_name = 'op_gone') || '|' ||
            (SELECT COUNT(*) FROM dag_engine.dag_runs WHERE dag_name = 'op_gone') || '|' ||
            (SELECT COUNT(*) FROM dag_medallion.fato_task_exec WHERE task_name LIKE 'op_gone_%') || '|' ||
            (SELECT COUNT(*) FROM dag_medallion.dim_task WHERE task_name LIKE 'op_gone_%')"
expect_value "outro DAG intacto" "2024-05-02:SUCCESS|1|1" \
    "SELECT ($(runs_of op_keep)) || '|' ||
            (SELECT COUNT(*) FROM dag_engine.tasks WHERE dag_name = 'op_keep') || '|' ||
            (SELECT COUNT(*) FROM dag_engine.dag_versions WHERE dag_name = 'op_keep')"
expect_ok "reset_dag de DAG inexistente não falha" "CALL conduit.reset_dag('op_nunca_existiu')"
deploy "$(spec op_gone '[{"task_name":"op_gone_a","call_fn":"t.ok"}]')"
expect_value "após reset, o DAG recomeça em v1.0.0" "v1.0.0" \
    "SELECT version FROM conduit.dags WHERE dag_name = 'op_gone'"

section "catchup"
deploy "$(spec op_cu '[{"task_name":"op_cu_a","call_fn":"t.fail_on","call_args":["$1","'"'"'2024-06-03'"'"'"]}]')"
expect_ok "catchup sem falhas" "CALL conduit.catchup('op_cu', '2024-06-01', '2024-06-02')"
expect_value "uma run BACKFILL por dia" "BACKFILL,BACKFILL" \
    "SELECT string_agg(run_type, ',' ORDER BY run_date) FROM conduit.runs WHERE dag_name = 'op_cu'"
expect_value "runs BACKFILL não refazem a telemetria global; o catchup a refaz uma vez no fim" "0|0|0|true" \
    "SELECT (SELECT COUNT(*) FROM ((SELECT * FROM dag_medallion.mgold_pipeline_health EXCEPT SELECT * FROM dag_medallion.gold_pipeline_health)
                                   UNION ALL (SELECT * FROM dag_medallion.gold_pipeline_health EXCEPT SELECT * FROM dag_medallion.mgold_pipeline_health)) d) || '|' ||
            (SELECT COUNT(*) FROM ((SELECT run_id, task_name FROM dag_medallion.mgold_anomaly_feed EXCEPT SELECT run_id, task_name FROM dag_semantic.vw_anomaly_feed)
                                   UNION ALL (SELECT run_id, task_name FROM dag_semantic.vw_anomaly_feed EXCEPT SELECT run_id, task_name FROM dag_medallion.mgold_anomaly_feed)) d) || '|' ||
            (SELECT COUNT(*) FROM conduit.runs r WHERE r.dag_name = 'op_cu'
               AND NOT EXISTS (SELECT 1 FROM dag_medallion.mgold_pipeline_health h WHERE h.task_name = 'op_cu_a')) || '|' ||
            ((SELECT value FROM dag_semantic.dashboard_config WHERE key = 'latest_run_date') = (SELECT MAX(run_date)::TEXT FROM dag_engine.dag_runs))"
ids_before=$(value "SELECT string_agg(run_id::text, ',' ORDER BY run_date) FROM conduit.runs WHERE dag_name = 'op_cu'")
expect_error "catchup com um dia falhando lista o dia e processa o resto" '1 dia\(s\) com falha: 2024-06-03 \(FAILED\)' \
    "CALL conduit.catchup('op_cu', '2024-06-01', '2024-06-05')"
expect_value "dias com SUCCESS são pulados (mesmas runs)" "$ids_before" \
    "SELECT string_agg(run_id::text, ',' ORDER BY run_date) FROM conduit.runs WHERE dag_name = 'op_cu' AND run_date <= '2024-06-02'"
expect_value "intervalo inteiro processado" "2024-06-01:SUCCESS,2024-06-02:SUCCESS,2024-06-03:FAILED,2024-06-04:SUCCESS,2024-06-05:SUCCESS" \
    "$(runs_of op_cu)"
deploy "$(spec op_cu '[{"task_name":"op_cu_a","call_fn":"t.fail_on","call_args":["$1","'"'"'1999-01-01'"'"'"]}]')"
expect_ok "após corrigir (redeploy), catchup refaz só o dia que falhou" "CALL conduit.catchup('op_cu', '2024-06-01', '2024-06-05', true)"
expect_value "todos os dias em SUCCESS" "2024-06-01:SUCCESS,2024-06-02:SUCCESS,2024-06-03:SUCCESS,2024-06-04:SUCCESS,2024-06-05:SUCCESS" \
    "$(runs_of op_cu)"
expect_value "o dia refeito usa a nova versão (call_args mudou → MINOR)" "v1.1.0" \
    "SELECT version FROM conduit.runs WHERE dag_name = 'op_cu' AND run_date = '2024-06-03'"
sql "UPDATE dag_engine.dag_runs SET status = 'RUNNING' WHERE dag_name = 'op_cu' AND run_date = '2024-06-05'" >/dev/null
expect_error "run RUNNING fantasma interrompe o catchup com orientação" 'run de 2024-06-05 está RUNNING \(fantasma\)' \
    "CALL conduit.catchup('op_cu', '2024-06-05', '2024-06-06')"
expect_value "nada depois da run fantasma é processado" "0" \
    "SELECT COUNT(*) FROM conduit.runs WHERE dag_name = 'op_cu' AND run_date = '2024-06-06'"
sql "UPDATE dag_engine.dag_runs SET status = 'SUCCESS' WHERE dag_name = 'op_cu' AND run_date = '2024-06-05'" >/dev/null
expect_error "intervalo invertido é recusado" 'Intervalo de catchup inválido: 2024-06-05 → 2024-06-01' \
    "CALL conduit.catchup('op_cu', '2024-06-05', '2024-06-01')"
expect_error "catchup de DAG inexistente é recusado" 'DAG "op_nao_existe" não encontrado' \
    "CALL conduit.catchup('op_nao_existe', '2024-06-01', '2024-06-02')"
expect_error "versão inexistente no catchup é recusada" 'Versão 999999 não encontrada para o DAG "op_cu"' \
    "CALL conduit.catchup('op_cu', '2024-06-01', '2024-06-02', version_id => 999999)"

section "Guarda de transação"
deploy "$(spec op_tx '[{"task_name":"op_tx_a","call_fn":"t.ok"}]')"
out=$(printf "BEGIN;\nCALL conduit.run('op_tx', '2024-07-01');\nROLLBACK;\n" | sql_script)
if grep -q "proc_run_dag não pode ser chamada dentro de um bloco de transação" <<<"$out"; then
    pass "run dentro de BEGIN falha com mensagem explicativa"
else fail "run dentro de BEGIN" "$out"; fi
out=$(printf "BEGIN;\nCALL conduit.catchup('op_tx', '2024-07-01', '2024-07-02');\nROLLBACK;\n" | sql_script)
if grep -q "proc_catchup não pode ser chamada dentro de um bloco de transação" <<<"$out"; then
    pass "catchup dentro de BEGIN falha com mensagem explicativa"
else fail "catchup dentro de BEGIN" "$out"; fi
expect_error "run junto com outro comando na mesma mensagem (transação implícita)" \
    'proc_run_dag não pode ser enviada junto com outros comandos numa única mensagem' \
    "CALL conduit.run('op_tx', '2024-07-01'); CALL conduit.run('op_tx', '2024-07-02')"
expect_error "catchup depois de outro comando na mesma mensagem" \
    'proc_catchup não pode ser enviada junto com outros comandos numa única mensagem' \
    "SELECT 1; CALL conduit.catchup('op_tx', '2024-07-01', '2024-07-02')"
expect_value "nenhuma run criada pelas tentativas em transação" "0" \
    "SELECT COUNT(*) FROM conduit.runs WHERE dag_name = 'op_tx'"
expect_ok "um comando com ';' final, ';' em string e comentário não é barrado" \
    "CALL conduit.run('op_tx', '2024-07-03'); -- ; CALL conduit.run('op_tx', '2024-07-04');"
expect_ok "DO com vários comandos dentro do corpo não é barrado" \
    "DO \$\$ BEGIN CALL conduit.run('op_tx', '2024-07-04'); CALL conduit.run('op_tx', '2024-07-05'); END \$\$"
expect_value "runs das chamadas permitidas" "2024-07-03,2024-07-04,2024-07-05" \
    "SELECT string_agg(run_date::TEXT, ',' ORDER BY run_date) FROM conduit.runs WHERE dag_name = 'op_tx' AND status = 'SUCCESS'"
expect_value "fn_count_statements ignora ';' em strings, identificadores, dollar quotes e comentários" "1,1,1,1,1,1,2,2,0" \
    "SELECT string_agg(dag_engine.fn_count_statements(x)::TEXT, ',' ORDER BY o) FROM (VALUES
        (1, 'CALL a(''x;y''); ;'), (2, 'SELECT E''\\'';'''), (3, 'SELECT \"a;\"\"b\"'),
        (4, 'DO \$f\$ x; \$\$ y; \$f\$'), (5, 'CALL a() /* ; /* ; */ ; */'), (6, 'SELECT 1 -- ; SELECT 2'),
        (7, 'SELECT a\$b; SELECT 2'), (8, 'SELECT ''it''''s''; CALL b()'), (9, NULL)) v(o, x)"
expect_true "fn_assert_not_in_transaction permite chamada fora de bloco" \
    "SELECT dag_engine.fn_assert_not_in_transaction('x') IS NOT DISTINCT FROM NULL OR TRUE"

section "Redeploy"
deploy "$(spec op_redeploy '[{"task_name":"op_redeploy_a","call_fn":"t.ok"},{"task_name":"op_redeploy_b","call_fn":"t.ok","dependencies":["op_redeploy_a"]}]')"
sql "CALL conduit.run('op_redeploy', '2024-08-01')" >/dev/null
deploy "$(spec op_redeploy '[{"task_name":"op_redeploy_a","call_fn":"t.ok"}]')"
expect_value "task removida do spec sai de dag_engine.tasks" "op_redeploy_a" \
    "SELECT string_agg(task_name, ',') FROM dag_engine.tasks WHERE dag_name = 'op_redeploy'"
expect_value "histórico da task removida é preservado" "2" \
    "SELECT tasks_total FROM conduit.runs WHERE dag_name = 'op_redeploy' AND run_date = '2024-08-01'"
expect_ok "próxima run usa só as tasks atuais" "CALL conduit.run('op_redeploy', '2024-08-02')"
expect_value "1 task na nova run" "1" \
    "SELECT tasks_total FROM conduit.runs WHERE dag_name = 'op_redeploy' AND run_date = '2024-08-02'"


# Espera até a condição SQL valer 't' (no máximo ~15 s)
wait_for() { local i; for i in $(seq 1 150); do [[ "$(value "$1")" == "t" ]] && return 0; sleep 0.1; done; return 1; }
ti_of() { echo "SELECT string_agg(ti.task_name || ':' || ti.status, ',' ORDER BY ti.task_name) FROM dag_engine.task_instances ti JOIN dag_engine.dag_runs r USING (run_id) WHERE r.dag_name = '$1' AND r.run_date = '$2'"; }
vtag_of() { echo "SELECT v.version_tag FROM dag_engine.dag_runs r JOIN dag_engine.dag_versions v USING (version_id) WHERE r.dag_name = '$1' AND r.run_date = '$2'"; }

section "Deploy durante uma run em andamento (a run executa a versão em que começou)"
deploy "$(spec op_conc '[{"task_name":"op_conc_a","call_fn":"t.sleep","call_args":["$1",1.5]},
                         {"task_name":"op_conc_b","call_fn":"t.echo","call_args":["$1",{"literal":"op_conc_b"}],"dependencies":["op_conc_a"]}]')"
OUT_FILE=$(mktemp)
sql "CALL conduit.run('op_conc', '2024-08-10')" >"$OUT_FILE" 2>&1 &
RUN_PID=$!
if wait_for "SELECT EXISTS (SELECT 1 FROM dag_engine.task_instances ti JOIN dag_engine.dag_runs r USING (run_id)
              WHERE r.dag_name = 'op_conc' AND r.run_date = '2024-08-10' AND ti.task_name = 'op_conc_a' AND ti.status = 'RUNNING')"; then
    pass "run em andamento (op_conc_a RUNNING)"
else fail "run em andamento (op_conc_a RUNNING)" "após ~15 s: $(value "$(ti_of op_conc 2024-08-10)") | run: $(value "SELECT status FROM dag_engine.dag_runs WHERE dag_name = 'op_conc' AND run_date = '2024-08-10'")"; fi
# Nova versão: op_conc_b renomeada para op_conc_c e op_conc_a particionada em 2 chunks
expect_ok "deploy aceito com a run RUNNING (renomeia uma task e aplica chunking)" \
    "$(deploy_sql "$(spec op_conc '[{"task_name":"op_conc_a","call_fn":"t.with_filter","call_args":["$1","$chunk_filter"],"chunk_config":{"column":"id","method":"hash","buckets":2}},
                                   {"task_name":"op_conc_c","call_fn":"t.echo","call_args":["$1",{"literal":"op_conc_c"}],"dependencies":["op_conc_a"]}]')")"
wait "$RUN_PID"; RC=$?
if [[ $RC -eq 0 ]]; then pass "a run em andamento termina sem erro"; else fail "a run em andamento termina sem erro" "$(cat "$OUT_FILE")"; fi
rm -f "$OUT_FILE"
expect_value "a run em andamento termina SUCCESS com a topologia original" "op_conc_a:SUCCESS,op_conc_b:SUCCESS|SUCCESS|v1.0.0" \
    "SELECT ($(ti_of op_conc 2024-08-10)) || '|' || (SELECT status FROM conduit.runs WHERE dag_name = 'op_conc' AND run_date = '2024-08-10') || '|' || ($(vtag_of op_conc 2024-08-10))"
expect_value "op_conc_b rodou com os argumentos da versão original" "1" \
    "SELECT COUNT(*) FROM t.log WHERE a = 'op_conc_b' AND run_date = '2024-08-10'"
expect_ok "run seguinte" "CALL conduit.run('op_conc', '2024-08-11')"
expect_value "a run seguinte usa a nova versão (chunks e task renomeada)" "op_conc_a_chunk_0:SUCCESS,op_conc_a_chunk_1:SUCCESS,op_conc_c:SUCCESS|v2.0.0" \
    "SELECT ($(ti_of op_conc 2024-08-11)) || '|' || ($(vtag_of op_conc 2024-08-11))"
expect_value "a topologia fica fixada nas instâncias da run (dependências dos chunks)" "{op_conc_a_chunk_0,op_conc_a_chunk_1}" \
    "SELECT ti.dependencies::TEXT FROM dag_engine.task_instances ti JOIN dag_engine.dag_runs r USING (run_id)
     WHERE r.dag_name = 'op_conc' AND r.run_date = '2024-08-11' AND ti.task_name = 'op_conc_c'"

section "Catchup com version_id (a versão fixada não vaza para dag_engine.tasks)"
deploy "$(spec op_pin '[{"task_name":"op_pin_a","call_fn":"t.sleep","call_args":["$1",0.8]}]')"
VPIN1=$(value "SELECT version_id FROM dag_engine.dag_versions WHERE dag_name = 'op_pin' AND is_active")
deploy "$(spec op_pin '[{"task_name":"op_pin_a","call_fn":"t.sleep","call_args":["$1",0.8]},{"task_name":"op_pin_b","call_fn":"t.ok","dependencies":["op_pin_a"]}]')"
OUT_FILE=$(mktemp)
sql "CALL conduit.catchup('op_pin', '2024-09-01', '2024-09-03', version_id => $VPIN1)" >"$OUT_FILE" 2>&1 &
CU_PID=$!
wait_for "SELECT EXISTS (SELECT 1 FROM dag_engine.dag_runs WHERE dag_name = 'op_pin' AND status = 'RUNNING')" >/dev/null
expect_value "durante o catchup fixado, dag_engine.tasks continua com a versão ativa" "op_pin_a,op_pin_b" \
    "SELECT string_agg(task_name, ',' ORDER BY task_name) FROM dag_engine.tasks WHERE dag_name = 'op_pin'"
expect_ok "run concorrente de outra data durante o catchup fixado" "CALL conduit.run('op_pin', '2024-09-10')"
expect_value "a run concorrente executa a versão ativa" "op_pin_a:SUCCESS,op_pin_b:SUCCESS|v1.1.0" \
    "SELECT ($(ti_of op_pin 2024-09-10)) || '|' || ($(vtag_of op_pin 2024-09-10))"
wait "$CU_PID"; RC=$?
if [[ $RC -eq 0 ]]; then pass "catchup fixado conclui"; else fail "catchup fixado conclui" "$(cat "$OUT_FILE")"; fi
rm -f "$OUT_FILE"
expect_value "runs do catchup executam e ficam carimbadas com a versão fixada" "3|1|v1.0.0" \
    "SELECT COUNT(*) || '|' || MAX((SELECT COUNT(*) FROM dag_engine.task_instances ti WHERE ti.run_id = r.run_id)) || '|' || MIN(v.version_tag)
     FROM dag_engine.dag_runs r JOIN dag_engine.dag_versions v USING (version_id)
     WHERE r.dag_name = 'op_pin' AND r.run_date BETWEEN '2024-09-01' AND '2024-09-03' AND r.status = 'SUCCESS'"

OUT=$(PGOPTIONS='-c statement_timeout=1500' value "CALL conduit.catchup('op_pin', '2024-09-20', '2024-09-25', version_id => $VPIN1)")
if grep -q 'canceling statement due to statement timeout' <<<"$OUT"; then pass "catchup fixado interrompido no meio (statement_timeout)"
else fail "catchup fixado interrompido no meio (statement_timeout)" "$OUT"; fi
expect_value "catchup interrompido não deixa a topologia histórica ativa" "op_pin_a,op_pin_b|v1.1.0" \
    "SELECT string_agg(task_name, ',' ORDER BY task_name) || '|' || (SELECT version FROM conduit.dags WHERE dag_name = 'op_pin')
     FROM dag_engine.tasks WHERE dag_name = 'op_pin'"
expect_ok "próxima run depois do catchup interrompido" "CALL conduit.run('op_pin', '2024-09-30')"
expect_value "a próxima run executa a versão ativa e fica carimbada com ela" "op_pin_a:SUCCESS,op_pin_b:SUCCESS|v1.1.0" \
    "SELECT ($(ti_of op_pin 2024-09-30)) || '|' || ($(vtag_of op_pin 2024-09-30))"
expect_error "catchup com versão de outro DAG é recusado" 'Versão [0-9]+ não encontrada para o DAG "op_redeploy"' \
    "CALL conduit.catchup('op_redeploy', '2024-09-01', '2024-09-01', version_id => $VPIN1)"
# A run interrompida ficou RUNNING; o worker dela termina sozinho em segundos
wait_for "SELECT NOT EXISTS (SELECT 1 FROM dag_engine.task_instances ti JOIN dag_engine.dag_runs r USING (run_id)
          WHERE r.dag_name = 'op_pin' AND ti.status = 'RUNNING')" >/dev/null

reset_dags "${DAGS[@]}" op_nunca_existiu
finish
