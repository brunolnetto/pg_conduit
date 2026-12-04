#!/bin/bash
# ==============================================================================
# Operações: clear_run, reset_dag, catchup (skip, falhas, reprocessamento,
# run fantasma), guarda de transação, redeploy (remoção de tasks, chunking
# bloqueado com run RUNNING)
# ==============================================================================
source "$(dirname "${BASH_SOURCE[0]}")/lib.sh"

DAGS=(op_clear op_keep op_gone op_cu op_tx op_redeploy)
reset_dags "${DAGS[@]}"

runs_of() { echo "SELECT string_agg(run_date || ':' || status, ',' ORDER BY run_date) FROM pgflow.runs WHERE dag_name = '$1'"; }

section "clear_run"
deploy "$(spec op_clear '[{"task_name":"op_clear_a","call_fn":"t.echo","call_args":["$1",{"literal":"op_clear"}]}]')"
expect_ok "primeira run" "CALL pgflow.run('op_clear', '2024-05-01')"
expect_ok "clear_run remove a run" "CALL pgflow.clear_run('op_clear', '2024-05-01')"
expect_value "run, instâncias, transições e telemetria removidas" "0|0|0|0" \
    "SELECT (SELECT COUNT(*) FROM dag_engine.dag_runs WHERE dag_name = 'op_clear') || '|' ||
            (SELECT COUNT(*) FROM dag_engine.task_instances WHERE task_name = 'op_clear_a') || '|' ||
            (SELECT COUNT(*) FROM dag_engine.state_transitions WHERE task_name = 'op_clear_a') || '|' ||
            (SELECT COUNT(*) FROM dag_medallion.fato_task_exec WHERE task_name = 'op_clear_a')"
expect_ok "reexecução após clear_run" "CALL pgflow.run('op_clear', '2024-05-01')"
expect_value "dados de negócio não são revertidos (task deve ser idempotente)" "2" \
    "SELECT COUNT(*) FROM t.log WHERE a = 'op_clear' AND run_date = '2024-05-01'"
expect_error "clear_run de run inexistente falha" 'Nenhuma execução encontrada para o DAG "op_clear" na data 2024-05-09' \
    "CALL pgflow.clear_run('op_clear', '2024-05-09')"
sql "UPDATE dag_engine.dag_runs SET status = 'RUNNING' WHERE dag_name = 'op_clear'" >/dev/null
expect_error "clear_run recusa run RUNNING" 'está RUNNING. Interrompa o worker antes de limpar' \
    "CALL pgflow.clear_run('op_clear', '2024-05-01')"
sql "UPDATE dag_engine.dag_runs SET status = 'SUCCESS' WHERE dag_name = 'op_clear'" >/dev/null
expect_ok "clear_run com progresso (compatibilidade dag_engine)" \
    "CALL dag_engine.proc_clear_run('op_clear', '2024-05-01', true)"

section "reset_dag isola um DAG"
deploy "$(spec op_keep '[{"task_name":"op_keep_a","call_fn":"t.ok"}]')"
deploy "$(spec op_gone '[{"task_name":"op_gone_a","call_fn":"t.ok"},{"task_name":"op_gone_b","call_fn":"t.ok","dependencies":["op_gone_a"]}]')"
sql "CALL pgflow.run('op_keep', '2024-05-02')" >/dev/null
sql "CALL pgflow.run('op_gone', '2024-05-02')" >/dev/null
sql "CALL pgflow.run('op_gone', '2024-05-03')" >/dev/null
expect_ok "reset_dag" "CALL pgflow.reset_dag('op_gone')"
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
expect_ok "reset_dag de DAG inexistente não falha" "CALL pgflow.reset_dag('op_nunca_existiu')"
deploy "$(spec op_gone '[{"task_name":"op_gone_a","call_fn":"t.ok"}]')"
expect_value "após reset, o DAG recomeça em v1.0.0" "v1.0.0" \
    "SELECT version FROM pgflow.dags WHERE dag_name = 'op_gone'"

section "catchup"
deploy "$(spec op_cu '[{"task_name":"op_cu_a","call_fn":"t.fail_on","call_args":["$1","'"'"'2024-06-03'"'"'"]}]')"
expect_ok "catchup sem falhas" "CALL pgflow.catchup('op_cu', '2024-06-01', '2024-06-02')"
expect_value "uma run BACKFILL por dia" "BACKFILL,BACKFILL" \
    "SELECT string_agg(run_type, ',' ORDER BY run_date) FROM pgflow.runs WHERE dag_name = 'op_cu'"
expect_value "runs BACKFILL não refazem a telemetria global; o catchup a refaz uma vez no fim" "0|0|0|true" \
    "SELECT (SELECT COUNT(*) FROM ((SELECT * FROM dag_medallion.mgold_pipeline_health EXCEPT SELECT * FROM dag_medallion.gold_pipeline_health)
                                   UNION ALL (SELECT * FROM dag_medallion.gold_pipeline_health EXCEPT SELECT * FROM dag_medallion.mgold_pipeline_health)) d) || '|' ||
            (SELECT COUNT(*) FROM ((SELECT run_id, task_name FROM dag_medallion.mgold_anomaly_feed EXCEPT SELECT run_id, task_name FROM dag_semantic.vw_anomaly_feed)
                                   UNION ALL (SELECT run_id, task_name FROM dag_semantic.vw_anomaly_feed EXCEPT SELECT run_id, task_name FROM dag_medallion.mgold_anomaly_feed)) d) || '|' ||
            (SELECT COUNT(*) FROM pgflow.runs r WHERE r.dag_name = 'op_cu'
               AND NOT EXISTS (SELECT 1 FROM dag_medallion.mgold_pipeline_health h WHERE h.task_name = 'op_cu_a')) || '|' ||
            ((SELECT value FROM dag_semantic.dashboard_config WHERE key = 'latest_run_date') = (SELECT MAX(run_date)::TEXT FROM dag_engine.dag_runs))"
ids_before=$(value "SELECT string_agg(run_id::text, ',' ORDER BY run_date) FROM pgflow.runs WHERE dag_name = 'op_cu'")
expect_error "catchup com um dia falhando lista o dia e processa o resto" '1 dia\(s\) com falha: 2024-06-03 \(FAILED\)' \
    "CALL pgflow.catchup('op_cu', '2024-06-01', '2024-06-05')"
expect_value "dias com SUCCESS são pulados (mesmas runs)" "$ids_before" \
    "SELECT string_agg(run_id::text, ',' ORDER BY run_date) FROM pgflow.runs WHERE dag_name = 'op_cu' AND run_date <= '2024-06-02'"
expect_value "intervalo inteiro processado" "2024-06-01:SUCCESS,2024-06-02:SUCCESS,2024-06-03:FAILED,2024-06-04:SUCCESS,2024-06-05:SUCCESS" \
    "$(runs_of op_cu)"
deploy "$(spec op_cu '[{"task_name":"op_cu_a","call_fn":"t.fail_on","call_args":["$1","'"'"'1999-01-01'"'"'"]}]')"
expect_ok "após corrigir (redeploy), catchup refaz só o dia que falhou" "CALL pgflow.catchup('op_cu', '2024-06-01', '2024-06-05', true)"
expect_value "todos os dias em SUCCESS" "2024-06-01:SUCCESS,2024-06-02:SUCCESS,2024-06-03:SUCCESS,2024-06-04:SUCCESS,2024-06-05:SUCCESS" \
    "$(runs_of op_cu)"
expect_value "o dia refeito usa a nova versão (call_args mudou → MINOR)" "v1.1.0" \
    "SELECT version FROM pgflow.runs WHERE dag_name = 'op_cu' AND run_date = '2024-06-03'"
sql "UPDATE dag_engine.dag_runs SET status = 'RUNNING' WHERE dag_name = 'op_cu' AND run_date = '2024-06-05'" >/dev/null
expect_error "run RUNNING fantasma interrompe o catchup com orientação" 'run de 2024-06-05 está RUNNING \(fantasma\)' \
    "CALL pgflow.catchup('op_cu', '2024-06-05', '2024-06-06')"
expect_value "nada depois da run fantasma é processado" "0" \
    "SELECT COUNT(*) FROM pgflow.runs WHERE dag_name = 'op_cu' AND run_date = '2024-06-06'"
sql "UPDATE dag_engine.dag_runs SET status = 'SUCCESS' WHERE dag_name = 'op_cu' AND run_date = '2024-06-05'" >/dev/null
expect_error "intervalo invertido é recusado" 'Intervalo de catchup inválido: 2024-06-05 → 2024-06-01' \
    "CALL pgflow.catchup('op_cu', '2024-06-05', '2024-06-01')"
expect_error "catchup de DAG inexistente é recusado" 'DAG "op_nao_existe" não encontrado' \
    "CALL pgflow.catchup('op_nao_existe', '2024-06-01', '2024-06-02')"
expect_error "versão inexistente no catchup é recusada" 'Versão 999999 não encontrada para o DAG "op_cu"' \
    "CALL pgflow.catchup('op_cu', '2024-06-01', '2024-06-02', version_id => 999999)"

section "Guarda de transação"
deploy "$(spec op_tx '[{"task_name":"op_tx_a","call_fn":"t.ok"}]')"
out=$(printf "BEGIN;\nCALL pgflow.run('op_tx', '2024-07-01');\nROLLBACK;\n" | sql_script)
if grep -q "proc_run_dag não pode ser chamada dentro de um bloco de transação" <<<"$out"; then
    pass "run dentro de BEGIN falha com mensagem explicativa"
else fail "run dentro de BEGIN" "$out"; fi
out=$(printf "BEGIN;\nCALL pgflow.catchup('op_tx', '2024-07-01', '2024-07-02');\nROLLBACK;\n" | sql_script)
if grep -q "proc_catchup não pode ser chamada dentro de um bloco de transação" <<<"$out"; then
    pass "catchup dentro de BEGIN falha com mensagem explicativa"
else fail "catchup dentro de BEGIN" "$out"; fi
expect_error "run junto com outro comando na mesma mensagem (transação implícita)" \
    'proc_run_dag não pode ser enviada junto com outros comandos numa única mensagem' \
    "CALL pgflow.run('op_tx', '2024-07-01'); CALL pgflow.run('op_tx', '2024-07-02')"
expect_error "catchup depois de outro comando na mesma mensagem" \
    'proc_catchup não pode ser enviada junto com outros comandos numa única mensagem' \
    "SELECT 1; CALL pgflow.catchup('op_tx', '2024-07-01', '2024-07-02')"
expect_value "nenhuma run criada pelas tentativas em transação" "0" \
    "SELECT COUNT(*) FROM pgflow.runs WHERE dag_name = 'op_tx'"
expect_ok "um comando com ';' final, ';' em string e comentário não é barrado" \
    "CALL pgflow.run('op_tx', '2024-07-03'); -- ; CALL pgflow.run('op_tx', '2024-07-04');"
expect_ok "DO com vários comandos dentro do corpo não é barrado" \
    "DO \$\$ BEGIN CALL pgflow.run('op_tx', '2024-07-04'); CALL pgflow.run('op_tx', '2024-07-05'); END \$\$"
expect_value "runs das chamadas permitidas" "2024-07-03,2024-07-04,2024-07-05" \
    "SELECT string_agg(run_date::TEXT, ',' ORDER BY run_date) FROM pgflow.runs WHERE dag_name = 'op_tx' AND status = 'SUCCESS'"
expect_value "fn_count_statements ignora ';' em strings, identificadores, dollar quotes e comentários" "1,1,1,1,1,1,2,2,0" \
    "SELECT string_agg(dag_engine.fn_count_statements(x)::TEXT, ',' ORDER BY o) FROM (VALUES
        (1, 'CALL a(''x;y''); ;'), (2, 'SELECT E''\\'';'''), (3, 'SELECT \"a;\"\"b\"'),
        (4, 'DO \$f\$ x; \$\$ y; \$f\$'), (5, 'CALL a() /* ; /* ; */ ; */'), (6, 'SELECT 1 -- ; SELECT 2'),
        (7, 'SELECT a\$b; SELECT 2'), (8, 'SELECT ''it''''s''; CALL b()'), (9, NULL)) v(o, x)"
expect_true "fn_assert_not_in_transaction permite chamada fora de bloco" \
    "SELECT dag_engine.fn_assert_not_in_transaction('x') IS NOT DISTINCT FROM NULL OR TRUE"

section "Redeploy"
deploy "$(spec op_redeploy '[{"task_name":"op_redeploy_a","call_fn":"t.ok"},{"task_name":"op_redeploy_b","call_fn":"t.ok","dependencies":["op_redeploy_a"]}]')"
sql "CALL pgflow.run('op_redeploy', '2024-08-01')" >/dev/null
deploy "$(spec op_redeploy '[{"task_name":"op_redeploy_a","call_fn":"t.ok"}]')"
expect_value "task removida do spec sai de dag_engine.tasks" "op_redeploy_a" \
    "SELECT string_agg(task_name, ',') FROM dag_engine.tasks WHERE dag_name = 'op_redeploy'"
expect_value "histórico da task removida é preservado" "2" \
    "SELECT tasks_total FROM pgflow.runs WHERE dag_name = 'op_redeploy' AND run_date = '2024-08-01'"
expect_ok "próxima run usa só as tasks atuais" "CALL pgflow.run('op_redeploy', '2024-08-02')"
expect_value "1 task na nova run" "1" \
    "SELECT tasks_total FROM pgflow.runs WHERE dag_name = 'op_redeploy' AND run_date = '2024-08-02'"
sql "UPDATE dag_engine.dag_runs SET status = 'RUNNING' WHERE dag_name = 'op_redeploy' AND run_date = '2024-08-02'" >/dev/null
expect_error "chunking não pode ser aplicado com run RUNNING da task" 'Chunk expansion para "op_redeploy_a" bloqueada: run RUNNING ativa' \
    "$(deploy_sql "$(spec op_redeploy '[{"task_name":"op_redeploy_a","call_fn":"t.with_filter","call_args":["$1","$chunk_filter"],"chunk_config":{"column":"id","method":"hash","buckets":2}}]')")"
sql "UPDATE dag_engine.dag_runs SET status = 'SUCCESS' WHERE dag_name = 'op_redeploy'" >/dev/null
expect_value "spec recusado não altera o DAG" "op_redeploy_a|t.ok" \
    "SELECT string_agg(task_name || '|' || call_fn, ',') FROM dag_engine.tasks WHERE dag_name = 'op_redeploy'"

reset_dags "${DAGS[@]}" op_nunca_existiu
finish
