#!/bin/bash
# ==============================================================================
# Contrato da API (issue #2, P0): validação de spec, falhas visíveis, exit codes
# ==============================================================================
source "$(dirname "${BASH_SOURCE[0]}")/lib.sh"

TEST_DAGS=(t_dono t_intruso t_typo t_ghost t_falha t_catchup t_chunk_hash t_chunk_range t_chunk_bad t_ok)

cleanup() {
    for d in "${TEST_DAGS[@]}"; do sql "CALL dag_engine.proc_reset_dag('$d', false)" >/dev/null; done
    sql "DROP SCHEMA IF EXISTS pgflow_test CASCADE" >/dev/null
}

# ------------------------------------------------------------------------------
cleanup
sql "CREATE SCHEMA pgflow_test" >/dev/null
sql "CREATE TABLE pgflow_test.log (task TEXT, d DATE, a TEXT, b TEXT)" >/dev/null
sql "CREATE PROCEDURE pgflow_test.ok(p DATE) LANGUAGE sql AS \$\$ INSERT INTO pgflow_test.log VALUES ('ok', p) \$\$" >/dev/null
sql "CREATE PROCEDURE pgflow_test.falha_dia_2(p DATE) LANGUAGE plpgsql AS \$\$
     BEGIN IF p = '2024-01-02' THEN RAISE EXCEPTION 'falha proposital em %', p; END IF;
           INSERT INTO pgflow_test.log VALUES ('falha_dia_2', p); END \$\$" >/dev/null
sql "CREATE PROCEDURE pgflow_test.com_filtro(p DATE, f TEXT) LANGUAGE sql AS \$\$ INSERT INTO pgflow_test.log VALUES ('com_filtro', p, f) \$\$" >/dev/null
sql "CREATE PROCEDURE pgflow_test.janela(p DATE, ini TEXT, fim TEXT) LANGUAGE sql AS \$\$ INSERT INTO pgflow_test.log VALUES ('janela', p, ini, fim) \$\$" >/dev/null

section "Caminho feliz"
expect_ok "deploy + run de DAG válido" "$(deploy_sql "$(spec t_ok '[{"task_name":"t_ok_a","call_fn":"pgflow_test.ok"},{"task_name":"t_ok_b","call_fn":"pgflow_test.ok","dependencies":["t_ok_a"]}]')")"
expect_ok "run com sucesso retorna exit 0" "CALL dag_engine.proc_run_dag('t_ok', '2024-01-01', false)"

section "P0.1 task_name de outro DAG"
expect_ok "deploy do DAG dono" "$(deploy_sql "$(spec t_dono '[{"task_name":"t_compartilhada","call_fn":"pgflow_test.ok"}]')")"
expect_error "deploy que reutiliza task de outro DAG é recusado" 'já pertence a outro DAG: t_compartilhada \(DAG "t_dono"\)' \
    "$(deploy_sql "$(spec t_intruso '[{"task_name":"t_compartilhada","call_fn":"pgflow_test.ok"}]')")"
expect_value "task continua pertencendo ao DAG original" "t_dono" \
    "SELECT dag_name FROM dag_engine.tasks WHERE task_name = 't_compartilhada'"
# O dono passa a ter uma task chamada como a sub-task que a expansão do intruso geraria
sql "UPDATE dag_engine.tasks SET task_name = 't_compartilhada_chunk_0' WHERE task_name = 't_compartilhada'" >/dev/null
expect_error "conflito também é detectado para sub-tasks de chunking" 'já pertence a outro DAG: t_compartilhada_chunk_0 \(DAG "t_dono"\)' \
    "$(deploy_sql "$(spec t_intruso '[{"task_name":"t_compartilhada","call_fn":"pgflow_test.com_filtro","call_args":["$1","$chunk_filter"],"chunk_config":{"column":"x","method":"hash","buckets":2}}]')")"

section "P0.2 dependências"
expect_error "dependência inexistente (typo) é recusada com mensagem clara" 'a task "t_typo_b" depende de "t_typo_x", que não existe no DAG "t_typo"' \
    "$(deploy_sql "$(spec t_typo '[{"task_name":"t_typo_a","call_fn":"pgflow_test.ok"},{"task_name":"t_typo_b","call_fn":"pgflow_test.ok","dependencies":["t_typo_x"]}]')")"
expect_error "task_name duplicado no spec é recusado" 'task_name duplicado no DAG "t_typo": t_typo_a' \
    "$(deploy_sql "$(spec t_typo '[{"task_name":"t_typo_a","call_fn":"pgflow_test.ok"},{"task_name":"t_typo_a","call_fn":"pgflow_test.ok"}]')")"
# Dependência que escapa da validação (ex.: edição manual do spec gravado) não pode ser
# ignorada no run: a run executa o spec da versão, não dag_engine.tasks
expect_ok "deploy de DAG para teste de dependência órfã" "$(deploy_sql "$(spec t_ghost '[{"task_name":"t_ghost_a","call_fn":"pgflow_test.ok"}]')")"
sql "UPDATE dag_engine.dag_versions SET spec = jsonb_set(spec, '{tasks,0,dependencies}', '[\"t_fantasma\"]')
     WHERE dag_name = 't_ghost' AND is_active" >/dev/null
expect_error "dependência sem instância na run gera DEADLOCK e erro" 'terminou com status DEADLOCK' \
    "CALL dag_engine.proc_run_dag('t_ghost', '2024-01-01', false)"
expect_value "task com dependência órfã não foi executada" "0" \
    "SELECT COUNT(*) FROM dag_engine.task_instances ti JOIN dag_engine.dag_runs r USING (run_id) WHERE r.dag_name = 't_ghost' AND ti.status = 'SUCCESS'"

section "P0.3 chunk_config"
expect_error "method desconhecido é recusado" 'chunk_config.method da task "t_cb" inválido: "hashh"' \
    "$(deploy_sql "$(spec t_chunk_bad '[{"task_name":"t_cb","call_fn":"pgflow_test.com_filtro","call_args":["$1","$chunk_filter"],"chunk_config":{"column":"x","method":"hashh","buckets":2}}]')")"
expect_error "hash sem \$chunk_filter nem pgflow.in_chunk no corpo é recusado" 'não chama pgflow.in_chunk\(<coluna>\), e call_args não contém "\$chunk_filter"' \
    "$(deploy_sql "$(spec t_chunk_bad '[{"task_name":"t_cb","call_fn":"pgflow_test.ok","chunk_config":{"column":"x","method":"hash","buckets":2}}]')")"
expect_error "range (padrão) sem tokens nem pgflow.chunk_window no corpo é recusado" 'não chama pgflow.chunk_window\(\), e call_args não contém "\$range_start" e "\$range_end"' \
    "$(deploy_sql "$(spec t_chunk_bad '[{"task_name":"t_cb","call_fn":"pgflow_test.ok","chunk_config":{"column":"x","buckets":2}}]')")"
expect_error "buckets fora do intervalo é recusado" 'buckets da task "t_cb" deve estar entre 2 e 64' \
    "$(deploy_sql "$(spec t_chunk_bad '[{"task_name":"t_cb","call_fn":"pgflow_test.com_filtro","call_args":["$1","$chunk_filter"],"chunk_config":{"column":"x","method":"hash","buckets":1}}]')")"
expect_error "chave desconhecida em chunk_config é recusada" 'chave\(s\) desconhecida\(s\) em chunk_config da task "t_cb": colum' \
    "$(deploy_sql "$(spec t_chunk_bad '[{"task_name":"t_cb","call_fn":"pgflow_test.com_filtro","call_args":["$1","$chunk_filter"],"chunk_config":{"colum":"x","method":"hash"}}]')")"
expect_error "chunk_config sem column é recusado com o token \$chunk_filter" 'exige "column" \(texto\) com o token' \
    "$(deploy_sql "$(spec t_chunk_bad '[{"task_name":"t_cb","call_fn":"pgflow_test.com_filtro","call_args":["$1","$chunk_filter"],"chunk_config":{"method":"hash"}}]')")"
expect_ok "deploy + run com chunking hash" "$(deploy_sql "$(spec t_chunk_hash '[{"task_name":"t_ch","call_fn":"pgflow_test.com_filtro","call_args":["$1","$chunk_filter"],"chunk_config":{"column":"id","method":"hash","buckets":3}}]')")"
expect_ok "run hash" "CALL dag_engine.proc_run_dag('t_chunk_hash', '2024-01-01', false)"
expect_value "cada chunk hash recebe um filtro distinto" "3" \
    "SELECT COUNT(DISTINCT a) FROM pgflow_test.log WHERE task = 'com_filtro' AND a LIKE '(hashtext(id::text) & 2147483647) _ 3 = _'"
expect_ok "deploy + run com chunking range" "$(deploy_sql "$(spec t_chunk_range '[{"task_name":"t_cr","call_fn":"pgflow_test.janela","call_args":["$1","$range_start","$range_end"],"chunk_config":{"column":"ts","buckets":4}}]')")"
expect_ok "run range" "CALL dag_engine.proc_run_dag('t_chunk_range', '2024-01-01', false)"
expect_value "4 janelas range distintas cobrindo o dia sem sobreposição" "4|2024-01-01 00:00:00|2024-01-01 23:59:59.999999|t" \
    "WITH j AS (SELECT a::timestamp ini, b::timestamp fim FROM pgflow_test.log WHERE task = 'janela')
     SELECT COUNT(*), MIN(ini), MAX(fim),
            bool_and(NOT EXISTS (SELECT 1 FROM j j2 WHERE j2.ini <> j.ini AND j2.ini <= j.fim AND j2.fim >= j.ini))
     FROM j"

section "P0.4 DAG inexistente"
expect_error "run de DAG inexistente é recusada" 'DAG "t_nao_existe" não encontrado' \
    "CALL dag_engine.proc_run_dag('t_nao_existe', '2024-01-01', false)"
expect_value "nenhuma run é criada para DAG inexistente" "0" \
    "SELECT COUNT(*) FROM dag_engine.dag_runs WHERE dag_name = 't_nao_existe'"

section "P0.5 falhas visíveis (exit != 0)"
expect_ok "deploy de DAG com task que falha no dia 2" "$(deploy_sql "$(spec t_falha '[{"task_name":"t_falha_a","call_fn":"pgflow_test.falha_dia_2"}]')")"
expect_error "run com task falhando termina com erro" 'terminou com status FAILED' \
    "CALL dag_engine.proc_run_dag('t_falha', '2024-01-02', false)"
expect_value "estado FAILED da run é persistido apesar do erro" "FAILED" \
    "SELECT status FROM dag_engine.dag_runs WHERE dag_name = 't_falha' AND run_date = '2024-01-02'"
expect_value "telemetria medallion da run com falha é persistida" "1" \
    "SELECT COUNT(*) FROM dag_medallion.fato_task_exec f JOIN dag_engine.dag_runs r USING (run_id) WHERE r.dag_name = 't_falha'"
expect_error "run duplicada termina com erro e indica proc_clear_run" 'Run já existe para "t_falha" em 2024-01-02' \
    "CALL dag_engine.proc_run_dag('t_falha', '2024-01-02', false)"
expect_ok "deploy de DAG para catchup" "$(deploy_sql "$(spec t_catchup '[{"task_name":"t_catchup_a","call_fn":"pgflow_test.falha_dia_2"}]')")"
expect_error "catchup com 1 dia falhando termina com erro listando a data" '1 dia\(s\) com falha: 2024-01-02 \(FAILED\)' \
    "CALL dag_engine.proc_catchup('t_catchup', '2024-01-01', '2024-01-03', false)"
expect_value "catchup processa o intervalo inteiro apesar da falha" "SUCCESS,FAILED,SUCCESS" \
    "SELECT string_agg(status, ',' ORDER BY run_date) FROM dag_engine.dag_runs WHERE dag_name = 't_catchup'"

cleanup
finish
