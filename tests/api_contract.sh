#!/bin/bash
# ==============================================================================
# Testes de contrato da API pública (issue #2, itens P0)
# ==============================================================================
# Cada caso chama a API como um usuário faria (psql -c, uma instrução por chamada)
# e verifica exit code, mensagem e estado resultante. Usa o schema pgflow_test e
# DAGs com prefixo t_; remove tudo ao final.
#
#   PSQL="psql -h localhost -U aluno -d curso_modelagem" tests/api_contract.sh
# ==============================================================================
set -uo pipefail

CONTAINER_NAME="${CONTAINER_NAME:-curso_modelagem_postgres}"
PSQL="${PSQL:-docker exec -i $CONTAINER_NAME psql -U aluno -d curso_modelagem}"
FAILS=0
PASSES=0

sql()   { $PSQL -X -q -v ON_ERROR_STOP=1 -c "$1" 2>&1; }
value() { $PSQL -X -q -At -v ON_ERROR_STOP=1 -c "$1" 2>&1; }

pass() { PASSES=$((PASSES + 1)); echo "    ✅ $1"; }
fail() { FAILS=$((FAILS + 1)); echo "    ❌ $1"; [[ -n "${2:-}" ]] && echo "$2" | sed 's/^/       │ /' | head -8; }

# expect_error <nome> <regex esperado na saída> <sql>
expect_error() {
    local out rc
    out=$(sql "$3"); rc=$?
    if [[ $rc -eq 0 ]]; then fail "$1 (esperava erro, terminou com sucesso)" "$out"
    elif ! grep -qE "$2" <<<"$out"; then fail "$1 (erro diferente do esperado: /$2/)" "$out"
    else pass "$1"; fi
}

# expect_ok <nome> <sql>
expect_ok() {
    local out
    if out=$(sql "$2"); then pass "$1"; else fail "$1" "$out"; fi
}

# expect_value <nome> <esperado> <sql que retorna 1 valor>
expect_value() {
    local got
    got=$(value "$3")
    if [[ "$got" == "$2" ]]; then pass "$1"; else fail "$1 (esperado: $2, obtido: $got)"; fi
}

spec() {  # spec <dag> <tasks-json>
    printf '{"name": "%s", "tasks": %s}' "$1" "$2"
}
deploy() { printf "CALL dag_engine.proc_deploy_dag('%s')" "$1"; }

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

echo "  ▶ Caminho feliz"
expect_ok "deploy + run de DAG válido" "$(deploy "$(spec t_ok '[{"task_name":"t_ok_a","call_fn":"pgflow_test.ok"},{"task_name":"t_ok_b","call_fn":"pgflow_test.ok","dependencies":["t_ok_a"]}]')")"
expect_ok "run com sucesso retorna exit 0" "CALL dag_engine.proc_run_dag('t_ok', '2024-01-01', false)"

echo "  ▶ P0.1 task_name de outro DAG"
expect_ok "deploy do DAG dono" "$(deploy "$(spec t_dono '[{"task_name":"t_compartilhada","call_fn":"pgflow_test.ok"}]')")"
expect_error "deploy que reutiliza task de outro DAG é recusado" 'já pertence a outro DAG: t_compartilhada \(DAG "t_dono"\)' \
    "$(deploy "$(spec t_intruso '[{"task_name":"t_compartilhada","call_fn":"pgflow_test.ok"}]')")"
expect_value "task continua pertencendo ao DAG original" "t_dono" \
    "SELECT dag_name FROM dag_engine.tasks WHERE task_name = 't_compartilhada'"
# O dono passa a ter uma task chamada como a sub-task que a expansão do intruso geraria
sql "UPDATE dag_engine.tasks SET task_name = 't_compartilhada_chunk_0' WHERE task_name = 't_compartilhada'" >/dev/null
expect_error "conflito também é detectado para sub-tasks de chunking" 'já pertence a outro DAG: t_compartilhada_chunk_0 \(DAG "t_dono"\)' \
    "$(deploy "$(spec t_intruso '[{"task_name":"t_compartilhada","call_fn":"pgflow_test.com_filtro","call_args":["$1","$chunk_filter"],"chunk_config":{"column":"x","method":"hash","buckets":2}}]')")"

echo "  ▶ P0.2 dependências"
expect_error "dependência inexistente (typo) é recusada com mensagem clara" 'a task "t_typo_b" depende de "t_typo_x", que não existe no DAG "t_typo"' \
    "$(deploy "$(spec t_typo '[{"task_name":"t_typo_a","call_fn":"pgflow_test.ok"},{"task_name":"t_typo_b","call_fn":"pgflow_test.ok","dependencies":["t_typo_x"]}]')")"
expect_error "task_name duplicado no spec é recusado" 'task_name duplicado no DAG "t_typo": t_typo_a' \
    "$(deploy "$(spec t_typo '[{"task_name":"t_typo_a","call_fn":"pgflow_test.ok"},{"task_name":"t_typo_a","call_fn":"pgflow_test.ok"}]')")"
# Dependência que escapa da validação (ex.: edição manual) não pode ser ignorada no run
expect_ok "deploy de DAG para teste de dependência órfã" "$(deploy "$(spec t_ghost '[{"task_name":"t_ghost_a","call_fn":"pgflow_test.ok"}]')")"
sql "UPDATE dag_engine.tasks SET dependencies = '{t_fantasma}' WHERE task_name = 't_ghost_a'" >/dev/null
expect_error "dependência sem instância na run gera DEADLOCK e erro" 'terminou com status DEADLOCK' \
    "CALL dag_engine.proc_run_dag('t_ghost', '2024-01-01', false)"
expect_value "task com dependência órfã não foi executada" "0" \
    "SELECT COUNT(*) FROM dag_engine.task_instances ti JOIN dag_engine.dag_runs r USING (run_id) WHERE r.dag_name = 't_ghost' AND ti.status = 'SUCCESS'"

echo "  ▶ P0.3 chunk_config"
expect_error "method desconhecido é recusado" 'chunk_config.method da task "t_cb" inválido: "hashh"' \
    "$(deploy "$(spec t_chunk_bad '[{"task_name":"t_cb","call_fn":"pgflow_test.com_filtro","call_args":["$1","$chunk_filter"],"chunk_config":{"column":"x","method":"hashh","buckets":2}}]')")"
expect_error "hash sem \$chunk_filter nos call_args é recusado" 'não contém "\$chunk_filter"' \
    "$(deploy "$(spec t_chunk_bad '[{"task_name":"t_cb","call_fn":"pgflow_test.ok","chunk_config":{"column":"x","method":"hash","buckets":2}}]')")"
expect_error "range (padrão) sem \$range_start/\$range_end é recusado" 'não contém "\$range_start" e "\$range_end"' \
    "$(deploy "$(spec t_chunk_bad '[{"task_name":"t_cb","call_fn":"pgflow_test.ok","chunk_config":{"column":"x","buckets":2}}]')")"
expect_error "buckets fora do intervalo é recusado" 'buckets da task "t_cb" deve estar entre 2 e 64' \
    "$(deploy "$(spec t_chunk_bad '[{"task_name":"t_cb","call_fn":"pgflow_test.com_filtro","call_args":["$1","$chunk_filter"],"chunk_config":{"column":"x","method":"hash","buckets":1}}]')")"
expect_error "chave desconhecida em chunk_config é recusada" 'chave\(s\) desconhecida\(s\) em chunk_config da task "t_cb": colum' \
    "$(deploy "$(spec t_chunk_bad '[{"task_name":"t_cb","call_fn":"pgflow_test.com_filtro","call_args":["$1","$chunk_filter"],"chunk_config":{"colum":"x","method":"hash"}}]')")"
expect_error "chunk_config sem column é recusado" 'exige "column"' \
    "$(deploy "$(spec t_chunk_bad '[{"task_name":"t_cb","call_fn":"pgflow_test.com_filtro","call_args":["$1","$chunk_filter"],"chunk_config":{"method":"hash"}}]')")"
expect_ok "deploy + run com chunking hash" "$(deploy "$(spec t_chunk_hash '[{"task_name":"t_ch","call_fn":"pgflow_test.com_filtro","call_args":["$1","$chunk_filter"],"chunk_config":{"column":"id","method":"hash","buckets":3}}]')")"
expect_ok "run hash" "CALL dag_engine.proc_run_dag('t_chunk_hash', '2024-01-01', false)"
expect_value "cada chunk hash recebe um filtro distinto" "3" \
    "SELECT COUNT(DISTINCT a) FROM pgflow_test.log WHERE task = 'com_filtro' AND a LIKE 'hashtext(id::text) _ 3 = _'"
expect_ok "deploy + run com chunking range" "$(deploy "$(spec t_chunk_range '[{"task_name":"t_cr","call_fn":"pgflow_test.janela","call_args":["$1","$range_start","$range_end"],"chunk_config":{"column":"ts","buckets":4}}]')")"
expect_ok "run range" "CALL dag_engine.proc_run_dag('t_chunk_range', '2024-01-01', false)"
expect_value "4 janelas range distintas cobrindo o dia sem sobreposição" "4|2024-01-01 00:00:00|2024-01-01 23:59:59|t" \
    "WITH j AS (SELECT a::timestamp ini, b::timestamp fim FROM pgflow_test.log WHERE task = 'janela')
     SELECT COUNT(*), MIN(ini), MAX(fim),
            bool_and(NOT EXISTS (SELECT 1 FROM j j2 WHERE j2.ini <> j.ini AND j2.ini <= j.fim AND j2.fim >= j.ini))
     FROM j"

echo "  ▶ P0.4 DAG inexistente"
expect_error "run de DAG inexistente é recusada" 'DAG "t_nao_existe" não encontrado' \
    "CALL dag_engine.proc_run_dag('t_nao_existe', '2024-01-01', false)"
expect_value "nenhuma run é criada para DAG inexistente" "0" \
    "SELECT COUNT(*) FROM dag_engine.dag_runs WHERE dag_name = 't_nao_existe'"

echo "  ▶ P0.5 falhas visíveis (exit != 0)"
expect_ok "deploy de DAG com task que falha no dia 2" "$(deploy "$(spec t_falha '[{"task_name":"t_falha_a","call_fn":"pgflow_test.falha_dia_2"}]')")"
expect_error "run com task falhando termina com erro" 'terminou com status FAILED' \
    "CALL dag_engine.proc_run_dag('t_falha', '2024-01-02', false)"
expect_value "estado FAILED da run é persistido apesar do erro" "FAILED" \
    "SELECT status FROM dag_engine.dag_runs WHERE dag_name = 't_falha' AND run_date = '2024-01-02'"
expect_value "telemetria medallion da run com falha é persistida" "1" \
    "SELECT COUNT(*) FROM dag_medallion.fato_task_exec f JOIN dag_engine.dag_runs r USING (run_id) WHERE r.dag_name = 't_falha'"
expect_error "run duplicada termina com erro e indica proc_clear_run" 'Run já existe para "t_falha" em 2024-01-02' \
    "CALL dag_engine.proc_run_dag('t_falha', '2024-01-02', false)"
expect_ok "deploy de DAG para catchup" "$(deploy "$(spec t_catchup '[{"task_name":"t_catchup_a","call_fn":"pgflow_test.falha_dia_2"}]')")"
expect_error "catchup com 1 dia falhando termina com erro listando a data" '1 dia\(s\) com falha: 2024-01-02 \(FAILED\)' \
    "CALL dag_engine.proc_catchup('t_catchup', '2024-01-01', '2024-01-03', false)"
expect_value "catchup processa o intervalo inteiro apesar da falha" "SUCCESS,FAILED,SUCCESS" \
    "SELECT string_agg(status, ',' ORDER BY run_date) FROM dag_engine.dag_runs WHERE dag_name = 't_catchup'"

cleanup
echo "  📊 contrato da API: $PASSES ok, $FAILS falha(s)"
[[ $FAILS -eq 0 ]]
