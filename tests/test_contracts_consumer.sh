#!/bin/bash
# ==============================================================================
# Data contracts do consumidor e contratos entre DAGs (#35): "role": "consumer" confere,
# no início da run, uma tabela que o DAG só lê (fonte ou tabela de outro DAG) e bloqueia
# as tasks que a leem; num orquestrador, o DAG que lê uma tabela com contrato de
# produtor precisa rodar depois do DAG que a escreve (erro, não aviso).
# ==============================================================================
source "$(dirname "${BASH_SOURCE[0]}")/lib.sh"

DAGS=(cc_orch cc_cons cc_val cc_prod cc_leitor)
reset_dags "${DAGS[@]}"

sql_script >/dev/null <<'SQL'
DROP SCHEMA IF EXISTS t_cc CASCADE;
CREATE SCHEMA t_cc;
CREATE TABLE t_cc.fonte (d DATE, id INT, valor INT);    -- carregada fora do DAG consumidor
CREATE TABLE t_cc.saida (d DATE, total BIGINT);
CREATE TABLE t_cc.outra (d DATE);
CREATE TABLE t_cc.ninguem (d DATE);                     -- nenhuma task lê nem escreve
CREATE PROCEDURE t_cc.le(p DATE) LANGUAGE sql AS $$
    DELETE FROM t_cc.saida WHERE d = p;
    INSERT INTO t_cc.saida SELECT p, sum(valor) FROM t_cc.fonte WHERE d = p;
$$;
CREATE PROCEDURE t_cc.pos(p DATE) LANGUAGE sql AS $$ SELECT 1 $$;
CREATE PROCEDURE t_cc.indep(p DATE) LANGUAGE sql AS $$
    DELETE FROM t_cc.outra WHERE d = p;
    INSERT INTO t_cc.outra VALUES (p);
$$;
CREATE PROCEDURE t_cc.escreve_fonte(p DATE) LANGUAGE sql AS $$
    DELETE FROM t_cc.fonte WHERE d = p;
    INSERT INTO t_cc.fonte SELECT p, g, g FROM generate_series(1, 3) g;
$$;
SQL

CONS_TASKS='[{"task_name":"cc_le","call_fn":"t_cc.le"},
             {"task_name":"cc_pos","call_fn":"t_cc.pos","dependencies":["cc_le"]},
             {"task_name":"cc_indep","call_fn":"t_cc.indep"}]'
CONSUMER='{"table": "t_cc.fonte", "role": "consumer", "partition": "d",
           "columns": {"valor": {"not_null": true}}, "rows": {"min": 1}}'
cons_spec() { spec cc_cons "$CONS_TASKS" "\"allow_disconnected\": true, \"contracts\": [${1:-$CONSUMER}]"; }
bad() { expect_error "$1" "$2" "SELECT conduit.validate_spec('$(cons_spec "$3" | sed "s/'/''/g")')"; }
status_of() { echo "SELECT string_agg(task_name || ':' || status, ',' ORDER BY task_name) FROM conduit.run_status('cc_cons', '$1')"; }

section "Validação do role"
bad "role inválido" '"role" deve ser "producer" ou "consumer"' '{"table":"t_cc.fonte","role":"leitor"}'
bad "consumidor de tabela que nenhuma task lê" 'contrato de t_cc.ninguem: nenhuma task do DAG lê a tabela' \
    '{"table":"t_cc.ninguem","role":"consumer"}'
bad "consumidor de tabela que o DAG escreve" '"role": "consumer", mas a tabela é escrita pelo DAG \(cc_le\)' \
    '{"table":"t_cc.saida","role":"consumer"}'
bad "produtor (padrão) de tabela que o DAG só lê" 'contrato de t_cc.fonte: nenhuma task do DAG escreve a tabela' \
    '{"table":"t_cc.fonte"}'
expect_value "normalização: role producer por padrão, leitores pela linhagem no consumidor" 'producer|consumer|["cc_le"]' \
    "SELECT (dag_engine.fn_normalize_spec('$(spec cc_val "$CONS_TASKS" '"contracts": [{"table":"t_cc.saida"}]')')->'contracts'->0->>'role')
         || '|' || (n->'contracts'->0->>'role') || '|' || (n->'contracts'->0->'tasks')::TEXT
     FROM dag_engine.fn_normalize_spec('$(cons_spec | sed "s/'/''/g")') n"
expect_value "fn_contract_tasks: escritores e leitores" '["cc_le"]|["cc_le"]|[]' \
    "SELECT dag_engine.fn_contract_tasks(t, 't_cc.saida')::TEXT || '|' || dag_engine.fn_contract_tasks(t, 't_cc.fonte', 'consumer')::TEXT
            || '|' || dag_engine.fn_contract_tasks(t, 't_cc.ninguem', 'consumer')::TEXT
     FROM (SELECT '$(echo "$CONS_TASKS" | tr -d '\n')'::JSONB AS t) x"

section "Topologia: a portão roda no início e bloqueia só quem lê"
deploy "$(cons_spec)"
expect_value "portão sem dependências; a leitora depende dela; as outras não" \
    "cc_cons__contract_fonte:{}|cc_indep:{}|cc_le:{cc_cons__contract_fonte}|cc_pos:{cc_le}" \
    "SELECT string_agg(task_name || ':' || dependencies::TEXT, '|' ORDER BY task_name) FROM dag_engine.tasks WHERE dag_name = 'cc_cons'"
expect_value "conduit.contracts mostra o role e as leitoras" "consumer|{cc_le}|{}" \
    "SELECT role || '|' || reader_tasks::TEXT || '|' || writer_tasks::TEXT FROM conduit.contracts WHERE dag_name = 'cc_cons'"

section "Runs"
sql "INSERT INTO t_cc.fonte SELECT '2024-07-01', g, g FROM generate_series(1, 4) g" >/dev/null
expect_ok "fonte boa: run passa" "CALL conduit.run('cc_cons', '2024-07-01')"
expect_value "resultados do consumidor gravados" "rows:PASS,valor:PASS" \
    "SELECT string_agg(COALESCE(column_name, check_name) || ':' || status, ',' ORDER BY COALESCE(column_name, check_name)) FROM conduit.contract_results
     WHERE dag_name = 'cc_cons' AND run_date = '2024-07-01'"
expect_value "a leitora leu a fonte" "10" "SELECT total FROM t_cc.saida WHERE d = '2024-07-01'"
expect_ok "fonte vazia em 2024-07-02: run falha sem erro" "CALL conduit.run('cc_cons', '2024-07-02', raise_on_failure => false)"
expect_value "portão FAILED, leitora e descendentes bloqueadas, task independente roda" \
    "cc_cons__contract_fonte:FAILED,cc_indep:SUCCESS,cc_le:UPSTREAM_FAILED,cc_pos:UPSTREAM_FAILED" "$(status_of 2024-07-02)"
expect_value "a leitora não rodou sobre a fonte vazia" "0" "SELECT count(*) FROM t_cc.saida WHERE d = '2024-07-02'"
deploy "$(cons_spec '{"table": "t_cc.fonte", "role": "consumer", "partition": "d", "rows": {"min": 1}, "severity": "warn"}')"
expect_ok "com severity warn a run segue" "CALL conduit.run('cc_cons', '2024-07-03')"
expect_value "… e registra o WARN" "rows:WARN" \
    "SELECT check_name || ':' || status FROM conduit.contract_results WHERE dag_name = 'cc_cons' AND run_date = '2024-07-03'"
expect_value "check_contract avalia o contrato do consumidor" "rows|PASS|4" \
    "SELECT check_name || '|' || status || '|' || failing_rows FROM conduit.check_contract('cc_cons', 't_cc.fonte', '2024-07-01')"

section "Entre DAGs: quem lê uma tabela com contrato roda depois de quem a escreve"
PROD_CONTRACT='{"table": "t_cc.fonte", "partition": "d", "rows": {"min": 1}}'
deploy "$(spec cc_prod '[{"task_name":"cc_p_carga","call_fn":"t_cc.escreve_fonte"}]' "\"contracts\": [$PROD_CONTRACT]")"
deploy "$(spec cc_leitor '[{"task_name":"cc_l_le","call_fn":"t_cc.le"}]')"
WRONG='[{"task_name":"cc_o_leitor","trigger":"cc_leitor"},{"task_name":"cc_o_prod","trigger":"cc_prod"}]'
RIGHT='[{"task_name":"cc_o_prod","trigger":"cc_prod"},{"task_name":"cc_o_leitor","trigger":"cc_leitor","dependencies":["cc_o_prod"]}]'
expect_error "fora de ordem é recusado, mesmo com lineage_check warn" \
    'DAGs fora de ordem para tabela\(s\) com data contract: cc_o_leitor lê t_cc.fonte, escrita por cc_o_prod \(contrato no DAG cc_prod\)' \
    "$(deploy_sql "$(spec cc_orch "$WRONG" '"allow_disconnected": true')")"
expect_ok "lineage_check off desliga a conferência" \
    "SELECT conduit.validate_spec('$(spec cc_orch "$WRONG" '"allow_disconnected": true, "lineage_check": "off"')')"
expect_ok "na ordem certa é aceito" "$(deploy_sql "$(spec cc_orch "$RIGHT")")"
expect_ok "orquestrador roda: escritor, portão do produtor, leitor" "CALL conduit.run('cc_orch', '2024-07-05')"
expect_value "o leitor leu a fonte conferida" "6" "SELECT total FROM t_cc.saida WHERE d = '2024-07-05'"
deploy "$(spec cc_prod '[{"task_name":"cc_p_carga","call_fn":"t_cc.escreve_fonte"}]')"
expect_match "sem contrato no produtor, fora de ordem é só aviso" 'WARNING:.*cc_o_leitor lê t_cc.fonte, escrita por cc_o_prod' \
    "SELECT conduit.validate_spec('$(spec cc_orch "$WRONG" '"allow_disconnected": true')')"

reset_dags "${DAGS[@]}"
sql "DROP SCHEMA t_cc CASCADE" >/dev/null
finish
