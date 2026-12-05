#!/bin/bash
# ==============================================================================
# Manifest em SQL (#39): conduit.dag / conduit.task / conduit.trigger / conduit.contract
# montam o mesmo JSON do manifest escrito à mão. Cobertura de chaves derivada das listas
# que o deploy aceita (falha se o manifest ganhar uma chave sem parâmetro), equivalência
# de versão com o JSON e a validação continuando no deploy.
# ==============================================================================
source "$(dirname "${BASH_SOURCE[0]}")/lib.sh"

DAGS=(ms_dag ms_orch)
reset_dags "${DAGS[@]}"

sql_script >/dev/null <<'SQL'
DROP SCHEMA IF EXISTS t_ms CASCADE;
CREATE SCHEMA t_ms;
CREATE TABLE t_ms.fato (d DATE, id INT, v INT);
CREATE PROCEDURE t_ms.carga(p DATE) LANGUAGE sql AS $$
    DELETE FROM t_ms.fato WHERE d = p;
    INSERT INTO t_ms.fato SELECT p, g, g FROM generate_series(1, 3) g;
$$;
CREATE PROCEDURE t_ms.resumo(p DATE) LANGUAGE sql AS $$ SELECT count(*) FROM t_ms.fato WHERE d = p $$;
SQL

section "Cobertura: toda chave aceita pelo deploy tem parâmetro"
# chaves de uma lista CONSTANT TEXT[] no corpo de uma função de validação do motor
keys_of() { echo "SELECT k FROM pg_proc p, regexp_matches(
                      (regexp_match(p.prosrc, '$2\s+CONSTANT TEXT\[\] := ARRAY\[([^]]*)\]'))[1], '''(\w+)''', 'g') m(a),
                      LATERAL (SELECT a[1] AS k) x
                  WHERE p.oid = '$1'::regproc"; }
# chave do manifest de cada parâmetro (nome do parâmetro, salvo as exceções documentadas)
params_of() { echo "SELECT CASE '$1' || '.' || a WHEN 'task.depends_on' THEN 'dependencies' WHEN 'trigger.depends_on' THEN 'dependencies'
                                        WHEN 'task.retries' THEN 'max_retries' WHEN 'trigger.retries' THEN 'max_retries'
                                        WHEN 'trigger.dag' THEN 'trigger' WHEN 'contract.table_name' THEN 'table'
                                        WHEN 'contract.unique_key' THEN 'unique' ELSE a END
                    FROM pg_proc p, unnest(p.proargnames) a WHERE p.oid = 'conduit.$1'::regproc"; }
missing() { value "SELECT COALESCE(string_agg(k, ',' ORDER BY k), '') FROM ($1 EXCEPT ($2)) x(k)"; }
expect_true "as listas do motor foram encontradas (spec, task, contrato)" \
    "SELECT (SELECT count(*) FROM ($(keys_of dag_engine.fn_validate_spec c_spec_keys)) a) >= 7
        AND (SELECT count(*) FROM ($(keys_of dag_engine.fn_validate_spec c_task_keys)) b) >= 11
        AND (SELECT count(*) FROM ($(keys_of dag_engine.fn_validate_contracts c_keys)) c) >= 13"
expect_value "manifest (c_spec_keys) → conduit.dag" "" \
    "$(missing "$(keys_of dag_engine.fn_validate_spec c_spec_keys)" "$(params_of dag)")"
expect_value "task (c_task_keys) → conduit.task ∪ conduit.trigger (medallion_layer é obsoleto)" "" \
    "$(missing "$(keys_of dag_engine.fn_validate_spec c_task_keys) EXCEPT SELECT 'medallion_layer'" "$(params_of task) UNION $(params_of trigger)")"
expect_value "contrato (c_keys) → conduit.contract" "" \
    "$(missing "$(keys_of dag_engine.fn_validate_contracts c_keys)" "$(params_of contract)")"
expect_value "nenhum parâmetro sem chave correspondente" "" \
    "$(missing "$(params_of dag) UNION $(params_of task) UNION $(params_of trigger) UNION $(params_of contract)"
               "$(keys_of dag_engine.fn_validate_spec c_spec_keys) UNION $(keys_of dag_engine.fn_validate_spec c_task_keys)
                UNION $(keys_of dag_engine.fn_validate_contracts c_keys)")"

section "Saída: só as chaves passadas"
expect_value "conduit.task mínima" '{"call_fn": "t_ms.carga", "task_name": "a"}' "SELECT conduit.task('a', 't_ms.carga')"
expect_value "parâmetros renomeados e null dentro de call_args preservado" \
    '{"call_fn": "f", "call_args": ["$1", null], "task_name": "a", "max_retries": 2, "dependencies": ["x", "y"]}' \
    "SELECT conduit.task('a', 'f', call_args => '[\"\$1\", null]', depends_on => '{x,y}', retries => 2)"
expect_value "conduit.trigger" '{"trigger": "filho", "task_name": "t", "dependencies": ["a"]}' \
    "SELECT conduit.trigger('t', 'filho', depends_on => '{a}')"
expect_value "conduit.contract: table_name → table, unique_key → unique, boolean false preservado" \
    '{"rows": {"min": 1}, "table": "t_ms.fato", "unique": ["d", "id"], "strict_columns": false}' \
    "SELECT conduit.contract('t_ms.fato', unique_key => '{d,id}', rows => '{\"min\": 1}', strict_columns => false)"
expect_value "conduit.dag sem opcionais" '{"name": "x", "tasks": [{"call_fn": "f", "task_name": "a"}]}' \
    "SELECT conduit.dag('x', ARRAY[conduit.task('a', 'f')])"

section "Mesma versão que o JSON"
JSON='{"name": "ms_dag", "description": "d", "schedule": "0 3 * * *",
       "tasks": [{"task_name": "ms_carga", "call_fn": "t_ms.carga", "max_retries": 1, "retry_delay_seconds": 5},
                 {"task_name": "ms_resumo", "call_fn": "t_ms.resumo", "dependencies": ["ms_carga"]}],
       "contracts": [{"table": "t_ms.fato", "partition": "d", "columns": {"id": {"not_null": true}}, "rows": {"min": 1}}]}'
FNS="conduit.dag('ms_dag', description => 'd', schedule => '0 3 * * *',
        tasks => ARRAY[conduit.task('ms_carga', 't_ms.carga', retries => 1, retry_delay_seconds => 5),
                       conduit.task('ms_resumo', 't_ms.resumo', depends_on => '{ms_carga}')],
        contracts => ARRAY[conduit.contract('t_ms.fato', partition => 'd', columns => '{\"id\": {\"not_null\": true}}',
                                           rows => '{\"min\": 1}')])"
expect_value "as funções montam exatamente o JSON" "t" "SELECT '$JSON'::jsonb = $FNS"
deploy "$JSON"
expect_match "deploy das funções sobre a versão em JSON: spec idêntico, nenhuma versão nova" 'Spec idêntico ao ativo para "ms_dag"' \
    "CALL conduit.deploy($FNS)"
expect_value "… uma versão só" "1" "SELECT count(*) FROM conduit.versions WHERE dag_name = 'ms_dag'"
expect_ok "a run passa" "CALL conduit.run('ms_dag', '2024-10-01')"
expect_ok "orquestrador com conduit.trigger" \
    "CALL conduit.deploy(conduit.dag('ms_orch', ARRAY[conduit.trigger('ms_o_dag', 'ms_dag')]))"
expect_value "… vira conduit.trigger_dag como o atalho do JSON" "conduit.trigger_dag" \
    "SELECT call_fn FROM dag_engine.tasks WHERE dag_name = 'ms_orch'"

section "A validação continua no deploy"
expect_error "retries negativo" 'max_retries' \
    "CALL conduit.deploy(conduit.dag('ms_dag', ARRAY[conduit.task('ms_carga', 't_ms.carga', retries => -1)]))"
expect_error "dependência inexistente" 'depende de "ms_x"' \
    "CALL conduit.deploy(conduit.dag('ms_dag', ARRAY[conduit.task('ms_carga', 't_ms.carga', depends_on => '{ms_x}')]))"
expect_error "contrato com role inválido" '"role" deve ser "producer" ou "consumer"' \
    "CALL conduit.deploy(conduit.dag('ms_dag', ARRAY[conduit.task('ms_carga', 't_ms.carga')],
                                   contracts => ARRAY[conduit.contract('t_ms.fato', role => 'leitor')]))"
expect_error "conduit.dag sem tasks" 'tasks' "SELECT conduit.validate_spec(conduit.dag('ms_dag', NULL))"

reset_dags "${DAGS[@]}"
sql "DROP SCHEMA t_ms CASCADE" >/dev/null
finish
