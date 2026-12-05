#!/bin/bash
# ==============================================================================
# Data contracts (#31): a chave "contracts" do manifest — validação no deploy contra
# o catálogo, normalização (nome, severidade, escritores pela linhagem), task-portão
# na topologia (escritores particionados, consumidores bloqueados, sem ciclo),
# cada checagem com e sem violação, severidade warn, resultados gravados mesmo quando
# a portão falha, contrato da versão da run e diff de versões.
# ==============================================================================
source "$(dirname "${BASH_SOURCE[0]}")/lib.sh"

DAGS=(ct_main ct_val ct_chunk ct_cycle ct_ver ct_other)
reset_dags "${DAGS[@]}"

set_db_guc()   { sql "DO \$\$ BEGIN EXECUTE format('ALTER DATABASE %I SET $1 = %L', current_database(), '$2'); END \$\$" >/dev/null; }
reset_db_guc() { sql "DO \$\$ BEGIN EXECUTE format('ALTER DATABASE %I RESET $1', current_database()); END \$\$" >/dev/null; }

sql_script >/dev/null <<'SQL'
DROP SCHEMA IF EXISTS t_ct CASCADE;
CREATE SCHEMA t_ct;
CREATE TABLE t_ct.dim (id INT PRIMARY KEY);
INSERT INTO t_ct.dim SELECT generate_series(1, 10);
CREATE TABLE t_ct.fato (d DATE, id INT, dim_id INT, valor NUMERIC(10,2), status TEXT, codigo VARCHAR(10), qtd INT);
CREATE TABLE t_ct.consumo (d DATE, n BIGINT);
CREATE TABLE t_ct.ts (ts TIMESTAMP, k TEXT);
-- Defeitos injetados por dia: o que a carga escreve de errado em cada data
CREATE TABLE t_ct.defeito (d DATE PRIMARY KEY, tipo TEXT);

CREATE PROCEDURE t_ct.carga(p DATE) LANGUAGE plpgsql AS $$
DECLARE v_def TEXT := (SELECT tipo FROM t_ct.defeito WHERE d = p);
BEGIN
    DELETE FROM t_ct.fato WHERE d = p;
    IF v_def = 'vazio' THEN RETURN; END IF;
    INSERT INTO t_ct.fato
    SELECT p, CASE WHEN v_def = 'unique' AND g = 2 THEN 1 ELSE g END,
           CASE WHEN v_def = 'references' AND g = 3 THEN 99 ELSE g END,
           CASE WHEN v_def = 'min' THEN -g ELSE g END,
           CASE WHEN v_def = 'accepted' AND g = 4 THEN 'xx' ELSE 'ok' END,
           CASE WHEN v_def = 'matches' THEN 'abc' ELSE 'C' || g END,
           CASE WHEN v_def = 'expr' THEN 0 ELSE g END
    FROM generate_series(1, 5) g;
    IF v_def = 'not_null' THEN UPDATE t_ct.fato SET id = NULL WHERE d = p AND id = 5; END IF;
END $$;
CREATE PROCEDURE t_ct.consome(p DATE) LANGUAGE sql AS $$
    DELETE FROM t_ct.consumo WHERE d = p;
    INSERT INTO t_ct.consumo SELECT p, count(*) FROM t_ct.fato WHERE d = p;
$$;
CREATE PROCEDURE t_ct.chunked(p DATE) LANGUAGE sql AS $$
    INSERT INTO t_ct.ts SELECT p + (g || ' hours')::INTERVAL, 'k' || g FROM generate_series(0, 7) g
    WHERE conduit.in_chunk('k' || g);
$$;
CREATE PROCEDURE t_ct.limpa_ts(p DATE) LANGUAGE sql AS $$
    DELETE FROM t_ct.ts WHERE ts >= p AND ts < p + 1;
$$;
-- escreve na fato só por SQL dinâmico: a linhagem não vê
CREATE PROCEDURE t_ct.dinamica(p DATE) LANGUAGE plpgsql AS $$
BEGIN EXECUTE format('DELETE FROM %I.%I WHERE d = %L', 't_ct', 'fato', p); END $$;
SQL

CONTRACT='{"table": "t_ct.fato", "partition": "d",
  "columns": {"id": {"type": "integer", "not_null": true, "unique": true},
              "dim_id": {"references": {"table": "t_ct.dim", "column": "id"}},
              "valor": {"type": "numeric", "min": 0, "max": 1000},
              "status": {"accepted_values": ["ok", "cancelado"]},
              "codigo": {"type": "varchar(10)", "matches": "^C[0-9]+$"}},
  "rows": {"min": 1},
  "unique": ["d", "id"],
  "expressions": [{"name": "qtd_positiva", "sql": "qtd > 0"}]}'
MAIN_TASKS='[{"task_name":"ct_carga","call_fn":"t_ct.carga"},{"task_name":"ct_consome","call_fn":"t_ct.consome","dependencies":["ct_carga"]}]'
main_spec() { spec ct_main "$MAIN_TASKS" "\"contracts\": [${1:-$CONTRACT}]"; }
val() { sql "SELECT conduit.validate_spec('${1//\'/\'\'}')"; }
bad_contract() {  # bad_contract <nome> <regex> <contrato>
    expect_error "$1" "$2" "SELECT conduit.validate_spec('$(main_spec "$3" | sed "s/'/''/g")')"
}

section "Deploy: o contrato é conferido contra o catálogo"
expect_ok "contrato completo é aceito" "SELECT conduit.validate_spec('$(main_spec | sed "s/'/''/g")')"
expect_error "contracts não é lista" '"contracts" deve ser uma lista' \
    "SELECT conduit.validate_spec('$(spec ct_main "$MAIN_TASKS" '"contracts": {"a": 1}')')"
bad_contract "chave desconhecida no contrato" 'chave\(s\) desconhecida\(s\) no contrato de t_ct.fato: colunas' \
    '{"table":"t_ct.fato","colunas":{}}'
bad_contract "tabela inexistente" 'contrato de t_ct.nada: tabela inexistente' '{"table":"t_ct.nada"}'
bad_contract "contrato duplicado" 'mais de um contrato para t_ct.fato' '{"table":"t_ct.fato"},{"table":"t_ct.fato","name":"outro"}'
bad_contract "coluna inexistente" 'coluna inexistente: idd' '{"table":"t_ct.fato","columns":{"idd":{"not_null":true}}}'
bad_contract "regra desconhecida" 'regra\(s\) desconhecida\(s\): notnull' '{"table":"t_ct.fato","columns":{"id":{"notnull":true}}}'
bad_contract "tipo diferente do catálogo" 'o contrato declara bigint, a coluna é integer' '{"table":"t_ct.fato","columns":{"id":{"type":"bigint"}}}'
bad_contract "modificador diferente" 'declara varchar\(20\), a coluna é character varying\(10\)' '{"table":"t_ct.fato","columns":{"codigo":{"type":"varchar(20)"}}}'
bad_contract "tipo desconhecido" 'tipo desconhecido em "type": inteiro' '{"table":"t_ct.fato","columns":{"id":{"type":"inteiro"}}}'
bad_contract "min que não converte" '"min" \("abc"\) não converte para numeric\(10,2\)' '{"table":"t_ct.fato","columns":{"valor":{"min":"abc"}}}'
bad_contract "regex inválida" '"matches" não é uma regex válida' '{"table":"t_ct.fato","columns":{"codigo":{"matches":"(["}}}'
bad_contract "references inexistente" '"references" aponta para t_ct.dim.codigo inexistente' \
    '{"table":"t_ct.fato","columns":{"dim_id":{"references":{"table":"t_ct.dim","column":"codigo"}}}}'
bad_contract "not_null que não é booleano" '"not_null" deve ser true ou false' '{"table":"t_ct.fato","columns":{"id":{"not_null":"sim"}}}'
bad_contract "accepted_values vazio" '"accepted_values" deve ser uma lista não vazia' '{"table":"t_ct.fato","columns":{"status":{"accepted_values":[]}}}'
bad_contract "partition que não é data" '"partition" \(status\) deve ser DATE ou TIMESTAMP, não text' '{"table":"t_ct.fato","partition":"status"}'
bad_contract "partition inexistente" 'coluna de "partition" inexistente' '{"table":"t_ct.fato","partition":"dia"}'
bad_contract "unique com coluna inexistente" '"unique" cita coluna\(s\) inexistente\(s\): x' '{"table":"t_ct.fato","unique":["d","x"]}'
bad_contract "rows malformado" '"rows" deve ser' '{"table":"t_ct.fato","rows":{"min":5,"max":2}}'
bad_contract "expressão que não compila" 'a expressão "ruim" não compila' '{"table":"t_ct.fato","expressions":[{"name":"ruim","sql":"qtdd > 0"}]}'
bad_contract "expressão malformada" 'expressão inválida' '{"table":"t_ct.fato","expressions":[{"sql":"qtd > 0"}]}'
bad_contract "severity inválida" '"severity" deve ser "error" ou "warn"' '{"table":"t_ct.fato","severity":"fatal"}'
bad_contract "tasks fora do spec" '"tasks" cita task\(s\) fora do spec: ct_x' '{"table":"t_ct.fato","tasks":["ct_x"]}'
bad_contract "nome que colide com uma task" 'o nome "ct_consome" já é de uma task' '{"table":"t_ct.fato","name":"ct_consome"}'
bad_contract "tabela que nenhuma task escreve" 'nenhuma task do DAG escreve a tabela' '{"table":"t_ct.dim"}'
expect_error "escritor só por SQL dinâmico: a linhagem não vê" 'nenhuma task do DAG escreve a tabela' \
    "SELECT conduit.validate_spec('$(spec ct_val '[{"task_name":"ct_dyn","call_fn":"t_ct.dinamica"}]' '"contracts":[{"table":"t_ct.fato"}]')')"
expect_ok "… e \"tasks\" explícito resolve" \
    "SELECT conduit.validate_spec('$(spec ct_val '[{"task_name":"ct_dyn","call_fn":"t_ct.dinamica"}]' '"contracts":[{"table":"t_ct.fato","tasks":["ct_dyn"]}]')')"
deploy "$(spec ct_other '[{"task_name":"ct_main__contract_fato","call_fn":"t_ct.consome"}]')"
expect_ok "o nome da portão pode existir em outro DAG (escopo de DAG, #28)" \
    "SELECT conduit.validate_spec('$(main_spec | sed "s/'/''/g")')"
reset_dags ct_other

section "Normalização e topologia"
expect_value "defaults: severity error, nome <dag>__contract_<tabela>, escritores pela linhagem" \
    'error|ct_main__contract_fato|["ct_carga"]' \
    "SELECT c->>'severity' || '|' || (c->>'name') || '|' || (c->'tasks')::TEXT
     FROM jsonb_array_elements(dag_engine.fn_normalize_spec('$(main_spec | sed "s/'/''/g")')->'contracts') c"
deploy "$(main_spec)"
expect_value "a portão depende do escritor e o consumidor passa a esperar a portão" \
    "ct_carga:,ct_consome:ct_carga ct_main__contract_fato,ct_main__contract_fato:ct_carga" \
    "SELECT string_agg(task_name || ':' || array_to_string(dependencies, ' '), ',' ORDER BY task_name)
     FROM dag_engine.tasks WHERE dag_name = 'ct_main'"
expect_value "a portão chama dag_engine.proc_contract_gate com a tabela" \
    'dag_engine.proc_contract_gate|[{"literal": "t_ct.fato"}, "$1"]' \
    "SELECT call_fn || '|' || call_args::TEXT FROM dag_engine.tasks WHERE task_name = 'ct_main__contract_fato'"

deploy "$(spec ct_chunk '[{"task_name":"ct_ts_limpa","call_fn":"t_ct.limpa_ts"},
  {"task_name":"ct_ts","call_fn":"t_ct.chunked","dependencies":["ct_ts_limpa"],"chunk_config":{"buckets":2,"method":"hash"}}]' \
  '"contracts":[{"table":"t_ct.ts","partition":"ts","rows":{"min":8,"max":8},"columns":{"k":{"unique":true}},"tasks":["ct_ts"]}]')"
expect_value "escritor particionado: a portão espera todos os chunks" "ct_ts_chunk_0 ct_ts_chunk_1" \
    "SELECT array_to_string(dependencies, ' ') FROM dag_engine.tasks WHERE task_name = 'ct_chunk__contract_ts'"
expect_ok "run com escritor particionado" "CALL conduit.run('ct_chunk', '2024-02-01')"
expect_value "partition TIMESTAMP: conta só as linhas do dia, depois dos dois chunks" "PASS|8" \
    "SELECT status || '|' || failing_rows FROM conduit.contract_results WHERE dag_name = 'ct_chunk' AND check_name = 'rows'"

# ciclo: a1 escreve, c consome a1, a2 depende de c e também escreve → c não pode esperar a portão
CYC='[{"task_name":"ct_y_a1","call_fn":"t_ct.carga"},{"task_name":"ct_y_c","call_fn":"t_ct.consome","dependencies":["ct_y_a1"]},
      {"task_name":"ct_y_a2","call_fn":"t_ct.carga","dependencies":["ct_y_c"]},{"task_name":"ct_y_fim","call_fn":"t_ct.consome","dependencies":["ct_y_a2"]}]'
deploy "$(spec ct_cycle "$CYC" '"lineage_check": "off", "contracts":[{"table":"t_ct.fato"}]')"
expect_value "consumidor que é ancestral de um escritor não espera a portão (sem ciclo)" \
    "ct_cycle__contract_fato:ct_y_a1 ct_y_a2,ct_y_a1:,ct_y_a2:ct_y_c,ct_y_c:ct_y_a1,ct_y_fim:ct_y_a2 ct_cycle__contract_fato" \
    "SELECT string_agg(task_name || ':' || array_to_string(dependencies, ' '), ',' ORDER BY task_name)
     FROM dag_engine.tasks WHERE dag_name = 'ct_cycle'"
reset_dags ct_cycle ct_chunk

section "Execução: cada checagem"
expect_ok "dia limpo" "CALL conduit.run('ct_main', '2024-03-01')"
expect_value "todas as checagens passam" "13|0" \
    "SELECT count(*) || '|' || count(*) FILTER (WHERE status <> 'PASS') FROM conduit.contract_results
     WHERE dag_name = 'ct_main' AND run_date = '2024-03-01'"
expect_value "o consumidor rodou" "SUCCESS" "SELECT status FROM conduit.run_status('ct_main', '2024-03-01') WHERE task_name = 'ct_consome'"

day=2
for case in "not_null|not_null(id)|not_null:FAIL:1" "unique|unique(id) e unique(d, id)|unique:FAIL:1,unique:FAIL:1" \
            "references|references(dim_id)|references:FAIL:1" "min|min(valor)|min:FAIL:5" \
            "accepted|accepted_values(status)|accepted_values:FAIL:1" "matches|matches(codigo)|matches:FAIL:5" \
            "expr|expression(qtd_positiva)|expression:FAIL:5" "vazio|rows|rows:FAIL:0"; do
    IFS='|' read -r defeito label fails <<<"$case"
    d="2024-03-0$day"; day=$((day + 1))
    sql "INSERT INTO t_ct.defeito VALUES ('$d', '$defeito')" >/dev/null
    sql "CALL conduit.run('ct_main', '$d', raise_on_failure => false)" >/dev/null
    expect_value "$label: a portão falha, o consumidor fica UPSTREAM_FAILED e a violação é gravada" \
        "FAILED|UPSTREAM_FAILED|$fails" \
        "SELECT (SELECT status FROM conduit.run_status('ct_main', '$d') WHERE task_name = 'ct_main__contract_fato')
             || '|' || (SELECT status FROM conduit.run_status('ct_main', '$d') WHERE task_name = 'ct_consome')
             || '|' || string_agg(check_name || ':' || status || ':' || failing_rows, ',' ORDER BY check_name, column_name)
         FROM conduit.contract_results
         WHERE dag_name = 'ct_main' AND run_date = '$d' AND status <> 'PASS'"
done
expect_match "a mensagem de erro da portão lista a violação" \
    "Contrato de t_ct.fato violado em 2024-03-09: rows: 0 linha" \
    "SELECT error FROM conduit.run_status('ct_main', '2024-03-09') WHERE task_name = 'ct_main__contract_fato'"
expect_value "o escritor terminou: o dado fica para investigação" "SUCCESS" \
    "SELECT status FROM conduit.run_status('ct_main', '2024-03-05') WHERE task_name = 'ct_carga'"
expect_true "unique composto também acusa a chave repetida" \
    "SELECT status = 'FAIL' FROM conduit.contract_results
     WHERE dag_name = 'ct_main' AND run_date = '2024-03-03' AND check_name = 'unique' AND column_name = 'd, id'"
expect_ok "clear_run" "CALL conduit.clear_run('ct_main', '2024-03-02')"
expect_value "clear_run apaga os resultados da run" "0" \
    "SELECT count(*) FROM dag_engine.contract_results c JOIN dag_engine.dag_runs r USING (run_id) WHERE r.dag_name = 'ct_main' AND r.run_date = '2024-03-02'"

section "API pública: conduit.contracts e conduit.check_contract"
expect_value "conduit.contracts: tabela, portão, escritores, partição e severidade" \
    "t_ct.fato|ct_main__contract_fato|{ct_carga}|d|error" \
    "SELECT table_name || '|' || gate_task || '|' || writer_tasks::TEXT || '|' || partition_column || '|' || severity
     FROM conduit.contracts WHERE dag_name = 'ct_main'"
expect_value "check_contract avalia agora, sem registrar" "13|rows:FAIL|0" \
    "SELECT count(*) || '|' || max(check_name || ':' || status) FILTER (WHERE status <> 'PASS') || '|'
            || (SELECT count(*) FROM dag_engine.contract_results WHERE run_id IS NULL)
     FROM conduit.check_contract('ct_main', 't_ct.fato', '2024-03-09')"
expect_value "check_contract sem data: a tabela inteira" "PASS" \
    "SELECT status FROM conduit.check_contract('ct_main', 't_ct.fato') WHERE check_name = 'rows'"
expect_error "check_contract de tabela sem contrato" 'não tem contrato para t_ct.dim' \
    "SELECT * FROM conduit.check_contract('ct_main', 't_ct.dim')"
expect_error "check_contract de DAG inexistente" 'DAG "ct_nada" não encontrado' \
    "SELECT * FROM conduit.check_contract('ct_nada', 't_ct.fato')"

section "Severidade warn, retries e fallback síncrono"
WARN_CONTRACT='{"table": "t_ct.fato", "partition": "d", "severity": "warn",
  "columns": {"valor": {"min": 0}}, "expressions": [{"name": "qtd", "sql": "qtd > 0", "severity": "error"}]}'
deploy "$(main_spec "$WARN_CONTRACT")"
sql "INSERT INTO t_ct.defeito VALUES ('2024-04-01', 'min')" >/dev/null
expect_ok "warn registra e não bloqueia" "CALL conduit.run('ct_main', '2024-04-01')"
expect_value "resultado WARN e consumidor SUCCESS" "WARN|SUCCESS" \
    "SELECT (SELECT status FROM conduit.contract_results WHERE dag_name = 'ct_main' AND run_date = '2024-04-01' AND check_name = 'min')
         || '|' || (SELECT status FROM conduit.run_status('ct_main', '2024-04-01') WHERE task_name = 'ct_consome')"
sql "INSERT INTO t_ct.defeito VALUES ('2024-04-02', 'expr')" >/dev/null
expect_ok "expressão com severity própria (error) falha a portão" "CALL conduit.run('ct_main', '2024-04-02', raise_on_failure => false)"
expect_value "… e a run termina FAILED" "FAILED" "SELECT status FROM conduit.runs WHERE dag_name = 'ct_main' AND run_date = '2024-04-02'"

set_db_guc dag_engine.worker_dsn "host=/nonexistent port=1 dbname=nada connect_timeout=1"
sql "INSERT INTO t_ct.defeito VALUES ('2024-04-03', 'expr')" >/dev/null
sql "CALL conduit.run('ct_main', '2024-04-03', raise_on_failure => false)" >/dev/null
reset_db_guc dag_engine.worker_dsn
expect_value "fallback síncrono: a portão roda inline e grava a violação" "SYNC_FALLBACK|FAILED|FAIL" \
    "SELECT (SELECT worker || '|' || status FROM conduit.run_status('ct_main', '2024-04-03') WHERE task_name = 'ct_main__contract_fato')
         || '|' || (SELECT status FROM conduit.contract_results WHERE dag_name = 'ct_main' AND run_date = '2024-04-03' AND check_name = 'expression')"
expect_error "a portão fora de uma run" "proc_contract_gate roda dentro de uma run" \
    "CALL dag_engine.proc_contract_gate('t_ct.fato', '2024-04-01')"

section "Versões"
deploy "$(spec ct_ver '[{"task_name":"ct_v_carga","call_fn":"t_ct.carga"}]')"
deploy "$(spec ct_ver '[{"task_name":"ct_v_carga","call_fn":"t_ct.carga"}]' '"contracts":[{"table":"t_ct.fato","partition":"d","rows":{"min":1}}]')"
expect_value "adicionar um contrato é MINOR" "v1.1.0" "SELECT version FROM conduit.versions WHERE dag_name = 'ct_ver' AND is_active"
expect_match "o diff da versão nomeia o contrato" "\[MINOR\] contrato de t_ct.fato: contrato adicionado \(aperta\)" \
    "SELECT change_summary FROM conduit.versions WHERE dag_name = 'ct_ver' AND is_active"
deploy "$(spec ct_ver '[{"task_name":"ct_v_carga","call_fn":"t_ct.carga"}]' '"contracts":[{"table":"t_ct.fato","partition":"d","rows":{"min":1},"severity":"error","name":"ct_ver__contract_fato","tasks":["ct_v_carga"]}]')"
expect_value "defaults escritos explicitamente não criam versão" "2" "SELECT count(*) FROM conduit.versions WHERE dag_name = 'ct_ver'"
expect_ok "run da v1.1.0" "CALL conduit.run('ct_ver', '2024-05-01')"
deploy "$(spec ct_ver '[{"task_name":"ct_v_carga","call_fn":"t_ct.carga"}]' '"contracts":[{"table":"t_ct.fato","partition":"d","rows":{"min":100}}]')"
expect_value "a run executa o contrato da própria versão" "1" \
    "SELECT dag_engine.fn_run_contract(r.run_id, 't_ct.fato')->'rows'->>'min' FROM conduit.runs r WHERE dag_name = 'ct_ver' AND run_date = '2024-05-01'"
reset_dags "${DAGS[@]}"
sql "DROP SCHEMA t_ct CASCADE" >/dev/null
finish
