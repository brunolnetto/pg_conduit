#!/bin/bash
# ==============================================================================
# Semver pela compatibilidade do contrato (#37): afrouxar uma garantia (ou mudá-la sem
# comparação possível) é MAJOR, apertar é MINOR com aviso no deploy, name/tasks é PATCH.
# Regras por tipo de garantia em fn_contract_rules/fn_contract_changes, e o bump no
# deploy (fn_suggest_semver_bump).
# ==============================================================================
source "$(dirname "${BASH_SOURCE[0]}")/lib.sh"

DAGS=(cs_ver)
reset_dags "${DAGS[@]}"

sql_script >/dev/null <<'SQL'
DROP SCHEMA IF EXISTS t_cs CASCADE;
CREATE SCHEMA t_cs;
CREATE TABLE t_cs.fato (d DATE, id INT, status TEXT, valor NUMERIC, codigo TEXT);
CREATE PROCEDURE t_cs.carga(p DATE) LANGUAGE sql AS $$
    DELETE FROM t_cs.fato WHERE d = p;
    INSERT INTO t_cs.fato SELECT p, g, 'ok', g, 'C' || g FROM generate_series(1, 5) g;
$$;
SQL

BASE='{"table": "t_cs.fato", "partition": "d", "severity": "error", "role": "producer", "name": "n", "tasks": ["a"],
       "columns": {"id": {"type": "integer", "not_null": true},
                   "status": {"accepted_values": ["ok", "cancelado"]},
                   "valor": {"min": 0, "max": 1000},
                   "codigo": {"matches": "^C"}},
       "unique": ["d", "id"], "rows": {"min": 1, "max": 100},
       "volume": {"min_pct": 50, "max_pct": 200, "window_days": 7},
       "freshness": {"max_age_days": 1},
       "expressions": [{"name": "pos", "sql": "valor >= 0"}]}'
# change <jsonb-patch aplicado ao BASE> → "bump|change|detail" das mudanças, separadas por ;
# (ordem por byte: a collation do banco ordena "." e ":" de outro jeito)
change() { echo "SELECT COALESCE(string_agg(bump || '|' || change || '|' || detail, ';' ORDER BY detail COLLATE \"C\"), '')
                 FROM dag_engine.fn_contract_changes('$BASE'::JSONB, $1)"; }
set_() { echo "jsonb_set('$BASE'::JSONB, '$1', '$2')"; }
del()  { echo "('$BASE'::JSONB #- '$1')"; }

section "Regras do contrato"
expect_value "fn_contract_rules: cada garantia vira uma regra com seu tipo de comparação" \
    'columns.id:flag;columns.id.not_null:flag;columns.id.type:exact;columns.valor:flag;columns.valor.max:max;columns.valor.min:min;name:meta;partition:scope;rows.min:min;severity:severity;unique:set' \
    "SELECT string_agg(path || ':' || kind, ';' ORDER BY path COLLATE \"C\") FROM dag_engine.fn_contract_rules('{\"table\": \"t\", \"partition\": \"d\", \"severity\": \"error\", \"name\": \"n\",
        \"columns\": {\"id\": {\"type\": \"integer\", \"not_null\": true}, \"valor\": {\"min\": 0, \"max\": 9}}, \"unique\": [\"id\"], \"rows\": {\"min\": 1}}'::JSONB)"

section "Afrouxar é MAJOR"
expect_value "not_null removido" 'MAJOR|afrouxa|columns.id.not_null: true → —' "$(change "$(del '{columns,id,not_null}')")"
expect_value "accepted_values ampliado" 'MAJOR|afrouxa|columns.status.accepted_values: ["ok", "cancelado"] → ["ok", "cancelado", "x"]' \
    "$(change "$(set_ '{columns,status,accepted_values}' '["ok","cancelado","x"]')")"
expect_value "mínimo mais baixo e máximo mais alto" 'MAJOR|afrouxa|columns.valor.max: 1000 → 5000;MAJOR|afrouxa|columns.valor.min: 0 → -10' \
    "$(change "jsonb_set($(set_ '{columns,valor,min}' '-10'), '{columns,valor,max}', '5000')")"
expect_value "coluna tirada do contrato: a coluna e cada regra" \
    'MAJOR|afrouxa|columns.codigo.matches: "^C" → —;MAJOR|afrouxa|columns.codigo: true → —' "$(change "$(del '{columns,codigo}')")"
expect_value "severity error → warn" 'MAJOR|afrouxa|expressions.pos.severity: "error" → "warn";MAJOR|afrouxa|severity: "error" → "warn"' \
    "$(change "$(set_ '{severity}' '"warn"')")"
expect_value "unique composto com mais colunas" 'MAJOR|afrouxa|unique: ["d", "id"] → ["d", "id", "status"]' \
    "$(change "$(set_ '{unique}' '["d","id","status"]')")"
expect_value "rows, volume e freshness mais frouxos" \
    'MAJOR|afrouxa|freshness.max_age_days: 1 → 3;MAJOR|afrouxa|rows.min: 1 → 0;MAJOR|afrouxa|volume.max_pct: 200 → 300' \
    "$(change "jsonb_set(jsonb_set($(set_ '{rows,min}' '0'), '{volume,max_pct}', '300'), '{freshness,max_age_days}', '3')")"
expect_value "expressão removida" 'MAJOR|afrouxa|expressions.pos.severity: "error" → —;MAJOR|afrouxa|expressions.pos: "valor >= 0" → —' \
    "$(change "$(set_ '{expressions}' '[]')")"
expect_value "partition adicionada restringe as checagens à data" 'MAJOR|afrouxa|partition: — → "d"' \
    "SELECT string_agg(bump || '|' || change || '|' || detail, ';') FROM dag_engine.fn_contract_changes(('$BASE'::JSONB) - 'partition' - 'volume' - 'freshness', ('$BASE'::JSONB) - 'volume' - 'freshness')"
expect_value "contrato removido" 'MAJOR|afrouxa|contrato removido' \
    "SELECT bump || '|' || change || '|' || detail FROM dag_engine.fn_contract_changes('$BASE'::JSONB, NULL)"

section "Apertar é MINOR"
expect_value "not_null novo" 'MINOR|aperta|columns.status.not_null: — → true' "$(change "$(set_ '{columns,status,not_null}' 'true')")"
expect_value "accepted_values reduzido" 'MINOR|aperta|columns.status.accepted_values: ["ok", "cancelado"] → ["ok"]' \
    "$(change "$(set_ '{columns,status,accepted_values}' '["ok"]')")"
expect_value "faixa mais estreita" 'MINOR|aperta|columns.valor.max: 1000 → 500;MINOR|aperta|columns.valor.min: 0 → 1' \
    "$(change "jsonb_set($(set_ '{columns,valor,min}' '1'), '{columns,valor,max}', '500')")"
expect_value "severity warn → error" 'MINOR|aperta|severity: "warn" → "error"' \
    "SELECT string_agg(bump || '|' || change || '|' || detail, ';') FROM dag_engine.fn_contract_changes(
        jsonb_set(('$BASE'::JSONB) - 'expressions', '{severity}', '\"warn\"'), ('$BASE'::JSONB) - 'expressions')"
expect_value "strict_columns e expressão novas" \
    'MINOR|aperta|expressions.q.severity: — → "error";MINOR|aperta|expressions.q: — → "id > 0";MINOR|aperta|strict_columns: — → true' \
    "$(change "jsonb_set($(set_ '{strict_columns}' 'true'), '{expressions}', ('$BASE'::JSONB)->'expressions' || '[{\"name\":\"q\",\"sql\":\"id > 0\"}]')")"
expect_value "unique composto com menos colunas" 'MINOR|aperta|unique: ["d", "id"] → ["id"]' "$(change "$(set_ '{unique}' '["id"]')")"
expect_value "contrato adicionado" 'MINOR|aperta|contrato adicionado' \
    "SELECT bump || '|' || change || '|' || detail FROM dag_engine.fn_contract_changes(NULL, '$BASE'::JSONB)"

section "Sem comparação possível é MAJOR; metadados são PATCH"
expect_value "outra regex" 'MAJOR|muda|columns.codigo.matches: "^C" → "^D"' "$(change "$(set_ '{columns,codigo,matches}' '"^D"')")"
expect_value "outro tipo" 'MAJOR|muda|columns.id.type: "integer" → "bigint"' "$(change "$(set_ '{columns,id,type}' '"bigint"')")"
expect_value "accepted_values trocado" 'MAJOR|muda|columns.status.accepted_values: ["ok", "cancelado"] → ["ok", "x"]' \
    "$(change "$(set_ '{columns,status,accepted_values}' '["ok","x"]')")"
expect_value "SQL da expressão" 'MAJOR|muda|expressions.pos: "valor >= 0" → "valor > 0"' \
    "$(change "$(set_ '{expressions,0,sql}' '"valor > 0"')")"
expect_value "role e janela do volume" 'MAJOR|muda|role: "producer" → "consumer";MAJOR|muda|volume.window_days: 7 → 14' \
    "$(change "jsonb_set($(set_ '{role}' '"consumer"'), '{volume,window_days}', '14')")"
expect_value "min não numérico (data): sem comparação" 'MAJOR|muda|columns.valor.min: "2024-01-01" → "2024-02-01"' \
    "SELECT string_agg(bump || '|' || change || '|' || detail, ';') FROM dag_engine.fn_contract_changes(
        $(set_ '{columns,valor,min}' '"2024-01-01"'), $(set_ '{columns,valor,min}' '"2024-02-01"'))"
expect_value "name e tasks" 'PATCH|muda|name: "n" → "m";PATCH|muda|tasks: ["a"] → ["a", "b"]' \
    "$(change "jsonb_set($(set_ '{name}' '"m"'), '{tasks}', '[\"a\",\"b\"]')")"
expect_value "afrouxar e apertar juntos: as duas linhas" 'MAJOR|afrouxa|columns.id.not_null: true → —;MINOR|aperta|columns.status.not_null: — → true' \
    "$(change "jsonb_set($(del '{columns,id,not_null}'), '{columns,status,not_null}', 'true')")"
expect_value "contrato igual: nada" '' "$(change "'$BASE'::JSONB")"

section "Deploy"
v() { spec cs_ver '[{"task_name":"cs_carga","call_fn":"t_cs.carga"}]' "\"contracts\": [{\"table\": \"t_cs.fato\", \"partition\": \"d\", $1}]"; }
tag() { echo "SELECT version FROM conduit.versions WHERE dag_name = 'cs_ver' AND is_active"; }
deploy "$(v '"rows": {"min": 1}')"
expect_match "apertar: MINOR com aviso no deploy" 'WARNING:.*contrato\(s\) mais restrito\(s\): \[MINOR\] contrato de t_cs.fato: columns.id.not_null: — → true \(aperta\)' \
    "$(deploy_sql "$(v '"rows": {"min": 1}, "columns": {"id": {"not_null": true}}')")"
expect_value "… v1.1.0" "v1.1.0" "$(tag)"
expect_ok "a run passa com o contrato mais restrito" "CALL conduit.run('cs_ver', '2024-09-01')"
deploy "$(v '"rows": {"min": 1}')"
expect_value "afrouxar: MAJOR" "v2.0.0" "$(tag)"
expect_match "o diff nomeia a garantia afrouxada" '\[MAJOR\] contrato de t_cs.fato: columns.id.not_null: true → — \(afrouxa\)' \
    "SELECT change_summary FROM conduit.versions WHERE dag_name = 'cs_ver' AND is_active"
out=$(sql "$(deploy_sql "$(v '"rows": {"min": 1}, "name": "cs_portao"')")" 2>&1)
if grep -q "mais restrito" <<<"$out"; then fail "metadados não avisam" "$out"; else pass "metadados não avisam"; fi
expect_value "name: PATCH" "v2.0.1" "$(tag)"

reset_dags "${DAGS[@]}"
sql "DROP SCHEMA t_cs CASCADE" >/dev/null
finish
