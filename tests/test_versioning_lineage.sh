#!/bin/bash
# ==============================================================================
# Versionamento (07_versioning), linhagem/Mermaid (08_lineage_mermaid) e os
# wrappers públicos conduit.versions, conduit.diff_versions(), conduit.mermaid()
# e conduit.catchup(..., version_id => N).
# ==============================================================================
source "$(dirname "${BASH_SOURCE[0]}")/lib.sh"

TEST_DAGS=(vl_ver vl_sv vl_dup vl_c vl_p vl_h vl_lin vl_src vl_other vl_lay vl_snap)

cleanup() {
    reset_dags "${TEST_DAGS[@]}"
    sql "DELETE FROM dag_engine.table_layer_registry WHERE table_schema = 't_versioning'" >/dev/null
    sql "DROP SCHEMA IF EXISTS t_versioning CASCADE" >/dev/null
}

# versão (version_id) de um DAG pelo tag
vid() { value "SELECT version_id FROM dag_engine.dag_versions WHERE dag_name = '$1' AND version_tag = '$2'"; }

cleanup
sql_script >/dev/null <<'SQL'
CREATE SCHEMA t_versioning;
CREATE TABLE t_versioning.raw     (d DATE);
CREATE TABLE t_versioning.silver  (d DATE);
CREATE TABLE t_versioning.gold    (d DATE, n BIGINT);
CREATE TABLE t_versioning.scratch (d DATE);

-- Bronze: escreve raw
CREATE PROCEDURE t_versioning.bronze(p DATE)
LANGUAGE plpgsql AS $$ BEGIN INSERT INTO t_versioning.raw (d) VALUES (p); END $$;
-- Silver: lê raw, escreve silver
CREATE PROCEDURE t_versioning.to_silver(p DATE)
LANGUAGE plpgsql AS $$ BEGIN INSERT INTO t_versioning.silver (d) SELECT d FROM t_versioning.raw WHERE d = p; END $$;
-- Gold: lê silver, escreve gold
CREATE PROCEDURE t_versioning.to_gold(p DATE)
LANGUAGE plpgsql AS $$ BEGIN INSERT INTO t_versioning.gold (d, n) SELECT d, COUNT(*) FROM t_versioning.silver WHERE d = p GROUP BY d; END $$;
-- Escreve silver e gold (Gold tem precedência na resolução de camada)
CREATE PROCEDURE t_versioning.to_both(p DATE)
LANGUAGE plpgsql AS $$ BEGIN
    INSERT INTO t_versioning.silver (d) VALUES (p);
    INSERT INTO t_versioning.gold (d, n) VALUES (p, 1);
END $$;
-- Escreve uma tabela que não está no registry
CREATE PROCEDURE t_versioning.unregistered(p DATE)
LANGUAGE plpgsql AS $$ BEGIN INSERT INTO t_versioning.scratch (d) VALUES (p); END $$;
-- Não referencia nenhuma tabela
-- Lê uma tabela que nenhuma task escreve (fonte pura) e escreve scratch
CREATE TABLE t_versioning.ref (d DATE);
CREATE PROCEDURE t_versioning.lookup(p DATE)
LANGUAGE plpgsql AS $$ BEGIN INSERT INTO t_versioning.scratch (d) SELECT d FROM t_versioning.ref WHERE d = p; END $$;
CREATE PROCEDURE t_versioning.noop(p DATE)
LANGUAGE plpgsql AS $$ BEGIN PERFORM 1; END $$;

SELECT conduit.set_layer('Bronze', 't_versioning.raw');
SELECT conduit.set_layer('Silver', 't_versioning.silver');
SELECT conduit.set_layer('Gold',   't_versioning.gold');
SQL

# ------------------------------------------------------------------------------
section "Semver: fn_parse_semver"
expect_value "v1.2.3 é decomposto" "1|2|3" "SELECT major, minor, patch FROM dag_engine.fn_parse_semver('v1.2.3')"
expect_value "aceita sem prefixo, maiúsculas e espaços" "10|20|30" \
    "SELECT major, minor, patch FROM dag_engine.fn_parse_semver('  V10.20.30 ')"
expect_value "aceita '1.0.0'" "1|0|0" "SELECT major, minor, patch FROM dag_engine.fn_parse_semver('1.0.0')"
expect_error "tag livre é recusado" 'Semver Error: tag "hotfix" inválido' \
    "SELECT * FROM dag_engine.fn_parse_semver('hotfix')"
expect_error "tag com 2 componentes é recusado" 'Semver Error: tag "v1.2" inválido' \
    "SELECT * FROM dag_engine.fn_parse_semver('v1.2')"
expect_error "sufixo pre-release é recusado" 'Formato esperado: vMAJOR.MINOR.PATCH' \
    "SELECT * FROM dag_engine.fn_parse_semver('v1.2.3-rc1')"

section "Semver: fn_compare_semver"
expect_value "menor/igual/maior" "-1|0|1" \
    "SELECT dag_engine.fn_compare_semver('v1.2.3', 'v1.3.0'), dag_engine.fn_compare_semver('v1.2.3', '1.2.3'),
            dag_engine.fn_compare_semver('v2.0.0', 'v1.99.99')"
expect_value "comparação é numérica, não lexicográfica" "1|-1" \
    "SELECT dag_engine.fn_compare_semver('v1.2.10', 'v1.2.9'), dag_engine.fn_compare_semver('v9.0.0', 'v10.0.0')"
expect_error "tag inválido na comparação gera erro" 'Semver Error: tag "x" inválido' \
    "SELECT dag_engine.fn_compare_semver('x', 'v1.0.0')"

section "Semver: fn_next_semver"
expect_value "MAJOR/MINOR/PATCH zeram os componentes inferiores" "v2.0.0|v1.3.0|v1.2.4" \
    "SELECT dag_engine.fn_next_semver('v1.2.3', 'MAJOR'), dag_engine.fn_next_semver('v1.2.3', 'MINOR'),
            dag_engine.fn_next_semver('1.2.3', 'PATCH')"
expect_error "bump inválido é recusado" 'Bump inválido: NONE' "SELECT dag_engine.fn_next_semver('v1.0.0', 'NONE')"
expect_error "tag atual inválido é recusado" 'Semver Error' "SELECT dag_engine.fn_next_semver('final_v3', 'PATCH')"

section "Semver: fn_higher_bump"
expect_value "hierarquia MAJOR > MINOR > PATCH > NONE" "MAJOR|MAJOR|MINOR|MINOR|PATCH|PATCH|NONE" \
    "SELECT dag_engine.fn_higher_bump('NONE', 'MAJOR'), dag_engine.fn_higher_bump('MAJOR', 'PATCH'),
            dag_engine.fn_higher_bump('PATCH', 'MINOR'), dag_engine.fn_higher_bump('MINOR', 'NONE'),
            dag_engine.fn_higher_bump('NONE', 'PATCH'), dag_engine.fn_higher_bump('PATCH', 'PATCH'),
            dag_engine.fn_higher_bump('NONE', 'NONE')"

# ------------------------------------------------------------------------------
section "fn_suggest_semver_bump (dry-run contra o spec ativo)"
SV_A='{"task_name":"vl_sv_a","call_fn":"t.ok"}'
SV_B='{"task_name":"vl_sv_b","call_fn":"t.ok","dependencies":["vl_sv_a"],"max_retries":1}'
SV_KEYS='"description": "d", "schedule": "@daily"'
expect_value "DAG sem versão: INITIAL v1.0.0" "INITIAL|v1.0.0||Primeiro deploy." \
    "SELECT * FROM dag_engine.fn_suggest_semver_bump('vl_sv', '$(spec vl_sv "[$SV_A]")')"
deploy "$(spec vl_sv "[$SV_A,$SV_B]" "$SV_KEYS")"
# suggest <tasks-json> [chaves extras] → "bump|tag|atual|resumo"
suggest() {
    local s; s=$(spec vl_sv "$1" "${2:-$SV_KEYS}")
    value "SELECT * FROM dag_engine.fn_suggest_semver_bump('vl_sv', '${s//\'/\'\'}')"
}
expect_s() { local got; got=$(suggest "$3" "${4:-}")
    if [[ "$got" == "$2" ]]; then pass "$1"; else fail "$1" "esperado: $2"$'\n'"obtido:   $got"; fi; }

expect_s "spec idêntico: NONE mantém o tag" \
    "NONE|v1.0.0|v1.0.0|Spec idêntico ao ativo — nenhum bump necessário." "[$SV_A,$SV_B]"
expect_s "ordem das tasks e defaults explícitos não geram bump" \
    "NONE|v1.0.0|v1.0.0|Spec idêntico ao ativo — nenhum bump necessário." \
    "[$SV_B,{\"task_name\":\"vl_sv_a\",\"call_fn\":\"t.ok\",\"max_retries\":0,\"retry_delay_seconds\":5}]"
expect_s "description → PATCH" \
    'PATCH|v1.0.1|v1.0.0|  [PATCH] description: "d" → "nova"' "[$SV_A,$SV_B]" '"description": "nova", "schedule": "@daily"'
expect_value "description → PATCH (bump e tag)" "PATCH|v1.0.1" \
    "SELECT recommended_bump, suggested_tag FROM dag_engine.fn_suggest_semver_bump('vl_sv',
       '$(spec vl_sv "[$SV_A,$SV_B]" '"description": "nova", "schedule": "@daily"')')"
expect_value "schedule removido → MINOR" "MINOR|v1.1.0|  [MINOR] schedule: \"@daily\" → \"null\"" \
    "SELECT recommended_bump, suggested_tag, diff_summary FROM dag_engine.fn_suggest_semver_bump('vl_sv',
       '$(spec vl_sv "[$SV_A,$SV_B]" '"description": "d"')')"
expect_value "task removida → MAJOR" "MAJOR|v2.0.0|  [MAJOR] [REMOVED] vl_sv_b: task removida" \
    "SELECT recommended_bump, suggested_tag, diff_summary FROM dag_engine.fn_suggest_semver_bump('vl_sv',
       '$(spec vl_sv "[$SV_A]" "$SV_KEYS")')"
expect_value "task adicionada sem dependentes → MINOR" "MINOR|v1.1.0|  [MINOR] [ADDED] vl_sv_c: task adicionada" \
    "SELECT recommended_bump, suggested_tag, diff_summary FROM dag_engine.fn_suggest_semver_bump('vl_sv',
       '$(spec vl_sv "[$SV_A,$SV_B,{\"task_name\":\"vl_sv_c\",\"call_fn\":\"t.ok\",\"dependencies\":[\"vl_sv_a\"]}]" "$SV_KEYS")')"
expect_value "task inserida no meio do grafo → MAJOR (a seguinte muda de dependências)" \
    'MAJOR|v2.0.0|[MAJOR] [DEPS_CHANGED] vl_sv_b: deps: ["vl_sv_a"] → ["vl_sv_c"];[MINOR] [ADDED] vl_sv_c: task adicionada' \
    "SELECT recommended_bump, suggested_tag, string_agg(btrim(l), ';' ORDER BY l)
     FROM dag_engine.fn_suggest_semver_bump('vl_sv',
       '$(spec vl_sv "[$SV_A,{\"task_name\":\"vl_sv_c\",\"call_fn\":\"t.ok\",\"dependencies\":[\"vl_sv_a\"]},{\"task_name\":\"vl_sv_b\",\"call_fn\":\"t.ok\",\"dependencies\":[\"vl_sv_c\"],\"max_retries\":1}]" "$SV_KEYS")') s,
          unnest(string_to_array(s.diff_summary, E'\\n')) l
     GROUP BY 1, 2"
expect_value "dependências alteradas → MAJOR" 'MAJOR|  [MAJOR] [DEPS_CHANGED] vl_sv_b: deps: ["vl_sv_a"] → []' \
    "SELECT recommended_bump, diff_summary FROM dag_engine.fn_suggest_semver_bump('vl_sv',
       '$(spec vl_sv "[$SV_A,{\"task_name\":\"vl_sv_b\",\"call_fn\":\"t.ok\",\"dependencies\":[],\"max_retries\":1}]" "$SV_KEYS")')"
expect_value "call_fn alterado → MAJOR" "MAJOR|  [MAJOR] [CALL_FN_CHANGED] vl_sv_a: call_fn: t.ok → t.echo" \
    "SELECT recommended_bump, diff_summary FROM dag_engine.fn_suggest_semver_bump('vl_sv',
       '$(spec vl_sv "[{\"task_name\":\"vl_sv_a\",\"call_fn\":\"t.echo\"},$SV_B]" "$SV_KEYS")')"
expect_value "chunk_config alterado → MINOR" 'MINOR|v1.1.0|  [MINOR] [CHUNK_CHANGED] vl_sv_a: chunk_config: null → {"column": "x", "method": "range", "buckets": 4}' \
    "SELECT recommended_bump, suggested_tag, diff_summary FROM dag_engine.fn_suggest_semver_bump('vl_sv',
       '$(spec vl_sv "[{\"task_name\":\"vl_sv_a\",\"call_fn\":\"t.ok\",\"chunk_config\":{\"column\":\"x\"}},$SV_B]" "$SV_KEYS")')"
expect_value "max_retries / retry_delay / sla / layer → PATCH" \
    "PATCH|v1.0.1|4|[PATCH] [RETRY_CHANGED] vl_sv_b: max_retries: 1 → 3,[PATCH] [DELAY_CHANGED] vl_sv_b: retry_delay_seconds: 5 → 9,[PATCH] [SLA_CHANGED] vl_sv_b: sla_ms_override: null → 100,[PATCH] [LAYER_CHANGED] vl_sv_b: layer: null → Gold" \
    "SELECT recommended_bump, suggested_tag, array_length(l, 1), array_to_string(ARRAY(SELECT btrim(x) FROM unnest(l) x), ',')
     FROM (SELECT recommended_bump, suggested_tag, string_to_array(diff_summary, E'\n') l
           FROM dag_engine.fn_suggest_semver_bump('vl_sv',
             '$(spec vl_sv "[$SV_A,{\"task_name\":\"vl_sv_b\",\"call_fn\":\"t.ok\",\"dependencies\":[\"vl_sv_a\"],\"max_retries\":3,\"retry_delay_seconds\":9,\"sla_ms_override\":100,\"layer\":\"Gold\"}]" "$SV_KEYS")')) s"
expect_value "mudanças combinadas: vence o bump mais alto (PATCH + MINOR + MAJOR)" "MAJOR|v2.0.0|3" \
    "SELECT recommended_bump, suggested_tag, array_length(string_to_array(diff_summary, E'\n'), 1)
     FROM dag_engine.fn_suggest_semver_bump('vl_sv',
       '$(spec vl_sv "[$SV_A]" '"description": "x", "schedule": "@hourly"')')"
expect_value "call_args alterado → MINOR" 'MINOR|v1.1.0|  [MINOR] [CALL_ARGS_CHANGED] vl_sv_a: call_args: ["$1"] → ["$1", {"literal": "x"}]' \
    "SELECT recommended_bump, suggested_tag, diff_summary FROM dag_engine.fn_suggest_semver_bump('vl_sv',
       '$(spec vl_sv "[{\"task_name\":\"vl_sv_a\",\"call_fn\":\"t.ok\",\"call_args\":[\"\$1\",{\"literal\":\"x\"}]},$SV_B]" "$SV_KEYS")')"
expect_value "layer alterado (via medallion_layer, sinônimo) → PATCH" "PATCH|v1.0.1|  [PATCH] [LAYER_CHANGED] vl_sv_a: layer: null → Gold" \
    "SELECT recommended_bump, suggested_tag, diff_summary FROM dag_engine.fn_suggest_semver_bump('vl_sv',
       '$(spec vl_sv "[{\"task_name\":\"vl_sv_a\",\"call_fn\":\"t.ok\",\"medallion_layer\":\"GOLD\"},$SV_B]" "$SV_KEYS")')"
expect_value "allow_disconnected alterado → PATCH" "PATCH|v1.0.1|  [PATCH] allow_disconnected: false → true" \
    "SELECT recommended_bump, suggested_tag, diff_summary FROM dag_engine.fn_suggest_semver_bump('vl_sv',
       '$(spec vl_sv "[$SV_A,$SV_B]" "$SV_KEYS, \"allow_disconnected\": true")')"
expect_s "dependências: ordem e lista vazia explícita são normalizadas" \
    "NONE|v1.0.0|v1.0.0|Spec idêntico ao ativo — nenhum bump necessário." \
    "[{\"task_name\":\"vl_sv_a\",\"call_fn\":\"t.ok\",\"dependencies\":[]},$SV_B]"
expect_value "fn_suggest_semver_bump não grava nada" "1" \
    "SELECT COUNT(*) FROM dag_engine.dag_versions WHERE dag_name = 'vl_sv'"

# ------------------------------------------------------------------------------
section "proc_deploy_dag: cadeia de versões com bump automático"
VER_T1='{"task_name":"vl_ver_a","call_fn":"t.ok"}'
VER_T2='{"task_name":"vl_ver_b","call_fn":"t.echo","dependencies":["vl_ver_a"]}'
VER_T2B='{"task_name":"vl_ver_b","call_fn":"t.ok","dependencies":["vl_ver_a"]}'
expect_ok "1º deploy" "$(deploy_sql "$(spec vl_ver "[$VER_T1]" '"description": "d1"')")"
expect_ok "description alterada" "$(deploy_sql "$(spec vl_ver "[$VER_T1]" '"description": "d2"')")"
expect_ok "schedule adicionado" "$(deploy_sql "$(spec vl_ver "[$VER_T1]" '"description": "d2", "schedule": "@daily"')")"
expect_ok "task adicionada" "$(deploy_sql "$(spec vl_ver "[$VER_T1,$VER_T2]" '"description": "d2", "schedule": "@daily"')")"
expect_ok "call_fn alterado (com change_summary manual)" \
    "CALL conduit.deploy('$(spec vl_ver "[$VER_T1,$VER_T2B]" '"description": "d2", "schedule": "@daily"')', 'troca de rotina')"
expect_value "tags seguem INITIAL → PATCH → MINOR → MINOR (task nova) → MAJOR" "v1.0.0,v1.0.1,v1.1.0,v1.2.0,v2.0.0" \
    "SELECT string_agg(version, ',' ORDER BY version_id) FROM conduit.versions WHERE dag_name = 'vl_ver'"
expect_value "só a última versão está ativa" "v2.0.0" \
    "SELECT string_agg(version, ',') FROM conduit.versions WHERE dag_name = 'vl_ver' AND is_active"
expect_true "cada versão aponta para a anterior como pai (a 1ª não tem pai)" \
    "SELECT bool_and(parent_version_id IS NOT DISTINCT FROM prev) AND COUNT(*) = 5
     FROM (SELECT parent_version_id, LAG(version_id) OVER (ORDER BY version_id) prev
           FROM conduit.versions WHERE dag_name = 'vl_ver') s"
expect_value "change_summary vem do diff (ou do parâmetro summary)" \
    'Primeiro deploy.|  [PATCH] description: "d1" → "d2"|  [MINOR] schedule: "null" → "@daily"|  [MINOR] [ADDED] vl_ver_b: task adicionada|troca de rotina' \
    "SELECT string_agg(change_summary, '|' ORDER BY version_id) FROM conduit.versions WHERE dag_name = 'vl_ver'"
expect_value "conduit.versions expõe schedule, deployed_by e o spec publicado" "@daily|t|t.ok" \
    "SELECT schedule, deployed_by = current_user, spec->'tasks'->1->>'call_fn' FROM conduit.versions
     WHERE dag_name = 'vl_ver' AND is_active"
expect_value "dag_versions guarda description/schedule extraídos do manifest" "d1||d2|@daily" \
    "SELECT (SELECT description || '|' || COALESCE(schedule, '') FROM dag_engine.dag_versions WHERE dag_name = 'vl_ver' AND version_tag = 'v1.0.0')
       || '|' || (SELECT description || '|' || schedule FROM dag_engine.dag_versions WHERE dag_name = 'vl_ver' AND is_active)"
expect_value "tasks refletem a versão ativa" "vl_ver_a:CALL t.ok(\$1),vl_ver_b:CALL t.ok(\$1)" \
    "SELECT string_agg(task_name || ':' || procedure_call, ',' ORDER BY task_name) FROM dag_engine.tasks WHERE dag_name = 'vl_ver'"

section "proc_deploy_dag: redeploy idêntico não cria versão"
OUT=$(sql "$(deploy_sql "$(spec vl_ver "[$VER_T1,$VER_T2B]" '"description": "d2", "schedule": "@daily"')")")
if grep -q 'Spec idêntico ao ativo para "vl_ver"' <<<"$OUT"; then pass "redeploy idêntico emite WARNING"
else fail "redeploy idêntico emite WARNING" "$OUT"; fi
expect_ok "ordem de chaves diferente é o mesmo spec (jsonb)" \
    "$(deploy_sql '{"schedule": "@daily", "tasks": [{"call_fn": "t.ok", "task_name": "vl_ver_a"}, {"dependencies": ["vl_ver_a"], "call_fn": "t.ok", "task_name": "vl_ver_b"}], "description": "d2", "name": "vl_ver"}')"
OUT=$(sql "$(deploy_sql "$(spec vl_ver "[$VER_T2B,{\"task_name\":\"vl_ver_a\",\"call_fn\":\"t.ok\",\"dependencies\":[],\"max_retries\":0,\"call_args\":[\"\$1\"]}]" '"description": "d2", "schedule": "@daily"')")")
if grep -q 'Spec equivalente ao ativo para "vl_ver"' <<<"$OUT"; then pass "tasks reordenadas + defaults explícitos: WARNING de spec equivalente"
else fail "tasks reordenadas + defaults explícitos: WARNING de spec equivalente" "$OUT"; fi
expect_value "nenhuma versão nova e a ativa continua v2.0.0" "5|v2.0.0" \
    "SELECT COUNT(*), MAX(version) FILTER (WHERE is_active) FROM conduit.versions WHERE dag_name = 'vl_ver'"

section "proc_deploy_dag: erros"
expect_error "manifest sem name é recusado (proc_deploy_dag)" 'campo "name" é obrigatório' \
    "CALL dag_engine.proc_deploy_dag('{\"tasks\": [{\"task_name\": \"vl_x\", \"call_fn\": \"t.ok\"}]}')"
expect_error "spec inválido não cria versão" 'depende de "vl_ver_zz"' \
    "$(deploy_sql "$(spec vl_ver "[$VER_T1,{\"task_name\":\"vl_ver_b\",\"call_fn\":\"t.ok\",\"dependencies\":[\"vl_ver_zz\"]}]")")"
expect_value "versão ativa intacta após deploy recusado" "5|v2.0.0" \
    "SELECT COUNT(*), MAX(version) FILTER (WHERE is_active) FROM conduit.versions WHERE dag_name = 'vl_ver'"
expect_ok "proc_deploy_dag (compatibilidade) também versiona" \
    "CALL dag_engine.proc_deploy_dag('$(spec vl_other '[{"task_name":"vl_other_a","call_fn":"t.ok"}]')')"
expect_value "versões de DAGs diferentes são independentes" "v1.0.0|t|" \
    "SELECT version, is_active, parent_version_id FROM conduit.versions WHERE dag_name = 'vl_other'"

section "proc_deploy_dag: call_args / layer / allow_disconnected também versionam"
DUP_A1='{"task_name":"vl_dup_a","call_fn":"t.echo","call_args":["$1",{"literal":"x"}]}'
DUP_A2='{"task_name":"vl_dup_a","call_fn":"t.echo","call_args":["$1",{"literal":"y"}]}'
DUP_A3='{"task_name":"vl_dup_a","call_fn":"t.echo","call_args":["$1",{"literal":"y"}],"medallion_layer":"GOLD"}'
DUP_B='{"task_name":"vl_dup_b","call_fn":"t.ok","dependencies":["vl_dup_a"]}'
deploy "$(spec vl_dup "[$DUP_A1,$DUP_B]")"
expect_ok "só call_args muda" "$(deploy_sql "$(spec vl_dup "[$DUP_A2,$DUP_B]")")"
expect_ok "só medallion_layer muda" "$(deploy_sql "$(spec vl_dup "[$DUP_A3,$DUP_B]")")"
expect_ok "só allow_disconnected muda" "$(deploy_sql "$(spec vl_dup "[$DUP_A3,$DUP_B]" '"allow_disconnected": true')")"
expect_value "tags estritamente crescentes: MINOR, PATCH, PATCH" "v1.0.0,v1.1.0,v1.1.1,v1.1.2" \
    "SELECT string_agg(version, ',' ORDER BY version_id) FROM conduit.versions WHERE dag_name = 'vl_dup'"
expect_value "nenhum tag repetido no histórico" "0" \
    "SELECT COUNT(*) FROM (SELECT dag_name, version FROM conduit.versions WHERE dag_name LIKE 'vl\_%' GROUP BY 1, 2 HAVING COUNT(*) > 1) d"
expect_value "change_summary descreve cada mudança" \
    '[MINOR] [CALL_ARGS_CHANGED] vl_dup_a: call_args: ["$1", {"literal": "x"}] → ["$1", {"literal": "y"}]|[PATCH] [LAYER_CHANGED] vl_dup_a: layer: null → Gold|[PATCH] allow_disconnected: false → true' \
    "SELECT string_agg(btrim(change_summary), '|' ORDER BY version_id) FROM conduit.versions WHERE dag_name = 'vl_dup' AND parent_version_id IS NOT NULL"

# ------------------------------------------------------------------------------
section "fn_diff_versions / conduit.diff_versions"
V1=$(vid vl_ver v1.0.0); V3=$(vid vl_ver v1.1.0); V4=$(vid vl_ver v1.2.0); V5=$(vid vl_ver v2.0.0)
expect_value "task adicionada entre versões (detail = chamada)" "ADDED|vl_ver_b|t.echo(\$1)" \
    "SELECT change_type, task_name, detail FROM conduit.diff_versions($V3, $V4)"
expect_value "diff inverso reporta remoção" "REMOVED|vl_ver_b|t.echo(\$1)" \
    "SELECT change_type, task_name, detail FROM dag_engine.fn_diff_versions($V4, $V3)"
expect_value "versões com a mesma topologia não têm diferenças" "0" \
    "SELECT COUNT(*) FROM conduit.diff_versions($V1, $V3)"
expect_value "mesma versão dos dois lados: vazio" "0" \
    "SELECT COUNT(*) FROM dag_engine.fn_diff_versions($V5, $V5)"
sql "$(deploy_sql "$(spec vl_ver "[$VER_T1,{\"task_name\":\"vl_ver_c\",\"call_fn\":\"t.ok\",\"dependencies\":[\"vl_ver_a\"]},{\"task_name\":\"vl_ver_b\",\"call_fn\":\"t.ok\",\"dependencies\":[\"vl_ver_a\",\"vl_ver_c\"]}]" '"description": "d2", "schedule": "@daily"')")" >/dev/null
V6=$(vid vl_ver v3.0.0)
expect_value "deps alteradas e task adicionada (v3 → v4)" \
    'ADDED|vl_ver_c;DEPS_CHANGED|vl_ver_b|era: ["vl_ver_a"] → agora: ["vl_ver_a", "vl_ver_c"]' \
    "SELECT string_agg(concat_ws('|', change_type, task_name, CASE WHEN change_type = 'DEPS_CHANGED' THEN detail END), ';' ORDER BY change_type, task_name)
     FROM conduit.diff_versions($V5, $V6)"
expect_value "call_fn alterado gera PROC_CHANGED (v2 → v3)" "PROC_CHANGED|vl_ver_b|era: t.echo(\$1) → agora: t.ok(\$1)" \
    "SELECT change_type, task_name, detail FROM conduit.diff_versions($V4, $V5)"
DV1=$(vid vl_dup v1.0.0); DV2=$(vid vl_dup v1.1.0); DV3=$(vid vl_dup v1.1.1)
expect_value "call_args alterado gera PROC_CHANGED com os argumentos" \
    'PROC_CHANGED|vl_dup_a|era: t.echo($1, {"literal": "x"}) → agora: t.echo($1, {"literal": "y"})' \
    "SELECT change_type, task_name, detail FROM conduit.diff_versions($DV1, $DV2)"
expect_value "outras chaves da task geram CONFIG_CHANGED" \
    'CONFIG_CHANGED|vl_dup_a|era: {} → agora: {"layer": "Gold"}' \
    "SELECT change_type, task_name, detail FROM dag_engine.fn_diff_versions($DV2, $DV3)"

# ------------------------------------------------------------------------------
section "vw_version_lineage"
expect_value "árvore de vl_ver: gerações 0..5 com indentação" \
    "0:└─ v1.0.0,1:  └─ v1.0.1,2:    └─ v1.1.0,3:      └─ v1.2.0,4:        └─ v2.0.0,5:          └─ v3.0.0" \
    "SELECT string_agg(generation || ':' || version_tree, ',' ORDER BY generation) FROM dag_engine.vw_version_lineage WHERE dag_name = 'vl_ver'"
expect_value "linhagem traz version_id e change_summary da versão" "Primeiro deploy." \
    "SELECT change_summary FROM dag_engine.vw_version_lineage WHERE version_id = $V1"
expect_ok "run na versão ativa" "CALL conduit.run('vl_ver', '2024-02-01')"
expect_ok "segunda run na versão ativa" "CALL conduit.run('vl_ver', '2024-02-02')"
expect_value "total_runs conta runs por versão" "v1.0.0:0,v3.0.0:2" \
    "SELECT string_agg(btrim(replace(version_tree, '└─', '')) || ':' || total_runs, ',' ORDER BY generation)
     FROM dag_engine.vw_version_lineage WHERE dag_name = 'vl_ver' AND generation IN (0, 5)"
expect_value "runs são carimbadas com a versão ativa" "v3.0.0,v3.0.0" \
    "SELECT string_agg(version, ',') FROM conduit.runs WHERE dag_name = 'vl_ver'"
expect_value "DAG com uma versão é raiz de geração 0" "0|└─ v1.0.0|0" \
    "SELECT generation, version_tree, total_runs FROM dag_engine.vw_version_lineage WHERE dag_name = 'vl_other'"

# ------------------------------------------------------------------------------
section "Saúde cumulativa é separada por versão"
H1='{"task_name":"vl_h_a","call_fn":"t.ok"}'
deploy "$(spec vl_h "[$H1]" '"description": "h1"')"
expect_ok "run 1 (v1.0.0)" "CALL conduit.run('vl_h', '2024-05-01')"
expect_ok "run 2 (v1.0.0)" "CALL conduit.run('vl_h', '2024-05-02')"
deploy "$(spec vl_h "[$H1]" '"description": "h2"')"
expect_ok "run 3 (v1.0.1)" "CALL conduit.run('vl_h', '2024-05-03')"
HV1=$(vid vl_h v1.0.0); HV2=$(vid vl_h v1.0.1)
expect_value "bitmap cumulativo: um snapshot por (versão, dia)" "$HV1:2024-05-01,$HV1:2024-05-02,$HV2:2024-05-03" \
    "SELECT string_agg(version_id || ':' || data_snapshot, ',' ORDER BY data_snapshot)
     FROM dag_medallion.task_health_cumulative WHERE task_name = 'vl_h_a'"
expect_value "array mensal da versão nova começa do zero (dias anteriores = NULL)" "$HV1:2:false|$HV2:3:true" \
    "SELECT string_agg(version_id || ':' || array_length(scores_diarios, 1) || ':' || (scores_diarios[1] IS NULL), '|' ORDER BY version_id)
     FROM dag_medallion.task_health_array_mensal WHERE task_name = 'vl_h_a' AND mes_referencia = '2024-05-01'"
expect_ok "catchup (BACKFILL) na versão ativa" "CALL conduit.catchup('vl_h', '2024-05-10', '2024-05-10')"
expect_value "runs BACKFILL não alimentam o bitmap" "0" \
    "SELECT COUNT(*) FROM dag_medallion.task_health_cumulative WHERE task_name = 'vl_h_a' AND data_snapshot = '2024-05-10'"
expect_value "outros DAGs já têm telemetria de saúde (pré-condição)" "t" \
    "SELECT COUNT(*) > 0 FROM dag_medallion.gold_execution_cube WHERE task_name LIKE 'vl\_ver\_%' AND is_final_attempt"
expect_value "bitmap da versão de vl_h só contém tasks de vl_h" "vl_h_a" \
    "SELECT string_agg(DISTINCT task_name, ',') FROM dag_medallion.task_health_cumulative WHERE version_id IN ($HV1, $HV2)"
expect_value "array mensal da versão de vl_h só contém tasks de vl_h" "vl_h_a" \
    "SELECT string_agg(DISTINCT task_name, ',') FROM dag_medallion.task_health_array_mensal WHERE version_id IN ($HV1, $HV2)"
expect_value "task de vl_h não aparece sob versões de outro DAG" "0" \
    "SELECT (SELECT COUNT(*) FROM dag_medallion.task_health_cumulative WHERE task_name = 'vl_h_a' AND version_id NOT IN ($HV1, $HV2))
          + (SELECT COUNT(*) FROM dag_medallion.task_health_array_mensal WHERE task_name = 'vl_h_a' AND version_id NOT IN ($HV1, $HV2))"

# ------------------------------------------------------------------------------
section "conduit.catchup(..., version_id => N): replay de versão histórica"
C_OLD='[{"task_name":"vl_c1","call_fn":"t.ok"},{"task_name":"vl_c2","call_fn":"t.echo","call_args":["$1",{"literal":"old"}],"dependencies":["vl_c1"]}]'
C_NEW='[{"task_name":"vl_c1","call_fn":"t.ok"},{"task_name":"vl_c3","call_fn":"t.echo","call_args":["$1",{"literal":"new"}],"dependencies":["vl_c1"]}]'
deploy "$(spec vl_c "$C_OLD")"
deploy "$(spec vl_c "$C_NEW")"
CV1=$(vid vl_c v1.0.0); CV2=$(vid vl_c v2.0.0)
expect_value "diff v1 → v2 do DAG de catchup" "ADDED|vl_c3,REMOVED|vl_c2" \
    "SELECT string_agg(change_type || '|' || task_name, ',' ORDER BY change_type) FROM conduit.diff_versions($CV1, $CV2)"
expect_ok "catchup fixado na v1.0.0" "CALL conduit.catchup('vl_c', '2024-03-01', '2024-03-02', version_id => $CV1)"
expect_value "runs do catchup executaram a topologia antiga" \
    "2024-03-01:BACKFILL:vl_c1=SUCCESS,vl_c2=SUCCESS|2024-03-02:BACKFILL:vl_c1=SUCCESS,vl_c2=SUCCESS" \
    "SELECT string_agg(x, '|' ORDER BY x) FROM (
        SELECT r.run_date || ':' || r.run_type || ':' || string_agg(ti.task_name || '=' || ti.status, ',' ORDER BY ti.task_name) x
        FROM dag_engine.dag_runs r JOIN dag_engine.task_instances ti USING (run_id)
        WHERE r.dag_name = 'vl_c' GROUP BY r.run_date, r.run_type) s"
expect_value "argumentos da versão antiga foram usados" "2024-03-01:old,2024-03-02:old" \
    "SELECT string_agg(run_date || ':' || a, ',' ORDER BY run_date) FROM t.log WHERE task = 'echo' AND run_date BETWEEN '2024-03-01' AND '2024-03-02'"
expect_value "spec ativo restaurado após o catchup" "vl_c1:CALL t.ok(\$1),vl_c3:CALL t.echo(\$1, {\"literal\": \"new\"})" \
    "SELECT string_agg(task_name || ':' || procedure_call, ',' ORDER BY task_name) FROM dag_engine.tasks WHERE dag_name = 'vl_c'"
expect_value "catchup histórico não cria versão nem troca a ativa" "2|v2.0.0" \
    "SELECT COUNT(*), MAX(version) FILTER (WHERE is_active) FROM conduit.versions WHERE dag_name = 'vl_c'"
expect_ok "run normal depois do catchup usa a versão ativa" "CALL conduit.run('vl_c', '2024-03-05')"
expect_value "run normal executou vl_c3" "vl_c1,vl_c3" \
    "SELECT string_agg(task_name, ',' ORDER BY task_name) FROM conduit.run_status('vl_c', '2024-03-05')"
expect_error "version_id de outro DAG é recusado" "Versão $V1 não encontrada para o DAG \"vl_c\"" \
    "CALL conduit.catchup('vl_c', '2024-03-10', '2024-03-10', version_id => $V1)"
expect_value "spec ativo intacto após version_id inválido" "vl_c1,vl_c3" \
    "SELECT string_agg(task_name, ',' ORDER BY task_name) FROM dag_engine.tasks WHERE dag_name = 'vl_c'"
expect_value "runs do catchup fixado são carimbadas com a versão fixada" "2024-03-01:v1.0.0,2024-03-02:v1.0.0,2024-03-05:v2.0.0" \
    "SELECT string_agg(run_date || ':' || version, ',' ORDER BY run_date) FROM conduit.runs WHERE dag_name = 'vl_c'"
expect_value "vw_version_lineage atribui as runs à versão que as executou" "v1.0.0:2,v2.0.0:1" \
    "SELECT string_agg(btrim(replace(version_tree, '└─', '')) || ':' || total_runs, ',' ORDER BY generation)
     FROM dag_engine.vw_version_lineage WHERE dag_name = 'vl_c'"

P_OLD='[{"task_name":"vl_p1","call_fn":"t.ok"},{"task_name":"vl_p2","call_fn":"t.fail_on","dependencies":["vl_p1"]}]'
P_NEW='[{"task_name":"vl_p1","call_fn":"t.ok"},{"task_name":"vl_p3","call_fn":"t.ok","dependencies":["vl_p1"]}]'
deploy "$(spec vl_p "$P_OLD")"
deploy "$(spec vl_p "$P_NEW")"
PV1=$(vid vl_p v1.0.0)
expect_error "catchup fixado com dia falhando termina com erro" '1 dia\(s\) com falha: 2024-01-02 \(FAILED\)' \
    "CALL conduit.catchup('vl_p', '2024-01-01', '2024-01-03', version_id => $PV1)"
expect_value "falha veio da task da versão antiga" "vl_p2" \
    "SELECT string_agg(task_name, ',') FROM conduit.run_status('vl_p', '2024-01-02') WHERE status = 'FAILED'"
expect_value "spec ativo restaurado mesmo com falha no catchup" "vl_p1,vl_p3" \
    "SELECT string_agg(task_name, ',' ORDER BY task_name) FROM dag_engine.tasks WHERE dag_name = 'vl_p'"

# ------------------------------------------------------------------------------
section "Linhagem de tabelas: fn_table_lineage / fn_extract_tables_from_proc"
expect_value "to_silver lê raw e escreve silver" "READ|t_versioning|raw,WRITE|t_versioning|silver" \
    "SELECT string_agg(concat_ws('|', direction, table_schema, table_name), ',' ORDER BY direction)
     FROM dag_engine.fn_table_lineage('t_versioning.to_silver')"
expect_value "to_both escreve silver e gold" "WRITE|t_versioning|gold,WRITE|t_versioning|silver" \
    "SELECT string_agg(concat_ws('|', direction, table_schema, table_name), ',' ORDER BY direction, table_name)
     FROM dag_engine.fn_table_lineage('t_versioning.to_both')"
expect_value "rotina sem tabelas não tem linhagem" "0" \
    "SELECT COUNT(*) FROM dag_engine.fn_table_lineage('t_versioning.noop')"
expect_value "rotina inexistente: vazio (NOTICE, sem erro)" "0" \
    "SET client_min_messages = warning; SELECT COUNT(*) FROM dag_engine.fn_table_lineage('t_versioning.nao_existe')"
expect_value "fn_extract_tables_from_proc: rotina sem tabelas não retorna nada" "0" \
    "SELECT COUNT(*) FROM dag_engine.fn_extract_tables_from_proc('t_versioning.noop')"
expect_value "fn_extract_tables_from_proc: tabelas lidas e escritas, ordenadas" "t_versioning.raw,t_versioning.silver" \
    "SELECT string_agg(table_schema || '.' || table_name, ',') FROM dag_engine.fn_extract_tables_from_proc('t_versioning.to_silver')"
expect_value "fn_extract_tables_from_proc: cada tabela uma vez" "t_versioning.gold,t_versioning.silver" \
    "SELECT string_agg(table_schema || '.' || table_name, ',') FROM dag_engine.fn_extract_tables_from_proc('t_versioning.to_both')"
OUT=$(sql "SELECT COUNT(*) AS n FROM dag_engine.fn_extract_tables_from_proc('t_versioning.nao_existe')"); RC=$?
if [[ $RC -eq 0 ]] && grep -q 'WARNING:.*t_versioning.nao_existe não encontrada' <<<"$OUT" && grep -qE '^ +0$' <<<"$OUT"; then
    pass "fn_extract_tables_from_proc: rotina inexistente → WARNING e 0 linhas (sem ERROR)"
else fail "fn_extract_tables_from_proc: rotina inexistente → WARNING e 0 linhas (sem ERROR)" "$OUT"; fi

section "fn_resolve_task_layer / conduit.set_layer"
expect_value "camada inferida pelo alvo de escrita" "Bronze|Silver|Gold" \
    "SELECT dag_engine.fn_resolve_task_layer('t_versioning.bronze') || '|' || dag_engine.fn_resolve_task_layer('t_versioning.to_silver')
            || '|' || dag_engine.fn_resolve_task_layer('t_versioning.to_gold')"
expect_value "Gold tem precedência sobre Silver" "Gold" "SELECT dag_engine.fn_resolve_task_layer('t_versioning.to_both')"
sql "SELECT conduit.set_layer('semantic', 't_versioning.scratch')" >/dev/null
expect_value "tabela registrada como Semantic → Semantic" "Semantic" \
    "SELECT dag_engine.fn_resolve_task_layer('t_versioning.unregistered')"
expect_value "unset_layer devolve quantas tinham camada" "1|0" \
    "SELECT conduit.unset_layer('t_versioning.scratch') || '|' || conduit.unset_layer('t_versioning.scratch')"
expect_value "tabela fora do registry / sem escrita → NULL" "t|t" \
    "SELECT dag_engine.fn_resolve_task_layer('t_versioning.unregistered') IS NULL, dag_engine.fn_resolve_task_layer('t_versioning.noop') IS NULL"
sql "SELECT conduit.unset_layer('t_versioning.raw')" >/dev/null
expect_value "registry consultado em tempo real (tabela removida → NULL)" "t" \
    "SELECT dag_engine.fn_resolve_task_layer('t_versioning.bronze') IS NULL"
sql "SELECT conduit.set_layer('Bronze', 't_versioning.raw')" >/dev/null
expect_error "set_layer aceita só camadas conhecidas" 'camada "Platinum" inválida' \
    "SELECT conduit.set_layer('Platinum', 't_versioning.scratch')"
expect_error "set_layer recusa tabela inexistente" 'relation "t_versioning.nao_existe" does not exist' \
    "SELECT conduit.set_layer('Gold', 't_versioning.nao_existe')"
expect_value "set_layer sem mudança devolve 0; com mudança conta só as que mudaram" "0|1" \
    "SET client_min_messages = warning; SELECT conduit.set_layer('Bronze', 't_versioning.raw') || '|' || conduit.set_layer('Gold', 't_versioning.raw', 't_versioning.gold')"
out=$(sql "SELECT conduit.set_layer('Bronze', 't_versioning.raw')" 2>&1)
if grep -q 'camada de t_versioning.raw: Gold → Bronze' <<<"$out"; then pass "mudança de camada avisa a anterior e a nova"
else fail "mudança de camada avisa a anterior e a nova" "$out"; fi
expect_value "table_layers: camada registrada e tabela escrita sem camada" "Bronze|-" \
    "SELECT (SELECT layer FROM conduit.table_layers WHERE table_schema = 't_versioning' AND table_name = 'raw')
         || '|' || COALESCE((SELECT layer FROM conduit.table_layers WHERE table_schema = 't_versioning' AND table_name = 'scratch'), '-')"

# ------------------------------------------------------------------------------
section "vw_topological_sort"
LIN='[{"task_name":"vl_lin_bronze","call_fn":"t_versioning.bronze"},
      {"task_name":"vl_lin_silver","call_fn":"t_versioning.to_silver","dependencies":["vl_lin_bronze"]},
      {"task_name":"vl_lin_side","call_fn":"t_versioning.noop","dependencies":["vl_lin_bronze"]},
      {"task_name":"vl_lin_gold","call_fn":"t_versioning.to_gold","layer":"Platinum","dependencies":["vl_lin_silver","vl_lin_bronze"]}]'
deploy "$(spec vl_lin "$LIN")"
expect_value "níveis = caminho mais longo; layer = override ou inferida" \
    "vl_lin_bronze:0:Bronze,vl_lin_side:1:-,vl_lin_silver:1:Silver,vl_lin_gold:2:Platinum" \
    "SELECT string_agg(task_name || ':' || topological_layer || ':' || COALESCE(layer, '-'), ',')
     FROM dag_engine.vw_topological_sort WHERE dag_name = 'vl_lin'"
expect_value "expõe call_fn, procedure_call e dependências" "t_versioning.to_gold|CALL t_versioning.to_gold(\$1)|{vl_lin_silver,vl_lin_bronze}" \
    "SELECT call_fn, procedure_call, dependencies FROM dag_engine.vw_topological_sort WHERE task_name = 'vl_lin_gold'"
expect_value "uma linha por task, só do DAG pedido" "4" \
    "SELECT COUNT(*) FROM dag_engine.vw_topological_sort WHERE dag_name = 'vl_lin'"

# ------------------------------------------------------------------------------
section "fn_dag_to_mermaid / conduit.mermaid"
LV1=$(vid vl_lin v1.0.0)
M=$(value "SELECT dag_engine.fn_dag_to_mermaid('vl_lin', NULL, false, false, false)")
mm() { # mm <nome> <linha esperada (literal)>
    if grep -qxF -- "$2" <<<"$M"; then pass "$1"; else fail "$1 (linha ausente: $2)" "$M"; fi; }
nomm() {
    if grep -qF -- "$2" <<<"$M"; then fail "$1 (não deveria conter: $2)" "$M"; else pass "$1"; fi; }
mm "cabeçalho graph LR" "graph LR"
mm "título com o tag ativo" "    %% vl_lin · v1.0.0"
mm "wave 0 (roots)" '    subgraph WAVE_0["⚡ Wave 0 · Roots"]'
mm "wave 2" '    subgraph WAVE_2["⚡ Wave 2"]'
mm "nó da task" '        vl_lin_gold["vl_lin_gold"]'
mm "aresta bronze → silver" "    vl_lin_bronze --> vl_lin_silver"
mm "aresta silver → gold" "    vl_lin_silver --> vl_lin_gold"
mm "aresta bronze → gold" "    vl_lin_bronze --> vl_lin_gold"
mm "classe da wave 1 agrupa as tasks do nível" "    class vl_lin_side,vl_lin_silver wave1"
expect_value "exatamente 4 arestas de dependência" "4" \
    "SELECT COUNT(*) FROM regexp_matches(dag_engine.fn_dag_to_mermaid('vl_lin', NULL, false), ' --> ', 'g')"
nomm "sem p_show_health não há classes de saúde" "health_ok"
nomm "sem p_show_tables/p_show_lineage não há tabelas" "t_versioning"

expect_ok "run do DAG de linhagem (gera telemetria de saúde)" "CALL conduit.run('vl_lin', '2024-06-01')"
M=$(value "SELECT conduit.mermaid('vl_lin')")
mm "conduit.mermaid: health por padrão (classDef)" "    classDef health_critical fill:#e74c3c,stroke:#cb4335,color:#fff"
# Uma run só: as 4 tasks estão calibrando (< 10 execuções). Até a #145 saíam health_ok
# (o rótulo nunca casava); agora cada rótulo tem a sua classe (tests/test_mermaid_health.sh)
expect_value "p_show_health classifica cada task com telemetria (calibrando, #145)" "4" \
    "SELECT COUNT(*) FROM regexp_matches(conduit.mermaid('vl_lin'), '\n    class vl_lin_[a-z]+ health_calibrating', 'g')"

M=$(value "SELECT dag_engine.fn_dag_to_mermaid('vl_lin', NULL, false, true, false)")
mm "p_show_tables: subgraph por camada" '    subgraph ART_Silver["🥈 Silver"]'
mm "p_show_tables: nó de tabela" '        t_versioning_silver[["t_versioning.silver"]]'
mm "p_show_tables: aresta de escrita" "    vl_lin_silver -.-> t_versioning_silver"
mm "p_show_tables: aresta de leitura" "    t_versioning_raw -.-> vl_lin_silver"
mm "p_show_tables: gold lê silver" "    t_versioning_silver -.-> vl_lin_gold"
nomm "p_show_tables ignora tasks sem tabelas" "vl_lin_side -.->"
mm "p_show_tables: tabela escrita fica na camada de quem escreve" '    subgraph ART_Bronze["🥈 Bronze"]'
expect_value "p_show_tables: cada tabela declarada uma vez; arestas sem duplicata" "1|1|1|5|5" \
    "SELECT (SELECT COUNT(*) FROM regexp_matches(m, 't_versioning_raw\[\[', 'g')),
            (SELECT COUNT(*) FROM regexp_matches(m, 't_versioning_silver\[\[', 'g')),
            (SELECT COUNT(*) FROM regexp_matches(m, 't_versioning_gold\[\[', 'g')),
            (SELECT COUNT(*) FROM regexp_matches(m, ' -\.-> ', 'g')),
            (SELECT COUNT(DISTINCT l) FROM unnest(string_to_array(m, E'\n')) l WHERE l LIKE '% -.-> %')
     FROM (SELECT dag_engine.fn_dag_to_mermaid('vl_lin', NULL, false, true, false) m) s"

M=$(value "SELECT dag_engine.fn_dag_to_mermaid('vl_lin', NULL, false, false, true)")
mm "p_show_lineage: tabela escrita e lida pelo DAG vira um único nó de destino" '        t_versioning_raw[["t_versioning.raw"]]'
mm "p_show_lineage: nó destino" '        t_versioning_gold[["t_versioning.gold"]]'
mm "p_show_lineage: aresta de leitura" "    t_versioning_raw -. r .-> vl_lin_silver"
mm "p_show_lineage: aresta de escrita" "    vl_lin_gold -. w .-> t_versioning_gold"
mm "p_show_lineage: comentário de seção" "    %% Lineage edges"
expect_value "p_show_lineage: 5 arestas (2 leituras, 3 escritas)" "2|3" \
    "SELECT (SELECT COUNT(*) FROM regexp_matches(m, ' -\. r \.-> ', 'g')), (SELECT COUNT(*) FROM regexp_matches(m, ' -\. w \.-> ', 'g'))
     FROM (SELECT dag_engine.fn_dag_to_mermaid('vl_lin', NULL, false, false, true) m) s"
expect_true "p_show_tables tem precedência sobre p_show_lineage" \
    "SELECT dag_engine.fn_dag_to_mermaid('vl_lin', NULL, false, true, true) NOT LIKE '%Lineage edges%'
        AND dag_engine.fn_dag_to_mermaid('vl_lin', NULL, false, true, true) LIKE '%ART_Silver%'"
mm "p_show_lineage: grupo de destinos com rótulo 📤" '    subgraph TGT_T_VERSIONING["📤 t_versioning"]'
mm "p_show_lineage: classe tgt_tbl aplicada aos destinos" "    class t_versioning_gold,t_versioning_raw,t_versioning_silver tgt_tbl"
nomm "p_show_lineage: sem escape literal nos rótulos" '\U0001f4e'
nomm "p_show_lineage: sem grupo de fontes quando toda tabela lida também é escrita" "SRC_"
expect_value "p_show_lineage: cada tabela declarada uma vez" "1" \
    "SELECT COUNT(*) FROM regexp_matches(dag_engine.fn_dag_to_mermaid('vl_lin', NULL, false, false, true), 't_versioning_raw[\[(]', 'g')"

deploy "$(spec vl_src '[{"task_name":"vl_src_lookup","call_fn":"t_versioning.lookup"}]')"
M=$(value "SELECT dag_engine.fn_dag_to_mermaid('vl_src', NULL, false, false, true)")
mm "p_show_lineage: grupo de fontes com rótulo 📥" '    subgraph SRC_T_VERSIONING["📥 t_versioning"]'
mm "p_show_lineage: tabela só lida é fonte (cilindro)" '        t_versioning_ref[("t_versioning.ref")]'
mm "p_show_lineage: tabela escrita é destino" '        t_versioning_scratch[["t_versioning.scratch"]]'
mm "p_show_lineage: classe src_tbl aplicada" "    class t_versioning_ref src_tbl"
mm "p_show_lineage: classe tgt_tbl aplicada" "    class t_versioning_scratch tgt_tbl"
mm "p_show_lineage: aresta da fonte" "    t_versioning_ref -. r .-> vl_src_lookup"

section "fn_dag_to_mermaid: snapshot de versão histórica"
deploy "$(spec vl_lin '[{"task_name":"vl_lin_bronze","call_fn":"t_versioning.bronze"},{"task_name":"vl_lin_silver","call_fn":"t_versioning.to_silver","dependencies":["vl_lin_bronze"]}]')"
M=$(value "SELECT conduit.mermaid('vl_lin', $LV1)")
mm "título marca snapshot da versão" "    %% vl_lin · v1.0.0 (snapshot)"
mm "snapshot desenha task removida da versão ativa" '        vl_lin_gold["vl_lin_gold"]'
mm "snapshot desenha aresta antiga" "    vl_lin_silver --> vl_lin_gold"
M=$(value "SELECT conduit.mermaid('vl_lin')")
mm "versão ativa (v2.0.0) no título do diagrama ao vivo" "    %% vl_lin · v2.0.0"
nomm "diagrama ao vivo não tem a task removida" "vl_lin_gold"
expect_value "versão inexistente: nenhuma tarefa" '-- Nenhuma tarefa encontrada para o DAG "vl_lin"' \
    "SELECT dag_engine.fn_dag_to_mermaid('vl_lin', -1)"
expect_value "DAG inexistente: nenhuma tarefa" '-- Nenhuma tarefa encontrada para o DAG "vl_nao_existe"' \
    "SELECT conduit.mermaid('vl_nao_existe')"
M=$(value "SELECT dag_engine.fn_dag_to_mermaid('vl_lin', $LV1, false, true, false)")
mm "snapshot + p_show_tables: tabela da task removida" '        t_versioning_gold[["t_versioning.gold"]]'
mm "snapshot + p_show_tables: aresta de escrita da task removida" "    vl_lin_gold -.-> t_versioning_gold"
M=$(value "SELECT dag_engine.fn_dag_to_mermaid('vl_lin', $LV1, false, false, true)")
mm "snapshot + p_show_lineage: aresta de escrita da task removida" "    vl_lin_gold -. w .-> t_versioning_gold"
mm "snapshot + p_show_lineage: aresta de leitura" "    t_versioning_silver -. r .-> vl_lin_gold"
M=$(value "SELECT dag_engine.fn_dag_to_mermaid('vl_lin', NULL, false, false, true)")
nomm "ao vivo + p_show_lineage: gold não é mais desenhada" "t_versioning_gold"

# ------------------------------------------------------------------------------
section "layer: chave única (medallion_layer é sinônimo obsoleto)"
LAY_B='{"task_name":"vl_lay_bronze","call_fn":"t_versioning.bronze"}'
out=$(sql "$(deploy_sql "$(spec vl_lay "[$LAY_B,{\"task_name\":\"vl_lay_silver\",\"call_fn\":\"t_versioning.to_silver\",\"medallion_layer\":\"GOLD\",\"dependencies\":[\"vl_lay_bronze\"]}]")")")
if grep -qE 'WARNING: .*"medallion_layer" está obsoleta \(tasks: vl_lay_silver\); use "layer"' <<<"$out"; then
    pass "medallion_layer aceito com WARNING de obsolescência"
else fail "medallion_layer aceito com WARNING de obsolescência" "$out"; fi
expect_value "uma vez só no deploy (proc_load_dag_spec não repete)" "1" "SELECT $(grep -c 'está obsoleta' <<<"$out")"
expect_value "gravado como layer, com a caixa do registry (medallion_layer espelha)" "Gold|Gold" \
    "SELECT layer || '|' || medallion_layer FROM dag_engine.tasks WHERE task_name = 'vl_lay_silver'"
LAYV1=$(vid vl_lay v1.0.0)
expect_true "Mermaid ativo e histórico: mesma camada para o mesmo spec (layer → registry → ORCHESTRATION)" \
    "SELECT regexp_replace(dag_engine.fn_dag_to_mermaid('vl_lay', NULL, false, true, false), '%%[^\n]*', '', 'g')
          = regexp_replace(dag_engine.fn_dag_to_mermaid('vl_lay', $LAYV1, false, true, false), '%%[^\n]*', '', 'g')"
M=$(value "SELECT dag_engine.fn_dag_to_mermaid('vl_lay', $LAYV1, false, true, false)")
mm "histórico: layer do spec sobrescreve o registry" '    subgraph ART_Gold["🥈 Gold"]'
mm "histórico: sem layer, a camada vem do registry" '    subgraph ART_Bronze["🥈 Bronze"]'
expect_match "trocar medallion_layer por layer com o mesmo valor não cria versão" 'Spec equivalente ao ativo' \
    "$(deploy_sql "$(spec vl_lay "[$LAY_B,{\"task_name\":\"vl_lay_silver\",\"call_fn\":\"t_versioning.to_silver\",\"layer\":\"Gold\",\"dependencies\":[\"vl_lay_bronze\"]}]")")"
expect_value "continua uma versão só" "1" "SELECT COUNT(*) FROM conduit.versions WHERE dag_name = 'vl_lay'"

# ------------------------------------------------------------------------------
section "camadas por versão: snapshot no deploy (#69)"
SNAP_T='[{"task_name":"vl_snap_b","call_fn":"t_versioning.bronze"}]'
sql "$(deploy_sql "$(spec vl_snap "$SNAP_T")")" >/dev/null
SNAPV1=$(vid vl_snap v1.0.0)
expect_value "o deploy grava as camadas resolvidas" '{"vl_snap_b": "Bronze"}' \
    "SELECT resolved_layers FROM dag_engine.dag_versions WHERE version_id = $SNAPV1"
sql "$(deploy_sql "$(spec vl_snap "$SNAP_T" '"description": "v2"')")" >/dev/null
out=$(sql "SELECT conduit.set_layer('Silver', 't_versioning.raw')" 2>&1)
if grep -q 'diagrama da versão ativa muda em: .*vl_snap' <<<"$out"; then pass "set_layer avisa os DAGs ativos cujo diagrama muda"
else fail "set_layer avisa os DAGs ativos cujo diagrama muda" "$out"; fi
expect_value "reclassificar muda a versão ativa, não a anterior" "Silver|Bronze" \
    "SELECT (CASE WHEN dag_engine.fn_dag_to_mermaid('vl_snap', NULL, false, true, false) LIKE '%ART_Silver%' THEN 'Silver' END)
         || '|' || (CASE WHEN dag_engine.fn_dag_to_mermaid('vl_snap', $SNAPV1, false, true, false) LIKE '%ART_Bronze%' THEN 'Bronze' END)"
sql "UPDATE dag_engine.dag_versions SET resolved_layers = NULL WHERE version_id = $SNAPV1" >/dev/null
expect_value "versão sem snapshot (anterior à #69) resolve pelo registro atual" "Silver" \
    "SELECT CASE WHEN dag_engine.fn_dag_to_mermaid('vl_snap', $SNAPV1, false, true, false) LIKE '%ART_Silver%' THEN 'Silver' END"
sql "SET client_min_messages = warning; SELECT conduit.set_layer('Bronze', 't_versioning.raw')" >/dev/null

cleanup
finish
