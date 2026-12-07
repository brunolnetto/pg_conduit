#!/bin/bash
# ==============================================================================
# Diagnóstico por DAG na API pública: conduit.health, conduit.run_profile,
# conduit.version_performance, conduit.task_performance, conduit.diff_versions(dag) e
# conduit.report e conduit.diagnose, num DAG simples, num orquestrador com filhos (recursivo), num DAG sem
# runs e numa falha. Nenhuma função mistura DAGs. E o aviso do deploy ao ligar o
# chunking numa task rápida.
# ==============================================================================
source "$(dirname "${BASH_SOURCE[0]}")/lib.sh"

DAGS=(dg_orch dg_mid dg_c1 dg_c2 dg_other dg_empty dg_fail dg_chunk dg_tp dg_tp2)
reset_dags "${DAGS[@]}"

sql_script >/dev/null <<'SQL'
DROP SCHEMA IF EXISTS t_dg CASCADE;
CREATE SCHEMA t_dg;
CREATE TABLE t_dg.out (task TEXT, d DATE);
CREATE PROCEDURE t_dg.work(p DATE, t TEXT) LANGUAGE plpgsql AS $$
BEGIN
    DELETE FROM t_dg.out WHERE task = t AND d = p;
    INSERT INTO t_dg.out SELECT t, p FROM generate_series(1, 3);
    PERFORM conduit.report_rows(3);
END $$;
CREATE PROCEDURE t_dg.chunked(p DATE) LANGUAGE sql AS $$
    INSERT INTO t_dg.out SELECT 'c', p WHERE conduit.in_chunk(p);
$$;
CREATE PROCEDURE t_dg.boom(p DATE) LANGUAGE plpgsql AS $$
BEGIN RAISE EXCEPTION 'falha proposital em %', p; END $$;
SQL

w() { printf '{"task_name":"%s","call_fn":"t_dg.work","call_args":["$1",{"literal":"%s"}]%s}' "$1" "$1" "${2:+,\"dependencies\":[$2]}"; }
only_dags() { echo "SELECT COALESCE(string_agg(DISTINCT dag_name, ',' ORDER BY dag_name), '') FROM $1"; }

deploy "$(spec dg_c1 "[$(w dg_c1_a),$(w dg_c1_b '"dg_c1_a"')]" '"lineage_check": "off"')"
deploy "$(spec dg_c2 "[$(w dg_c2_a)]")"
deploy "$(spec dg_mid '[{"task_name":"dg_mid_c2","trigger":"dg_c2"}]')"
deploy "$(spec dg_orch '[{"task_name":"dg_o_c1","trigger":"dg_c1"},{"task_name":"dg_o_mid","trigger":"dg_mid","dependencies":["dg_o_c1"]}]')"
deploy "$(spec dg_other "[$(w dg_other_a)]")"
deploy "$(spec dg_empty "[$(w dg_empty_a)]")"
deploy "$(spec dg_fail '[{"task_name":"dg_fail_a","call_fn":"t_dg.boom"}]')"

expect_ok "run do orquestrador no dia 1" "CALL conduit.run('dg_orch', '2024-03-01')"
expect_ok "run do orquestrador no dia 2" "CALL conduit.run('dg_orch', '2024-03-02')"
expect_ok "run de um DAG vizinho" "CALL conduit.run('dg_other', '2024-03-02')"

section "conduit.health"
expect_value "orquestrador: o DAG e os que ele dispara, recursivamente; nada do vizinho" \
    "dg_c1,dg_c2,dg_mid,dg_orch" "$(only_dags "conduit.health('dg_orch')")"
expect_value "uma linha por task ativa, com execuções e score" "dg_c1_a|2|100.00,dg_c1_b|2|100.00" \
    "SELECT string_agg(task_name || '|' || total_runs || '|' || success_rate, ',' ORDER BY task_name) FROM conduit.health('dg_c1')"
expect_value "DAG sem runs: vazio" "0" "SELECT count(*) FROM conduit.health('dg_empty')"

section "conduit.run_profile"
expect_value "padrão: a última run, com as runs filhas (recursivo)" \
    "dg_c1:dg_c1_a,dg_c1:dg_c1_b,dg_c2:dg_c2_a,dg_mid:dg_mid_c2,dg_orch:dg_o_c1,dg_orch:dg_o_mid" \
    "SELECT string_agg(dag_name || ':' || task_name, ',' ORDER BY dag_name, task_name) FROM conduit.run_profile('dg_orch')"
expect_true "início relativo à run do orquestrador, duração, volume e status" \
    "SELECT bool_and(start_offset_ms >= 0 AND duration_ms > 0 AND status = 'SUCCESS')
            AND sum(rows_processed) = 9
            AND (SELECT start_offset_ms FROM conduit.run_profile('dg_orch') WHERE task_name = 'dg_c2_a')
              > (SELECT start_offset_ms FROM conduit.run_profile('dg_orch') WHERE task_name = 'dg_c1_b')
     FROM conduit.run_profile('dg_orch')"
expect_value "run_date escolhe a run" "6" \
    "SELECT count(*) FROM conduit.run_profile('dg_orch', '2024-03-01')"
expect_value "um filho sozinho não mostra o pai" "dg_c1" "$(only_dags "conduit.run_profile('dg_c1')")"
expect_value "data sem run e DAG sem runs: vazio" "0|0" \
    "SELECT (SELECT count(*) FROM conduit.run_profile('dg_orch', '2020-01-01')) || '|' || (SELECT count(*) FROM conduit.run_profile('dg_empty'))"
expect_true "colunas de SLA e anomalia presentes" \
    "SELECT count(sla_status) >= 0 AND count(anomaly) >= 0 FROM conduit.run_profile('dg_orch')"

section "conduit.version_performance e conduit.diff_versions(dag)"
expect_value "DAG com uma versão: diff vazio" "0" "SELECT count(*) FROM conduit.diff_versions('dg_c1')"
deploy "$(spec dg_c1 "[$(w dg_c1_a),$(w dg_c1_b '"dg_c1_a"'),$(w dg_c1_c '"dg_c1_b"')]" '"lineage_check": "off"')"
expect_value "diff entre as duas últimas versões, sem IDs" "ADDED|dg_c1_c" \
    "SELECT string_agg(change_type || '|' || task_name, ',') FROM conduit.diff_versions('dg_c1')"
expect_ok "run na versão nova" "CALL conduit.run('dg_c1', '2024-03-03')"
expect_value "por versão: runs, sucesso e wall time" "false|2|100.0|true,true|1|100.0|true" \
    "SELECT string_agg(is_active || '|' || runs || '|' || success_rate || '|' || (avg_wall_ms > 0 AND median_wall_ms > 0),
                       ',' ORDER BY deployed_at) FROM conduit.version_performance('dg_c1')"
expect_value "versão sem runs aparece com zero" "v1.0.0|0" \
    "SELECT version || '|' || runs FROM conduit.version_performance('dg_empty')"
expect_value "version_performance de um orquestrador: só as versões dele" "dg_orch" \
    "$(only_dags "conduit.version_performance('dg_orch')")"

section "conduit.report"
expect_value "orquestrador e filhos, última run de cada" \
    "dg_orch|SUCCESS|2,dg_c1|SUCCESS|3,dg_mid|SUCCESS|1,dg_c2|SUCCESS|1" \
    "SELECT string_agg(dag_name || '|' || run_status || '|' || total_tasks, ',') FROM conduit.report('dg_orch')"
expect_ok "run que falha" "CALL conduit.run('dg_fail', '2024-03-02', raise_on_failure => false)"
expect_match "falha no resumo de plantão" "^dg_fail\|FAILED\|1\|.*falha proposital" \
    "SELECT dag_name || '|' || run_status || '|' || failed_tasks || '|' || failure_detail FROM conduit.report('dg_fail')"
expect_value "DAG sem runs: vazio" "0" "SELECT count(*) FROM conduit.report('dg_empty')"

section "DAG inexistente"
for f in "conduit.health('dg_nada')" "conduit.run_profile('dg_nada')" "conduit.version_performance('dg_nada')" \
         "conduit.diff_versions('dg_nada')" "conduit.report('dg_nada')"; do
    expect_error "$f" 'DAG "dg_nada" não encontrado' "SELECT * FROM $f"
done
expect_value "família de um DAG: profundidade pelo menor caminho" "dg_orch:0,dg_c1:1,dg_mid:1,dg_c2:2" \
    "SELECT string_agg(dag_name || ':' || depth, ',' ORDER BY depth, dag_name) FROM dag_engine.fn_dag_family('dg_orch')"
deploy "$(spec dg_chunk '[{"task_name":"dg_chunk_a","call_fn":"t_dg.chunked","chunk_config":{"buckets":2,"method":"hash"}}]')"
expect_value "tasks da família incluem as sub-tasks de chunk" "dg_chunk_a_chunk_0:dg_chunk_a,dg_chunk_a_chunk_1:dg_chunk_a" \
    "SELECT string_agg(task_name || ':' || COALESCE(parent_task, ''), ',' ORDER BY task_name) FROM dag_engine.fn_dag_family_tasks('dg_chunk')"

section "conduit.task_performance e aviso de chunking no deploy"
tp() {
    local chunk=""
    [[ -n "${2:-}" ]] && chunk=",\"chunk_config\":{\"buckets\":$2,\"method\":\"hash\"}"
    printf '[{"task_name":"%s_a","call_fn":"t_dg.chunked"%s}]' "$1" "$chunk"
}
deploy "$(spec dg_tp "$(tp dg_tp)")"
deploy "$(spec dg_tp2 "$(tp dg_tp2)")"
for d in 01 02 03; do
    sql "CALL conduit.run('dg_tp', '2024-04-$d')" >/dev/null
    sql "CALL conduit.run('dg_tp2', '2024-04-$d')" >/dev/null
done
out=$(sql "$(deploy_sql "$(spec dg_tp "$(tp dg_tp 3)")")")
if grep -q '💡 chunking em "dg_tp_a": a task dura [0-9]* ms (mediana de 3 execuções)' <<<"$out"; then
    pass "ligar o chunking numa task rápida com histórico avisa no deploy"
else fail "ligar o chunking numa task rápida com histórico avisa no deploy" "$out"; fi
out=$(sql "$(deploy_sql "$(spec dg_tp "$(tp dg_tp 2)")")")
if grep -q '💡' <<<"$out"; then fail "sem aviso quando o chunking já estava ligado" "$out"
else pass "sem aviso quando o chunking já estava ligado (só mudam os buckets)"; fi
out=$(sql_script <<SQL
SET dag_engine.chunk_min_task_ms = 0;
$(deploy_sql "$(spec dg_tp2 "$(tp dg_tp2 3)")");
SQL
)
if grep -q '💡' <<<"$out"; then fail "dag_engine.chunk_min_task_ms = 0 desliga o aviso" "$out"
else pass "dag_engine.chunk_min_task_ms = 0 desliga o aviso"; fi
expect_ok "run com 2 chunks" "CALL conduit.run('dg_tp', '2024-04-04')"
expect_value "chunks somados na task lógica, só versões executadas" "dg_tp:dg_tp_a:v1.0.0:1:3,dg_tp:dg_tp_a:v1.2.0:2:1" \
    "SELECT string_agg(concat_ws(':', dag_name, task_name, version, chunks, runs), ',' ORDER BY version) FROM conduit.task_performance('dg_tp')"
expect_true "wall = primeiro início → último fim; trabalho = soma das durações" \
    "SELECT p.avg_wall_ms = round((extract(epoch FROM max(ti.end_ts) - min(ti.start_ts)) * 1000)::NUMERIC, 1)
        AND p.avg_work_ms = round(sum(ti.duration_ms)::NUMERIC, 1)
     FROM conduit.task_performance('dg_tp') p, conduit.runs r JOIN dag_engine.task_instances ti USING (run_id)
     WHERE p.version = 'v1.2.0' AND r.dag_name = 'dg_tp' AND r.run_date = '2024-04-04'
     GROUP BY p.avg_wall_ms, p.avg_work_ms"
# rpt_version_impact arredonda para 2 casas e task_performance para 1: comparar com
# round(x, 1) arredonda duas vezes (12,349 → 12,35 → 12,4 contra 12,3); tolera essa diferença
expect_true "rpt_version_impact: effective_exec_ms é o wall da task lógica, como task_performance (#62)" \
    "SELECT bool_and(abs(i.effective_exec_ms - p.avg_wall_ms) < 0.06 AND abs(i.avg_work_ms - p.avg_work_ms) < 0.06)
            AND count(*) = 2 AND max(i.chunk_count) = 2
     FROM dag_semantic.rpt_version_impact i
     JOIN conduit.task_performance('dg_tp') p ON p.task_name = i.task_name AND p.version = i.version_tag
     WHERE i.dag_name = 'dg_tp'"
expect_value "orquestrador: só as tasks dele (a de um filho é a chamada trigger)" "dg_orch" \
    "$(only_dags "conduit.task_performance('dg_orch')")"
expect_error "conduit.task_performance('dg_nada')" 'DAG "dg_nada" não encontrado' "SELECT * FROM conduit.task_performance('dg_nada')"

section "conduit.diagnose"
expect_value "JSON com uma chave por seção" \
    "contracts,dag,dag_name,diff,generated_at,health,lineage,mermaid,report,run_profile,task_performance,version_performance" \
    "SELECT string_agg(k, ',' ORDER BY k) FROM jsonb_object_keys(conduit.diagnose('dg_orch')) k"
expect_true "cada seção traz as linhas da função de origem" \
    "SELECT d->'report' = (SELECT jsonb_agg(to_jsonb(x)) FROM conduit.report('dg_orch') x)
        AND d->'health' = (SELECT jsonb_agg(to_jsonb(x)) FROM conduit.health('dg_orch') x)
        AND jsonb_array_length(d->'run_profile') = (SELECT count(*) FROM conduit.run_profile('dg_orch'))
        AND d->'dag'->>'dag_name' = 'dg_orch' AND d->>'mermaid' = conduit.mermaid('dg_orch')
     FROM conduit.diagnose('dg_orch') d"
expect_value "orquestrador: inclui os DAGs que ele dispara" "dg_c1,dg_c2,dg_mid,dg_orch" \
    "SELECT string_agg(DISTINCT e->>'dag_name', ',' ORDER BY e->>'dag_name') FROM jsonb_array_elements(conduit.diagnose('dg_orch')->'report') e"
expect_value "DAG sem runs: seções de execução vazias, sem erro" "0|0|0|0|1" \
    "SELECT concat_ws('|', jsonb_array_length(d->'report'), jsonb_array_length(d->'run_profile'),
                      jsonb_array_length(d->'health'), jsonb_array_length(d->'contracts'),
                      jsonb_array_length(d->'version_performance'))
     FROM conduit.diagnose('dg_empty') d"
expect_error "DAG inexistente: mesmo erro das demais" 'DAG "dg_nada" não encontrado' "SELECT conduit.diagnose('dg_nada')"
expect_error "format inválido" 'format "html" inválido' "SELECT conduit.diagnose('dg_orch', 'html')"
expect_true "format json: o mesmo documento, indentado" \
    "SELECT (conduit.diagnose('dg_orch', 'json')::JSONB - 'generated_at') = (conduit.diagnose('dg_orch') - 'generated_at')
        AND conduit.diagnose('dg_orch', 'json') LIKE E'{\\n%'"
MD=$(value "SELECT conduit.diagnose('dg_orch', 'markdown')")
expect_value "markdown: título e uma seção por chave, na ordem do documento" \
    "# Diagnóstico de \`dg_orch\`|## DAG|## Resumo de plantão da última run|## Perfil da última run|## Saúde por task|## Desempenho por versão|## Desempenho por task e versão (chunks somados)|## O que mudou na última versão|## Data contracts da última run|## dependencies × linhagem de tabelas|## Topologia" \
    "SELECT string_agg(l, '|' ORDER BY i) FROM unnest(string_to_array(\$md\$$MD\$md\$, E'\\n')) WITH ORDINALITY u(l, i) WHERE l LIKE '#%'"
if grep -qx '| dag_name | task_name | status | attempt | start_offset_ms | queue_wait_ms | duration_ms | rows_processed | sla_status | anomaly |' <<<"$MD" \
   && grep -q '^| dg_c1 | dg_c1_a | SUCCESS | 1 | ' <<<"$MD" \
   && grep -qx '```mermaid' <<<"$MD" && grep -q '^_sem linhas_$' <<<"$MD"; then
    pass "markdown: colunas na ordem da função, linhas, bloco mermaid e seção vazia"
else fail "markdown: colunas na ordem da função, linhas, bloco mermaid e seção vazia" "$MD"; fi
expect_value "célula markdown: NULL vazio, | escapado, quebra de linha vira <br>" '|a\|b<br>c|42' \
    "SELECT dag_engine.fn_md_cell(NULL) || '|' || dag_engine.fn_md_cell('\"a|b\\nc\"') || '|' || dag_engine.fn_md_cell('42')"

reset_dags "${DAGS[@]}"
sql "DROP SCHEMA t_dg CASCADE" >/dev/null
finish
