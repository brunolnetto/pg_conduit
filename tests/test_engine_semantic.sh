#!/bin/bash
# ==============================================================================
# Telemetria do motor declarada na camada semântica (#98, parte da #71)
# ==============================================================================
# Cobre engine/18_engine_semantic.sql e o prefixo engine_ reservado (engine/16):
#   - os modelos e métricas do motor vêm instalados, com version_id negativo, e a
#     reinstalação não cria versão;
#   - o usuário não cria nem redefine nomes engine_* (nem entidade engine_* primary),
#     mas consulta as métricas do motor e liga um modelo seu a elas (entidade foreign);
#   - as consultas das funções por DAG são compiladas no deploy e filtram o DAG antes de
#     agregar (dag_name IN em cada ramo);
#   - redefinir uma métrica do motor (numa transação desfeita no fim) muda o resultado de
#     todas as funções que a usam: task_performance, version_impact, reliability, dora,
#     health (#125) e o diagnose que as reúne;
#   - ciclo de vida (#127): uma redefinição que mudaria o tipo de uma coluna declarada por
#     uma função por DAG é recusada; um item engine_* que saiu do spec é desativado na
#     carga do motor, com as métricas e consultas salvas do usuário que dependiam dele
#     (WARNING e alerta SEMANTIC_DEACTIVATED); as materializações do usuário sobre uma
#     métrica do motor que a carga mudou são refeitas.
# A equivalência das funções reescritas com as de antes é garantida pelos testes delas
# (test_diagnostics, test_semantic_observability, test_change_incident_dora, ...).
#
# Cenário: es_main (a → b, b falha em 2024-01-02), 4 runs INCREMENTAL na v1, redeploy
# com a task c (v2) e mais 2 runs; es_orq dispara es_main.
# ==============================================================================
source "$(dirname "${BASH_SOURCE[0]}")/lib.sh"
PROJECT_ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
# shellcheck source=../scripts/expand_sql.sh
source "$PROJECT_ROOT/scripts/expand_sql.sh"

DAGS=(es_orq es_main)
cleanup() {
    reset_dags "${DAGS[@]}"
    sql "SELECT dag_semantic.fn_drop_materialization(name) FROM dag_semantic.saved_query_materializations
         WHERE name LIKE 'es\_%'" >/dev/null
    sql "DELETE FROM dag_semantic.semantic_versions WHERE name LIKE 'es\_%' OR name = 'engine_es_extra'" >/dev/null
    sql "DELETE FROM dag_engine.alert_log WHERE alert_type = 'SEMANTIC_DEACTIVATED' AND payload->>'name' LIKE 'es\_%'" >/dev/null
    sql "DROP SCHEMA IF EXISTS t_es CASCADE" >/dev/null
    sql "SELECT dag_semantic.fn_install_engine_semantic()" >/dev/null   # o spec do motor, se um teste parou no meio
    sql "SELECT dag_semantic.fn_compile_engine_queries()" >/dev/null   # versões ativas mudaram
}
cleanup

A='{"task_name":"a","call_fn":"t.ok"}'
B='{"task_name":"b","call_fn":"t.fail_on","dependencies":["a"]}'
C='{"task_name":"c","call_fn":"t.ok","dependencies":["b"]}'
deploy "$(spec es_main "[$A,$B]")"
for d in 2024-01-01 2024-01-02 2024-01-03 2024-01-04; do sql "CALL conduit.run('es_main', '$d')" >/dev/null 2>&1; done
deploy "$(spec es_main "[$A,$B,$C]")"
for d in 2024-01-05 2024-01-06; do sql "CALL conduit.run('es_main', '$d')" >/dev/null 2>&1; done
deploy "$(spec es_orq '[{"task_name":"go","trigger":"es_main"}]')"
expect_value "cenário: 6 runs de es_main, 1 falha" "6|5" \
    "SELECT count(*) || '|' || count(*) FILTER (WHERE status = 'SUCCESS') FROM dag_engine.dag_runs WHERE dag_name = 'es_main'"

# ------------------------------------------------------------------------------
section "Instalação: modelos e métricas do motor"
expect_value "os cubos e as fontes das funções por DAG são modelos engine_*" \
    "engine_changes,engine_executions,engine_incidents,engine_occupancy,engine_quality,engine_run_log,engine_runs,engine_task_executions,engine_task_run_execs,engine_task_runs" \
    "SELECT string_agg(name, ',' ORDER BY name) FROM conduit.semantic_models WHERE name LIKE 'engine\_%'"
expect_true "sucesso, retry, p50/p95, wall, paralelismo, contratos e DORA são métricas" \
    "SELECT count(*) = 13 FROM conduit.semantic_metrics WHERE name IN (
         'engine_execution_success_rate', 'engine_execution_retry_rate', 'engine_execution_p50_ms', 'engine_execution_p95_ms',
         'engine_run_wall_ms', 'engine_run_parallelism', 'engine_contract_pass_rate', 'engine_run_success_rate',
         'engine_deployments', 'engine_lead_time_median_ms', 'engine_change_failure_rate', 'engine_incidents',
         'engine_time_to_restore_median_ms')"
expect_true "as versões do motor têm version_id negativo (fora do pg_dump da extensão)" \
    "SELECT bool_and(version_id < 0) AND count(*) > 0 FROM dag_semantic.semantic_versions WHERE name LIKE 'engine\_%'"
N_VERSIONS=$(value "SELECT count(*) FROM dag_semantic.semantic_versions")
expect_value "reinstalação sem mudança não publica nada" "0" "SELECT dag_semantic.fn_install_engine_semantic()"
expect_value "... nem cria versão" "$N_VERSIONS" "SELECT count(*) FROM dag_semantic.semantic_versions"
expect_value "a definição gravada é a do motor (fn_engine_semantic_spec)" "0" \
    "SELECT count(*) FROM jsonb_array_elements(dag_semantic.fn_engine_semantic_spec()) e
     WHERE NOT EXISTS (SELECT 1 FROM dag_semantic.semantic_versions v WHERE v.is_active AND v.name = e->>'name'
                         AND v.spec = dag_semantic.fn_normalize_semantic(e))"
# #125: mais a consulta de conduit.health
expect_true "as consultas das funções por DAG estão compiladas para as versões ativas" \
    "SELECT count(*) = 8 AND bool_and(catalog_state = dag_semantic.fn_semantic_state() AND sql IS NOT NULL)
     FROM dag_semantic.engine_queries"
expect_value "toda métrica das consultas é uma métrica engine_* ativa" "" \
    "SELECT string_agg(m, ',') FROM dag_semantic.engine_queries q, unnest(q.metrics) m
     WHERE NOT EXISTS (SELECT 1 FROM conduit.semantic_metrics s WHERE s.name = m AND m LIKE 'engine\_%')"
expect_value "nenhuma compilação pendente" "0" "SELECT dag_semantic.fn_compile_engine_queries()"
expect_value "as views rpt_* substituídas por métricas saíram" "" \
    "SELECT string_agg(viewname, ',') FROM pg_views WHERE schemaname = 'dag_semantic'
       AND viewname IN ('rpt_weekly_reliability', 'rpt_version_impact')"

# ------------------------------------------------------------------------------
section "Fontes dos modelos (views)"
# #126: as runs fechadas vêm do cubo de execução (a aberta, de task_instances); mesmos valores
expect_value "vw_engine_task_runs: run × task lógica (runs fechadas, do cubo de execução)" "6:6:5" \
    "SELECT count(*) FILTER (WHERE task_name = 'a') || ':' || count(*) FILTER (WHERE task_name = 'b') || ':'
            || count(*) FILTER (WHERE task_name = 'b' AND succeeded)
     FROM dag_semantic.vw_engine_task_runs WHERE dag_name = 'es_main'"
# #126: a fonte passou do fato (com dag_runs) para o cubo de execução
expect_true "vw_engine_task_executions: as execuções finais do cubo de execução" \
    "SELECT (SELECT count(*) FROM dag_semantic.vw_engine_task_executions WHERE dag_name = 'es_main')
          = (SELECT count(*) FROM dag_medallion.gold_execution_cube WHERE dag_name = 'es_main' AND is_final_attempt)"
expect_true "vw_engine_task_run_execs: wall = último fim − primeiro início, trabalho = soma" \
    "SELECT bool_and(r.wall_ms = EXTRACT(EPOCH FROM (e.end_ts - e.start_ts)) * 1000 AND r.work_ms = e.duration_ms)
     FROM dag_semantic.vw_engine_task_run_execs r
     JOIN dag_semantic.vw_engine_task_executions e ON e.run_id = r.run_id AND e.task_name = r.logical_task_name
     WHERE r.dag_name = 'es_main'"
expect_true "vw_engine_changes: o cubo de mudança com o lead time" \
    "SELECT count(*) = 2 AND count(lead_time_ms) = 2 FROM dag_semantic.vw_engine_changes WHERE dag_name = 'es_main'"

# ------------------------------------------------------------------------------
section "Prefixo engine_ reservado"
expect_error "métrica engine_* do usuário é recusada" 'Semantic Error: "engine_minha" usa o prefixo engine_, reservado' \
    "CALL conduit.deploy_semantic(conduit.metric('engine_minha', measure => 'engine_run_log_runs'))"
expect_error "redefinir uma métrica do motor é recusado" '"engine_run_success_rate" usa o prefixo engine_' \
    "CALL conduit.deploy_semantic(conduit.metric('engine_run_success_rate', measure => 'engine_run_log_ok'))"
expect_error "validate_semantic também recusa" '"engine_run_success_rate" usa o prefixo engine_' \
    "SELECT * FROM conduit.validate_semantic(conduit.metric('engine_run_success_rate', measure => 'engine_run_log_ok'))"
expect_error "medida engine_* num modelo do usuário é recusada (num array)" 'medida "engine_x" usa o prefixo engine_' \
    "CALL conduit.deploy_semantic(jsonb_build_array(conduit.semantic_model('es_runs', 'dag_engine.dag_runs',
         measures => '{\"engine_x\": {\"agg\": \"count\"}}')))"
expect_error "entidade engine_* primary num modelo do usuário é recusada" 'entidade "engine_run" \(primary\) usa o prefixo engine_' \
    "CALL conduit.deploy_semantic(conduit.semantic_model('es_runs', 'dag_engine.dag_runs',
         entities => '{\"engine_run\": {\"type\": \"primary\", \"expr\": \"run_id\"}}', measures => '{\"es_n\": {\"agg\": \"count\"}}'))"
expect_value "nada foi publicado" "0" "SELECT count(*) FROM dag_semantic.semantic_versions WHERE name LIKE 'es\_%' OR name = 'engine_minha'"

# ------------------------------------------------------------------------------
section "Consulta das métricas do motor pelo usuário"
expect_value "conduit.metrics: runs e taxa de sucesso por DAG, das runs terminadas" "6|5|83.33" \
    "SELECT concat_ws('|', r->>'engine_run_count', r->>'engine_run_ok_count', round((r->>'engine_run_success_rate')::NUMERIC, 2))
     FROM jsonb_array_elements(conduit.metrics(ARRAY['engine_run_count', 'engine_run_ok_count', 'engine_run_success_rate'],
                                               ARRAY['dag_name'], 'dag_name = ''es_main''')) r"
# #126: engine_run_count lê o cubo de run, onde o status da run é a dimensão run_status
expect_value "por mês (metric_time) e por status, com where" "2024-01-01|SUCCESS|5" \
    "SELECT metric_time || '|' || status || '|' || n FROM conduit.metrics_rows(ARRAY['engine_run_count'],
         ARRAY['metric_time', 'run_status'], 'dag_name = ''es_main'' AND run_status = ''SUCCESS''', 'month') AS m(metric_time DATE, status TEXT, n NUMERIC)"
sql_script >/dev/null <<'SQL'
CREATE SCHEMA t_es;
CREATE TABLE t_es.custo (run_id INT, valor NUMERIC);
INSERT INTO t_es.custo SELECT run_id, 10 FROM dag_engine.dag_runs WHERE dag_name = 'es_main';
SQL
expect_ok "modelo do usuário ligado ao motor pela entidade engine_run (foreign)" \
    "CALL conduit.deploy_semantic(jsonb_build_array(
         conduit.semantic_model('es_custo', 't_es.custo', entities => '{\"engine_run\": {\"type\": \"foreign\", \"expr\": \"run_id\"}}',
                                measures => '{\"es_valor\": {\"agg\": \"sum\", \"expr\": \"valor\"}}'),
         conduit.metric('es_custo_total', measure => 'es_valor')))"
expect_value "dimensões do cubo de run pelo join (status da run)" "FAILED:10,SUCCESS:50" \
    "SELECT string_agg(s || ':' || v, ',' ORDER BY s) FROM conduit.metrics_rows(ARRAY['es_custo_total'], ARRAY['run_status'])
         AS m(s TEXT, v NUMERIC)"
expect_value "o deploy do usuário recompila as consultas do motor (versões ativas mudaram)" "8" \
    "SELECT count(*) FROM dag_semantic.engine_queries WHERE catalog_state = dag_semantic.fn_semantic_state()"

# ------------------------------------------------------------------------------
section "Filtro por DAG antes da agregação"
expect_true "cada ramo da consulta gerada filtra os DAGs com IN (dora: mudanças e incidentes)" \
    "SELECT (SELECT count(*) FROM regexp_matches(sql, 'WHERE \(\(?dag_name(::TEXT\))? IN \(''\{\{dags\}\}''\)', 'g')) = 2
     FROM dag_semantic.engine_queries WHERE name = 'dora'"
expect_match "o SQL pronto traz os DAGs da família (orquestrador e disparado) como literais" \
    "dag_name(::TEXT\))? IN \('es_orq', 'es_main'\)" \
    "SELECT dag_semantic.fn_engine_metrics_sql(ARRAY['es_orq', 'es_main'], 'reliability_monthly')"
expect_match "e os demais marcadores do where, também como literais" "run_date >= '2024-01-01'" \
    "SELECT dag_semantic.fn_engine_metrics_sql(ARRAY['es_main'], 'reliability_weekly', '{\"since\": \"2024-01-01\"}')"
expect_error "consulta do motor desconhecida" 'consulta do motor "nao_existe" não existe' \
    "SELECT dag_semantic.fn_engine_metrics_sql(ARRAY['es_main'], 'nao_existe')"
OUT=$(sql_script <<'SQL'
\pset tuples_only on
\pset format unaligned
BEGIN;
CREATE TEMP TABLE a AS SELECT array_agg(x::TEXT) r FROM (SELECT conduit.task_performance('es_main') x) s;
UPDATE dag_semantic.engine_queries SET catalog_state = 'x', sql = 'SELECT 1/0';
SELECT 'igual:' || ((SELECT r FROM a) = (SELECT array_agg(x::TEXT) FROM (SELECT conduit.task_performance('es_main') x) s));
ROLLBACK;
SQL
)
grep -q "^igual:true$" <<<"$OUT" && pass "versões ativas mudadas sem recompilar: a consulta é gerada na hora (mesmo resultado)" \
    || fail "versões ativas mudadas sem recompilar: a consulta é gerada na hora (mesmo resultado)" "$OUT"
for f in task_performance version_impact reliability dora; do
    expect_error "conduit.$f('es_nada'): DAG não encontrado" 'DAG "es_nada" não encontrado' "SELECT * FROM conduit.$f('es_nada')"
done

# ------------------------------------------------------------------------------
section "Redefinir uma métrica do motor muda todas as funções que a usam"
# Numa transação desfeita no fim (pelo caminho interno do motor: o público recusa engine_*)
OUT=$(sql_script <<'SQL'
\pset tuples_only on
\pset format unaligned
BEGIN;
CREATE TEMP TABLE antes AS
SELECT f, (SELECT array_agg(x::TEXT) FROM (SELECT conduit.task_performance('es_main') x) s) AS r FROM (VALUES ('task_performance')) v(f)
UNION ALL SELECT 'version_impact', (SELECT array_agg(x::TEXT) FROM (SELECT conduit.version_impact('es_orq') x) s)
UNION ALL SELECT 'reliability', (SELECT array_agg(x::TEXT) FROM (SELECT conduit.reliability('es_orq') x) s)
UNION ALL SELECT 'dora', (SELECT array_agg(x::TEXT) FROM (SELECT conduit.dora('es_orq', '2000-01-01', '2100-01-01') x) s)
UNION ALL SELECT 'health', (SELECT array_agg(x::TEXT) FROM (SELECT conduit.health('es_orq') x) s)   -- #125
UNION ALL SELECT 'diagnose', ARRAY[(conduit.diagnose('es_orq') - 'generated_at' - 'node')::TEXT];
SELECT count(*) FROM dag_semantic.fn_deploy_semantic(jsonb_build_array(
    conduit.metric('engine_task_ok_runs', measure => 'engine_task_runs_ok', filter => 'run_type = ''BACKFILL'''),
    -- #126: version_impact lê o cubo de execução (engine_execution_success_rate)
    conduit.metric('engine_execution_success_rate', type => 'derived', expr => '50.0 * ok / nullif(n, 0)',
                   metrics => '[{"name": "engine_execution_ok", "alias": "ok"}, {"name": "engine_executions", "alias": "n"}]'),
    conduit.metric('engine_run_success_rate', type => 'derived', expr => '50.0 * ok / nullif(n, 0)',
                   metrics => '[{"name": "engine_run_ok_count", "alias": "ok"}, {"name": "engine_run_count", "alias": "n"}]'),
    conduit.metric('engine_deployments', measure => 'engine_chg_deploys', filter => 'version = ''v1.0.0''')),
    'teste #98', FALSE);
SELECT 'mudou:' || string_agg(a.f, ',' ORDER BY a.f) FROM antes a
WHERE a.r IS DISTINCT FROM CASE a.f
    WHEN 'task_performance' THEN (SELECT array_agg(x::TEXT) FROM (SELECT conduit.task_performance('es_main') x) s)
    WHEN 'version_impact'   THEN (SELECT array_agg(x::TEXT) FROM (SELECT conduit.version_impact('es_orq') x) s)
    WHEN 'reliability'      THEN (SELECT array_agg(x::TEXT) FROM (SELECT conduit.reliability('es_orq') x) s)
    WHEN 'dora'             THEN (SELECT array_agg(x::TEXT) FROM (SELECT conduit.dora('es_orq', '2000-01-01', '2100-01-01') x) s)
    WHEN 'health'           THEN (SELECT array_agg(x::TEXT) FROM (SELECT conduit.health('es_orq') x) s)
    ELSE ARRAY[(conduit.diagnose('es_orq') - 'generated_at' - 'node')::TEXT] END;
SELECT 'meia:' || string_agg(DISTINCT (r.success_rate = round(50.0 * r.ok_runs / r.total_runs, 2))::TEXT, ',')
FROM conduit.reliability('es_orq') r;
SELECT 'runs0:' || bool_and(runs = 0) FROM conduit.task_performance('es_main');
SELECT 'deploys:' || deployments FROM conduit.dora('es_main', '2000-01-01', '2100-01-01');
ROLLBACK;
SQL
)
grep -q "^mudou:diagnose,dora,health,reliability,task_performance,version_impact$" <<<"$OUT" \
    && pass "task_performance, version_impact, reliability, dora, health e diagnose mudam" \
    || fail "task_performance, version_impact, reliability, dora, health e diagnose mudam" "$OUT"
grep -q "^meia:true$" <<<"$OUT" && pass "reliability: a taxa de sucesso segue a métrica redefinida (semanas e meses)" \
    || fail "reliability: a taxa de sucesso segue a métrica redefinida (semanas e meses)" "$OUT"
grep -q "^runs0:true$" <<<"$OUT" && pass "task_performance: runs segue a métrica redefinida" \
    || fail "task_performance: runs segue a métrica redefinida" "$OUT"
grep -q "^deploys:1$" <<<"$OUT" && pass "dora: deployments segue o filtro novo da métrica" \
    || fail "dora: deployments segue o filtro novo da métrica" "$OUT"
expect_value "desfeita a transação, as métricas e as consultas voltam" "0|8" \
    "SELECT (SELECT count(*) FROM dag_semantic.semantic_versions WHERE change_summary = 'teste #98') || '|'
            || (SELECT count(*) FROM dag_semantic.engine_queries WHERE catalog_state = dag_semantic.fn_semantic_state())"
expect_value "e as funções voltam ao resultado original" "2" \
    "SELECT deployments FROM conduit.dora('es_main', '2000-01-01', '2100-01-01')"

# ------------------------------------------------------------------------------
section "Tipo do resultado: as colunas que as funções por DAG declaram (#127)"
expect_value "toda consulta do motor declara a função que a lê e o tipo de cada coluna" "" \
    "SELECT string_agg(name, ',') FROM dag_semantic.engine_queries
     WHERE consumer IS NULL OR cardinality(types) IS DISTINCT FROM cardinality(group_by) + cardinality(metrics)"
expect_error "redefinir uma métrica do motor com outro tipo (max de coluna INT) é recusado no deploy" \
    'Semantic Error: métrica "engine_task_wall_ms" passaria a dar integer, mas conduit.task_performance a declara numeric' \
    "SELECT count(*) FROM dag_semantic.fn_deploy_semantic(
         conduit.metric('engine_task_wall_ms', measure => 'engine_task_pieces_max'), 'teste #127', FALSE)"
expect_error "a mensagem diz o que fazer" 'HINT:.*cast' \
    "SELECT count(*) FROM dag_semantic.fn_deploy_semantic(
         conduit.metric('engine_task_wall_ms', measure => 'engine_task_pieces_max'), 'teste #127', FALSE)"
expect_error "uma derived que deixa de ser numeric também (dora)" \
    'métrica "engine_change_failure_rate" passaria a dar integer, mas conduit.dora a declara numeric' \
    "SELECT count(*) FROM dag_semantic.fn_deploy_semantic(
         conduit.metric('engine_change_failure_rate', measure => 'engine_occ_running_peak'), 'teste #127', FALSE)"
expect_value "nada foi publicado" "0" "SELECT count(*) FROM dag_semantic.semantic_versions WHERE change_summary = 'teste #127'"
expect_ok "métrica do usuário com max de coluna INT: nenhuma função declara o tipo dela" \
    "CALL conduit.deploy_semantic(conduit.metric('es_max_chunks', measure => 'engine_task_pieces_max'))"
expect_value "... e ela devolve integer" "integer" \
    "SELECT DISTINCT pg_typeof(m.x)::TEXT FROM conduit.metrics_rows(ARRAY['es_max_chunks'], ARRAY['dag_name'])
         AS m(d TEXT, x INT)"

# ------------------------------------------------------------------------------
section "Ciclo de vida: item engine_* fora do spec e métrica do motor mudada pela carga (#127)"
# Uma versão anterior do motor (pelo caminho interno): engine_es_extra, que saiu do spec,
# e engine_run_count com outra definição (só as runs FAILED)
expect_ok "motor anterior: engine_es_extra e engine_run_count diferente" \
    "SELECT count(*) FROM dag_semantic.fn_deploy_semantic(jsonb_build_array(
         conduit.metric('engine_es_extra', measure => 'engine_run_log_runs'),
         conduit.metric('engine_run_count', measure => 'engine_run_log_runs', filter => 'status = ''FAILED''')),
         'motor anterior (#127)', FALSE)"
expect_ok "o usuário usa as duas: métrica derived e consultas salvas materializadas" \
    "CALL conduit.deploy_semantic(jsonb_build_array(
         conduit.metric('es_extra_dobro', type => 'derived', expr => '2 * x', metrics => '[{\"name\": \"engine_es_extra\", \"alias\": \"x\"}]'),
         conduit.saved_query('es_sq_extra', ARRAY['engine_es_extra'], ARRAY['dag_name'], materialize => true),
         conduit.saved_query('es_sq_runs', ARRAY['engine_run_count'], ARRAY['dag_name'], \"where\" => 'dag_name = ''es_main''',
                             materialize => true)))"
expect_value "materializada com a definição anterior (1 run FAILED)" "1" \
    "SELECT engine_run_count FROM dag_medallion.gold_sq_es_sq_runs"
if [[ "${INSTALL:-script}" == "extension" ]]; then
    # ALTER EXTENSION UPDATE reaplica o mesmo script: coberto por scripts/test_extension.sh
    pass "instalação por extensão: recarga testada em scripts/test_extension.sh"
    OUT=$($PSQL -X -At -v ON_ERROR_STOP=1 -c "SELECT dag_semantic.fn_install_engine_semantic()" 2>&1)
    [[ "$OUT" == *2 ]] && pass "a instalação publica engine_run_count e desativa engine_es_extra" \
        || fail "a instalação publica engine_run_count e desativa engine_es_extra" "$OUT"
else
    if OUT=$(expand_sql "$PROJECT_ROOT/pg_conduit.sql" | $PSQL -X -q -v ON_ERROR_STOP=1 2>&1 >/dev/null); then
        pass "pg_conduit.sql reaplicado"
    else fail "pg_conduit.sql reaplicado" "$OUT"; fi
fi
grep -q 'consulta salva "es_sq_extra"' <<<"$OUT" && grep -q 'métrica "es_extra_dobro"' <<<"$OUT" \
    && pass "WARNING para cada item do usuário desativado" || fail "WARNING para cada item do usuário desativado" "$OUT"
expect_value "engine_es_extra desativada, com o histórico" "false|1" \
    "SELECT bool_or(is_active) || '|' || count(*) FROM dag_semantic.semantic_versions WHERE name = 'engine_es_extra'"
expect_value "nenhum item engine_* ativo fora do spec do motor" "" \
    "SELECT string_agg(v.name, ',') FROM dag_semantic.semantic_versions v
     WHERE v.is_active AND v.name LIKE 'engine\_%'
       AND NOT EXISTS (SELECT 1 FROM jsonb_array_elements(dag_semantic.fn_engine_semantic_spec()) e
                       WHERE e->>'kind' = v.kind AND e->>'name' = v.name)"
expect_value "engine_run_count volta à definição do spec" "0" \
    "SELECT count(*) FROM jsonb_array_elements(dag_semantic.fn_engine_semantic_spec()) e
     WHERE NOT EXISTS (SELECT 1 FROM dag_semantic.semantic_versions v WHERE v.is_active AND v.name = e->>'name'
                         AND v.spec = dag_semantic.fn_normalize_semantic(e))"
expect_value "a métrica e a consulta salva do usuário sobre a removida foram desativadas (histórico mantido)" \
    "es_extra_dobro:false,es_sq_extra:false,es_sq_runs:true" \
    "SELECT string_agg(name || ':' || a, ',' ORDER BY name) FROM (
         SELECT name, bool_or(is_active) AS a FROM dag_semantic.semantic_versions
         WHERE name IN ('es_extra_dobro', 'es_sq_extra', 'es_sq_runs') GROUP BY name) x"
expect_true "a materialização da consulta desativada foi apagada" \
    "SELECT to_regclass('dag_medallion.gold_sq_es_sq_extra') IS NULL
            AND NOT EXISTS (SELECT 1 FROM dag_semantic.saved_query_materializations WHERE name = 'es_sq_extra')"
expect_value "um alerta SEMANTIC_DEACTIVATED por item do usuário desativado, com o motivo" \
    "metric:es_extra_dobro:t,saved_query:es_sq_extra:t" \
    "SELECT string_agg(concat_ws(':', payload->>'kind', payload->>'name', payload->>'reason' LIKE '%engine_es_extra%'), ','
                       ORDER BY payload->>'name')
     FROM dag_engine.alert_log WHERE alert_type = 'SEMANTIC_DEACTIVATED' AND payload->>'name' LIKE 'es\_%'"
if [[ "${INSTALL:-script}" == "extension" ]]; then
    # Dentro de ALTER EXTENSION UPDATE a tabela recriada viraria membro da extensão: fica
    # desatualizada até o próximo refresh
    expect_value "extensão: a materialização sobre a métrica mudada fica desatualizada" "stale" \
        "SELECT status FROM conduit.semantic_saved_queries WHERE name = 'es_sq_runs'"
    sql "CALL conduit.refresh_saved_query('es_sq_runs')" >/dev/null
fi
expect_value "a materialização sobre a métrica mudada pela carga foi refeita (6 runs)" "fresh|6" \
    "SELECT (SELECT status FROM conduit.semantic_saved_queries WHERE name = 'es_sq_runs') || '|'
            || (SELECT engine_run_count FROM dag_medallion.gold_sq_es_sq_runs)"
expect_true "as consultas das funções por DAG foram recompiladas" \
    "SELECT bool_and(catalog_state = dag_semantic.fn_semantic_state()) FROM dag_semantic.engine_queries"
N_VERSIONS=$(value "SELECT count(*) FROM dag_semantic.semantic_versions")
expect_value "reinstalar sem mudança não publica nem desativa nada" "0" "SELECT dag_semantic.fn_install_engine_semantic()"
expect_value "... nem cria versão" "$N_VERSIONS|0" \
    "SELECT count(*) || '|' || count(*) FILTER (WHERE is_active AND name = 'engine_es_extra') FROM dag_semantic.semantic_versions"

cleanup
finish
