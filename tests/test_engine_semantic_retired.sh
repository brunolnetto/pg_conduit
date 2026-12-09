#!/bin/bash
# ==============================================================================
# Telemetria do motor: remoção de engine_task_executions e engine_task_run_execs (#132)
# ==============================================================================
# Os dois modelos ficaram por compatibilidade no #126 (#131), já lendo o cubo de execução,
# e nenhuma função pública os usa: duplicam engine_executions e engine_task_runs. Saem
# do spec do motor com as métricas deles e as views de origem
# (dag_semantic.vw_engine_task_executions e vw_engine_task_run_execs).
#
# Cenário: uma instalação com os dois modelos ativos, simulada pelo caminho interno do
# motor (o spec anterior, como em test_engine_semantic desde o #127), e itens do usuário
# sobre eles. Na recarga do motor (pg_conduit.sql):
#   - os modelos e as métricas deles são desativados, o histórico fica e a carga não falha;
#   - as views de origem saem (DROP VIEW IF EXISTS: a recarga seguinte também passa);
#   - os itens do usuário que dependiam deles são desativados com WARNING e alerta
#     SEMANTIC_DEACTIVATED (ciclo de vida do #127); os que usam as substitutas ficam;
#   - cada métrica removida tem uma substituta com o mesmo valor (notas da 0.2.0).
# ==============================================================================
source "$(dirname "${BASH_SOURCE[0]}")/lib.sh"
PROJECT_ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
# shellcheck source=../scripts/expand_sql.sh
source "$PROJECT_ROOT/scripts/expand_sql.sh"

DAGS=(er_main)
RETIRED_MODELS="engine_task_executions,engine_task_run_execs"
RETIRED_METRICS="engine_task_chunk_count,engine_task_exec_wall_ms,engine_task_exec_work_ms,engine_task_executions,engine_task_ok_executions,engine_task_p95_ms,engine_task_queue_wait_ms,engine_task_success_rate"
cleanup() {
    reset_dags "${DAGS[@]}"
    sql "SELECT dag_semantic.fn_drop_materialization(name) FROM dag_semantic.saved_query_materializations
         WHERE name LIKE 'er\_%'" >/dev/null
    sql "DELETE FROM dag_semantic.semantic_versions WHERE name LIKE 'er\_%'" >/dev/null
    sql "DELETE FROM dag_engine.alert_log WHERE alert_type = 'SEMANTIC_DEACTIVATED' AND payload->>'name' LIKE 'er\_%'" >/dev/null
    sql "SELECT dag_semantic.fn_install_engine_semantic()" >/dev/null   # o spec do motor, se um teste parou no meio
    sql "SELECT dag_semantic.fn_compile_engine_queries()" >/dev/null
}
cleanup

A='{"task_name":"a","call_fn":"t.ok"}'
B='{"task_name":"b","call_fn":"t.fail_on","dependencies":["a"]}'
deploy "$(spec er_main "[$A,$B]")"
for d in 2024-01-01 2024-01-02 2024-01-03 2024-01-04; do sql "CALL conduit.run('er_main', '$d')" >/dev/null 2>&1; done
expect_value "cenário: 4 runs de er_main, 1 falha" "4|3" \
    "SELECT count(*) || '|' || count(*) FILTER (WHERE status = 'SUCCESS') FROM dag_engine.dag_runs WHERE dag_name = 'er_main'"

# ------------------------------------------------------------------------------
section "Motor anterior: os dois modelos de compatibilidade ativos"
# As views e as definições como estavam no motor anterior (#126)
expect_ok "views de origem do motor anterior" \
    "CREATE OR REPLACE VIEW dag_semantic.vw_engine_task_executions AS
     SELECT c.run_id, c.dag_name::TEXT AS dag_name, c.version_id, c.run_date, c.run_type::TEXT AS run_type,
            c.task_name::TEXT AS task_name, c.logical_task_name::TEXT AS logical_task_name,
            c.outcome::TEXT AS final_status, c.had_retry, c.duration_ms, c.queue_wait_ms, c.start_ts, c.end_ts
     FROM dag_medallion.gold_execution_cube c
     WHERE c.is_final_attempt;
     CREATE OR REPLACE VIEW dag_semantic.vw_engine_task_run_execs AS
     SELECT run_id, dag_name, version_id, run_date, run_type, logical_task_name,
            bool_and(final_status = 'SUCCESS')                             AS succeeded,
            EXTRACT(EPOCH FROM (max(end_ts) - min(start_ts))) * 1000       AS wall_ms,
            sum(duration_ms)                                               AS work_ms
     FROM dag_semantic.vw_engine_task_executions
     GROUP BY run_id, dag_name, version_id, run_date, run_type, logical_task_name"
expect_ok "modelos e métricas do motor anterior (caminho interno)" \
    "SELECT count(*) FROM dag_semantic.fn_deploy_semantic(jsonb_build_array(
    conduit.semantic_model('engine_task_executions', 'dag_semantic.vw_engine_task_executions',
        entities   => '{\"engine_run\": {\"type\": \"foreign\", \"expr\": \"run_id\"}}',
        dimensions => '{\"dag_name\": {}, \"task_name\": {}, \"logical_task_name\": {}, \"version_id\": {}, \"run_type\": {},
                        \"final_status\": {}, \"run_date\": {\"type\": \"time\"}}',
        measures   => '{\"engine_texec_n\": {\"agg\": \"count\"},
                        \"engine_texec_ok\": {\"agg\": \"sum_boolean\", \"expr\": \"final_status = ''SUCCESS''\"},
                        \"engine_texec_chunks\": {\"agg\": \"count_distinct\", \"expr\": \"task_name\"},
                        \"engine_texec_p95\": {\"agg\": \"percentile\", \"p\": 0.95, \"expr\": \"duration_ms\"},
                        \"engine_texec_queue_avg\": {\"agg\": \"avg\", \"expr\": \"queue_wait_ms\"}}',
        description => 'Telemetria do motor: execução final de cada task em cada run, do cubo de execução (dag_medallion.gold_execution_cube).'),
    conduit.metric('engine_task_executions', measure => 'engine_texec_n', description => 'Execuções finais.'),
    conduit.metric('engine_task_ok_executions', measure => 'engine_texec_ok', description => 'Execuções finais em SUCCESS.'),
    conduit.metric('engine_task_success_rate', type => 'derived', expr => '100.0 * ok / nullif(n, 0)',
        metrics => '[{\"name\": \"engine_task_ok_executions\", \"alias\": \"ok\"}, {\"name\": \"engine_task_executions\", \"alias\": \"n\"}]',
        description => 'Taxa de sucesso das execuções finais, em %.'),
    conduit.metric('engine_task_chunk_count', measure => 'engine_texec_chunks',
        description => 'Tasks físicas (chunks) distintas.'),
    conduit.metric('engine_task_p95_ms', measure => 'engine_texec_p95', filter => 'final_status = ''SUCCESS''',
        description => 'p95 da duração das execuções bem-sucedidas (ms).'),
    conduit.metric('engine_task_queue_wait_ms', measure => 'engine_texec_queue_avg', filter => 'final_status = ''SUCCESS''',
        description => 'Espera média na fila das execuções bem-sucedidas (ms).'),
    conduit.semantic_model('engine_task_run_execs', 'dag_semantic.vw_engine_task_run_execs',
        entities   => '{\"engine_run\": {\"type\": \"foreign\", \"expr\": \"run_id\"}}',
        dimensions => '{\"dag_name\": {}, \"logical_task_name\": {}, \"version_id\": {}, \"run_type\": {}, \"succeeded\": {},
                        \"run_date\": {\"type\": \"time\"}}',
        measures   => '{\"engine_trexec_wall_avg\": {\"agg\": \"avg\", \"expr\": \"wall_ms\"},
                        \"engine_trexec_work_avg\": {\"agg\": \"avg\", \"expr\": \"work_ms\"}}',
        description => 'Telemetria do motor: run × task lógica das execuções finais, do cubo de execução (dag_medallion.gold_execution_cube).'),
    conduit.metric('engine_task_exec_wall_ms', measure => 'engine_trexec_wall_avg', filter => 'succeeded = TRUE',
        description => 'Wall médio da task lógica nas runs bem-sucedidas, das execuções finais (ms).'),
    conduit.metric('engine_task_exec_work_ms', measure => 'engine_trexec_work_avg', filter => 'succeeded = TRUE',
        description => 'Trabalho médio da task lógica nas runs bem-sucedidas, das execuções finais (ms).')),
    'motor anterior (#132)', FALSE)"
expect_value "os dois modelos e as oito métricas estão ativos" "$RETIRED_MODELS|$RETIRED_METRICS" \
    "SELECT string_agg(name, ',' ORDER BY name COLLATE \"C\") FILTER (WHERE kind = 'semantic_model') || '|'
            || string_agg(name, ',' ORDER BY name COLLATE \"C\") FILTER (WHERE kind = 'metric')
     FROM dag_semantic.semantic_versions
     WHERE is_active AND name IN ('engine_task_executions', 'engine_task_run_execs', 'engine_task_ok_executions',
                                  'engine_task_success_rate', 'engine_task_chunk_count', 'engine_task_p95_ms',
                                  'engine_task_queue_wait_ms', 'engine_task_exec_wall_ms', 'engine_task_exec_work_ms')"

# Notas da 0.2.0: cada métrica removida tem uma substituta com o mesmo valor. As de
# execução vêm de engine_executions (só a tentativa final, como antes); o wall e o
# trabalho da task lógica, de engine_task_runs com is_open = FALSE (só as runs fechadas,
# as que estavam no cubo de execução)
expect_value "substitutas de engine_task_executions: os mesmos valores por task" "a:true,b:true" \
    "SELECT string_agg(o.task_name || ':' || (o.n = s.n AND o.ok = s.ok AND o.taxa = s.taxa AND o.chunks = s.chunks
                                              AND o.p95 IS NOT DISTINCT FROM s.p95 AND o.fila IS NOT DISTINCT FROM s.fila),
                       ',' ORDER BY o.task_name)
     FROM conduit.metrics_rows(ARRAY['engine_task_executions', 'engine_task_ok_executions', 'engine_task_success_rate',
                                     'engine_task_chunk_count', 'engine_task_p95_ms', 'engine_task_queue_wait_ms'],
                               ARRAY['task_name'], 'dag_name = ''er_main''')
          AS o(task_name TEXT, n NUMERIC, ok NUMERIC, taxa NUMERIC, chunks NUMERIC, p95 NUMERIC, fila NUMERIC)
     JOIN conduit.metrics_rows(ARRAY['engine_executions', 'engine_execution_ok', 'engine_execution_success_rate',
                                     'engine_execution_tasks', 'engine_execution_p95_ms', 'engine_execution_queue_wait_ms'],
                               ARRAY['task_name'], 'dag_name = ''er_main''')
          AS s(task_name TEXT, n NUMERIC, ok NUMERIC, taxa NUMERIC, chunks NUMERIC, p95 NUMERIC, fila NUMERIC)
       USING (task_name)"
expect_value "substitutas de engine_task_run_execs: engine_task_wall_ms e engine_task_work_ms com is_open = FALSE" "a:true,b:true" \
    "SELECT string_agg(o.task_name || ':' || (o.wall = s.wall AND o.work = s.work), ',' ORDER BY o.task_name)
     FROM conduit.metrics_rows(ARRAY['engine_task_exec_wall_ms', 'engine_task_exec_work_ms'],
                               ARRAY['logical_task_name'], 'dag_name = ''er_main''')
          AS o(task_name TEXT, wall NUMERIC, work NUMERIC)
     JOIN conduit.metrics_rows(ARRAY['engine_task_wall_ms', 'engine_task_work_ms'],
                               ARRAY['task_name'], 'dag_name = ''er_main'' AND is_open = FALSE')
          AS s(task_name TEXT, wall NUMERIC, work NUMERIC)
       USING (task_name)"

expect_ok "o usuário usa as duas e as substitutas: métricas e consultas salvas" \
    "CALL conduit.deploy_semantic(jsonb_build_array(
         conduit.metric('er_taxa_execucao', type => 'derived', expr => 'x',
                        metrics => '[{\"name\": \"engine_task_success_rate\", \"alias\": \"x\"}]'),
         conduit.metric('er_p95_simples', measure => 'engine_texec_p95'),
         conduit.saved_query('er_sq_wall', ARRAY['engine_task_exec_wall_ms'], ARRAY['dag_name'], materialize => true),
         conduit.saved_query('er_sq_nova', ARRAY['engine_execution_success_rate', 'engine_task_wall_ms'], ARRAY['dag_name'],
                             \"where\" => 'dag_name = ''er_main''', materialize => true)))"

# ------------------------------------------------------------------------------
section "Recarga do motor"
if [[ "${INSTALL:-script}" == "extension" ]]; then
    # ALTER EXTENSION UPDATE reaplica o mesmo script: coberto por scripts/test_extension.sh
    pass "instalação por extensão: recarga testada em scripts/test_extension.sh"
    OUT=$($PSQL -X -At -v ON_ERROR_STOP=1 -c "SELECT dag_semantic.fn_install_engine_semantic()" 2>&1)
    [[ "$OUT" == *10 ]] && pass "a instalação desativa os dois modelos e as oito métricas" \
        || fail "a instalação desativa os dois modelos e as oito métricas" "$OUT"
    # As views do motor anterior criadas acima não são membros da extensão
    sql "DROP VIEW IF EXISTS dag_semantic.vw_engine_task_run_execs; DROP VIEW IF EXISTS dag_semantic.vw_engine_task_executions" >/dev/null
else
    if OUT=$(expand_sql "$PROJECT_ROOT/pg_conduit.sql" | $PSQL -X -q -v ON_ERROR_STOP=1 2>&1 >/dev/null); then
        pass "pg_conduit.sql reaplicado"
    else fail "pg_conduit.sql reaplicado" "$OUT"; fi
fi
grep -q 'métrica "er_taxa_execucao"' <<<"$OUT" && grep -q 'métrica "er_p95_simples"' <<<"$OUT" \
    && grep -q 'consulta salva "er_sq_wall"' <<<"$OUT" \
    && pass "WARNING para cada item do usuário desativado" || fail "WARNING para cada item do usuário desativado" "$OUT"
expect_value "os dois modelos e as oito métricas desativados" "" \
    "SELECT string_agg(name, ',') FROM dag_semantic.semantic_versions
     WHERE is_active AND name = ANY (string_to_array('$RETIRED_MODELS,$RETIRED_METRICS', ','))"
expect_value "... com o histórico (uma versão inativa de cada)" "10|10" \
    "SELECT count(DISTINCT (kind, name)) || '|' || count(*) FILTER (WHERE NOT is_active)
     FROM (SELECT DISTINCT ON (kind, name) kind, name, is_active FROM dag_semantic.semantic_versions
           WHERE name = ANY (string_to_array('$RETIRED_MODELS,$RETIRED_METRICS', ','))
           ORDER BY kind, name, version_id DESC) x"
expect_value "o spec do motor não tem mais os dois modelos nem as métricas deles" "0" \
    "SELECT count(*) FROM jsonb_array_elements(dag_semantic.fn_engine_semantic_spec()) e
     WHERE e->>'name' = ANY (string_to_array('$RETIRED_MODELS,$RETIRED_METRICS', ','))
        OR e::TEXT ~ 'vw_engine_task_executions|vw_engine_task_run_execs|engine_texec_|engine_trexec_'"
expect_value "as views de origem saíram" "" \
    "SELECT string_agg(viewname, ',') FROM pg_views WHERE schemaname = 'dag_semantic'
       AND viewname IN ('vw_engine_task_executions', 'vw_engine_task_run_execs')"
expect_value "os itens do usuário sobre as removidas foram desativados; os das substitutas ficam" \
    "er_p95_simples:false,er_sq_nova:true,er_sq_wall:false,er_taxa_execucao:false" \
    "SELECT string_agg(name || ':' || a, ',' ORDER BY name) FROM (
         SELECT name, bool_or(is_active) AS a FROM dag_semantic.semantic_versions
         WHERE name LIKE 'er\_%' GROUP BY name) x"
expect_value "um alerta SEMANTIC_DEACTIVATED por item do usuário desativado" \
    "metric:er_p95_simples,saved_query:er_sq_wall,metric:er_taxa_execucao" \
    "SELECT string_agg(concat_ws(':', payload->>'kind', payload->>'name'), ',' ORDER BY payload->>'name')
     FROM dag_engine.alert_log WHERE alert_type = 'SEMANTIC_DEACTIVATED' AND payload->>'name' LIKE 'er\_%'"
expect_true "a materialização da consulta desativada foi apagada; a das substitutas ficou" \
    "SELECT to_regclass('dag_medallion.gold_sq_er_sq_wall') IS NULL
            AND to_regclass('dag_medallion.gold_sq_er_sq_nova') IS NOT NULL"
expect_value "a consulta salva sobre as substitutas responde (taxa de sucesso das execuções)" "87.5" \
    "SELECT round(engine_execution_success_rate, 1) FROM conduit.metrics_rows(ARRAY['engine_execution_success_rate'],
         ARRAY['dag_name'], 'dag_name = ''er_main''') AS m(dag_name TEXT, engine_execution_success_rate NUMERIC)"
expect_true "as consultas das funções por DAG estão compiladas" \
    "SELECT bool_and(catalog_state = dag_semantic.fn_semantic_state() AND sql IS NOT NULL) FROM dag_semantic.engine_queries"
expect_true "task_performance e version_impact respondem" \
    "SELECT (SELECT count(*) FROM conduit.task_performance('er_main')) = 2
        AND (SELECT count(*) FROM conduit.version_impact('er_main')) >= 1"

if [[ "${INSTALL:-script}" != "extension" ]]; then
    if OUT=$(expand_sql "$PROJECT_ROOT/pg_conduit.sql" | $PSQL -X -q -v ON_ERROR_STOP=1 2>&1 >/dev/null); then
        pass "pg_conduit.sql reaplicado de novo (DROP VIEW IF EXISTS idempotente)"
    else fail "pg_conduit.sql reaplicado de novo (DROP VIEW IF EXISTS idempotente)" "$OUT"; fi
fi
N_VERSIONS=$(value "SELECT count(*) FROM dag_semantic.semantic_versions")
expect_value "reinstalar sem mudança não publica nem desativa nada" "0" "SELECT dag_semantic.fn_install_engine_semantic()"
expect_value "... nem cria versão" "$N_VERSIONS" "SELECT count(*) FROM dag_semantic.semantic_versions"

cleanup
finish
