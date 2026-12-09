#!/bin/bash
# ==============================================================================
# Telemetria numa réplica com o estado transitório UNLOGGED (#133, follow-up da #126)
# ==============================================================================
# Uma réplica não lê tabela UNLOGGED, e o PostgreSQL recusa já no planejamento a consulta
# que a referencia ("cannot access temporary or unlogged relations during recovery"),
# mesmo que um filtro de execução descarte aquele ramo. conduit.task_performance lê o
# modelo engine_task_runs: o cubo de execução para a run fechada e task_instances para a
# que ainda não está nele (is_open). Numa réplica com o estado UNLOGGED, ela usa a
# consulta task_performance_closed do registro (is_open = FALSE, o ramo vivo sai no
# planejamento): responde com as runs já carregadas no cubo, avisa por NOTICE, e
# conduit.diagnose lista a seção em node.partial_sections (não em unavailable_sections).
# conduit.version_performance passa a ler dag_runs, e não conduit.runs (que conta as
# tasks em task_instances).
#
# A réplica é simulada por dag_engine.test_as_replica (a escolha da consulta e o plano
# sem task_instances); o erro do planejador só existe num hot standby de verdade, coberto
# por ci/topologies/replica.sh.
#
# Cenário: tr_main (a → b), 2 runs no cubo (2024-03-01 e 02) e, numa transação desfeita,
# uma run em andamento (2024-03-03: a em SUCCESS, b RUNNING), fora do cubo.
# ==============================================================================
source "$(dirname "${BASH_SOURCE[0]}")/lib.sh"

DAGS=(tr_main)
cleanup() {
    sql "CALL conduit.set_unlogged_state(false)" >/dev/null 2>&1
    sql "DELETE FROM dag_engine.state_storage" >/dev/null 2>&1
    reset_dags "${DAGS[@]}"
}
cleanup

deploy "$(spec tr_main '[{"task_name":"a","call_fn":"t.ok"},
                         {"task_name":"b","call_fn":"t.ok","dependencies":["a"]}]')"
for d in 2024-03-01 2024-03-02; do sql "CALL conduit.run('tr_main', '$d')" >/dev/null 2>&1; done
expect_value "cenário: 2 runs de tr_main no cubo de execução" "2" \
    "SELECT count(DISTINCT run_id) FROM dag_medallion.gold_execution_cube WHERE dag_name = 'tr_main'"

# Numa transação desfeita: a run aberta, o modo (réplica ou não) e o resultado de
# task_performance (runs ok por task), do diagnose e os NOTICEs
probe() {  # probe <SET LOCAL ... ou vazio>
    sql_script <<SQL
\pset tuples_only on
\pset format unaligned
BEGIN;
INSERT INTO dag_engine.dag_runs (dag_name, run_date, status, start_ts, version_id, run_type)
SELECT 'tr_main', '2024-03-03', 'RUNNING', clock_timestamp() - INTERVAL '2 seconds', v.version_id, 'INCREMENTAL'
FROM dag_engine.dag_versions v WHERE v.dag_name = 'tr_main' AND v.is_active;
INSERT INTO dag_engine.task_instances (run_id, task_name, status, attempt, start_ts, end_ts, duration_ms, dependencies)
SELECT r.run_id, x.task, x.st, 1, clock_timestamp() - INTERVAL '2 seconds', x.fim, x.ms, x.deps::VARCHAR(100)[]
FROM dag_engine.dag_runs r,
     (VALUES ('a', 'SUCCESS', clock_timestamp() - INTERVAL '1 second', 1000, '{}'),
             ('b', 'RUNNING', NULL, NULL, '{a}')) x(task, st, fim, ms, deps)
WHERE r.dag_name = 'tr_main' AND r.run_date = '2024-03-03';
$1
SELECT 'tp:' || string_agg(task_name || '=' || runs, ',' ORDER BY task_name) FROM conduit.task_performance('tr_main');
SELECT 'parcial:' || COALESCE(d#>>'{node,partial_sections}', '?') || '|indisponivel:' || (d#>>'{node,unavailable_sections}')
       || '|tp:' || jsonb_array_length(d->'task_performance')
FROM conduit.diagnose('tr_main') d;
SELECT 'md:' || (conduit.diagnose('tr_main', 'markdown') LIKE '%parcial nesta réplica%');
ROLLBACK;
SQL
}
R="SET LOCAL dag_engine.test_as_replica = on;"
NOTICE_RE="NOTICE: +conduit.task_performance: réplica com o estado transitório UNLOGGED"

# ------------------------------------------------------------------------------
section "Estado LOGGED (padrão): a réplica lê task_instances"
OUT=$(probe "$R")
grep -q "^tp:a=3,b=2$" <<<"$OUT" && pass "réplica LOGGED: task_performance inclui a run em andamento" \
    || fail "réplica LOGGED: task_performance inclui a run em andamento" "$OUT"
grep -q "^parcial:\[\]|indisponivel:\[\]|tp:2$" <<<"$OUT" && pass "réplica LOGGED: diagnose sem seção parcial" \
    || fail "réplica LOGGED: diagnose sem seção parcial" "$OUT"
grep -qE "$NOTICE_RE" <<<"$OUT" && fail "réplica LOGGED: sem NOTICE" "$OUT" || pass "réplica LOGGED: sem NOTICE"

# ------------------------------------------------------------------------------
section "Estado UNLOGGED no primário: nada muda"
expect_match "conduit.set_unlogged_state(true)" "estado transitório UNLOGGED" "CALL conduit.set_unlogged_state(true)"
OUT=$(probe "")
grep -q "^tp:a=3,b=2$" <<<"$OUT" && pass "primário UNLOGGED: task_performance inclui a run em andamento" \
    || fail "primário UNLOGGED: task_performance inclui a run em andamento" "$OUT"
grep -q "^parcial:\[\]|indisponivel:\[\]|tp:2$" <<<"$OUT" && pass "primário UNLOGGED: diagnose sem seção parcial" \
    || fail "primário UNLOGGED: diagnose sem seção parcial" "$OUT"
grep -qE "$NOTICE_RE" <<<"$OUT" && fail "primário UNLOGGED: sem NOTICE" "$OUT" || pass "primário UNLOGGED: sem NOTICE"

# ------------------------------------------------------------------------------
section "Estado UNLOGGED numa réplica: só o cubo, com aviso"
OUT=$(probe "$R")
grep -q "^tp:a=2,b=2$" <<<"$OUT" && pass "réplica UNLOGGED: task_performance só com as runs do cubo" \
    || fail "réplica UNLOGGED: task_performance só com as runs do cubo" "$OUT"
grep -qE "$NOTICE_RE" <<<"$OUT" && pass "réplica UNLOGGED: NOTICE avisa que o resultado é parcial" \
    || fail "réplica UNLOGGED: NOTICE avisa que o resultado é parcial" "$OUT"
grep -q '^parcial:\["task_performance"\]|indisponivel:\[\]|tp:2$' <<<"$OUT" \
    && pass "réplica UNLOGGED: diagnose lista task_performance em node.partial_sections, com as linhas" \
    || fail "réplica UNLOGGED: diagnose lista task_performance em node.partial_sections, com as linhas" "$OUT"
grep -q "^md:true$" <<<"$OUT" && pass "réplica UNLOGGED: o Markdown marca a seção como parcial" \
    || fail "réplica UNLOGGED: o Markdown marca a seção como parcial" "$OUT"

# ------------------------------------------------------------------------------
section "A consulta da réplica não referencia task_instances no plano"
expect_value "task_performance_closed: mesmas métricas, colunas e tipos de task_performance, só is_open = FALSE" \
    "true|is_open = FALSE|conduit.task_performance" \
    "SELECT ((c.metrics, c.group_by, c.types, c.grain) = (o.metrics, o.group_by, o.types, o.grain)) || '|' || c.\"where\" || '|' || c.consumer
     FROM dag_semantic.engine_queries c, dag_semantic.engine_queries o
     WHERE c.name = 'task_performance_closed' AND o.name = 'task_performance'"
# Plano (texto do EXPLAIN) da consulta pronta: o ramo vivo some no planejamento
PLAN="CREATE OR REPLACE FUNCTION pg_temp.plan(p TEXT) RETURNS TEXT LANGUAGE plpgsql AS \$f\$
      DECLARE l TEXT; o TEXT := ''; BEGIN
          FOR l IN EXECUTE 'EXPLAIN ' || dag_semantic.fn_engine_metrics_sql(ARRAY['tr_main'], p) LOOP o := o || l || E'\n'; END LOOP;
          RETURN o; END \$f\$;"
expect_value "o plano de task_performance lê task_instances; o de task_performance_closed, não" "true|false" \
    "$PLAN SELECT (pg_temp.plan('task_performance') LIKE '%task_instances%') || '|'
                  || (pg_temp.plan('task_performance_closed') LIKE '%task_instances%')"
expect_value "o plano de version_impact_wall não lê task_instances (já funcionava na réplica)" "f" \
    "$PLAN SELECT pg_temp.plan('version_impact_wall') LIKE '%task_instances%'"

# ------------------------------------------------------------------------------
section "version_performance lê dag_runs, não conduit.runs"
expect_value "o plano de version_performance não lê task_instances" "false|true" \
    "CREATE OR REPLACE FUNCTION pg_temp.vp() RETURNS TEXT LANGUAGE plpgsql AS \$f\$
     DECLARE l TEXT; o TEXT := ''; BEGIN
         FOR l IN EXPLAIN SELECT * FROM conduit.version_performance('tr_main') LOOP o := o || l || E'\n'; END LOOP;
         RETURN o; END \$f\$;
     SELECT (pg_temp.vp() LIKE '%task_instances%') || '|' || (pg_temp.vp() LIKE '%dag_runs%')"
expect_value "version_performance: 2 runs, 100% de sucesso" "2|100.0" \
    "SELECT runs || '|' || success_rate FROM conduit.version_performance('tr_main')"

cleanup
finish
