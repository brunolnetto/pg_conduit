#!/bin/bash
# ==============================================================================
# Telemetria semântica: a fonte canônica de cada medida (#126, follow-up da #98)
# ==============================================================================
# As funções por DAG leem os cubos (duráveis: sobrevivem a falha, a failover com o
# estado transitório UNLOGGED e a task_instances vazia) e, onde a função mostra o estado
# atual, a fonte viva só para o que o cubo ainda não tem:
#   - wall, trabalho e runs por task lógica (engine_task_runs): run fechada do cubo de
#     execução, run em andamento (ainda fora do cubo) de task_instances, num modelo só;
#     task_performance vê as duas, version_impact só as fechadas (is_open = FALSE), com a
#     mesma métrica de wall (engine_task_wall_ms);
#   - sucesso, p95, fila e chunks de version_impact: o cubo de execução (engine_executions);
#   - runs e taxa de sucesso de reliability: o cubo de run (só runs terminadas: uma run em
#     andamento não conta como falha);
#   - os dados anteriores aos cubos (instalação atualizada de uma versão sem eles) entram
#     nos cubos na carga do motor (dag_medallion.proc_load_missing_cubes).
#
# Cenário: fs_main (a → b, b falha em 2024-01-02), 4 runs INCREMENTAL de 2024-01-01 (segunda)
# a 2024-01-04, na mesma semana e no mesmo mês.
# ==============================================================================
source "$(dirname "${BASH_SOURCE[0]}")/lib.sh"

DAGS=(fs_main)
cleanup() { reset_dags "${DAGS[@]}"; }
cleanup

deploy "$(spec fs_main '[{"task_name":"a","call_fn":"t.ok"},
                         {"task_name":"b","call_fn":"t.fail_on","dependencies":["a"]}]')"
for d in 2024-01-01 2024-01-02 2024-01-03 2024-01-04; do sql "CALL conduit.run('fs_main', '$d')" >/dev/null 2>&1; done
expect_value "cenário: 4 runs de fs_main, 3 SUCCESS, todas no cubo de run" "4|3|4" \
    "SELECT count(*) || '|' || count(*) FILTER (WHERE status = 'SUCCESS') || '|'
            || (SELECT count(*) FROM dag_medallion.gold_run_cube WHERE dag_name = 'fs_main')
     FROM dag_engine.dag_runs WHERE dag_name = 'fs_main'"

# Resultado das funções por DAG (texto de cada linha, na ordem da função)
SNAP="SELECT 'task_performance' AS f, (SELECT array_agg(x::TEXT) FROM conduit.task_performance('fs_main') x) AS r
      UNION ALL SELECT 'version_impact', (SELECT array_agg(x::TEXT) FROM conduit.version_impact('fs_main') x)
      UNION ALL SELECT 'reliability', (SELECT array_agg(x::TEXT) FROM conduit.reliability('fs_main') x)
      UNION ALL SELECT 'dora', (SELECT array_agg(x::TEXT) FROM conduit.dora('fs_main', '2000-01-01', '2100-01-01') x)"
# Funções cujo resultado difere do guardado em antes (vazio: nenhuma)
DIFF="SELECT 'mudou:' || COALESCE(string_agg(a.f, ',' ORDER BY a.f), '')
      FROM antes a JOIN ($SNAP) d USING (f) WHERE a.r IS DISTINCT FROM d.r"

# ------------------------------------------------------------------------------
section "Uma fonte de wall: engine_task_runs (cubo para a run fechada, task_instances para a aberta)"
expect_value "vw_engine_task_runs: as runs fechadas vêm do cubo de execução (is_open = FALSE)" "8|0|8" \
    "SELECT count(*) || '|' || count(*) FILTER (WHERE is_open) || '|'
            || (SELECT count(DISTINCT (c.run_id, c.logical_task_name)) FROM dag_medallion.gold_execution_cube c
                WHERE c.dag_name = 'fs_main' AND c.is_final_attempt)
     FROM dag_semantic.vw_engine_task_runs WHERE dag_name = 'fs_main'"
expect_value "version_impact usa a métrica de wall de task_performance (engine_task_wall_ms)" "{engine_task_wall_ms}" \
    "SELECT metrics FROM dag_semantic.engine_queries WHERE name = 'version_impact_wall'"
expect_true "version_impact: wall = engine_task_wall_ms das runs INCREMENTAL fechadas" \
    "SELECT bool_and(i.wall_ms = round(m.wall, 2)) AND count(*) = 2
     FROM conduit.version_impact('fs_main') i
     JOIN conduit.metrics_rows(ARRAY['engine_task_wall_ms'], ARRAY['task_name'],
              'dag_name = ''fs_main'' AND run_type = ''INCREMENTAL'' AND is_open = FALSE') AS m(task_name TEXT, wall NUMERIC)
       ON m.task_name = i.task_name"
expect_value "version_impact: sucesso, p95, fila e chunks do cubo de execução (engine_executions)" \
    "engine_execution_p95_ms,engine_execution_queue_wait_ms,engine_execution_success_rate,engine_execution_tasks,engine_executions" \
    "SELECT string_agg(DISTINCT m COLLATE \"C\", ',' ORDER BY m COLLATE \"C\") FROM dag_semantic.engine_queries q, unnest(q.metrics) m
     WHERE q.name IN ('version_impact', 'version_impact_chunks')"
expect_value "reliability: runs do cubo de run (engine_runs)" "engine_runs|engine_runs" \
    "SELECT string_agg(mo.name, '|' ORDER BY me.name)
     FROM dag_semantic.semantic_versions me
     JOIN dag_semantic.semantic_versions mo ON mo.is_active AND mo.kind = 'semantic_model' AND mo.spec->'measures' ? (me.spec->>'measure')
     WHERE me.is_active AND me.kind = 'metric' AND me.name IN ('engine_run_count', 'engine_run_ok_count')"

# ------------------------------------------------------------------------------
section "Run em andamento"
# Numa transação desfeita no fim: a run de 2024-01-05 (mesma semana) com a já em SUCCESS e
# b rodando; ela não está no cubo (proc_run_medallion roda quando a run termina)
OUT=$(sql_script <<SQL
\pset tuples_only on
\pset format unaligned
BEGIN;
CREATE TEMP TABLE antes AS $SNAP;
INSERT INTO dag_engine.dag_runs (dag_name, run_date, status, start_ts, version_id, run_type)
SELECT 'fs_main', '2024-01-05', 'RUNNING', clock_timestamp() - INTERVAL '2 seconds', v.version_id, 'INCREMENTAL'
FROM dag_engine.dag_versions v WHERE v.dag_name = 'fs_main' AND v.is_active;
INSERT INTO dag_engine.task_instances (run_id, task_name, status, attempt, start_ts, end_ts, duration_ms, dependencies)
SELECT r.run_id, x.task, x.st, 1, clock_timestamp() - INTERVAL '2 seconds', x.fim, x.ms, x.deps::VARCHAR(100)[]
FROM dag_engine.dag_runs r,
     (VALUES ('a', 'SUCCESS', clock_timestamp() - INTERVAL '1 second', 1000, '{}'),
             ('b', 'RUNNING', NULL, NULL, '{a}')) x(task, st, fim, ms, deps)
WHERE r.dag_name = 'fs_main' AND r.run_date = '2024-01-05';
SELECT 'tp:' || string_agg(task_name || '=' || runs, ',' ORDER BY task_name) FROM conduit.task_performance('fs_main');
SELECT 'rel:' || string_agg(concat_ws('|', grain, total_runs, ok_runs, success_rate), ',' ORDER BY grain)
FROM conduit.reliability('fs_main');
SELECT 'vi:' || (a.r = (SELECT array_agg(x::TEXT) FROM conduit.version_impact('fs_main') x))
FROM antes a WHERE a.f = 'version_impact';
SELECT 'runs:' || (r->>'engine_run_count')
FROM jsonb_array_elements(conduit.metrics(ARRAY['engine_run_count'], ARRAY['dag_name'], 'dag_name = ''fs_main''')) r;
SELECT 'abertas:' || count(*) FILTER (WHERE is_open) FROM dag_semantic.vw_engine_task_runs WHERE dag_name = 'fs_main';
ROLLBACK;
SQL
)
grep -q "^abertas:2$" <<<"$OUT" && pass "a run aberta entra em vw_engine_task_runs pela fonte viva (is_open)" \
    || fail "a run aberta entra em vw_engine_task_runs pela fonte viva (is_open)" "$OUT"
grep -q "^tp:a=5,b=3$" <<<"$OUT" && pass "task_performance não perde o que está rodando: a já terminada na run aberta conta" \
    || fail "task_performance não perde o que está rodando: a já terminada na run aberta conta" "$OUT"
# #126: antes, a run em andamento contava como run sem sucesso (5 runs, 60%, 🔴 na semana)
grep -q "^rel:month|4|3|75.00,week|4|3|75.00$" <<<"$OUT" \
    && pass "reliability: a run em andamento não conta (4 runs terminadas, 75%)" \
    || fail "reliability: a run em andamento não conta (4 runs terminadas, 75%)" "$OUT"
grep -q "^vi:true$" <<<"$OUT" && pass "version_impact: só runs fechadas, a aberta não muda nada" \
    || fail "version_impact: só runs fechadas, a aberta não muda nada" "$OUT"
grep -q "^runs:4$" <<<"$OUT" && pass "engine_run_count: só as runs terminadas" || fail "engine_run_count: só as runs terminadas" "$OUT"

# ------------------------------------------------------------------------------
section "Failover com o estado transitório UNLOGGED"
# O primário novo recebe task_instances e state_transitions vazias (conduit.set_unlogged_state);
# o cubo e o fato são LOGGED. Simulado apagando as linhas do DAG, numa transação desfeita.
OUT=$(sql_script <<SQL
\pset tuples_only on
\pset format unaligned
BEGIN;
CREATE TEMP TABLE antes AS $SNAP;
DELETE FROM dag_engine.state_transitions WHERE run_id IN (SELECT run_id FROM dag_engine.dag_runs WHERE dag_name = 'fs_main');
DELETE FROM dag_engine.task_instances WHERE run_id IN (SELECT run_id FROM dag_engine.dag_runs WHERE dag_name = 'fs_main');
$DIFF;
SELECT 'tp:' || count(*) FROM conduit.task_performance('fs_main');
ROLLBACK;
SQL
)
grep -q "^mudou:$" <<<"$OUT" && pass "sem task_instances, task_performance, version_impact, reliability e dora não mudam" \
    || fail "sem task_instances, task_performance, version_impact, reliability e dora não mudam" "$OUT"
grep -q "^tp:2$" <<<"$OUT" && pass "task_performance continua com o histórico (2 tasks)" \
    || fail "task_performance continua com o histórico (2 tasks)" "$OUT"

# ------------------------------------------------------------------------------
section "Dados anteriores aos cubos"
# Uma instalação atualizada de uma versão sem os cubos tem o histórico no fato e em dag_runs,
# e os cubos vazios. A carga do motor (engine/99) carrega o que falta.
OUT=$(sql_script <<SQL
\pset tuples_only on
\pset format unaligned
BEGIN;
CREATE TEMP TABLE antes AS $SNAP;
DELETE FROM dag_medallion.gold_execution_cube WHERE dag_name = 'fs_main';
DELETE FROM dag_medallion.gold_run_cube WHERE dag_name = 'fs_main';
SELECT 'tp_sem_cubo:' || (a.r = (SELECT array_agg(x::TEXT) FROM conduit.task_performance('fs_main') x))
FROM antes a WHERE a.f = 'task_performance';
CALL dag_medallion.proc_load_missing_cubes();
SELECT 'cubos:' || (SELECT count(*) FROM dag_medallion.gold_execution_cube WHERE dag_name = 'fs_main')
       || '|' || (SELECT count(*) FROM dag_medallion.fato_task_exec WHERE dag_name = 'fs_main')
       || '|' || (SELECT count(*) FROM dag_medallion.gold_run_cube WHERE dag_name = 'fs_main');
$DIFF;
CREATE TEMP TABLE carga AS
SELECT (SELECT max(loaded_at) FROM dag_medallion.gold_execution_cube) AS e, (SELECT max(loaded_at) FROM dag_medallion.gold_run_cube) AS r;
CALL dag_medallion.proc_load_missing_cubes();
SELECT 'idempotente:' || ((SELECT max(loaded_at) FROM dag_medallion.gold_execution_cube) = c.e
                          AND (SELECT max(loaded_at) FROM dag_medallion.gold_run_cube) = c.r) FROM carga c;
ROLLBACK;
SQL
)
grep -q "^tp_sem_cubo:true$" <<<"$OUT" && pass "task_performance: run fora do cubo vem de task_instances" \
    || fail "task_performance: run fora do cubo vem de task_instances" "$OUT"
grep -q "^cubos:8|8|4$" <<<"$OUT" && pass "proc_load_missing_cubes carrega o cubo de execução e o de run a partir do fato" \
    || fail "proc_load_missing_cubes carrega o cubo de execução e o de run a partir do fato" "$OUT"
grep -q "^mudou:$" <<<"$OUT" && pass "depois da carga, as funções dão o mesmo resultado" \
    || fail "depois da carga, as funções dão o mesmo resultado" "$OUT"
grep -q "^idempotente:true$" <<<"$OUT" && pass "uma segunda carga não regrava nada" \
    || fail "uma segunda carga não regrava nada" "$OUT"

cleanup
finish
