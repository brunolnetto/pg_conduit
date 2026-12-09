#!/bin/bash
# ==============================================================================
# Leituras numa réplica com o estado transitório UNLOGGED (#138, follow-up da #133)
# ==============================================================================
# Uma réplica não lê tabela UNLOGGED, e o PostgreSQL recusa já no planejamento a consulta
# que a cita ("cannot access temporary or unlogged relations during recovery"), mesmo com
# um filtro constante. conduit.runs, report, anomalies, run_profile, concurrency e
# audit_trail leem o estado vivo (task_instances, state_transitions, direto ou por
# dag_engine.v_task_health) e ficam indisponíveis nessa réplica: servi-las pela fato e
# pelos cubos custaria no primário (uma chamada de função por run, ou um contador
# atualizado a cada transição de task), e o primário fica exatamente como antes. Na
# réplica, as funções sobre os cubos (run_facts, executions, health, ...) são a
# alternativa. O erro real só existe num hot standby, coberto por ci/topologies/replica.sh;
# aqui, com a réplica simulada por dag_engine.test_as_replica, o diagnose e a documentação.
# ==============================================================================
source "$(dirname "${BASH_SOURCE[0]}")/lib.sh"

DAGS=(ru_main)
cleanup() {
    sql "CALL conduit.set_unlogged_state(false)" >/dev/null 2>&1
    sql "DELETE FROM dag_engine.state_storage" >/dev/null 2>&1
    reset_dags "${DAGS[@]}"
}
cleanup

deploy "$(spec ru_main '[{"task_name":"a","call_fn":"t.ok"},
                         {"task_name":"b","call_fn":"t.ok","dependencies":["a"]}]')"
sql "CALL conduit.run('ru_main', '2024-03-01')" >/dev/null 2>&1
expect_value "cenário: 1 run de ru_main no cubo de run" "1" \
    "SELECT count(*) FROM conduit.run_facts('ru_main')"

# ------------------------------------------------------------------------------
section "Diagnose: só task_performance é parcial numa réplica UNLOGGED"
expect_value "estado LOGGED, réplica simulada: nenhuma seção parcial" "[]" \
    "SET dag_engine.test_as_replica = on; SELECT conduit.diagnose('ru_main')#>>'{node,partial_sections}'"
expect_match "conduit.set_unlogged_state(true)" "estado transitório UNLOGGED" "CALL conduit.set_unlogged_state(true)"
expect_value "primário UNLOGGED: nenhuma seção parcial" "[]" \
    "SELECT conduit.diagnose('ru_main')#>>'{node,partial_sections}'"
expect_value "réplica UNLOGGED simulada: task_performance parcial; report, run_profile e anomalies não" \
    '["task_performance"]' \
    "SET dag_engine.test_as_replica = on; SET client_min_messages = warning;
     SELECT conduit.diagnose('ru_main')#>>'{node,partial_sections}'"

# ------------------------------------------------------------------------------
section "Documentação: o que fica indisponível na réplica UNLOGGED"
expect_value "COMMENT de conduit.runs, report, anomalies, run_profile, concurrency e audit_trail" \
    "conduit.anomalies|conduit.audit_trail|conduit.concurrency|conduit.report|conduit.run_profile|conduit.runs" \
    "SELECT string_agg(o, '|' ORDER BY o) FROM (
         SELECT p.oid::regproc::TEXT AS o, obj_description(p.oid, 'pg_proc') AS c FROM pg_proc p
         WHERE p.pronamespace = 'conduit'::regnamespace
           AND p.proname IN ('report', 'anomalies', 'run_profile', 'concurrency', 'audit_trail')
         UNION ALL
         SELECT 'conduit.runs', obj_description('conduit.runs'::regclass, 'pg_class')) x
     WHERE c LIKE '%indisponível numa réplica com o estado transitório UNLOGGED%'"
expect_match "COMMENT de conduit.runs aponta conduit.run_facts" "run_facts" \
    "SELECT obj_description('conduit.runs'::regclass, 'pg_class')"

cleanup
finish
