#!/bin/bash
# ==============================================================================
# Persistência do estado transitório de execução: task_instances, state_transitions,
# async_workers e os snapshots do Bronze são LOGGED por padrão (réplicas de leitura veem
# o estado por task; o failover o preserva). conduit.set_unlogged_state(true) os torna
# UNLOGGED (menos WAL), a escolha fica em dag_engine.state_storage e é reaplicada no fim
# de cada carga do motor (engine/99_finalize.sql). Antes, o ALTER ... SET UNLOGGED ficava
# em 01_bootstrap, antes de as tabelas existirem, e só valia a partir da segunda carga.
# ==============================================================================
source "$(dirname "${BASH_SOURCE[0]}")/lib.sh"
PROJECT_ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
# shellcheck source=../scripts/expand_sql.sh
source "$PROJECT_ROOT/scripts/expand_sql.sh"

DAGS=(ss_dag)
cleanup() {
    sql "CALL conduit.set_unlogged_state(false)" >/dev/null 2>&1
    sql "DELETE FROM dag_engine.state_storage" >/dev/null 2>&1
    reset_dags "${DAGS[@]}"
    sql "DROP SCHEMA IF EXISTS t_ss CASCADE" >/dev/null
}
cleanup
sql_script >/dev/null <<'SQL'
CREATE SCHEMA t_ss;
CREATE TABLE t_ss.out (d DATE);
CREATE PROCEDURE t_ss.load(p DATE) LANGUAGE sql AS $$ INSERT INTO t_ss.out VALUES (p) $$;
SQL
deploy "$(spec ss_dag '[{"task_name":"load","call_fn":"t_ss.load"}]')"

# persistência das cinco tabelas, em ordem: async_workers, brnz_state_transitions_snap,
# brnz_task_instances_snap, state_transitions, task_instances
PERSIST="SELECT string_agg(c.relpersistence::TEXT, '' ORDER BY c.relname)
         FROM pg_class c JOIN pg_namespace n ON n.oid = c.relnamespace
         WHERE (n.nspname, c.relname) IN (('dag_engine', 'task_instances'), ('dag_engine', 'state_transitions'),
                                          ('dag_engine', 'async_workers'),
                                          ('dag_medallion', 'brnz_task_instances_snap'),
                                          ('dag_medallion', 'brnz_state_transitions_snap'))"

# ------------------------------------------------------------------------------
section "padrão: LOGGED"
expect_value "as cinco tabelas são LOGGED" "ppppp" "$PERSIST"
expect_value "diagnose: node.unlogged_state" "false" "SELECT conduit.diagnose('ss_dag')#>>'{node,unlogged_state}'"

# ------------------------------------------------------------------------------
section "conduit.set_unlogged_state(true)"
expect_match "liga o UNLOGGED e informa as tabelas alteradas" "estado transitório UNLOGGED; 5 tabela" \
    "CALL conduit.set_unlogged_state(true)"
expect_value "as cinco tabelas são UNLOGGED" "uuuuu" "$PERSIST"
expect_value "a escolha fica em dag_engine.state_storage" "t" "SELECT unlogged_state FROM dag_engine.state_storage"
expect_match "chamar de novo não reescreve nada" "estado transitório UNLOGGED; 0 tabela" \
    "CALL conduit.set_unlogged_state(true)"
expect_value "diagnose: node.unlogged_state" "true" "SELECT conduit.diagnose('ss_dag')#>>'{node,unlogged_state}'"
expect_ok "uma run com o estado UNLOGGED" "CALL conduit.run('ss_dag', '2024-08-01')"
expect_value "a run termina" "SUCCESS|1" \
    "SELECT status || '|' || tasks_succeeded FROM conduit.runs WHERE dag_name = 'ss_dag' AND run_date = '2024-08-01'"

# ------------------------------------------------------------------------------
section "a escolha sobrevive à recarga do motor"
if [[ "${INSTALL:-script}" == "extension" ]]; then
    # ALTER EXTENSION UPDATE reaplica o mesmo script: coberto por scripts/test_extension.sh
    pass "instalação por extensão: reinstalação testada em scripts/test_extension.sh"
else
    if out=$(expand_sql "$PROJECT_ROOT/pg_conduit.sql" | $PSQL -X -q -v ON_ERROR_STOP=1 2>&1 >/dev/null); then
        pass "pg_conduit.sql reaplicado"
    else fail "pg_conduit.sql reaplicado" "$out"; fi
    expect_value "as cinco tabelas seguem UNLOGGED" "uuuuu" "$PERSIST"
fi

# ------------------------------------------------------------------------------
section "recusas"
expect_error "enabled NULL" "enabled não pode ser NULL" "CALL conduit.set_unlogged_state(NULL)"
expect_error "numa réplica" "execute conduit.set_unlogged_state no primário" \
    "SET dag_engine.test_as_replica = on; CALL conduit.set_unlogged_state(false)"
sql "UPDATE dag_engine.dag_runs SET status = 'RUNNING' WHERE dag_name = 'ss_dag' AND run_date = '2024-08-01'" >/dev/null
expect_error "com run em andamento" "há runs em andamento" "CALL conduit.set_unlogged_state(false)"
sql "UPDATE dag_engine.dag_runs SET status = 'SUCCESS' WHERE dag_name = 'ss_dag' AND run_date = '2024-08-01'" >/dev/null
expect_value "as recusas não mudaram nada" "uuuuu|true" \
    "SELECT ($PERSIST) || '|' || (SELECT unlogged_state FROM dag_engine.state_storage)"

# ------------------------------------------------------------------------------
section "conduit.set_unlogged_state(false)"
expect_match "volta a LOGGED" "estado transitório LOGGED; 5 tabela" "CALL conduit.set_unlogged_state(false)"
expect_value "as cinco tabelas são LOGGED" "ppppp" "$PERSIST"
expect_value "o histórico da run continua legível" "SUCCESS|1" \
    "SELECT status || '|' || tasks_succeeded FROM conduit.runs WHERE dag_name = 'ss_dag' AND run_date = '2024-08-01'"
expect_value "diagnose: node.unlogged_state" "false" "SELECT conduit.diagnose('ss_dag')#>>'{node,unlogged_state}'"

cleanup
finish
