#!/bin/bash
# ==============================================================================
# Réplicas (#74): as rotinas que escrevem falham cedo, com mensagem clara, num nó
# somente leitura (simulado por dag_engine.test_as_replica); as de leitura rodam numa
# transação somente leitura (sem escrita lateral); diagnose informa o nó.
# O job "replica" do CI repete a parte essencial num hot standby de verdade.
# ==============================================================================
source "$(dirname "${BASH_SOURCE[0]}")/lib.sh"

DAGS=(rp_dag)
reset_dags "${DAGS[@]}"
sql_script >/dev/null <<'SQL'
DROP SCHEMA IF EXISTS t_rp CASCADE;
CREATE SCHEMA t_rp;
CREATE TABLE t_rp.out (d DATE);
CREATE PROCEDURE t_rp.load(p DATE) LANGUAGE sql AS $$ INSERT INTO t_rp.out VALUES (p) $$;
SQL
deploy "$(spec rp_dag '[{"task_name":"rp_load","call_fn":"t_rp.load"}]')"
expect_ok "run no primário" "CALL conduit.run('rp_dag', '2024-05-01')"

# ------------------------------------------------------------------------------
section "guarda nas rotinas que escrevem"
R="SET dag_engine.test_as_replica = on;"
MSG='este nó é uma réplica \(somente leitura\); execute'
expect_error "deploy"       "$MSG conduit.deploy no primário"      "$R CALL conduit.deploy('{\"name\":\"rp_x\",\"tasks\":[]}')"
expect_error "run"          "$MSG conduit.run no primário"         "$R CALL conduit.run('rp_dag', '2024-05-02')"
expect_error "catchup"      "$MSG conduit.catchup no primário"     "$R CALL conduit.catchup('rp_dag', '2024-05-02', '2024-05-03')"
expect_error "clear_run"    "$MSG conduit.clear_run no primário"   "$R CALL conduit.clear_run('rp_dag', '2024-05-01')"
expect_error "reset_dag"    "$MSG conduit.reset_dag no primário"   "$R CALL conduit.reset_dag('rp_dag')"
expect_error "trigger_dag"  "$MSG conduit.trigger_dag no primário" "$R CALL conduit.trigger_dag('rp_dag', '2024-05-02')"
expect_error "check_alerts" "$MSG conduit.check_alerts no primário" "$R SELECT conduit.check_alerts()"
expect_error "set_layer"    "$MSG conduit.set_layer no primário"   "$R SELECT conduit.set_layer('Gold', 't_rp.out')"
expect_error "unset_layer"  "$MSG conduit.unset_layer no primário" "$R SELECT conduit.unset_layer('t_rp.out')"
expect_value "nada foi escrito: a run do dia 1 continua e não há dia 2" "1|0" \
    "SELECT (SELECT count(*) FROM conduit.runs WHERE dag_name = 'rp_dag' AND run_date = '2024-05-01')
         || '|' || (SELECT count(*) FROM conduit.runs WHERE dag_name = 'rp_dag' AND run_date = '2024-05-02')"

# ------------------------------------------------------------------------------
section "leitura numa transação somente leitura"
RO="SET default_transaction_read_only = on;"
for q in "SELECT count(*) FROM conduit.dags" "SELECT count(*) FROM conduit.runs" "SELECT count(*) FROM conduit.versions" \
         "SELECT count(*) FROM conduit.run_status('rp_dag')" "SELECT count(*) FROM conduit.report('rp_dag')" \
         "SELECT count(*) FROM conduit.health('rp_dag')" "SELECT count(*) FROM conduit.audit_trail('rp_dag')" \
         "SELECT count(*) FROM conduit.table_layers" "SELECT length(conduit.mermaid('rp_dag')) > 0" \
         "SELECT conduit.diagnose('rp_dag') ? 'node'" "SELECT length(conduit.diagnose('rp_dag', 'markdown')) > 0"; do
    expect_ok "$q" "$RO $q"
done

# ------------------------------------------------------------------------------
section "diagnose informa o nó"
expect_value "no primário: is_replica falso, sem defasagem" "false|" \
    "SELECT (d->'node'->>'is_replica') || '|' || COALESCE(d->'node'->>'replay_lag_s', '') FROM conduit.diagnose('rp_dag') d"

reset_dags "${DAGS[@]}"
sql "DROP SCHEMA t_rp CASCADE" >/dev/null
finish
