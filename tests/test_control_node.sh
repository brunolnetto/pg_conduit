#!/bin/bash
# ==============================================================================
# Nó de controle (#102, multi-primário #76): deploy, configuração global e os jobs do
# pg_cron agem num nó só, o designado por conduit.set_control_node() (system_identifier
# gravado numa tabela replicada de uma linha). Outro nó é simulado com o GUC
# dag_engine.test_system_identifier (#75). Sem nó de controle definido, nada muda.
# ==============================================================================
source "$(dirname "${BASH_SOURCE[0]}")/lib.sh"

DAGS=(cn_dag cn_new)
sql "SELECT conduit.unset_control_node()" >/dev/null 2>&1
reset_dags "${DAGS[@]}"
sql_script >/dev/null <<'SQL'
DROP SCHEMA IF EXISTS t_cn CASCADE;
CREATE SCHEMA t_cn;
CREATE TABLE t_cn.out (d DATE);
CREATE PROCEDURE t_cn.load(p DATE) LANGUAGE sql AS $$ INSERT INTO t_cn.out VALUES (p) $$;
SQL

ME=$(value "SELECT system_identifier FROM dag_engine.fn_node_identity()")
# Outro nó (e o opt-in do dag_recover_runs) pela conexão: rotinas com COMMIT interno
# não podem vir junto de um SET na mesma mensagem
other() { PGOPTIONS="-c dag_engine.test_system_identifier=1 ${PGOPTIONS:-}" "$@"; }
auto_recover() { PGOPTIONS="-c dag_engine.auto_recover=on ${PGOPTIONS:-}" "$@"; }
RUNS_OF() { echo "SELECT count(*) FROM conduit.runs WHERE dag_name = 'cn_dag' AND run_date = '$1'"; }

# ------------------------------------------------------------------------------
section "sem nó de controle: o comportamento de nó único"
expect_value "conduit.control_node vazia" "0" "SELECT count(*) FROM conduit.control_node"
other expect_true "qualquer nó age como nó de controle" "SELECT dag_engine.fn_is_control_node()"
other expect_ok "deploy em qualquer nó" "$(deploy_sql "$(spec cn_dag '[{"task_name":"cn_load","call_fn":"t_cn.load"}]')")"
other expect_ok "check_alerts em qualquer nó" "SELECT conduit.check_alerts()"
other expect_ok "a run agendada roda em qualquer nó" "CALL dag_engine.proc_scheduled_run('cn_dag', '2024-07-01')"
expect_value "e cria a run" "1" "$(RUNS_OF 2024-07-01)"
expect_value "diagnose: é o nó de controle, sem nó designado" "true|" \
    "SELECT (d->'node'->>'is_control_node') || '|' || COALESCE(d->'node'->>'control_node', '') FROM conduit.diagnose('cn_dag') d"

# ------------------------------------------------------------------------------
section "conduit.set_control_node"
expect_error "não roda numa réplica" "execute conduit.set_control_node no primário" \
    "SET dag_engine.test_as_replica = on; SELECT conduit.set_control_node()"
expect_value "grava e devolve o system_identifier deste nó" "$ME" "SELECT conduit.set_control_node()"
expect_value "reaplicar é idempotente" "$ME" "SELECT conduit.set_control_node()"
expect_value "conduit.control_node: uma linha, este nó" "1|$ME|true" \
    "SELECT count(*) || '|' || max(system_identifier) || '|' || bool_and(is_this_node) FROM conduit.control_node"
other expect_value "visto de outro nó, is_this_node é falso" "f" \
    "SELECT is_this_node FROM conduit.control_node"

# ------------------------------------------------------------------------------
section "noutro nó: deploy e configuração global são recusados"
MSG="este nó não é o nó de controle \(system_identifier 1\); execute"
CTRL="no nó de controle \(system_identifier $ME\)"
other expect_error "deploy"         "$MSG conduit.deploy $CTRL" \
    "$(deploy_sql "$(spec cn_new '[{"task_name":"cn_new_a","call_fn":"t_cn.load"}]')")"
other expect_error "reset_dag"      "$MSG conduit.reset_dag $CTRL"      "CALL conduit.reset_dag('cn_dag')"
other expect_error "set_layer"      "$MSG conduit.set_layer $CTRL"      "SELECT conduit.set_layer('Gold', 't_cn.out')"
other expect_error "unset_layer"    "$MSG conduit.unset_layer $CTRL"    "SELECT conduit.unset_layer('t_cn.out')"
other expect_error "set_executor"   "$MSG conduit.set_executor $CTRL"   "SELECT conduit.set_executor('cn_x', 'host=x')"
other expect_error "unset_executor" "$MSG conduit.unset_executor $CTRL" "SELECT conduit.unset_executor('cn_x')"
other expect_error "set_remote"     "$MSG conduit.set_remote $CTRL"     "SELECT conduit.set_remote('cn_r', 'host=x')"
other expect_error "unset_remote"   "$MSG conduit.unset_remote $CTRL"   "SELECT conduit.unset_remote('cn_r')"
other expect_error "check_alerts"   "$MSG conduit.check_alerts $CTRL"   "SELECT conduit.check_alerts()"
other expect_error "a dica aponta conduit.control_node" "conduit.control_node" "SELECT conduit.check_alerts()"
expect_value "nada foi escrito: cn_new não existe e cn_dag continua" "0|1" \
    "SELECT (SELECT count(*) FROM conduit.dags WHERE dag_name = 'cn_new') || '|' || (SELECT count(*) FROM conduit.dags WHERE dag_name = 'cn_dag')"
other expect_error "réplica de outro nó: a guarda de réplica vem antes" "este nó é uma réplica" \
    "SET dag_engine.test_as_replica = on; CALL conduit.reset_dag('cn_dag')"
other expect_ok "run manual continua permitida em qualquer nó" "CALL conduit.run('cn_dag', '2024-07-02')"
expect_value "e cria a run" "1" "$(RUNS_OF 2024-07-02)"

# ------------------------------------------------------------------------------
section "noutro nó: os jobs do pg_cron retornam sem agir"
other expect_ok "run agendada" "CALL dag_engine.proc_scheduled_run('cn_dag', '2024-07-03')"
expect_value "o job agendado não cria run" "0" "$(RUNS_OF 2024-07-03)"
other expect_value "dag_alert_check (fn_check_alerts) não avalia nada" "0" "SELECT dag_engine.fn_check_alerts()"
# Run órfã (RUNNING sem lease): dag_recover_runs só a retoma no nó de controle
sql "UPDATE dag_engine.dag_runs SET status = 'RUNNING' WHERE dag_name = 'cn_dag' AND run_date = '2024-07-02'" >/dev/null
sql "DELETE FROM dag_engine.coordinator_lease WHERE run_id IN (SELECT run_id FROM dag_engine.dag_runs WHERE dag_name = 'cn_dag')" >/dev/null
other auto_recover expect_ok "dag_recover_runs" "CALL dag_engine.proc_auto_recover()"
expect_value "a run órfã continua RUNNING" "RUNNING" \
    "SELECT status FROM conduit.runs WHERE dag_name = 'cn_dag' AND run_date = '2024-07-02'"
other expect_value "diagnose: não é o nó de controle, e diz qual é" "false|$ME" \
    "SELECT (d->'node'->>'is_control_node') || '|' || (d->'node'->>'control_node') FROM conduit.diagnose('cn_dag') d"
other expect_match "diagnose em markdown cita o nó de controle" "nó de controle" \
    "SELECT conduit.diagnose('cn_dag', 'markdown')"

# ------------------------------------------------------------------------------
section "no nó de controle: tudo funciona"
auto_recover expect_ok "dag_recover_runs" "CALL dag_engine.proc_auto_recover()"
expect_value "a run órfã foi retomada" "SUCCESS" \
    "SELECT status FROM conduit.runs WHERE dag_name = 'cn_dag' AND run_date = '2024-07-02'"
expect_ok "deploy" "$(deploy_sql "$(spec cn_new '[{"task_name":"cn_new_a","call_fn":"t_cn.load"}]')")"
expect_ok "run agendada" "CALL dag_engine.proc_scheduled_run('cn_dag', '2024-07-03')"
expect_value "o job agendado cria a run" "SUCCESS" \
    "SELECT status FROM conduit.runs WHERE dag_name = 'cn_dag' AND run_date = '2024-07-03'"
expect_ok "check_alerts" "SELECT conduit.check_alerts()"
expect_value "set_layer e unset_layer" "1|1" \
    "SET client_min_messages = warning; SELECT conduit.set_layer('Gold', 't_cn.out') || '|' || conduit.unset_layer('t_cn.out')"
expect_ok "set_executor" "SELECT conduit.set_executor('cn_x', 'host=x')"
expect_true "unset_executor" "SELECT conduit.unset_executor('cn_x')"
expect_value "unset_remote" "f" "SELECT conduit.unset_remote('cn_r')"
expect_value "diagnose: é o nó de controle" "true|$ME" \
    "SELECT (d->'node'->>'is_control_node') || '|' || (d->'node'->>'control_node') FROM conduit.diagnose('cn_dag') d"

# ------------------------------------------------------------------------------
section "troca do nó de controle"
other expect_value "outro nó assume (set_control_node rodado lá)" "1" "SELECT conduit.set_control_node()"
expect_error "este nó passa a ser recusado" \
    "este nó não é o nó de controle \(system_identifier $ME\); execute conduit.deploy no nó de controle \(system_identifier 1\)" \
    "$(deploy_sql "$(spec cn_new '[{"task_name":"cn_new_a","call_fn":"t_cn.load"}]')")"
expect_value "unset_control_node remove a designação (de qualquer nó)" "true|false" \
    "SELECT conduit.unset_control_node() || '|' || conduit.unset_control_node()"
expect_error "unset_control_node não roda numa réplica" "execute conduit.unset_control_node no primário" \
    "SET dag_engine.test_as_replica = on; SELECT conduit.unset_control_node()"
other expect_ok "sem nó de controle, deploy volta a rodar em qualquer nó" \
    "$(deploy_sql "$(spec cn_new '[{"task_name":"cn_new_a","call_fn":"t_cn.load"}]')")"

sql "SELECT conduit.unset_control_node()" >/dev/null
reset_dags "${DAGS[@]}"
sql "DROP SCHEMA t_cn CASCADE" >/dev/null
finish
