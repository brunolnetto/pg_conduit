#!/bin/bash
# ==============================================================================
# Orquestração entre clusters (#79): {"trigger": "dag", "remote": "<nome>"} dispara um
# DAG noutra instalação do pg_conduit (aqui, outro banco do mesmo servidor; o job
# "clusters" do CI usa dois containers). O orquestrador espera a run remota, propaga a
# falha e guarda o vínculo (conduit.remote_runs); conduit.federated_runs reúne as runs
# dos clusters, e diagnose/mermaid mostram os filhos remotos.
# ==============================================================================
source "$(dirname "${BASH_SOURCE[0]}")/lib.sh"
PROJECT_ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
# shellcheck source=../scripts/expand_sql.sh
source "$PROJECT_ROOT/scripts/expand_sql.sh"

RDB=conduit_test_remote
PLAINDB=conduit_test_remote_plain
RQ="$PSQL -d $RDB"            # o último -d vale
dsn_for() { echo "replace(dag_engine.fn_worker_dsn(), 'dbname=' || current_database(), 'dbname=$1')"; }
remote() { $RQ -X -q -At -v ON_ERROR_STOP=1 -c "$1" 2>&1; }

DAGS=(rm_orq rm_orq_bad rm_orq_down rm_child)
reset_dags "${DAGS[@]}"
sql "SELECT conduit.unset_remote(name) FROM conduit.remotes WHERE name LIKE 'rm%'" >/dev/null 2>&1
for db in $RDB $PLAINDB; do
    sql "DROP DATABASE IF EXISTS $db WITH (FORCE)" >/dev/null
    sql "CREATE DATABASE $db" >/dev/null
done

# Cluster remoto: outra instalação do pg_conduit, com os DAGs filhos
if [[ "${INSTALL:-script}" == "extension" ]]; then
    $RQ -X -q -c "CREATE EXTENSION pg_conduit CASCADE" >/dev/null 2>&1
else
    expand_sql "$PROJECT_ROOT/pg_conduit.sql" | $RQ -X -q >/dev/null 2>&1
fi
$RQ -X -q -v ON_ERROR_STOP=1 >/dev/null 2>&1 <<'SQL'
CREATE SCHEMA t_rm;
CREATE PROCEDURE t_rm.ok(p DATE) LANGUAGE plpgsql AS $$ BEGIN NULL; END $$;
CREATE PROCEDURE t_rm.boom(p DATE) LANGUAGE plpgsql AS $$ BEGIN RAISE EXCEPTION 'boom no cluster remoto'; END $$;
CALL conduit.deploy('{"name": "rm_child", "tasks": [{"task_name": "rc_a", "call_fn": "t_rm.ok"}]}');
CALL conduit.deploy('{"name": "rm_bad", "tasks": [{"task_name": "rb_a", "call_fn": "t_rm.boom"}]}');
SQL

# ------------------------------------------------------------------------------
section "registro de remotos"
expect_ok "set_remote" "SELECT conduit.set_remote('rm1', $(dsn_for $RDB))"
expect_value "conduit.remotes lista o remoto" "rm1" "SELECT string_agg(name, ',') FROM conduit.remotes WHERE name LIKE 'rm%'"
expect_error "nome inválido" "nome de remoto inválido" "SELECT conduit.set_remote('Rm:1', 'host=x')"
expect_error "banco sem pg_conduit" 'remoto "rm_plain" não tem o pg_conduit' \
    "SELECT conduit.set_remote('rm_plain', $(dsn_for $PLAINDB))"
expect_error "remoto inacessível" 'remoto "rm_x" inacessível' \
    "SELECT conduit.set_remote('rm_x', 'host=/nao/existe port=1 dbname=x connect_timeout=2')"
expect_error "réplica: set_remote vai para o primário" "execute conduit.set_remote no primário" \
    "SET dag_engine.test_as_replica = on; SELECT conduit.set_remote('rm_r', 'host=x')"

# ------------------------------------------------------------------------------
section "validação no deploy"
expect_error "remoto não registrado" 'remoto "rm_nada" .*não está registrado' \
    "$(deploy_sql "$(spec rm_x '[{"task_name":"g","trigger":"rm_child","remote":"rm_nada"}]')")"
expect_error "DAG que não existe no remoto" 'DAG "rm_nao_existe" não existe no remoto "rm1"' \
    "$(deploy_sql "$(spec rm_x '[{"task_name":"g","trigger":"rm_nao_existe","remote":"rm1"}]')")"
expect_error '"remote" só com "trigger"' '"remote" só vale com "trigger"' \
    "$(deploy_sql "$(spec rm_x '[{"task_name":"g","call_fn":"t.ok","remote":"rm1"}]')")"

# Um DAG local com o mesmo nome do remoto não pode ser confundido com ele
deploy "$(spec rm_child '[{"task_name":"rm_local_a","call_fn":"t.ok"}]')"
deploy "$(spec rm_orq '[{"task_name":"rm_start","call_fn":"t.ok"},
    {"task_name":"rm_go","trigger":"rm_child","remote":"rm1","dependencies":["rm_start"]}]')"
expect_value "a família do orquestrador não inclui o DAG local de mesmo nome" "rm_orq" \
    "SELECT string_agg(dag_name, ',') FROM dag_engine.fn_dag_family('rm_orq')"

# ------------------------------------------------------------------------------
section "trigger remoto"
expect_ok "run do orquestrador" "CALL conduit.run('rm_orq', '2024-09-01')"
expect_value "a run filha rodou no remoto" "SUCCESS" \
    "SELECT * FROM dblink($(dsn_for $RDB), 'SELECT status FROM conduit.runs WHERE dag_name = ''rm_child'' AND run_date = ''2024-09-01''') AS r(s TEXT)"
expect_value "o DAG local de mesmo nome não rodou" "0" \
    "SELECT count(*) FROM conduit.runs WHERE dag_name = 'rm_child'"
REMOTE_RUN=$(remote "SELECT run_id FROM conduit.runs WHERE dag_name = 'rm_child' AND run_date = '2024-09-01'")
REMOTE_SRC=$(remote "SELECT trigger_source FROM dag_engine.dag_runs WHERE dag_name = 'rm_child' AND run_date = '2024-09-01'")
expect_value "a run remota grava trigger_source = orchestrator (#91)" "orchestrator" "SELECT '${REMOTE_SRC//\'/}'"
expect_value "conduit.remote_runs liga a task à run remota" "rm_go|rm1|rm_child|2024-09-01|SUCCESS|$REMOTE_RUN" \
    "SELECT concat_ws('|', task_name, remote, dag_name, run_date, status, remote_run_id)
     FROM conduit.remote_runs WHERE parent_dag_name = 'rm_orq'"
expect_ok "clear_run e run de novo" "CALL conduit.clear_run('rm_orq', '2024-09-01')"
expect_ok "run" "CALL conduit.run('rm_orq', '2024-09-01')"
expect_value "a run remota em SUCCESS é reaproveitada" "$REMOTE_RUN" \
    "SELECT remote_run_id FROM conduit.remote_runs WHERE parent_dag_name = 'rm_orq'"

deploy "$(spec rm_orq_bad '[{"task_name":"rm_go_bad","trigger":"rm_bad","remote":"rm1"},
    {"task_name":"rm_after","call_fn":"t.ok","dependencies":["rm_go_bad"]}]')"
expect_error "falha no remoto falha o orquestrador" "terminou com status FAILED" "CALL conduit.run('rm_orq_bad', '2024-09-01')"
expect_match "o erro remoto chega ao orquestrador" 'rm_go_bad: .*rm_bad.*rm1.*boom no cluster remoto' \
    "SELECT first_error FROM conduit.runs WHERE dag_name = 'rm_orq_bad'"
expect_value "a falha também fica em remote_runs, com a run remota" "FAILED|true" \
    "SELECT status || '|' || (remote_run_id IS NOT NULL) FROM conduit.remote_runs WHERE parent_dag_name = 'rm_orq_bad'"

# ------------------------------------------------------------------------------
section "observabilidade federada"
expect_value "federated_runs: as runs dos dois clusters" "local|rm_orq|SUCCESS,rm1|rm_bad|FAILED,rm1|rm_child|SUCCESS" \
    "SELECT string_agg(concat_ws('|', cluster, dag_name, status), ',' ORDER BY cluster, dag_name)
     FROM conduit.federated_runs WHERE run_date = '2024-09-01' AND dag_name IN ('rm_orq', 'rm_child', 'rm_bad')"
expect_value "diagnose do orquestrador: os DAGs remotos disparados" "rm1|rm_child|SUCCESS|rm_child" \
    "SELECT concat_ws('|', e->>'remote', e->>'dag_name', e->>'status', e->'diagnose'->'dag'->>'dag_name')
     FROM jsonb_array_elements(conduit.diagnose('rm_orq')->'remote_dags') e"
expect_match "Mermaid mostra o DAG remoto" 'rm1:rm_child' "SELECT conduit.mermaid('rm_orq')"

# ------------------------------------------------------------------------------
section "remoto fora do ar"
expect_ok "registro" "SELECT conduit.set_remote('rm_down', $(dsn_for $RDB))"
deploy "$(spec rm_orq_down '[{"task_name":"rm_go_down","trigger":"rm_child","remote":"rm_down"}]')"
sql "UPDATE dag_engine.remotes SET dsn = 'host=/nao/existe port=1 dbname=x connect_timeout=2' WHERE name = 'rm_down'" >/dev/null
expect_error "a run falha" "terminou com status FAILED" "CALL conduit.run('rm_orq_down', '2024-09-02')"
expect_match "com erro claro" 'remoto "rm_down" inacessível' \
    "SELECT first_error FROM conduit.runs WHERE dag_name = 'rm_orq_down'"
expect_value "federated_runs mostra o remoto inacessível" "UNREACHABLE" \
    "SELECT status FROM conduit.federated_runs WHERE cluster = 'rm_down'"

# ------------------------------------------------------------------------------
section "remoção"
expect_error "unset_remote recusa remoto em uso" 'remoto "rm1" está em uso' "SELECT conduit.unset_remote('rm1')"
reset_dags "${DAGS[@]}"
expect_value "unset_remote" "true,true" "SELECT string_agg(conduit.unset_remote(name)::TEXT, ',') FROM conduit.remotes WHERE name LIKE 'rm%'"
for db in $RDB $PLAINDB; do sql "DROP DATABASE IF EXISTS $db WITH (FORCE)" >/dev/null; done
finish
