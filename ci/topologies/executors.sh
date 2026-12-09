#!/bin/bash
# ==============================================================================
# Topologia de executores remotos (#77): coordenador + executor em containers
# separados. O pg_conduit é instalado só no coordenador; o executor é um PostgreSQL
# comum, com as rotinas das tasks. Confere:
#   - a task com "executor" roda no outro servidor (inet_server_addr de lá) e o estado
#     (status, volume, worker) fica no coordenador
#   - install_executor: conduit.run_date, conduit.in_chunk e conduit.report_rows no
#     executor; chunking hash cobre cada linha exatamente uma vez
#   - linhagem lida no catálogo do executor
#   - aridade sem call_args, conduit.prev_run_date e data contract no executor (#88)
#   - failover do coordenador no meio de uma task remota longa (#88): recover_runs
#     cancela a consulta antiga no executor antes de reenviar a task
#   - executor fora do ar: a run falha com erro claro; de volta, a run refeita passa
# Requer docker e psql no host.   PG_IMAGE=postgres:16 ./ci/topologies/executors.sh
# ==============================================================================
set -euo pipefail
cd "$(dirname "$0")/../.."
IMG=${PG_IMAGE:-postgres:16}
NET=conduit_exec; CO=conduit_exec_coord; EX=conduit_exec_worker
export PGPASSWORD=conduit
P="psql -h localhost -p 5436 -U postgres -d postgres -X -v ON_ERROR_STOP=1"
Q="psql -h localhost -p 5436 -U postgres -d postgres -X -At"
XQ() { docker exec -i $EX psql -U postgres -d postgres -X -At "$@"; }

cleanup() { docker rm -f $CO $EX >/dev/null 2>&1 || true; docker network rm $NET >/dev/null 2>&1 || true; }
trap cleanup EXIT
cleanup
fails=0
check_eq() {
    if [[ "$3" == "$2" ]]; then echo "  ✅ $1"; else echo "  ❌ $1"; echo "     esperado: $2"; echo "     obtido:   $3"; fails=$((fails+1)); fi
}
check_match() {
    if [[ "$3" =~ $2 ]]; then echo "  ✅ $1"; else echo "  ❌ $1"; echo "     esperado (regex): $2"; echo "     obtido:   $3"; fails=$((fails+1)); fi
}

docker network create $NET >/dev/null
docker run -d --name $EX --network $NET -e POSTGRES_PASSWORD=conduit -e POSTGRES_HOST_AUTH_METHOD=trust $IMG >/dev/null
docker run -d --name $CO --network $NET -p 5436:5432 -e POSTGRES_PASSWORD=conduit -e POSTGRES_HOST_AUTH_METHOD=trust $IMG >/dev/null
for c in $CO $EX; do
    for _ in $(seq 1 60); do docker exec $c pg_isready -U postgres -q 2>/dev/null && break; sleep 2; done
done
for _ in $(seq 1 30); do $Q -c "SELECT 1" >/dev/null 2>&1 && XQ -c "SELECT 1" >/dev/null 2>&1 && break; sleep 2; done
EX_IP=$(docker inspect -f "{{(index .NetworkSettings.Networks \"$NET\").IPAddress}}" $EX)

echo "▶ pg_conduit no coordenador; o executor só tem as rotinas"
source scripts/expand_sql.sh
expand_sql pg_conduit.sql | $P -q >/dev/null 2>&1 || { expand_sql pg_conduit.sql | $P -q 2>&1 | grep -m3 ERROR; exit 1; }
XQ -q -v ON_ERROR_STOP=1 >/dev/null <<'SQL'
CREATE SCHEMA ex;
CREATE TABLE ex.src (id INT);
INSERT INTO ex.src SELECT generate_series(1, 1000);
CREATE TABLE ex.out (d DATE, addr TEXT, n INT);
CREATE TABLE ex.part (id INT, d DATE);
CREATE PROCEDURE ex.load(p DATE) LANGUAGE plpgsql AS $$
DECLARE v_n INT;
BEGIN
    DELETE FROM ex.out WHERE d = p;
    INSERT INTO ex.out SELECT p, host(inet_server_addr()), count(*) FROM ex.src;
    GET DIAGNOSTICS v_n = ROW_COUNT;
    PERFORM conduit.report_rows(v_n);
END $$;
CREATE PROCEDURE ex.split(p DATE) LANGUAGE plpgsql AS $$
BEGIN
    DELETE FROM ex.part WHERE d = conduit.run_date() AND conduit.in_chunk(id);
    INSERT INTO ex.part SELECT id, conduit.run_date() FROM ex.src WHERE conduit.in_chunk(id);
END $$;
CREATE FUNCTION ex.total(p DATE) RETURNS BIGINT LANGUAGE sql AS $$ SELECT count(*) FROM ex.part WHERE d = p $$;
SQL
$P -q >/dev/null <<SQL
CREATE SCHEMA co;
CREATE PROCEDURE co.ok(p DATE) LANGUAGE plpgsql AS \$\$ BEGIN NULL; END \$\$;
SELECT conduit.set_executor('ex1', 'host=$EX port=5432 dbname=postgres user=postgres connect_timeout=3');
SQL
check_match "install_executor instala o helper e as funções de contexto" 'conduit_executor.run_task instalada, com as funções de contexto' \
    "$($Q -c "SELECT conduit.install_executor('ex1')")"
check_eq "o executor não tem o pg_conduit (só o helper)" "f|t" \
    "$(XQ -c "SELECT to_regnamespace('dag_engine') IS NOT NULL, to_regprocedure('conduit.run_date()') IS NOT NULL")"

echo "▶ DAG com tasks no executor"
$P -q >/dev/null 2>&1 <<'SQL'
CALL conduit.deploy('{"name": "ex_dag", "tasks": [
  {"task_name": "start", "call_fn": "co.ok"},
  {"task_name": "load",  "call_fn": "ex.load",  "executor": "ex1", "dependencies": ["start"]},
  {"task_name": "split", "call_fn": "ex.split", "executor": "ex1", "dependencies": ["load"],
   "chunk_config": {"method": "hash", "buckets": 4}},
  {"task_name": "total", "call_fn": "ex.total", "executor": "ex1", "dependencies": ["split"]}]}');
SQL
check_eq "deploy" "1" "$($Q -c "SELECT count(*) FROM conduit.dags WHERE dag_name = 'ex_dag'")"
$P -q -c "CALL conduit.run('ex_dag', '2024-09-01')" >/dev/null 2>&1 || true
check_eq "run em SUCCESS" "SUCCESS" "$($Q -c "SELECT status FROM conduit.runs WHERE dag_name = 'ex_dag'")"
check_eq "a rotina rodou no servidor do executor" "2024-09-01|$EX_IP|1000" "$(XQ -c "SELECT d || '|' || addr || '|' || n FROM ex.out")"
check_eq "volume no coordenador: report_rows (load) e retorno da função (total)" "load:1|total:1000" \
    "$($Q -c "SELECT string_agg(task_name || ':' || rows_processed, '|' ORDER BY task_name)
              FROM conduit.run_status('ex_dag', '2024-09-01') WHERE task_name IN ('load', 'total')")"
check_eq "chunks hash no executor: cada linha uma vez" "1000|1000" \
    "$(XQ -c "SELECT count(*) || '|' || count(DISTINCT id) FROM ex.part WHERE d = '2024-09-01'")"
check_match "o worker é a conexão do pool no executor" '^dag_pool_[0-9]+_[0-9]+@ex1$' \
    "$($Q -c "SELECT worker FROM conduit.run_status('ex_dag', '2024-09-01') WHERE task_name = 'load'")"
check_eq "a tabela do executor não existe no coordenador" "" "$($Q -c "SELECT to_regclass('ex.out')")"

echo "▶ linhagem lida no catálogo do executor"
check_eq "fn_table_lineage de ex1:ex.load (DELETE FROM também é leitura)" "READ|ex1:ex|out,READ|ex1:ex|src,WRITE|ex1:ex|out" \
    "$($Q -c "SELECT string_agg(direction || '|' || table_schema || '|' || table_name, ',' ORDER BY direction, table_name)
              FROM dag_engine.fn_table_lineage('ex1:ex.load') WHERE table_name IN ('src', 'out')")"

echo "▶ contexto, aridade e data contract no executor (#88)"
XQ -q -v ON_ERROR_STOP=1 >/dev/null <<'SQL'
CREATE TABLE ex.ctx (d DATE, prev DATE, check_interval TEXT, keepalives_idle TEXT);
CREATE PROCEDURE ex.ctx_task(p DATE) LANGUAGE plpgsql AS $$
BEGIN
    DELETE FROM ex.ctx WHERE d = p;
    INSERT INTO ex.ctx VALUES (p, conduit.prev_run_date(), current_setting('client_connection_check_interval'),
                               current_setting('tcp_keepalives_idle'));
END $$;
CREATE PROCEDURE ex.noargs() LANGUAGE sql AS $$ SELECT 1 $$;
SQL
$P -q >/dev/null 2>&1 <<'SQL'
CALL conduit.deploy('{"name": "ex_ctx", "schedule": "0 3 1 1 1-5", "tasks": [
  {"task_name": "ctx",  "call_fn": "ex.ctx_task", "executor": "ex1"},
  {"task_name": "noop", "call_fn": "ex.noargs",   "executor": "ex1", "dependencies": ["ctx"]}],
  "contracts": [{"table": "ex1:ex.ctx", "partition": "d", "rows": {"min": 1},
                 "columns": {"prev": {"type": "date", "not_null": true}}}]}');
SQL
check_eq "aridade lida no executor: [\"\$1\"] e [] sem call_args" 'ctx:["$1"]|noop:[]' \
    "$($Q -c "SELECT string_agg(task_name || ':' || call_args::TEXT, '|' ORDER BY task_name)
              FROM dag_engine.tasks WHERE dag_name = 'ex_ctx' AND task_name IN ('ctx', 'noop')")"
$P -q -c "CALL conduit.run('ex_ctx', '2024-09-09')" >/dev/null 2>&1 || true
check_eq "run em SUCCESS" "SUCCESS" "$($Q -c "SELECT status FROM conduit.runs WHERE dag_name = 'ex_ctx'")"
check_eq "prev_run_date() no executor: a sexta antes da segunda; opções da conexão do pool" "2024-09-06|10s|60" \
    "$(XQ -c "SELECT prev || '|' || check_interval || '|' || keepalives_idle FROM ex.ctx WHERE d = '2024-09-09'")"
check_eq "o contrato de ex1:ex.ctx foi conferido no executor" "not_null:PASS|rows:PASS|type:PASS" \
    "$($Q -c "SELECT string_agg(check_name || ':' || status, '|' ORDER BY check_name)
              FROM conduit.contract_results WHERE dag_name = 'ex_ctx'")"

echo "▶ failover do coordenador no meio de uma task remota longa (#88)"
# Sem as opções da conexão, o backend órfão só para com o cancelamento de recover_runs
$P -q -c "ALTER DATABASE postgres SET dag_engine.executor_conn_options = ''" >/dev/null
XQ -q -v ON_ERROR_STOP=1 >/dev/null <<'SQL'
CREATE TABLE ex.slow_log (d DATE);
CREATE SEQUENCE ex.slow_tries;
-- 1ª tentativa: dorme segurando o lock; a reenviada só começa depois que a antiga para
CREATE PROCEDURE ex.slow(p DATE) LANGUAGE plpgsql AS $$
BEGIN
    PERFORM pg_advisory_xact_lock(8842);
    IF nextval('ex.slow_tries') = 1 THEN PERFORM pg_sleep(300); END IF;
    INSERT INTO ex.slow_log VALUES (p);
END $$;
SQL
$P -q >/dev/null 2>&1 <<'SQL'
CALL conduit.deploy('{"name": "ex_slow", "tasks": [{"task_name": "slow", "call_fn": "ex.slow", "executor": "ex1"}]}');
SQL
$P -q -c "CALL conduit.run('ex_slow', '2024-09-10')" >/dev/null 2>&1 &
BG=$!
PID=""
for _ in $(seq 1 100); do
    PID=$($Q -c "SELECT remote_pid FROM dag_engine.async_workers WHERE task_name = 'slow' AND executor = 'ex1'" 2>/dev/null || true)
    [[ -n "$PID" && "$(XQ -c "SELECT count(*) FROM pg_stat_activity WHERE pid = $PID AND query LIKE '%ex.slow%'")" == "1" ]] && break
    sleep 0.2
done
check_match "async_workers guarda o pid do backend no executor" '^[0-9]+$' "$PID"
docker restart $CO >/dev/null     # a queda do coordenador (desligamento rápido)
wait "$BG" 2>/dev/null || true
for _ in $(seq 1 60); do $Q -c "SELECT 1" >/dev/null 2>&1 && break; sleep 1; done
check_eq "o coordenador caiu, mas a consulta antiga segue no executor" "active" \
    "$(XQ -c "SELECT state FROM pg_stat_activity WHERE pid = ${PID:-0}")"
t0=$SECONDS
$P -q -c "CALL conduit.recover_runs()" >/dev/null 2>&1 || true
check_eq "recover_runs: a run retomada termina SUCCESS, com a task na tentativa 2" "SUCCESS|2" \
    "$($Q -c "SELECT r.status || '|' || ti.attempt FROM conduit.runs r
              JOIN dag_engine.task_instances ti USING (run_id) WHERE r.dag_name = 'ex_slow'")"
if (( SECONDS - t0 < 60 )); then echo "  ✅ a tentativa reenviada não esperou a antiga ($((SECONDS - t0)) s)"
else echo "  ❌ a tentativa reenviada esperou a antiga ($((SECONDS - t0)) s)"; fails=$((fails+1)); fi
check_eq "a consulta antiga foi cancelada no executor (pg_stat_activity)" "0" \
    "$(XQ -c "SELECT count(*) FROM pg_stat_activity WHERE pid = ${PID:-0}")"
check_eq "a task rodou até o fim uma vez só" "1" "$(XQ -c "SELECT count(*) FROM ex.slow_log")"
check_eq "o alerta FAILOVER_RECOVERY lista o backend cancelado" "ex1|slow|${PID:-0}|cancelled" \
    "$($Q -c "SELECT c->>'executor' || '|' || (c->>'task_name') || '|' || (c->>'pid') || '|' || (c->>'result')
              FROM dag_engine.alert_log a, jsonb_array_elements(a.payload->'cancelled_remote') c
              WHERE a.dag_name = 'ex_slow' AND a.alert_type = 'FAILOVER_RECOVERY'")"
$P -q -c "ALTER DATABASE postgres RESET dag_engine.executor_conn_options" >/dev/null

echo "▶ executor fora do ar"
docker stop $EX >/dev/null
out=$($P -c "CALL conduit.run('ex_dag', '2024-09-02')" 2>&1 || true)
check_match "a run falha" 'terminou com status FAILED' "$out"
check_match "com erro claro na task remota" '^FAILED\|executor "ex1" indisponível' \
    "$($Q -c "SELECT status || '|' || error FROM conduit.run_status('ex_dag', '2024-09-02') WHERE task_name = 'load'")"
docker start $EX >/dev/null
for _ in $(seq 1 60); do docker exec $EX pg_isready -U postgres -q 2>/dev/null && break; sleep 1; done
sleep 2
$P -q -c "CALL conduit.clear_run('ex_dag', '2024-09-02')" >/dev/null 2>&1
$P -q -c "CALL conduit.run('ex_dag', '2024-09-02')" >/dev/null 2>&1 || true
check_eq "de volta, a run refeita passa" "SUCCESS" \
    "$($Q -c "SELECT status FROM conduit.runs WHERE dag_name = 'ex_dag' AND run_date = '2024-09-02'")"

echo
if (( fails > 0 )); then echo "❌ $fails falha(s) na topologia de executores"; exit 1; fi
echo "✅ topologia de executores: tudo certo"
