#!/bin/bash
# ==============================================================================
# Topologia multi-primário (#104, parte da #76): dois nós Spock (pgEdge) com
# replicação lógica bidirecional, pg_conduit nos dois. Confere:
#   - deploy no nó que não é o de controle é recusado; no de controle, replica
#   - IDs intercalados (conduit.configure_node): runs dos dois nós não colidem e
#     aparecem nos dois
#   - o mesmo DAG e a mesma data disparados nos dois nós ao mesmo tempo: uma run só
#     termina SUCCESS, a outra é recusada antes de despachar; vence a reivindicação de
#     menor (claimed_at, system_identifier), nos dois nós, sem conflito de replicação
#   - tasks que falham nos dois nós: a classificação de erro (dim_error_class, fora da
#     publicação, mesma semente nos dois) funciona sem conflito
#   - um job do pg_cron registrado nos dois nós roda uma vez só (no nó de controle)
#   - nenhum erro de aplicação nem conflito na replicação; as assinaturas seguem ativas
#
# Imagem: ghcr.io/pgedge/pgedge-postgres (pgEdge Enterprise Postgres, pública, sem
# login), variante "standard" (traz dblink e pg_cron; a "minimal" não traz), com a
# versão fixada: PostgreSQL 16.16 + Spock 5.0.15.
#
# Nomes de container e portas configuráveis, para rodar ao lado de outras topologias:
#   MM_PREFIX=conduit_mm MM_PORT_A=5441 MM_PORT_B=5442 ./ci/topologies/multimaster.sh
# Requer docker e psql no host.
# ==============================================================================
set -euo pipefail
cd "$(dirname "$0")/../.."
IMG=${SPOCK_IMAGE:-ghcr.io/pgedge/pgedge-postgres:16.16-spock5.0.15-standard-1}
PFX=${MM_PREFIX:-conduit_mm}
PORT_A=${MM_PORT_A:-5441}; PORT_B=${MM_PORT_B:-5442}
NET=${PFX}_net; NA=${PFX}_a; NB=${PFX}_b
export PGPASSWORD=conduit
# A instalação idempotente do motor emite NOTICEs esperados num banco novo
export PGOPTIONS='-c client_min_messages=warning'
A="psql -h localhost -p $PORT_A -U conduit -d conduit -X -v ON_ERROR_STOP=1"
B="psql -h localhost -p $PORT_B -U conduit -d conduit -X -v ON_ERROR_STOP=1"
QA="$A -At"; QB="$B -At"

cleanup() { docker rm -f "$NA" "$NB" >/dev/null 2>&1 || true; docker network rm "$NET" >/dev/null 2>&1 || true; }
trap cleanup EXIT
cleanup
fails=0
check_eq() {  # check_eq <nome> <esperado> <obtido>
    if [[ "$3" == "$2" ]]; then echo "  ✅ $1"; else echo "  ❌ $1"; echo "     esperado: $2"; echo "     obtido:   $3"; fails=$((fails+1)); fi
}
check_match() {
    if [[ "$3" =~ $2 ]]; then echo "  ✅ $1"; else echo "  ❌ $1"; echo "     esperado (regex): $2"; echo "     obtido:   $3"; fails=$((fails+1)); fi
}
# wait_for <psql> <consulta> <esperado>: espera a replicação (até 30 s)
wait_for() {
    for _ in $(seq 1 60); do [[ "$($1 -c "$2" 2>/dev/null)" == "$3" ]] && return 0; sleep 0.5; done
    return 0
}

echo "▶ dois nós Spock"
docker network create "$NET" >/dev/null
# output_plugin_libraries: o PostgreSQL do pgEdge só aceita os plugins de saída listados
for n in "$NA:$PORT_A" "$NB:$PORT_B"; do
    docker run -d --name "${n%%:*}" --hostname "${n%%:*}" --network "$NET" -p "${n##*:}:5432" \
        -e POSTGRES_USER=conduit -e POSTGRES_PASSWORD=conduit -e POSTGRES_DB=conduit \
        -e POSTGRES_HOST_AUTH_METHOD=trust "$IMG" postgres \
        -c "listen_addresses=*" -c shared_preload_libraries=spock,pg_cron -c cron.database_name=conduit \
        -c wal_level=logical -c track_commit_timestamp=on -c output_plugin_libraries=pgoutput,spock_output \
        -c max_worker_processes=32 -c max_replication_slots=10 -c max_wal_senders=10 \
        -c spock.save_resolutions=on >/dev/null
done
for Q in "$QA" "$QB"; do
    for _ in $(seq 1 90); do $Q -c "SELECT 1" >/dev/null 2>&1 && break; sleep 2; done
done

echo "▶ pg_conduit nos dois nós, antes da replicação (a mesma semente nos dois)"
source scripts/expand_sql.sh
for Q in "$A" "$B"; do
    expand_sql pg_conduit.sql | $Q -q >/dev/null 2>&1 || { expand_sql pg_conduit.sql | $Q -q 2>&1 | grep -m3 ERROR; exit 1; }
done

echo "▶ replicação bidirecional: conjunto 'conduit' (o estado do motor), sem as tabelas locais"
# Locais de cada nó: a configuração do nó, a semente de referência e as tabelas de
# execução (instâncias de task, transições, workers e os snapshots Bronze delas)
LOCAL="'dag_engine.node_config', 'dag_engine.state_storage', 'dag_medallion.dim_error_class',
       'dag_engine.task_instances', 'dag_engine.state_transitions', 'dag_engine.async_workers',
       'dag_medallion.brnz_task_instances_snap', 'dag_medallion.brnz_state_transitions_snap'"
for n in "a:$NA" "b:$NB"; do
    if [[ ${n%%:*} == a ]]; then Q=$QA; else Q=$QB; fi
    $Q >/dev/null <<SQL
CREATE EXTENSION IF NOT EXISTS spock;
SELECT spock.node_create('n_${n%%:*}', 'host=${n##*:} port=5432 dbname=conduit user=conduit');
SELECT spock.repset_create('conduit');
SELECT spock.repset_add_all_tables('conduit', ARRAY['dag_engine', 'dag_medallion', 'dag_semantic']);
SELECT spock.repset_remove_table('conduit', t::REGCLASS) FROM unnest(ARRAY[$LOCAL]) t;
SQL
done
$QA -c "SELECT spock.sub_create('sub_a_b', 'host=$NB port=5432 dbname=conduit user=conduit', ARRAY['conduit'])" >/dev/null
$QB -c "SELECT spock.sub_create('sub_b_a', 'host=$NA port=5432 dbname=conduit user=conduit', ARRAY['conduit'])" >/dev/null
SUBS="SELECT string_agg(status, ',') FROM spock.sub_show_status()"
wait_for "$QA" "$SUBS" replicating; wait_for "$QB" "$SUBS" replicating
check_eq "assinaturas ativas (A ← B, B ← A)" "replicating|replicating" "$($QA -c "$SUBS")|$($QB -c "$SUBS")"
check_eq "tabelas locais fora do conjunto" "0" \
    "$($QA -c "SELECT count(*) FROM spock.tables WHERE set_name = 'conduit' AND (nspname || '.' || relname) IN ($LOCAL)")"

echo "▶ configure_node em cada nó, set_control_node em A"
$QA -c "SELECT count(*) FROM conduit.configure_node(0, 2)" >/dev/null
$QB -c "SELECT count(*) FROM conduit.configure_node(1, 2)" >/dev/null
CTRL=$($QA -c "SELECT conduit.set_control_node()")
wait_for "$QB" "SELECT count(*) FROM conduit.control_node" 1
check_eq "B vê A como nó de controle" "$CTRL|false" \
    "$($QB -c "SELECT system_identifier || '|' || is_this_node FROM conduit.control_node")"

for Q in "$A" "$B"; do
    $Q -q >/dev/null <<'SQL'
CREATE SCHEMA mm;
CREATE TABLE mm.out (d DATE, ts TIMESTAMP DEFAULT clock_timestamp());
CREATE PROCEDURE mm.load(p DATE) LANGUAGE sql AS $$ INSERT INTO mm.out (d) VALUES (p) $$;
CREATE PROCEDURE mm.boom(p DATE) LANGUAGE plpgsql AS $$ BEGIN RAISE EXCEPTION 'falha proposital em %', p; END $$;
SQL
done
DEPLOY="CALL conduit.deploy('{\"name\": \"mm_dag\", \"tasks\": [{\"task_name\": \"load\", \"call_fn\": \"mm.load\"}]}')"

echo "▶ deploy: recusado fora do nó de controle, replicado a partir dele"
check_match "deploy em B é recusado" "este nó não é o nó de controle" "$($QB -c "$DEPLOY" 2>&1 || true)"
$QA -c "$DEPLOY" >/dev/null
$QA -c "CALL conduit.deploy('{\"name\": \"mm_boom\", \"tasks\": [{\"task_name\": \"boom\", \"call_fn\": \"mm.boom\"}]}')" >/dev/null
DAGS="SELECT string_agg(dag_name || ':' || version_id, ',' ORDER BY dag_name) FROM conduit.dags"
wait_for "$QB" "$DAGS" "$($QA -c "$DAGS")"
check_eq "o deploy de A chegou a B" "$($QA -c "$DAGS")" "$($QB -c "$DAGS")"
check_eq "B tem as tasks" "1" "$($QB -c "SELECT count(*) FROM dag_engine.tasks WHERE dag_name = 'mm_dag'")"

echo "▶ IDs intercalados: runs nos dois nós, sem colisão"
$QA -c "CALL conduit.run('mm_dag', '2024-06-01')" >/dev/null
$QB -c "CALL conduit.run('mm_dag', '2024-06-02')" >/dev/null
RUNS="SELECT string_agg(run_date || ':' || run_id % 2 || ':' || status, ',' ORDER BY run_date) FROM dag_engine.dag_runs WHERE dag_name = 'mm_dag'"
EXP="2024-06-01:0:SUCCESS,2024-06-02:1:SUCCESS"
wait_for "$QA" "$RUNS" "$EXP"; wait_for "$QB" "$RUNS" "$EXP"
check_eq "A vê as duas runs (run_id par em A, ímpar em B)" "$EXP" "$($QA -c "$RUNS")"
check_eq "B vê as duas runs" "$EXP" "$($QB -c "$RUNS")"
MED="SELECT (SELECT count(*) FROM dag_medallion.dim_run d JOIN dag_engine.dag_runs r USING (run_id) WHERE r.dag_name = 'mm_dag')
     || '|' || (SELECT count(*) FROM dag_medallion.fato_task_exec f JOIN dag_engine.dag_runs r USING (run_id) WHERE r.dag_name = 'mm_dag')"
wait_for "$QA" "$MED" "2|2"; wait_for "$QB" "$MED" "2|2"
check_eq "o Medallion das runs dos dois nós chega aos dois" "2|2|2|2" "$($QA -c "$MED")|$($QB -c "$MED")"
check_eq "as instâncias de task ficam no nó dono" "1|1" \
    "$($QA -c "SELECT count(*) FROM dag_engine.task_instances")|$($QB -c "SELECT count(*) FROM dag_engine.task_instances")"

echo "▶ a mesma data nos dois nós ao mesmo tempo"
# Para o desempate acontecer de fato, a replicação fica parada enquanto os dois nós
# reivindicam a data e volta dentro da janela de assentamento (8 s): cada nó passa a
# ver a reivindicação do outro ao lado da sua.
$QA -c "SELECT spock.sub_disable('sub_a_b', true)" >/dev/null
$QB -c "SELECT spock.sub_disable('sub_b_a', true)" >/dev/null
OUT=$(mktemp -d)
PGOPTIONS="$PGOPTIONS -c dag_engine.claim_settle=8s" $QA -c "CALL conduit.run('mm_dag', '2024-06-10')" >"$OUT/a" 2>&1 &
PA=$!
PGOPTIONS="$PGOPTIONS -c dag_engine.claim_settle=8s" $QB -c "CALL conduit.run('mm_dag', '2024-06-10')" >"$OUT/b" 2>&1 &
PB=$!
CLAIMS="SELECT count(*) FROM dag_engine.run_claims WHERE dag_name = 'mm_dag' AND run_date = '2024-06-10'"
wait_for "$QA" "$CLAIMS" 1; wait_for "$QB" "$CLAIMS" 1
$QA -c "SELECT spock.sub_enable('sub_a_b', true)" >/dev/null
$QB -c "SELECT spock.sub_enable('sub_b_a', true)" >/dev/null
wait $PA || true; wait $PB || true
check_eq "as duas reivindicações chegaram aos dois nós" "2|2" "$($QA -c "$CLAIMS")|$($QB -c "$CLAIMS")"
W=$($QA -c "SELECT system_identifier FROM dag_engine.run_claims WHERE dag_name = 'mm_dag' AND run_date = '2024-06-10'
            ORDER BY claimed_at, system_identifier LIMIT 1")
OWNER="SELECT system_identifier FROM conduit.run_claims WHERE dag_name = 'mm_dag' AND run_date = '2024-06-10'"
check_eq "os dois nós dão a data à menor (claimed_at, system_identifier)" "$W|$W" "$($QA -c "$OWNER")|$($QB -c "$OWNER")"
if [[ "$W" == "$CTRL" ]]; then LOSER="$OUT/b"; else LOSER="$OUT/a"; fi
check_match "o outro nó desiste antes de criar a run" "a run de mm_dag em 2024-06-10 pertence ao nó $W" "$(cat "$LOSER")"
ONE="SELECT string_agg(status || ':' || coordinator_system_identifier, ',') FROM dag_engine.dag_runs WHERE dag_name = 'mm_dag' AND run_date = '2024-06-10'"
wait_for "$QA" "$ONE" "SUCCESS:$W"; wait_for "$QB" "$ONE" "SUCCESS:$W"
check_eq "uma run só, SUCCESS, do vencedor (vista em A e em B)" "SUCCESS:$W|SUCCESS:$W" "$($QA -c "$ONE")|$($QB -c "$ONE")"
check_eq "a task rodou uma vez" "1" \
    "$(( $($QA -c "SELECT count(*) FROM mm.out WHERE d = '2024-06-10'") + $($QB -c "SELECT count(*) FROM mm.out WHERE d = '2024-06-10'") ))"
rm -rf "$OUT"

echo "▶ classificação de erro nos dois nós (dim_error_class fora da publicação)"
$QA -c "CALL conduit.run('mm_boom', '2024-06-01')" >/dev/null 2>&1 || true
$QB -c "CALL conduit.run('mm_boom', '2024-06-02')" >/dev/null 2>&1 || true
ERRS="SELECT string_agg(r.run_date || ':' || e.error_class_name, ',' ORDER BY r.run_date)
      FROM dag_medallion.fato_task_exec f JOIN dag_engine.dag_runs r USING (run_id)
      JOIN dag_medallion.dim_error_class e USING (error_class_sk) WHERE r.dag_name = 'mm_boom'"
wait_for "$QA" "$ERRS" "$($QB -c "$ERRS")"
check_match "A classifica as falhas dos dois nós" "^2024-06-01:[A-Z_]+,2024-06-02:[A-Z_]+$" "$($QA -c "$ERRS")"
check_eq "B classifica igual" "$($QA -c "$ERRS")" "$($QB -c "$ERRS")"
SEED="SELECT string_agg(error_class_sk || ':' || error_class_name, ',' ORDER BY 1) FROM dag_medallion.dim_error_class"
check_eq "a semente é a mesma nos dois" "$($QA -c "$SEED")" "$($QB -c "$SEED")"

echo "▶ job agendado registrado nos dois nós: roda uma vez só"
$QA -c "CALL conduit.deploy('{\"name\": \"mm_cron\", \"schedule\": \"5 seconds\", \"tasks\": [{\"task_name\": \"load\", \"call_fn\": \"mm.load\"}]}')" >/dev/null
# cron.job não é replicado: o mesmo job é registrado também em B (como fica num nó
# que já foi o de controle)
JOB=$($QA -c "SELECT command FROM cron.job WHERE jobname = 'dag_run_mm_cron'")
$QB -c "SELECT cron.schedule('dag_run_mm_cron', '5 seconds', \$\$$JOB\$\$)" >/dev/null
CRON_RUNS="SELECT count(*) FROM cron.job_run_details d JOIN cron.job j USING (jobid) WHERE j.jobname = 'dag_run_mm_cron'"
for _ in $(seq 1 60); do
    [[ $($QA -c "$CRON_RUNS") -ge 2 && $($QB -c "$CRON_RUNS") -ge 2 ]] && break; sleep 1
done
check_eq "o job disparou mais de uma vez nos dois nós" "t|t" "$($QA -c "SELECT ($CRON_RUNS) >= 2")|$($QB -c "SELECT ($CRON_RUNS) >= 2")"
for Q in "$QA" "$QB"; do $Q -c "SELECT cron.unschedule('dag_run_mm_cron')" >/dev/null; done
CRON_ONE="SELECT count(*) || ':' || max(coordinator_system_identifier) || ':' || max(status) FROM dag_engine.dag_runs WHERE dag_name = 'mm_cron'"
wait_for "$QB" "$CRON_ONE" "1:$CTRL:SUCCESS"
check_eq "uma run, do nó de controle (vista em A e em B)" "1:$CTRL:SUCCESS|1:$CTRL:SUCCESS" "$($QA -c "$CRON_ONE")|$($QB -c "$CRON_ONE")"
check_eq "a task agendada rodou uma vez, em A" "1|0" \
    "$($QA -c "SELECT count(*) FROM mm.out WHERE d = CURRENT_DATE - 1")|$($QB -c "SELECT count(*) FROM mm.out WHERE d = CURRENT_DATE - 1")"

echo "▶ replicação saudável no fim"
check_eq "assinaturas ativas" "replicating|replicating" "$($QA -c "$SUBS")|$($QB -c "$SUBS")"
check_eq "nenhum erro de aplicação" "0|0" \
    "$($QA -c "SELECT count(*) FROM spock.exception_log")|$($QB -c "SELECT count(*) FROM spock.exception_log")"
CONFLICTS="SELECT COALESCE(string_agg(DISTINCT relname, ','), 'nenhum') FROM spock.resolutions"
check_eq "nenhum conflito resolvido pela replicação" "nenhum|nenhum" "$($QA -c "$CONFLICTS")|$($QB -c "$CONFLICTS")"

[[ $fails -eq 0 ]] && echo "✅ topologia multi-primário ok" || { echo "❌ $fails falha(s)"; exit 1; }
