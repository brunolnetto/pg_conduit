#!/bin/bash
# ==============================================================================
# Topologia primário + hot standby (#74): instala o motor e executa um DAG no
# primário, cria a réplica com pg_basebackup -R e confere, na réplica, que as rotinas
# que escrevem falham com a mensagem do pg_conduit, que as leituras funcionam e que
# conduit.diagnose informa a defasagem. Por fim, um failover real no meio de uma run
# (#73): o primário cai, a réplica é promovida e conduit.recover_runs conclui a run.
# Requer docker e psql no host.
#   PG_IMAGE=postgres:16 ./ci/topologies/replica.sh
# ==============================================================================
set -euo pipefail
cd "$(dirname "$0")/../.."
IMG=${PG_IMAGE:-postgres:16}
NET=conduit_replica; PRI=conduit_primary; STB=conduit_standby; VOL=conduit_standby_data
export PGPASSWORD=conduit
# A instalação idempotente do motor emite NOTICEs ("already exists, skipping" etc.)
# esperados num banco novo; WARNING e ERROR continuam aparecendo
export PGOPTIONS='-c client_min_messages=warning'
P_PRI="psql -h localhost -p 5433 -U conduit -d conduit -X -v ON_ERROR_STOP=1"
P_STB="psql -h localhost -p 5434 -U conduit -d conduit -X -At"

cleanup() { docker rm -f $PRI $STB >/dev/null 2>&1 || true; docker volume rm $VOL >/dev/null 2>&1 || true
            docker network rm $NET >/dev/null 2>&1 || true; }
trap cleanup EXIT
cleanup
fails=0
check() {  # check <nome> <esperado> <obtido>
    if [[ "$3" == *"$2"* ]]; then echo "  ✅ $1"; else echo "  ❌ $1"; echo "     esperado: $2"; echo "     obtido:   $3"; fails=$((fails+1)); fi
}
check_eq() {  # check_eq <nome> <esperado> <obtido>: igualdade exata
    if [[ "$3" == "$2" ]]; then echo "  ✅ $1"; else echo "  ❌ $1"; echo "     esperado: $2"; echo "     obtido:   $3"; fails=$((fails+1)); fi
}
wait_ready() { for _ in $(seq 1 60); do $1 -c "SELECT 1" >/dev/null 2>&1 && return 0; sleep 2; done; echo "❌ $2 não respondeu"; exit 1; }

docker network create $NET >/dev/null
docker run -d --name $PRI --network $NET -p 5433:5432 \
    -e POSTGRES_USER=conduit -e POSTGRES_PASSWORD=conduit -e POSTGRES_DB=conduit \
    $IMG -c wal_level=replica -c max_wal_senders=5 -c hot_standby=on >/dev/null
wait_ready "$P_PRI" primário
docker exec $PRI bash -c 'echo "host replication all all trust" >> "$PGDATA/pg_hba.conf"'
$P_PRI -qc "SELECT pg_reload_conf()" >/dev/null

echo "▶ motor e um DAG no primário"
source scripts/expand_sql.sh
expand_sql pg_conduit.sql | $P_PRI -q >/dev/null
$P_PRI -q >/dev/null <<'SQL'
CREATE SCHEMA rp; CREATE TABLE rp.out (d DATE);
CREATE PROCEDURE rp.load(p DATE) LANGUAGE sql AS $$ INSERT INTO rp.out VALUES (p) $$;
CALL conduit.deploy('{"name": "rp_dag", "tasks": [{"task_name": "load", "call_fn": "rp.load"}]}');
CALL conduit.run('rp_dag', '2024-05-01');
SQL

echo "▶ réplica (pg_basebackup -R)"
docker volume create $VOL >/dev/null
docker run --rm --network $NET -v $VOL:/var/lib/postgresql/data --user postgres $IMG \
    pg_basebackup -h $PRI -U conduit -D /var/lib/postgresql/data -R -X stream >/dev/null
docker run -d --name $STB --network $NET -p 5434:5432 -v $VOL:/var/lib/postgresql/data $IMG >/dev/null
wait_ready "$P_STB" réplica
check_eq "o nó é uma réplica" "t" "$($P_STB -c 'SELECT pg_is_in_recovery()')"

echo "▶ escrita falha com a mensagem do pg_conduit"
for stmt in "CALL conduit.run('rp_dag', '2024-05-02')" "CALL conduit.deploy('{\"name\":\"x\",\"tasks\":[]}')" \
            "CALL conduit.clear_run('rp_dag', '2024-05-01')" "SELECT conduit.check_alerts()"; do
    r=$($P_STB -c "$stmt" 2>&1 || true)
    check "$stmt" "este nó é uma réplica (somente leitura)" "$r"
done

echo "▶ leitura funciona e diagnose informa a defasagem"
check_eq "runs replicadas" "SUCCESS" "$($P_STB -c "SELECT status FROM conduit.runs WHERE dag_name = 'rp_dag'")"
check_eq "report" "rp_dag" "$($P_STB -c "SELECT dag_name FROM conduit.report('rp_dag')" 2>&1)"
check_eq "diagnose: is_replica" "true" "$($P_STB -c "SELECT conduit.diagnose('rp_dag')->'node'->>'is_replica'" 2>&1)"
check_eq "diagnose: replay_lag_s preenchido" "t" "$($P_STB -c "SELECT conduit.diagnose('rp_dag')->'node'->>'replay_lag_s' IS NOT NULL" 2>&1)"
check "diagnose markdown avisa a réplica" "Gerado numa réplica" "$($P_STB -c "SELECT conduit.diagnose('rp_dag', 'markdown')" 2>&1)"
check_eq "diagnose: estado transitório LOGGED (padrão), nenhuma seção indisponível" "false|[]" \
    "$($P_STB -c "SELECT d#>>'{node,unlogged_state}' || '|' || (d#>>'{node,unavailable_sections}') FROM conduit.diagnose('rp_dag') d" 2>&1)"

# Estado transitório UNLOGGED (opt-in): a réplica não lê task_instances & cia. As seções do
# diagnose que dependem delas saem NULL e listadas, e as demais saem normalmente.
echo "▶ estado transitório UNLOGGED (conduit.set_unlogged_state)"
$P_PRI -qc "CALL conduit.set_unlogged_state(true)" >/dev/null
for _ in $(seq 1 60); do
    [[ "$($P_STB -c "SELECT relpersistence FROM pg_class WHERE oid = 'dag_engine.task_instances'::regclass" 2>/dev/null)" == "u" ]] && break
    sleep 0.5
done
check_eq "a réplica recebeu as tabelas UNLOGGED" "u" \
    "$($P_STB -c "SELECT relpersistence FROM pg_class WHERE oid = 'dag_engine.task_instances'::regclass" 2>&1)"
check_eq "diagnose: seções indisponíveis listadas e NULL; as demais preenchidas" "true|true|true|true|true" \
    "$($P_STB -c "SELECT (jsonb_array_length(d#>'{node,unavailable_sections}') > 0)::TEXT
                         || '|' || (SELECT bool_and(d->(s #>> '{}') = 'null') FROM jsonb_array_elements(d#>'{node,unavailable_sections}') s)::TEXT
                         || '|' || (d->'dag'->>'dag_name' = 'rp_dag')::TEXT
                         || '|' || (d->>'mermaid' LIKE '%graph LR%')::TEXT
                         || '|' || (d#>>'{node,unlogged_state}')
                  FROM conduit.diagnose('rp_dag') d" 2>&1)"
echo "  ℹ seções indisponíveis na réplica: $($P_STB -c "SELECT conduit.diagnose('rp_dag')#>>'{node,unavailable_sections}'" 2>&1)"
check "diagnose markdown marca as seções indisponíveis" "indisponível nesta réplica" \
    "$($P_STB -c "SELECT conduit.diagnose('rp_dag', 'markdown')" 2>&1)"

# #133: as consultas da telemetria semântica deixam de citar task_instances (forma durável,
# só o cubo): task_performance responde com as runs já carregadas no cubo de execução,
# avisa por NOTICE, e o diagnose a lista em node.partial_sections; version_impact (só runs
# fechadas) volta a responder. version_performance lê dag_runs, não conduit.runs.
check_eq "task_performance na réplica UNLOGGED: as runs do cubo, sem erro" "rp_dag|load|1" \
    "$($P_STB -c "SELECT dag_name || '|' || task_name || '|' || runs FROM conduit.task_performance('rp_dag')" 2>&1)"
check "task_performance avisa que o resultado é parcial" "réplica com o estado transitório UNLOGGED" \
    "$(PGOPTIONS='-c client_min_messages=notice' $P_STB -c "SELECT count(*) FROM conduit.task_performance('rp_dag')" 2>&1)"
check_eq "diagnose: task_performance parcial (com as linhas), não indisponível" 'true|false|1' \
    "$($P_STB -c "SELECT (d#>'{node,partial_sections}' ? 'task_performance')::TEXT || '|' || (d#>'{node,unavailable_sections}' ? 'task_performance')::TEXT
                         || '|' || jsonb_array_length(d->'task_performance')
                  FROM conduit.diagnose('rp_dag') d" 2>&1)"
check_eq "diagnose: version_impact e version_performance disponíveis" "false|false|1|1" \
    "$($P_STB -c "SELECT (d#>'{node,unavailable_sections}' ? 'version_impact')::TEXT
                         || '|' || (d#>'{node,unavailable_sections}' ? 'version_performance')::TEXT
                         || '|' || jsonb_array_length(d->'version_impact') || '|' || jsonb_array_length(d->'version_performance')
                  FROM conduit.diagnose('rp_dag') d" 2>&1)"
check "diagnose markdown marca a seção parcial" "parcial nesta réplica" \
    "$($P_STB -c "SELECT conduit.diagnose('rp_dag', 'markdown')" 2>&1)"
check_eq "version_performance na réplica UNLOGGED" "1|100.0" \
    "$($P_STB -c "SELECT runs || '|' || success_rate FROM conduit.version_performance('rp_dag')" 2>&1)"

# #138: conduit.runs, report, anomalies e run_profile leem dag_engine.fn_task_instances,
# que aqui devolve a tentativa final de cada task das runs já carregadas na fato (sem citar
# task_instances no texto das consultas), avisam por NOTICE e saem em node.partial_sections.
# concurrency e audit_trail leem as transições vivas, sem cópia durável: indisponíveis.
check_eq "conduit.runs na réplica UNLOGGED: contagens da fato" "SUCCESS|1|1|" \
    "$($P_STB -c "SELECT status || '|' || tasks_total || '|' || tasks_succeeded || '|' || COALESCE(first_error, '')
                  FROM conduit.runs WHERE dag_name = 'rp_dag'" 2>&1)"
check "conduit.runs avisa que o resultado é parcial" "conduit.runs: réplica com o estado transitório UNLOGGED" \
    "$(PGOPTIONS='-c client_min_messages=notice' $P_STB -c "SELECT count(*) FROM conduit.runs" 2>&1)"
check_eq "report na réplica UNLOGGED" "rp_dag|SUCCESS|1" \
    "$($P_STB -c "SELECT dag_name || '|' || run_status || '|' || total_tasks FROM conduit.report('rp_dag')" 2>&1)"
check "report avisa que o resultado é parcial" "conduit.report: réplica com o estado transitório UNLOGGED" \
    "$(PGOPTIONS='-c client_min_messages=notice' $P_STB -c "SELECT count(*) FROM conduit.report('rp_dag')" 2>&1)"
check_eq "anomalies na réplica UNLOGGED, sem erro" "0" \
    "$($P_STB -c "SELECT count(*) FROM conduit.anomalies('rp_dag')" 2>&1)"
check_eq "run_profile na réplica UNLOGGED: as tasks da run carregada" "load|SUCCESS|1" \
    "$($P_STB -c "SELECT task_name || '|' || status || '|' || attempt FROM conduit.run_profile('rp_dag')" 2>&1)"
check "run_profile avisa que o resultado é parcial" "conduit.run_profile: réplica com o estado transitório UNLOGGED" \
    "$(PGOPTIONS='-c client_min_messages=notice' $P_STB -c "SELECT count(*) FROM conduit.run_profile('rp_dag')" 2>&1)"
for f in concurrency audit_trail; do
    check "$f segue indisponível na réplica UNLOGGED (transições vivas)" "cannot access temporary or unlogged relations during recovery" \
        "$($P_STB -c "SELECT count(*) FROM conduit.$f('rp_dag')" 2>&1)"
done
check_eq "diagnose: report, run_profile, task_performance e anomalies parciais; concurrency e audit_trail indisponíveis" \
    '["report", "run_profile", "task_performance", "anomalies"]|["concurrency", "audit_trail"]|1|1|0' \
    "$($P_STB -c "SELECT (d#>>'{node,partial_sections}') || '|' || (d#>>'{node,unavailable_sections}')
                         || '|' || jsonb_array_length(d->'report') || '|' || jsonb_array_length(d->'run_profile')
                         || '|' || jsonb_array_length(d->'anomalies')
                  FROM conduit.diagnose('rp_dag') d" 2>&1)"

check "mermaid (sem tabelas temporárias)" "graph LR" "$($P_STB -c "SELECT conduit.mermaid('rp_dag')" 2>&1)"
check "mermaid com linhagem" "rp_out" "$($P_STB -c "SELECT dag_engine.fn_dag_to_mermaid('rp_dag', NULL, false, true, false)" 2>&1)"

# ------------------------------------------------------------------------------
# Failover real (#73): o primário cai no meio de uma run, a réplica é promovida e a
# run, que chega RUNNING de uma timeline anterior (e sem task_instances, que é
# UNLOGGED), é retomada por conduit.recover_runs no primário novo.
# ------------------------------------------------------------------------------
echo "▶ failover no meio de uma run (#73)"
$P_PRI -q >/dev/null <<'SQL'
CREATE TABLE rp.fast (x INT);   -- criada no primário novo: a task longa passa a ser curta
CREATE TABLE rp.done (d DATE PRIMARY KEY);
CREATE PROCEDURE rp.step(p DATE) LANGUAGE sql AS $$ DELETE FROM rp.done WHERE d = p; INSERT INTO rp.done VALUES (p) $$;
CREATE PROCEDURE rp.nap(p DATE) LANGUAGE sql AS $$
    SELECT pg_sleep(CASE WHEN EXISTS (SELECT 1 FROM rp.fast) THEN 0 ELSE 60 END) $$;
CALL conduit.deploy('{"name": "rp_long", "tasks": [{"task_name": "first", "call_fn": "rp.step"},
                     {"task_name": "nap", "call_fn": "rp.nap", "dependencies": ["first"]}]}');
SQL
$P_PRI -q -c "CALL conduit.run('rp_long', '2024-05-10')" >/dev/null 2>&1 &
BG=$!
seen=""
for _ in $(seq 1 60); do
    seen=$($P_STB -c "SELECT r.status FROM dag_engine.dag_runs r JOIN dag_engine.coordinator_lease l USING (run_id)
                      WHERE r.dag_name = 'rp_long'" 2>/dev/null || true)
    [[ "$seen" == RUNNING && "$($P_STB -c "SELECT count(*) FROM rp.done" 2>/dev/null)" == 1 ]] && break
    sleep 1
done
check_eq "a réplica recebeu a run RUNNING com o lease" "RUNNING" "$seen"
# #133: a run em andamento não está no cubo e task_instances não é legível aqui: sem linhas, sem erro
check_eq "task_performance da run em andamento na réplica: vazio, sem erro" "0" \
    "$($P_STB -c "SELECT count(*) FROM conduit.task_performance('rp_long')" 2>&1)"
# #138: idem para conduit.runs (a run aparece, sem as contagens) e run_profile (vazio)
check_eq "conduit.runs da run em andamento na réplica: a run, sem as contagens, sem erro" "RUNNING|0" \
    "$($P_STB -c "SELECT status || '|' || tasks_total FROM conduit.runs WHERE dag_name = 'rp_long'" 2>&1)"
check_eq "run_profile da run em andamento na réplica: vazio, sem erro" "0" \
    "$($P_STB -c "SELECT count(*) FROM conduit.run_profile('rp_long')" 2>&1)"
docker kill $PRI >/dev/null
wait $BG 2>/dev/null || true
$P_STB -c "SELECT pg_promote()" >/dev/null
for _ in $(seq 1 30); do [[ "$($P_STB -c 'SELECT pg_is_in_recovery()')" == f ]] && break; sleep 1; done
check_eq "a réplica foi promovida" "f" "$($P_STB -c 'SELECT pg_is_in_recovery()')"
check "a run é órfã: o coordenador era da timeline anterior" "o coordenador era da timeline 1; o nó está na timeline 2" \
    "$($P_STB -c "SELECT reason FROM dag_engine.fn_orphaned_runs() WHERE dag_name = 'rp_long'" 2>&1)"
$P_STB -c "INSERT INTO rp.fast VALUES (1)" >/dev/null
check_eq "conduit.recover_runs no primário novo conclui a run" "SUCCESS|2" \
    "$($P_STB -v ON_ERROR_STOP=1 -c "CALL conduit.recover_runs()" >/dev/null 2>&1;
       $P_STB -c "SELECT status || '|' || tasks_succeeded FROM conduit.runs WHERE dag_name = 'rp_long'" 2>&1)"
check_eq "o alerta FAILOVER_RECOVERY ficou registrado" "1" \
    "$($P_STB -c "SELECT count(*) FROM dag_engine.alert_log WHERE alert_type = 'FAILOVER_RECOVERY' AND dag_name = 'rp_long'" 2>&1)"

[[ $fails -eq 0 ]] && echo "✅ topologia réplica ok" || { echo "❌ $fails falha(s)"; exit 1; }
