#!/bin/bash
# ==============================================================================
# Topologia primário + hot standby (#74): instala o motor e executa um DAG no
# primário, cria a réplica com pg_basebackup -R e confere, na réplica, que as rotinas
# que escrevem falham com a mensagem do pg_conduit, que as leituras funcionam e que
# conduit.diagnose informa a defasagem. Requer docker e psql no host.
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

check "mermaid (sem tabelas temporárias)" "graph LR" "$($P_STB -c "SELECT conduit.mermaid('rp_dag')" 2>&1)"
check "mermaid com linhagem" "rp_out" "$($P_STB -c "SELECT dag_engine.fn_dag_to_mermaid('rp_dag', NULL, false, true, false)" 2>&1)"

[[ $fails -eq 0 ]] && echo "✅ topologia réplica ok" || { echo "❌ $fails falha(s)"; exit 1; }
