#!/bin/bash
# ==============================================================================
# Topologia entre clusters (#79): dois servidores, cada um com o pg_conduit. Um
# orquestrador no cluster A dispara um DAG no cluster B ({"trigger", "remote"}).
# Confere:
#   - sucesso: a run filha roda em B (a tabela dela só existe lá), o vínculo fica em A
#   - falha em B propaga ao orquestrador, com o erro de lá
#   - conduit.federated_runs em A mostra as runs dos dois clusters
#   - B fora do ar: a run falha com erro claro e federated_runs mostra UNREACHABLE
# Requer docker e psql no host.   PG_IMAGE=postgres:16 ./ci/topologies/clusters.sh
# ==============================================================================
set -euo pipefail
cd "$(dirname "$0")/../.."
IMG=${PG_IMAGE:-postgres:16}
NET=conduit_clusters; CA=conduit_cluster_a; CB=conduit_cluster_b
export PGPASSWORD=conduit
P="psql -h localhost -p 5437 -U postgres -d postgres -X -v ON_ERROR_STOP=1"
Q="psql -h localhost -p 5437 -U postgres -d postgres -X -At"
BP="psql -h localhost -p 5438 -U postgres -d postgres -X -v ON_ERROR_STOP=1"
BQ="psql -h localhost -p 5438 -U postgres -d postgres -X -At"

cleanup() { docker rm -f $CA $CB >/dev/null 2>&1 || true; docker network rm $NET >/dev/null 2>&1 || true; }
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
docker run -d --name $CA --network $NET -p 5437:5432 -e POSTGRES_PASSWORD=conduit -e POSTGRES_HOST_AUTH_METHOD=trust $IMG >/dev/null
docker run -d --name $CB --network $NET -p 5438:5432 -e POSTGRES_PASSWORD=conduit -e POSTGRES_HOST_AUTH_METHOD=trust $IMG >/dev/null
for c in $CA $CB; do
    for _ in $(seq 1 60); do docker exec $c pg_isready -U postgres -q 2>/dev/null && break; sleep 2; done
done
for _ in $(seq 1 30); do $Q -c "SELECT 1" >/dev/null 2>&1 && $BQ -c "SELECT 1" >/dev/null 2>&1 && break; sleep 2; done

echo "▶ pg_conduit nos dois clusters"
source scripts/expand_sql.sh
for PS in "$P" "$BP"; do
    expand_sql pg_conduit.sql | $PS -q >/dev/null 2>&1 || { expand_sql pg_conduit.sql | $PS -q 2>&1 | grep -m3 ERROR; exit 1; }
done

$BP -q >/dev/null 2>&1 <<'SQL'
CREATE SCHEMA b;
CREATE TABLE b.marca (d DATE, addr TEXT);
CREATE PROCEDURE b.carga(p DATE) LANGUAGE plpgsql AS $$
BEGIN
    DELETE FROM b.marca WHERE d = p;
    INSERT INTO b.marca VALUES (p, current_database());
END $$;
CREATE PROCEDURE b.quebra(p DATE) LANGUAGE plpgsql AS $$ BEGIN RAISE EXCEPTION 'falha no cluster B'; END $$;
CALL conduit.deploy('{"name": "b_carga", "tasks": [{"task_name": "carga", "call_fn": "b.carga"}]}');
CALL conduit.deploy('{"name": "b_quebra", "tasks": [{"task_name": "quebra", "call_fn": "b.quebra"}]}');
SQL
check_eq "DAGs no cluster B" "b_carga,b_quebra" "$($BQ -c "SELECT string_agg(dag_name, ',' ORDER BY dag_name) FROM conduit.dags")"

echo "▶ orquestrador no cluster A"
$P -q >/dev/null 2>&1 <<SQL
CREATE SCHEMA a;
CREATE PROCEDURE a.ok(p DATE) LANGUAGE plpgsql AS \$\$ BEGIN NULL; END \$\$;
SELECT conduit.set_remote('cluster_b', 'host=$CB port=5432 dbname=postgres user=postgres connect_timeout=3');
CALL conduit.deploy('{"name": "a_orq", "tasks": [
  {"task_name": "inicio", "call_fn": "a.ok"},
  {"task_name": "dispara_b", "trigger": "b_carga", "remote": "cluster_b", "dependencies": ["inicio"]},
  {"task_name": "fim", "call_fn": "a.ok", "dependencies": ["dispara_b"]}]}');
CALL conduit.deploy('{"name": "a_orq_falha", "tasks": [
  {"task_name": "dispara_quebra", "trigger": "b_quebra", "remote": "cluster_b"},
  {"task_name": "depois", "call_fn": "a.ok", "dependencies": ["dispara_quebra"]}]}');
SQL
check_eq "remoto registrado" "cluster_b" "$($Q -c "SELECT string_agg(name, ',') FROM conduit.remotes")"

echo "▶ disparo entre clusters"
$P -q -c "CALL conduit.run('a_orq', '2024-10-01')" >/dev/null 2>&1 || true
check_eq "orquestrador em SUCCESS" "SUCCESS" "$($Q -c "SELECT status FROM conduit.runs WHERE dag_name = 'a_orq'")"
check_eq "a run filha rodou no cluster B" "2024-10-01" "$($BQ -c "SELECT string_agg(d::TEXT, ',') FROM b.marca")"
check_eq "e não no cluster A" "" "$($Q -c "SELECT to_regclass('b.marca')")"
check_eq "vínculo da task com a run remota" "dispara_b|cluster_b|b_carga|SUCCESS|$($BQ -c "SELECT run_id FROM conduit.runs WHERE dag_name = 'b_carga'")" \
    "$($Q -c "SELECT concat_ws('|', task_name, remote, dag_name, status, remote_run_id) FROM conduit.remote_runs")"

out=$($P -c "CALL conduit.run('a_orq_falha', '2024-10-01')" 2>&1 || true)
check_match "falha no cluster B falha o orquestrador" 'terminou com status FAILED' "$out"
check_match "com o erro de lá" 'falha no cluster B' \
    "$($Q -c "SELECT first_error FROM conduit.runs WHERE dag_name = 'a_orq_falha'")"
check_eq "a dependente vira UPSTREAM_FAILED" "UPSTREAM_FAILED" \
    "$($Q -c "SELECT status FROM conduit.run_status('a_orq_falha', '2024-10-01') WHERE task_name = 'depois'")"

echo "▶ observabilidade federada"
check_eq "federated_runs: os dois clusters" "cluster_b|b_carga|SUCCESS,cluster_b|b_quebra|FAILED,local|a_orq|SUCCESS,local|a_orq_falha|FAILED" \
    "$($Q -c "SELECT string_agg(concat_ws('|', cluster, dag_name, status), ',' ORDER BY cluster, dag_name) FROM conduit.federated_runs")"
check_match "diagnose do orquestrador traz o diagnóstico do DAG remoto" '^b_carga$' \
    "$($Q -c "SELECT e->'diagnose'->'dag'->>'dag_name' FROM jsonb_array_elements(conduit.diagnose('a_orq')->'remote_dags') e")"

echo "▶ cluster B fora do ar"
docker stop $CB >/dev/null
out=$($P -c "CALL conduit.run('a_orq', '2024-10-02')" 2>&1 || true)
check_match "a run falha" 'terminou com status FAILED' "$out"
check_match "com erro claro" 'remoto "cluster_b" inacessível' \
    "$($Q -c "SELECT first_error FROM conduit.runs WHERE dag_name = 'a_orq' AND run_date = '2024-10-02'")"
check_eq "federated_runs mostra o remoto inacessível" "UNREACHABLE" \
    "$($Q -c "SELECT status FROM conduit.federated_runs WHERE cluster = 'cluster_b'")"

echo
if (( fails > 0 )); then echo "❌ $fails falha(s) na topologia entre clusters"; exit 1; fi
echo "✅ topologia entre clusters: tudo certo"
