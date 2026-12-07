#!/bin/bash
# ==============================================================================
# Topologia Citus (#78): coordenador + 2 workers. O pg_conduit é instalado no
# coordenador; a orquestração fica nele e o trabalho das tasks é distribuído pelo
# Citus. Confere, sobre tabelas distribuídas:
#   - runs com DELETE/INSERT por data, idempotentes ao refazer o dia
#   - chunking hash (conduit.in_chunk na coluna de distribuição) e range
#     (conduit.chunk_window): cada linha exatamente uma vez
#   - data contract, linhagem e camadas
# Requer docker e psql no host.   CITUS_IMAGE=citusdata/citus:12.1 ./ci/topologies/citus.sh
# ==============================================================================
set -euo pipefail
cd "$(dirname "$0")/../.."
IMG=${CITUS_IMAGE:-citusdata/citus:12.1}
NET=conduit_citus; CO=conduit_citus_coord; W1=conduit_citus_w1; W2=conduit_citus_w2
export PGPASSWORD=conduit
P="psql -h localhost -p 5435 -U postgres -d postgres -X -v ON_ERROR_STOP=1"
Q="psql -h localhost -p 5435 -U postgres -d postgres -X -At"

cleanup() { docker rm -f $CO $W1 $W2 >/dev/null 2>&1 || true; docker network rm $NET >/dev/null 2>&1 || true; }
trap cleanup EXIT
cleanup
fails=0
check_eq() {
    if [[ "$3" == "$2" ]]; then echo "  ✅ $1"; else echo "  ❌ $1"; echo "     esperado: $2"; echo "     obtido:   $3"; fails=$((fails+1)); fi
}

docker network create $NET >/dev/null
for c in $W1 $W2; do
    docker run -d --name $c --network $NET -e POSTGRES_PASSWORD=conduit -e POSTGRES_HOST_AUTH_METHOD=trust $IMG >/dev/null
done
docker run -d --name $CO --network $NET -p 5435:5432 -e POSTGRES_PASSWORD=conduit -e POSTGRES_HOST_AUTH_METHOD=trust $IMG >/dev/null
for c in $CO $W1 $W2; do
    for _ in $(seq 1 60); do docker exec $c pg_isready -U postgres -q 2>/dev/null && \
        docker exec $c psql -U postgres -Atc "SELECT 1 FROM pg_extension WHERE extname = 'citus'" 2>/dev/null | grep -q 1 && break; sleep 2; done
done
for _ in $(seq 1 30); do $Q -c "SELECT 1" >/dev/null 2>&1 && break; sleep 2; done

echo "▶ cluster Citus"
$P -q >/dev/null <<SQL
SELECT citus_set_coordinator_host('$CO', 5432);
SELECT citus_add_node('$W1', 5432);
SELECT citus_add_node('$W2', 5432);
SQL
check_eq "2 workers ativos" "2" "$($Q -c "SELECT count(*) FROM citus_get_active_worker_nodes()")"

echo "▶ pg_conduit no coordenador"
source scripts/expand_sql.sh
expand_sql pg_conduit.sql | $P -q >/dev/null 2>&1 || { expand_sql pg_conduit.sql | $P -q 2>&1 | grep -m3 ERROR; exit 1; }

echo "▶ tabelas distribuídas, procedures e DAG"
$P -q >/dev/null <<'SQL'
CREATE SCHEMA cs;
CREATE TABLE cs.cliente (cliente_id INT PRIMARY KEY, segmento TEXT);
CREATE TABLE cs.venda_raw (venda_id BIGINT, cliente_id INT, vendido_em TIMESTAMP, valor NUMERIC(12,2));
CREATE TABLE cs.venda_dia (dia DATE, cliente_id INT, total NUMERIC(14,2), vendas INT);
CREATE TABLE cs.venda_limpa (venda_id BIGINT, cliente_id INT, vendido_em TIMESTAMP, valor NUMERIC(12,2), segmento TEXT);
SELECT create_reference_table('cs.cliente');
SELECT create_distributed_table('cs.venda_raw', 'cliente_id');
SELECT create_distributed_table('cs.venda_dia', 'cliente_id', colocate_with => 'cs.venda_raw');
SELECT create_distributed_table('cs.venda_limpa', 'cliente_id', colocate_with => 'cs.venda_raw');

INSERT INTO cs.cliente SELECT g, CASE WHEN g % 3 = 0 THEN 'A' ELSE 'B' END FROM generate_series(1, 200) g;
INSERT INTO cs.venda_raw
SELECT g, 1 + g % 200, TIMESTAMP '2024-05-01' + (g % 2) * INTERVAL '1 day' + (g % 1440) * INTERVAL '1 minute',
       (g % 97) + 0.5
FROM generate_series(1, 4000) g;

-- hash: cada chunk refaz só os seus clientes (coluna de distribuição), a partir da
-- venda limpa (tabelas colocalizadas: o join e o agregado ficam em cada worker)
CREATE PROCEDURE cs.agregar(p DATE) LANGUAGE plpgsql AS $$
DECLARE v_n BIGINT;
BEGIN
    -- No Citus o predicado de in_chunk vai escrito: só funções sem coluna da sessão
    DELETE FROM cs.venda_dia WHERE dia = p
        AND (hashtext(cliente_id::text) & 2147483647) % conduit.chunk_modulus() = conduit.chunk_slot();
    INSERT INTO cs.venda_dia (dia, cliente_id, total, vendas)
    SELECT p, cliente_id, sum(valor), count(*) FROM cs.venda_limpa
    WHERE vendido_em >= p AND vendido_em < p + 1
      AND (hashtext(cliente_id::text) & 2147483647) % conduit.chunk_modulus() = conduit.chunk_slot()
    GROUP BY cliente_id;
    GET DIAGNOSTICS v_n = ROW_COUNT;
    PERFORM conduit.report_rows(v_n);
END $$;

-- range: cada chunk refaz só a sua faixa de horário; join com a tabela de referência
CREATE PROCEDURE cs.limpar(p DATE) LANGUAGE plpgsql AS $$
DECLARE v_n BIGINT;
BEGIN
    DELETE FROM cs.venda_limpa WHERE vendido_em <@ conduit.chunk_window();
    INSERT INTO cs.venda_limpa
    SELECT r.venda_id, r.cliente_id, r.vendido_em, r.valor, c.segmento
    FROM cs.venda_raw r JOIN cs.cliente c USING (cliente_id)
    WHERE r.vendido_em <@ conduit.chunk_window();
    GET DIAGNOSTICS v_n = ROW_COUNT;
    PERFORM conduit.report_rows(v_n);
END $$;

SELECT conduit.set_layer('Bronze', 'cs.venda_raw', 'cs.cliente');
SELECT conduit.set_layer('Silver', 'cs.venda_limpa');
SELECT conduit.set_layer('Gold', 'cs.venda_dia');

CALL conduit.deploy(conduit.dag('cs_dag',
    tasks => ARRAY[
        conduit.task('limpar', 'cs.limpar', chunk_config => '{"buckets": 4, "method": "range"}'),
        conduit.task('agregar', 'cs.agregar', chunk_config => '{"buckets": 4, "method": "hash"}',
            depends_on => '{limpar}')],
    contracts => ARRAY[
        conduit.contract('cs.venda_dia', partition => 'dia',
            columns => '{"cliente_id": {"not_null": true}, "total": {"not_null": true, "min": 0}}',
            unique_key => '{dia,cliente_id}', rows => '{"min": 1}')]));
SQL
check_eq "venda_dia é distribuída" "h" "$($Q -c "SELECT partmethod FROM pg_dist_partition WHERE logicalrelid = 'cs.venda_dia'::regclass")"

echo "▶ runs"
for d in 2024-05-01 2024-05-02; do
    $P -q -c "CALL conduit.run('cs_dag', '$d', raise_on_failure => false)" >/dev/null 2>&1 || true
    $Q -c "SELECT '     ' || task_name || ' [' || status || ']: ' || COALESCE(error, '') FROM conduit.run_status('cs_dag', '$d')
           WHERE status NOT IN ('SUCCESS')"
done
check_eq "runs em SUCCESS" "SUCCESS,SUCCESS" "$($Q -c "SELECT string_agg(status, ',' ORDER BY run_date) FROM conduit.runs WHERE dag_name = 'cs_dag'")"

# Referência calculada direto do raw
REF_DIA="SELECT count(DISTINCT (vendido_em::date, cliente_id)) || '|' || sum(valor) FROM cs.venda_raw"
chk_dados() {
    check_eq "hash: cada cliente e dia uma vez, valores iguais ao raw ($1)" "$($Q -c "$REF_DIA")" \
        "$($Q -c "SELECT count(*) || '|' || sum(total) FROM cs.venda_dia")"
    check_eq "hash: sem duplicata por (dia, cliente) ($1)" "0" \
        "$($Q -c "SELECT count(*) FROM (SELECT 1 FROM cs.venda_dia GROUP BY dia, cliente_id HAVING count(*) > 1) x")"
    check_eq "range: cada venda uma vez, com o segmento ($1)" "$($Q -c "SELECT count(*) || '|' || sum(valor) FROM cs.venda_raw")" \
        "$($Q -c "SELECT count(*) || '|' || sum(valor) FROM cs.venda_limpa WHERE segmento IS NOT NULL")"
}
chk_dados "primeira carga"
check_eq "4 chunks por task lógica" "agregar:4,limpar:4" \
    "$($Q -c "SELECT string_agg(task_name || ':' || chunks, ',' ORDER BY task_name) FROM conduit.task_performance('cs_dag') WHERE task_name IN ('agregar', 'limpar')")"
check_eq "data contract: nenhum check reprovado" "0" \
    "$($Q -c "SELECT count(*) FROM conduit.contract_results WHERE dag_name = 'cs_dag' AND status <> 'PASS'")"
check_eq "data contract avaliado nas duas runs" "t" \
    "$($Q -c "SELECT count(DISTINCT run_date) = 2 FROM conduit.contract_results WHERE dag_name = 'cs_dag'")"

echo "▶ refazer um dia é idempotente"
$P -q -c "CALL conduit.clear_run('cs_dag', '2024-05-01')" -c "CALL conduit.run('cs_dag', '2024-05-01')" >/dev/null
chk_dados "depois de refazer"

echo "▶ linhagem e camadas"
check_eq "venda_dia: camada e quem escreve" "Gold|{cs_dag.agregar}" \
    "$($Q -c "SELECT layer || '|' || written_by::TEXT FROM conduit.table_layers WHERE table_schema = 'cs' AND table_name = 'venda_dia'")"
check_eq "venda_raw lida por limpar; venda_limpa escrita por limpar e lida por agregar (e pelo DELETE de limpar)" "{cs_dag.limpar}|{cs_dag.limpar}|{cs_dag.agregar,cs_dag.limpar}" \
    "$($Q -c "SELECT (SELECT read_by::TEXT FROM conduit.table_layers WHERE table_schema = 'cs' AND table_name = 'venda_raw')
                    || '|' || (SELECT written_by::TEXT || '|' || read_by::TEXT FROM conduit.table_layers WHERE table_schema = 'cs' AND table_name = 'venda_limpa')")"
check_eq "diagnose roda" "t" "$($Q -c "SELECT conduit.diagnose('cs_dag') ? 'task_performance'")"

[[ $fails -eq 0 ]] && echo "✅ topologia Citus ok" || { echo "❌ $fails falha(s)"; exit 1; }
