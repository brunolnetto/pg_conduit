#!/bin/bash
# ==============================================================================
# Camada semântica: o deploy revalida só o que depende do que mudou (#128, épico #100)
# ==============================================================================
# Antes, todo deploy de modelo revalidava (EXPLAIN) todas as métricas ativas, inclusive
# as ~48 engine_*, e recompilava todas as consultas do motor (dag_semantic.engine_queries).
# Agora o deploy revalida os próprios itens, as métricas que dependem deles (pela medida,
# pelas derived em cadeia e pelos nomes que chegam por join de entidades), as consultas
# salvas sobre eles e só as consultas do motor afetadas.
#
# Correção primeiro: cada quebra indireta continua sendo pega (medida usada por uma
# derived de outro modelo, dimensão removida de um modelo ligado, entidade removida do
# modelo do meio de um join, nome que fica ambíguo com um modelo novo, métrica redefinida
# que quebra as derived que a usam, tipo de uma métrica engine_* mudado pelo modelo).
# E o que não depende do item não é revalidado: uma definição quebrada de propósito (por
# UPDATE direto) fora do alcance do item não impede o deploy.
#
# Modelos de teste (schema sr):
#   sr_orders     pedidos (order primary, customer foreign): revenue, top_amount (max), order_count
#   sr_customers  clientes (customer primary, region foreign): segment
#   sr_regions    regiões (region primary): region_name, zone
#   sr_visits     visitas (visit primary, customer foreign): visits, last_visit (max date)
#   sr_other      sem ligação com os demais: other_sum
# ==============================================================================
source "$(dirname "${BASH_SOURCE[0]}")/lib.sh"

cleanup() {
    sql "DELETE FROM dag_semantic.semantic_versions WHERE name LIKE 'sr\_%'" >/dev/null
    sql "DROP SCHEMA IF EXISTS sr CASCADE" >/dev/null
    sql "SELECT dag_semantic.fn_compile_engine_queries()" >/dev/null   # versões ativas mudaram
}
cleanup

out=$(sql_script <<'SQL'
CREATE SCHEMA sr;
CREATE TABLE sr.regions (region_id INT PRIMARY KEY, region_name TEXT NOT NULL, zone TEXT NOT NULL);
INSERT INTO sr.regions VALUES (1, 'norte', 'z1'), (2, 'sul', 'z2');
CREATE TABLE sr.customers (customer_id INT PRIMARY KEY, region_id INT NOT NULL, segment TEXT NOT NULL);
INSERT INTO sr.customers SELECT c, 1 + c % 2, CASE WHEN c % 3 = 0 THEN 'b2b' ELSE 'b2c' END FROM generate_series(1, 6) c;
CREATE TABLE sr.orders (order_id INT PRIMARY KEY, customer_id INT NOT NULL, ordered_at TIMESTAMP NOT NULL,
                        amount NUMERIC(10,2) NOT NULL, note TEXT NOT NULL);
INSERT INTO sr.orders
SELECT i, 1 + i % 6, TIMESTAMP '2024-01-01 09:00' + i * INTERVAL '1 day', i * 10, 'n' || i FROM generate_series(1, 30) i;
CREATE TABLE sr.visits (visit_id INT PRIMARY KEY, customer_id INT NOT NULL, visited_on DATE NOT NULL);
INSERT INTO sr.visits SELECT v, 1 + v % 6, DATE '2024-01-01' + v FROM generate_series(1, 40) v;
CREATE TABLE sr.profiles (customer_id INT PRIMARY KEY, segment TEXT NOT NULL);
INSERT INTO sr.profiles SELECT c, 'x' FROM generate_series(1, 6) c;
CREATE TABLE sr.other (id INT PRIMARY KEY, x NUMERIC NOT NULL, kind TEXT NOT NULL);
INSERT INTO sr.other VALUES (1, 1, 'a'), (2, 2, 'b');
SQL
) || { echo "falha ao montar o cenário: $out"; exit 1; }

# Definições dos modelos (o deploy de cada teste muda uma delas)
ORDERS_ENT='{"order": {"type": "primary", "expr": "order_id"}, "customer": {"type": "foreign", "expr": "customer_id"}}'
ORDERS_MEAS='{"revenue": {"agg": "sum", "expr": "amount"}, "top_amount": {"agg": "max", "expr": "amount"}, "order_count": {"agg": "count"}}'
orders()    { echo "conduit.semantic_model('sr_orders', 'sr.orders', entities => '$ORDERS_ENT',
                  dimensions => '{\"ordered_at\": {\"type\": \"time\"}${1:-}}', measures => '${2:-$ORDERS_MEAS}')"; }
CUST_REGION=', "region": {"type": "foreign", "expr": "region_id"}'
REGIONS_DIMS='{"region_name": {}, "zone": {}}'
customers() { echo "conduit.semantic_model('sr_customers', 'sr.customers',
                  entities => '{\"customer\": {\"type\": \"primary\", \"expr\": \"customer_id\"}${1-$CUST_REGION}}',
                  dimensions => '{\"segment\": {}}')"; }
regions()   { echo "conduit.semantic_model('sr_regions', 'sr.regions',
                  entities => '{\"region\": {\"type\": \"primary\", \"expr\": \"region_id\"}}',
                  dimensions => '${1:-$REGIONS_DIMS}')"; }
visits()    { echo "conduit.semantic_model('sr_visits', 'sr.visits',
                  entities => '{\"visit\": {\"type\": \"primary\", \"expr\": \"visit_id\"}, \"customer\": {\"type\": \"foreign\", \"expr\": \"customer_id\"}}',
                  dimensions => '{\"visited_on\": {\"type\": \"time\"}}',
                  measures => '{\"visits\": {\"agg\": \"count\"}, \"last_visit\": {\"agg\": \"max\", \"expr\": \"visited_on\"}}')"; }
other()     { echo "conduit.semantic_model('sr_other', 'sr.other', entities => '{\"other\": {\"type\": \"primary\", \"expr\": \"id\"}}',
                  dimensions => '{\"kind\": {}}', measures => '{\"other_sum\": {\"agg\": \"sum\", \"expr\": \"x\"${1:-}}}')"; }
deploy_sem() { echo "CALL conduit.deploy_semantic($1)"; }
NVERSIONS="SELECT count(*) FROM dag_semantic.semantic_versions WHERE name LIKE 'sr\_%'"
# Consultas do motor: nome:compiled_at
compiled() { echo "SELECT string_agg(name || ':' || compiled_at, ',' ORDER BY name) FROM dag_semantic.engine_queries"; }
# O SQL guardado de cada consulta do motor é o que a compilação daria agora, e está em dia
fresh_engine_sql() { echo "SELECT count(*) || '|' || count(*) FILTER (WHERE catalog_state = dag_semantic.fn_semantic_state()
                                  AND sql = dag_semantic.fn_engine_query_compile(q))
                           FROM dag_semantic.engine_queries q"; }

# ------------------------------------------------------------------------------
section "Cenário"
expect_ok "deploy dos modelos, métricas (derived em cadeia, filtros por join) e consultas salvas" \
    "CALL conduit.deploy_semantic(jsonb_build_array($(orders), $(customers), $(regions), $(visits), $(other),
        conduit.metric('sr_revenue', measure => 'revenue'),
        conduit.metric('sr_top', measure => 'top_amount'),
        conduit.metric('sr_visits_n', measure => 'visits'),
        conduit.metric('sr_mix', type => 'derived', expr => 'sr_top + sr_visits_n', metrics => '[\"sr_top\", \"sr_visits_n\"]'),
        conduit.metric('sr_mix2', type => 'derived', expr => '2 * sr_mix', metrics => '[\"sr_mix\"]'),
        conduit.metric('sr_north_revenue', measure => 'revenue', filter => 'region_name = ''norte'''),
        conduit.metric('sr_b2b', measure => 'revenue', filter => 'segment = ''b2b'''),
        conduit.metric('sr_other_m', measure => 'other_sum'),
        conduit.saved_query('sr_sq_zone', ARRAY['sr_revenue'], ARRAY['zone'])))"
# #125: 8 consultas do motor (mais a de conduit.health)
expect_value "as consultas do motor estão compiladas para as versões ativas" "8|8" "$(fresh_engine_sql)"

# ------------------------------------------------------------------------------
section "Quebras indiretas continuam sendo pegas"
N0=$(value "$NVERSIONS")
expect_error "medida usada por uma derived de outro modelo (max de texto + contagem de visitas), em cadeia" \
    'métrica "sr_mix": expr inválida' \
    "$(deploy_sem "$(orders '' "{\"revenue\": {\"agg\": \"sum\", \"expr\": \"amount\"}, \"top_amount\": {\"agg\": \"max\", \"expr\": \"note\"}, \"order_count\": {\"agg\": \"count\"}}")")"
expect_error "dimensão removida de um modelo ligado (2 joins: pedidos → clientes → regiões) e usada num filter" \
    'métrica "sr_north_revenue": filter: "region_name" não é dimensão' \
    "$(deploy_sem "$(regions '{"zone": {}}')")"
expect_error "dimensão removida e usada só no group_by de uma consulta salva" \
    'consulta salva "sr_sq_zone".*"zone" não é dimensão' \
    "$(deploy_sem "$(regions '{"region_name": {}}')")"
expect_error "entidade removida do modelo do meio do join (clientes deixa de chegar a regiões)" \
    'métrica "sr_north_revenue": filter: "region_name" não é dimensão' \
    "$(deploy_sem "$(customers '')")"
expect_error "modelo novo que torna ambíguo um nome usado num filter (segment em clientes e perfis)" \
    'métrica "sr_b2b": filter: "segment" é ambíguo' \
    "$(deploy_sem "conduit.semantic_model('sr_profiles', 'sr.profiles',
        entities => '{\"customer\": {\"type\": \"unique\", \"expr\": \"customer_id\"}}', dimensions => '{\"segment\": {}}')")"
expect_error "validate_semantic: métrica redefinida quebra as derived que a usam (em cadeia)" 'métrica "sr_mix": expr inválida' \
    "SELECT * FROM conduit.validate_semantic(conduit.metric('sr_visits_n', measure => 'last_visit'))"
expect_error "deploy_semantic: o mesmo" 'métrica "sr_mix": expr inválida' \
    "$(deploy_sem "conduit.metric('sr_visits_n', measure => 'last_visit')")"
expect_ok "a derived e a entrada mudadas juntas, no mesmo array, passam" \
    "CALL conduit.deploy_semantic(jsonb_build_array(
        conduit.metric('sr_mix', type => 'derived', expr => 'sr_top', metrics => '[\"sr_top\", \"sr_visits_n\"]'),
        conduit.metric('sr_mix2', type => 'derived', expr => '2 * sr_top', metrics => '[\"sr_top\"]'),
        conduit.metric('sr_visits_n', measure => 'last_visit')))"
expect_value "nada foi publicado pelos deploys recusados (só as 3 métricas do último)" "$((N0 + 3))" "$NVERSIONS"
expect_error "tipo de uma métrica engine_* declarado por uma função, mudado pela medida do modelo do motor" \
    'métrica "engine_task_chunks" passaria a dar bigint, mas conduit.task_performance a declara integer' \
    "SELECT count(*) FROM dag_semantic.fn_deploy_semantic(
         (SELECT jsonb_set(e, '{measures,engine_task_pieces_max,expr}', '\"pieces::BIGINT\"')
          FROM jsonb_array_elements(dag_semantic.fn_engine_semantic_spec()) e WHERE e->>'name' = 'engine_task_runs'),
         'teste #128', FALSE)"
expect_value "... e nada foi publicado" "0" "SELECT count(*) FROM dag_semantic.semantic_versions WHERE change_summary = 'teste #128'"

# ------------------------------------------------------------------------------
section "Só o que depende do item é revalidado"
# Armadilha: sr_other_m quebrada por UPDATE direto (filter com um nome que não existe).
# Fora do alcance de sr_orders, ela não impede o deploy dele; um deploy de sr_other a pega.
sql "UPDATE dag_semantic.semantic_versions SET spec = spec || '{\"filter\": \"nao_existe = 1\"}'
     WHERE name = 'sr_other_m' AND is_active" >/dev/null
expect_ok "deploy de um modelo sem relação com a métrica quebrada passa" \
    "$(deploy_sem "$(orders ', "note": {}')")"
expect_error "deploy do modelo da métrica quebrada a revalida" 'métrica "sr_other_m"' \
    "$(deploy_sem "$(other ', "description": "x"')")"
sql "UPDATE dag_semantic.semantic_versions SET spec = spec - 'filter' WHERE name = 'sr_other_m' AND is_active" >/dev/null
OUT=$(sql_script <<SQL
\pset tuples_only on
\pset format unaligned
BEGIN;
-- Uma métrica engine_* quebrada da mesma forma (desfeito no fim)
UPDATE dag_semantic.semantic_versions SET spec = spec || '{"filter": "nao_existe = 1"}'
WHERE name = 'engine_run_count' AND is_active;
$(deploy_sem "$(orders)");
SELECT 'ok:' || count(*) FROM dag_semantic.semantic_versions WHERE name = 'sr_orders';
ROLLBACK;
SQL
)
grep -q "^ok:" <<<"$OUT" && pass "o deploy de um modelo do usuário não revalida as métricas do motor" \
    || fail "o deploy de um modelo do usuário não revalida as métricas do motor" "$OUT"

# ------------------------------------------------------------------------------
section "Consultas do motor: só as afetadas são recompiladas"
BEFORE=$(value "$(compiled)")
expect_ok "deploy de um modelo do usuário" "$(deploy_sem "$(orders ', "note": {"description": "d"}')")"
expect_value "nenhuma consulta do motor recompilada" "$BEFORE" "$(compiled)"
expect_value "... e todas seguem em dia, com o SQL que a compilação daria" "8|8" "$(fresh_engine_sql)"
expect_ok "modelo do usuário ligado ao motor (entidade engine_run foreign)" \
    "$(deploy_sem "conduit.semantic_model('sr_custo', 'sr.other', entities => '{\"engine_run\": {\"type\": \"foreign\", \"expr\": \"id\"}}',
        measures => '{\"sr_custo_v\": {\"agg\": \"sum\", \"expr\": \"x\"}}')")"
expect_value "nenhuma consulta do motor recompilada (os nomes que elas usam são dos próprios modelos)" "$BEFORE" "$(compiled)"
expect_value "... e todas seguem em dia" "8|8" "$(fresh_engine_sql)"
OUT=$(sql_script <<'SQL'
\pset tuples_only on
\pset format unaligned
BEGIN;
CREATE TEMP TABLE antes AS SELECT name, compiled_at FROM dag_semantic.engine_queries;
-- Um modelo do motor mudado (pelo caminho interno): só as consultas sobre ele recompilam
SELECT count(*) FROM dag_semantic.fn_deploy_semantic(
    (SELECT jsonb_set(e, '{description}', '"teste #128"') FROM jsonb_array_elements(dag_semantic.fn_engine_semantic_spec()) e
     WHERE e->>'name' = 'engine_runs'), 'teste #128', FALSE);
SELECT 'recompiladas:' || string_agg(q.name, ',' ORDER BY q.name) FROM dag_semantic.engine_queries q JOIN antes a USING (name)
WHERE q.compiled_at IS DISTINCT FROM a.compiled_at;
SELECT 'em_dia:' || count(*) FILTER (WHERE catalog_state = dag_semantic.fn_semantic_state()
                                     AND sql = dag_semantic.fn_engine_query_compile(q))
FROM dag_semantic.engine_queries q;
-- Versões ativas mudadas por fora do deploy: o próximo deploy recompila tudo
UPDATE dag_semantic.engine_queries SET catalog_state = 'x';
SELECT count(*) FROM dag_semantic.fn_deploy_semantic(
    (SELECT jsonb_set(e, '{description}', '"teste #128 b"') FROM jsonb_array_elements(dag_semantic.fn_engine_semantic_spec()) e
     WHERE e->>'name' = 'engine_runs'), 'teste #128', FALSE);
SELECT 'todas:' || count(*) FILTER (WHERE catalog_state = dag_semantic.fn_semantic_state()) FROM dag_semantic.engine_queries;
ROLLBACK;
SQL
)
grep -q "^recompiladas:reliability_monthly,reliability_weekly$" <<<"$OUT" \
    && pass "modelo do motor mudado: só as consultas sobre ele (reliability) recompilam" \
    || fail "modelo do motor mudado: só as consultas sobre ele (reliability) recompilam" "$OUT"
grep -q "^em_dia:8$" <<<"$OUT" && pass "... e as 8 ficam em dia, com o SQL que a compilação daria" \
    || fail "... e as 8 ficam em dia, com o SQL que a compilação daria" "$OUT"
grep -q "^todas:8$" <<<"$OUT" && pass "consulta desatualizada por fora do deploy é recompilada no próximo" \
    || fail "consulta desatualizada por fora do deploy é recompilada no próximo" "$OUT"

cleanup
finish
