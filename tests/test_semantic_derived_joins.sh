#!/bin/bash
# ==============================================================================
# Camada semântica, fase 2 (#96, parte da #71): métricas derived (com offset_window)
# e cumulative (window, grain_to_date, desde o início) sobre o time spine, joins entre
# modelos pelas entidades, caminho ambíguo recusado no deploy e fanout recusado.
#
# Modelos de teste próprios (schema sp), com dados determinísticos:
#   sp.orders     150 pedidos, um dia a cada 3 de 2024-01-01 a 2024-02-27; o cliente 7
#                 não existe em sp.customers (o join é LEFT: o pedido não se perde)
#   sp.customers  6 clientes, cada um numa região, com segmento e faixa (tier)
#   sp.regions    2 regiões, também com tier (nome que fica ambíguo a partir de pedidos)
#   sp.visits     200 visitas de clientes, um dia a cada 2
#   sp.stores     lojas, cada uma numa região: o 2º caminho pedidos → regiões
# Cada consulta confere com o SQL escrito à mão sobre as mesmas tabelas.
# ==============================================================================
source "$(dirname "${BASH_SOURCE[0]}")/lib.sh"

cleanup() {
    sql "DELETE FROM dag_semantic.semantic_versions WHERE name LIKE 'sp\_%'" >/dev/null
    sql "DROP SCHEMA IF EXISTS sp CASCADE" >/dev/null
}
cleanup

out=$(sql_script <<'SQL'
CREATE SCHEMA sp;
CREATE TABLE sp.regions (region_id INT PRIMARY KEY, region_name TEXT NOT NULL, tier TEXT NOT NULL);
INSERT INTO sp.regions VALUES (1, 'norte', 'a'), (2, 'sul', 'b');
CREATE TABLE sp.customers (customer_id INT PRIMARY KEY, region_id INT NOT NULL, segment TEXT NOT NULL,
                           tier TEXT NOT NULL, signup_date DATE NOT NULL);
INSERT INTO sp.customers
SELECT c, 1 + c % 2, CASE WHEN c % 3 = 0 THEN 'b2b' ELSE 'b2c' END,
       CASE WHEN c < 4 THEN 'gold' ELSE 'silver' END, DATE '2023-12-01' + c * 5
FROM generate_series(1, 6) c;
CREATE TABLE sp.orders (order_id INT PRIMARY KEY, customer_id INT NOT NULL, store_id INT NOT NULL,
                        ordered_at TIMESTAMP NOT NULL, channel TEXT NOT NULL, amount NUMERIC(10,2) NOT NULL);
INSERT INTO sp.orders
SELECT i, 1 + i % 7, 1 + i % 2,
       TIMESTAMP '2024-01-01 09:00' + ((i * 3) % 60) * INTERVAL '1 day',
       CASE WHEN i % 2 = 0 THEN 'web' ELSE 'store' END, (i * 13 % 90) + 10
FROM generate_series(1, 150) i;
CREATE TABLE sp.visits (visit_id INT PRIMARY KEY, customer_id INT NOT NULL, visited_on DATE NOT NULL);
INSERT INTO sp.visits SELECT v, 1 + v % 6, DATE '2024-01-01' + (v * 2) % 56 FROM generate_series(1, 200) v;
CREATE TABLE sp.stores (store_id INT PRIMARY KEY, region_id INT NOT NULL);
INSERT INTO sp.stores VALUES (1, 1), (2, 2);
-- Executa o SQL de explain_metrics, para conferir que é o mesmo que conduit.metrics roda
CREATE FUNCTION sp.run(p_sql TEXT) RETURNS JSONB LANGUAGE plpgsql AS $$
DECLARE v JSONB;
BEGIN
    EXECUTE format('SELECT COALESCE(jsonb_agg(to_jsonb(q)), ''[]'') FROM (%s) q', p_sql) INTO v;
    RETURN v;
END $$;
SQL
) || { echo "falha ao montar o cenário: $out"; exit 1; }

# same <nome> <sql à mão> <sql da camada>: mesmas linhas (multiconjunto) e não vazio
same() {
    expect_value "$1" "0|true" "WITH a AS ($2), b AS ($3)
        SELECT ((SELECT count(*) FROM (SELECT * FROM a EXCEPT ALL SELECT * FROM b) x)
              + (SELECT count(*) FROM (SELECT * FROM b EXCEPT ALL SELECT * FROM a) y))::TEXT
               || '|' || ((SELECT count(*) FROM a) > 0)::TEXT"
}
versions() { echo "SELECT string_agg(version, ',' ORDER BY version_id) FROM conduit.semantic_versions
                   WHERE kind = 'metric' AND name = '$1'"; }
metric_spec() { echo "SELECT spec FROM conduit.semantic_versions WHERE kind = 'metric' AND name = '$1' AND is_active"; }
# Os dias com pedidos (min..max), para as consultas à mão sobre o time spine
DAYS="generate_series((SELECT min(ordered_at)::DATE FROM sp.orders), (SELECT max(ordered_at)::DATE FROM sp.orders), INTERVAL '1 day')"

# ------------------------------------------------------------------------------
section "Construtor"
expect_value "metric derived monta expr e metrics" 'derived|a + b|["a", {"name": "b", "offset_window": "1 week"}]' \
    "SELECT (m->>'type') || '|' || (m->>'expr') || '|' || (m->'metrics')::TEXT
     FROM conduit.metric('sp_x', type => 'derived', expr => 'a + b',
                         metrics => '[\"a\", {\"name\": \"b\", \"offset_window\": \"1 week\"}]') m"
expect_value "metric cumulative monta window e grain_to_date" 'cumulative|7 days|false' \
    "SELECT (m->>'type') || '|' || (m->>'window') || '|' || (m ? 'grain_to_date')::TEXT
     FROM conduit.metric('sp_x', type => 'cumulative', measure => 'revenue', \"window\" => '7 days') m"

# ------------------------------------------------------------------------------
section "Deploy: modelos ligados por entidades"
expect_ok "deploy de pedidos, clientes, regiões e visitas" \
    "CALL conduit.deploy_semantic(jsonb_build_array(
        conduit.semantic_model('sp_orders', 'sp.orders',
            entities   => '{\"order\": {\"type\": \"primary\", \"expr\": \"order_id\"},
                            \"customer\": {\"type\": \"foreign\", \"expr\": \"customer_id\"},
                            \"store\": {\"type\": \"foreign\", \"expr\": \"store_id\"}}',
            dimensions => '{\"ordered_at\": {\"type\": \"time\"}, \"channel\": {}}',
            measures   => '{\"revenue\": {\"agg\": \"sum\", \"expr\": \"amount\"}, \"order_count\": {\"agg\": \"count\"}}'),
        conduit.semantic_model('sp_customers', 'sp.customers',
            entities   => '{\"customer\": {\"type\": \"primary\", \"expr\": \"customer_id\"},
                            \"region\": {\"type\": \"foreign\", \"expr\": \"region_id\"}}',
            dimensions => '{\"segment\": {}, \"tier\": {}, \"signup_date\": {\"type\": \"time\"}}',
            measures   => '{\"customer_count\": {\"agg\": \"count\"}}'),
        conduit.semantic_model('sp_regions', 'sp.regions',
            entities   => '{\"region\": {\"type\": \"primary\", \"expr\": \"region_id\"}}',
            dimensions => '{\"region_name\": {}, \"tier\": {}}',
            measures   => '{\"region_count\": {\"agg\": \"count\"}}'),
        conduit.semantic_model('sp_visits', 'sp.visits',
            entities   => '{\"visit\": {\"type\": \"primary\", \"expr\": \"visit_id\"},
                            \"customer\": {\"type\": \"foreign\", \"expr\": \"customer_id\"}}',
            dimensions => '{\"visited_on\": {\"type\": \"time\"}}',
            measures   => '{\"visits\": {\"agg\": \"count\"}}'),
        conduit.metric('sp_revenue', measure => 'revenue'),
        conduit.metric('sp_orders_n', measure => 'order_count'),
        conduit.metric('sp_visits_n', measure => 'visits'),
        conduit.metric('sp_customers_n', measure => 'customer_count'),
        conduit.metric('sp_b2b_revenue', measure => 'revenue', filter => 'segment = ''b2b'''),
        conduit.metric('sp_conversion', type => 'ratio', numerator => 'order_count', denominator => 'visits')))"
expect_error "caminho de join ambíguo é recusado (pedidos → clientes → regiões e pedidos → lojas → regiões)" \
    'caminho de join ambíguo de "sp_orders" até "sp_regions"' \
    "CALL conduit.deploy_semantic(conduit.semantic_model('sp_stores', 'sp.stores',
        entities => '{\"store\": {\"type\": \"primary\", \"expr\": \"store_id\"},
                      \"region\": {\"type\": \"foreign\", \"expr\": \"region_id\"}}'))"
expect_value "o modelo do caminho ambíguo não foi gravado" "0" \
    "SELECT count(*) FROM dag_semantic.semantic_versions WHERE name = 'sp_stores'"
expect_error "fanout no filtro de uma métrica é recusado no deploy" \
    'métrica "sp_bad": filter: fanout: "channel" \(modelo "sp_orders"\)' \
    "CALL conduit.deploy_semantic(conduit.metric('sp_bad', measure => 'customer_count', filter => 'channel = ''web'''))"
expect_error "nome ambíguo no filtro de uma métrica é recusado no deploy" 'métrica "sp_bad": filter: "tier" é ambíguo' \
    "CALL conduit.deploy_semantic(conduit.metric('sp_bad', measure => 'revenue', filter => 'tier = ''a'''))"

# ------------------------------------------------------------------------------
section "Deploy: derived e cumulative"
expect_ok "deploy das métricas derived e cumulative" \
    "CALL conduit.deploy_semantic(jsonb_build_array(
        conduit.metric('sp_revenue_growth', type => 'derived', expr => 'sp_revenue_wow / NULLIF(rev_prev, 0)',
            metrics => '[\"sp_revenue_wow\", {\"name\": \"sp_revenue\", \"alias\": \"rev_prev\", \"offset_window\": \"1 week\"}]'),
        conduit.metric('sp_revenue_wow', type => 'derived', expr => 'sp_revenue - rev_prev',
            metrics => '[\"sp_revenue\", {\"name\": \"sp_revenue\", \"alias\": \"rev_prev\", \"offset_window\": \"1 Week\"}]'),
        conduit.metric('sp_avg_order', type => 'derived', expr => 'round(sp_revenue / nullif(sp_orders_n, 0), 2)',
            metrics => '[\"sp_revenue\", \"sp_orders_n\"]'),
        conduit.metric('sp_revenue_7d', type => 'cumulative', measure => 'revenue', \"window\" => '7 days'),
        conduit.metric('sp_revenue_mtd', type => 'cumulative', measure => 'revenue', grain_to_date => 'month'),
        conduit.metric('sp_revenue_wtd', type => 'cumulative', measure => 'revenue', grain_to_date => 'week'),
        conduit.metric('sp_revenue_total', type => 'cumulative', measure => 'revenue')))"
expect_value "definição normalizada: entrada curta vira objeto, offset_window canônico, expr regerada" \
    'sp_revenue - rev_prev|[{"name": "sp_revenue"}, {"name": "sp_revenue", "alias": "rev_prev", "offset_window": "1 week"}]' \
    "SELECT (spec->>'expr') || '|' || (spec->'metrics')::TEXT FROM ($(metric_spec sp_revenue_wow)) s"
expect_value "conduit.semantic_metrics: derived sem modelo, cumulative com o da medida" "derived||cumulative|sp_orders" \
    "SELECT (SELECT type || '|' || COALESCE(model, '') FROM conduit.semantic_metrics WHERE name = 'sp_revenue_wow') || '|' ||
            (SELECT type || '|' || model FROM conduit.semantic_metrics WHERE name = 'sp_revenue_7d')"
expect_error "derived sem expr é recusada" 'métrica "sp_bad": derived exige expr e metrics' \
    "CALL conduit.deploy_semantic(conduit.metric('sp_bad', type => 'derived', metrics => '[\"sp_revenue\"]'))"
expect_error "derived com measure é recusada" 'métrica "sp_bad": measure não vale para métricas derived' \
    "CALL conduit.deploy_semantic(conduit.metric('sp_bad', type => 'derived', measure => 'revenue',
        expr => 'sp_revenue', metrics => '[\"sp_revenue\"]'))"
expect_error "derived: nome fora das entradas é recusado" 'métrica "sp_bad": expr: "amount" não é uma das métricas de entrada' \
    "CALL conduit.deploy_semantic(conduit.metric('sp_bad', type => 'derived', expr => 'sp_revenue + amount',
        metrics => '[\"sp_revenue\"]'))"
expect_error "derived: função fora da lista é recusada" 'métrica "sp_bad": expr: função "pg_sleep" não permitida' \
    "CALL conduit.deploy_semantic(conduit.metric('sp_bad', type => 'derived', expr => 'sp_revenue + pg_sleep(1)',
        metrics => '[\"sp_revenue\"]'))"
expect_error "derived: ; e aspas são recusados" 'métrica "sp_bad": expr: caractere inesperado' \
    "CALL conduit.deploy_semantic(conduit.metric('sp_bad', type => 'derived', expr => 'sp_revenue; DROP TABLE sp.orders',
        metrics => '[\"sp_revenue\"]'))"
expect_error "derived: expressão mal formada é recusada no deploy" 'métrica "sp_bad": expr' \
    "CALL conduit.deploy_semantic(conduit.metric('sp_bad', type => 'derived', expr => 'sp_revenue * / 2',
        metrics => '[\"sp_revenue\"]'))"
expect_error "derived: métrica de entrada inexistente é recusada" 'métrica "sp_bad": métrica de entrada "sp_nada" não existe' \
    "CALL conduit.deploy_semantic(conduit.metric('sp_bad', type => 'derived', expr => 'sp_nada', metrics => '[\"sp_nada\"]'))"
expect_error "derived: entrada repetida sem alias é recusada" 'métrica "sp_bad": entrada "sp_revenue" repetida' \
    "CALL conduit.deploy_semantic(conduit.metric('sp_bad', type => 'derived', expr => 'sp_revenue',
        metrics => '[\"sp_revenue\", {\"name\": \"sp_revenue\", \"offset_window\": \"1 day\"}]'))"
expect_error "derived: offset_window fora do formato é recusado" 'métrica "sp_bad": offset_window "1 hour" inválido' \
    "CALL conduit.deploy_semantic(conduit.metric('sp_bad', type => 'derived', expr => 'x',
        metrics => '[{\"name\": \"sp_revenue\", \"alias\": \"x\", \"offset_window\": \"1 hour\"}]'))"
expect_error "derived que usa a si mesma é ciclo" 'ciclo entre métricas: sp_self → sp_self' \
    "CALL conduit.deploy_semantic(conduit.metric('sp_self', type => 'derived', expr => 'sp_self', metrics => '[\"sp_self\"]'))"
expect_ok "métricas para o ciclo: sp_cyc_a simple, sp_cyc_b derived sobre ela" \
    "CALL conduit.deploy_semantic(jsonb_build_array(
        conduit.metric('sp_cyc_a', measure => 'revenue'),
        conduit.metric('sp_cyc_b', type => 'derived', expr => 'sp_cyc_a * 2', metrics => '[\"sp_cyc_a\"]')))"
expect_error "ciclo entre métricas derived é recusado no deploy" 'ciclo entre métricas: sp_cyc_a → sp_cyc_b → sp_cyc_a' \
    "CALL conduit.deploy_semantic(conduit.metric('sp_cyc_a', type => 'derived', expr => 'sp_cyc_b + 1', metrics => '[\"sp_cyc_b\"]'))"
expect_value "sp_cyc_a continua simple, na primeira versão" "simple|v1.0.0" \
    "SELECT type || '|' || version FROM conduit.semantic_metrics WHERE name = 'sp_cyc_a'"
expect_error "cumulative com window e grain_to_date é recusada" 'métrica "sp_bad": cumulative aceita window ou grain_to_date, não os dois' \
    "CALL conduit.deploy_semantic(conduit.metric('sp_bad', type => 'cumulative', measure => 'revenue',
        \"window\" => '7 days', grain_to_date => 'month'))"
expect_error "cumulative com window fora do formato é recusada" 'métrica "sp_bad": window "7 hours" inválido' \
    "CALL conduit.deploy_semantic(conduit.metric('sp_bad', type => 'cumulative', measure => 'revenue', \"window\" => '7 hours'))"
expect_error "cumulative com grain_to_date desconhecido é recusada" 'métrica "sp_bad": grain_to_date "year" inválido' \
    "CALL conduit.deploy_semantic(conduit.metric('sp_bad', type => 'cumulative', measure => 'revenue', grain_to_date => 'year'))"
expect_error "cumulative sobre medida sem tempo de agregação é recusada" 'medida "region_count" não tem dimensão de tempo de agregação' \
    "CALL conduit.deploy_semantic(conduit.metric('sp_bad', type => 'cumulative', measure => 'region_count'))"
expect_value "nada foi gravado pelos deploys recusados" "0" \
    "SELECT count(*) FROM dag_semantic.semantic_versions WHERE name IN ('sp_bad', 'sp_self')"

# ------------------------------------------------------------------------------
section "Deploy: versões de derived e cumulative"
expect_match "a mesma expr escrita de outro jeito não cria versão" 'idêntic' \
    "CALL conduit.deploy_semantic(conduit.metric('sp_revenue_wow', type => 'derived', expr => 'SP_REVENUE-rev_prev',
        metrics => '[{\"name\": \"sp_revenue\"}, {\"name\": \"sp_revenue\", \"alias\": \"rev_prev\", \"offset_window\": \"1 weeks\"}]'))"
expect_ok "expr nova é MINOR" \
    "CALL conduit.deploy_semantic(conduit.metric('sp_revenue_wow', type => 'derived', expr => '(sp_revenue - rev_prev)',
        metrics => '[\"sp_revenue\", {\"name\": \"sp_revenue\", \"alias\": \"rev_prev\", \"offset_window\": \"1 week\"}]'))"
expect_ok "entrada com offset_window onde não havia é MAJOR (passa a exigir metric_time)" \
    "CALL conduit.deploy_semantic(conduit.metric('sp_avg_order', type => 'derived', expr => 'round(sp_revenue / nullif(sp_orders_n, 0), 2)',
        metrics => '[\"sp_revenue\", {\"name\": \"sp_orders_n\", \"offset_window\": \"1 day\"}]'))"
expect_ok "e voltar sem offset_window é MINOR" \
    "CALL conduit.deploy_semantic(conduit.metric('sp_avg_order', type => 'derived', expr => 'round(sp_revenue / nullif(sp_orders_n, 0), 2)',
        metrics => '[\"sp_revenue\", \"sp_orders_n\"]'))"
expect_ok "window novo é MINOR" \
    "CALL conduit.deploy_semantic(conduit.metric('sp_revenue_7d', type => 'cumulative', measure => 'revenue', \"window\" => '14 days'))"
expect_ok "label é PATCH" \
    "CALL conduit.deploy_semantic(conduit.metric('sp_revenue_7d', type => 'cumulative', measure => 'revenue', \"window\" => '14 days',
        label => 'Receita 14 dias'))"
expect_ok "grain_to_date mais grosso é MINOR" \
    "CALL conduit.deploy_semantic(conduit.metric('sp_revenue_wtd', type => 'cumulative', measure => 'revenue', grain_to_date => 'month'))"
expect_ok "grain_to_date mais fino é MAJOR" \
    "CALL conduit.deploy_semantic(conduit.metric('sp_revenue_wtd', type => 'cumulative', measure => 'revenue', grain_to_date => 'week'))"
expect_ok "e de volta ao window de 7 dias (MINOR)" \
    "CALL conduit.deploy_semantic(conduit.metric('sp_revenue_7d', type => 'cumulative', measure => 'revenue', \"window\" => '7 days',
        label => 'Receita 14 dias'))"
expect_value "histórico da derived" "v1.0.0,v1.1.0" "$(versions sp_revenue_wow)"
expect_value "histórico da derived com offset adicionado e removido" "v1.0.0,v2.0.0,v2.1.0" "$(versions sp_avg_order)"
expect_value "histórico da cumulative com window" "v1.0.0,v1.1.0,v1.1.1,v1.2.0" "$(versions sp_revenue_7d)"
expect_value "histórico da cumulative com grain_to_date" "v1.0.0,v1.1.0,v2.0.0" "$(versions sp_revenue_wtd)"
expect_match "o resumo diz o que mudou na derived" '\[MAJOR\] \[CHANGED\] metrics' \
    "SELECT change_summary FROM conduit.semantic_versions WHERE name = 'sp_avg_order' AND version = 'v2.0.0'"

# ------------------------------------------------------------------------------
section "Consulta: joins por entidades"
same "dimensão de outro modelo (pedidos → clientes), LEFT JOIN" \
    "SELECT c.segment, sum(o.amount) FROM sp.orders o LEFT JOIN sp.customers c ON c.customer_id = o.customer_id GROUP BY 1" \
    "SELECT * FROM conduit.metrics_rows(ARRAY['sp_revenue'], ARRAY['segment']) AS r(s TEXT, v NUMERIC)"
same "dois saltos (pedidos → clientes → regiões) e dimensão local" \
    "SELECT r.region_name, o.channel, sum(o.amount), count(*)::NUMERIC
     FROM sp.orders o LEFT JOIN sp.customers c ON c.customer_id = o.customer_id
                      LEFT JOIN sp.regions r ON r.region_id = c.region_id
     GROUP BY 1, 2" \
    "SELECT * FROM conduit.metrics_rows(ARRAY['sp_revenue', 'sp_orders_n'], ARRAY['region_name', 'channel'])
         AS r(rn TEXT, ch TEXT, v NUMERIC, n NUMERIC)"
same "where e filtro de métrica com dimensões de outro modelo" \
    "SELECT o.channel, sum(o.amount) FILTER (WHERE c.segment = 'b2b'), sum(o.amount)
     FROM sp.orders o LEFT JOIN sp.customers c ON c.customer_id = o.customer_id
                      LEFT JOIN sp.regions r ON r.region_id = c.region_id
     WHERE r.region_name = 'sul' GROUP BY 1" \
    "SELECT * FROM conduit.metrics_rows(ARRAY['sp_b2b_revenue', 'sp_revenue'], ARRAY['channel'], 'region_name = ''sul''')
         AS r(ch TEXT, b NUMERIC, v NUMERIC)"
same "métricas de dois modelos na mesma consulta, pela dimensão comum e por semana" \
    "WITH a AS (SELECT c.segment, date_trunc('week', o.ordered_at)::DATE AS w, sum(o.amount) AS v
                FROM sp.orders o LEFT JOIN sp.customers c ON c.customer_id = o.customer_id GROUP BY 1, 2),
          b AS (SELECT c.segment, date_trunc('week', v.visited_on)::DATE AS w, count(*)::NUMERIC AS n
                FROM sp.visits v LEFT JOIN sp.customers c ON c.customer_id = v.customer_id GROUP BY 1, 2)
     SELECT COALESCE(a.segment, b.segment), COALESCE(a.w, b.w), a.v, b.n
     FROM a FULL JOIN b ON a.segment IS NOT DISTINCT FROM b.segment AND a.w = b.w" \
    "SELECT * FROM conduit.metrics_rows(ARRAY['sp_revenue', 'sp_visits_n'], ARRAY['segment', 'metric_time'], NULL, 'week')
         AS r(s TEXT, w DATE, v NUMERIC, n NUMERIC)"
same "ratio entre modelos (pedidos ÷ visitas) por cliente" \
    "WITH a AS (SELECT customer_id, count(*)::NUMERIC AS n FROM sp.orders GROUP BY 1),
          b AS (SELECT customer_id, count(*)::NUMERIC AS n FROM sp.visits GROUP BY 1)
     SELECT COALESCE(a.customer_id, b.customer_id), a.n / NULLIF(b.n, 0) FROM a FULL JOIN b ON a.customer_id = b.customer_id" \
    "SELECT * FROM conduit.metrics_rows(ARRAY['sp_conversion'], ARRAY['customer']) AS r(c INT, v NUMERIC)"
same "entidade comum: clientes (modelo dono) e pedidos" \
    "SELECT c.customer_id, (SELECT sum(amount) FROM sp.orders o WHERE o.customer_id = c.customer_id), 1::NUMERIC
     FROM sp.customers c
     UNION ALL SELECT 7, (SELECT sum(amount) FROM sp.orders WHERE customer_id = 7), NULL" \
    "SELECT * FROM conduit.metrics_rows(ARRAY['sp_revenue', 'sp_customers_n'], ARRAY['customer']) AS r(c INT, v NUMERIC, n NUMERIC)"
same "nome local tem precedência: tier de clientes, a partir de clientes" \
    "SELECT tier, count(*)::NUMERIC FROM sp.customers GROUP BY 1" \
    "SELECT * FROM conduit.metrics_rows(ARRAY['sp_customers_n'], ARRAY['tier']) AS r(t TEXT, n NUMERIC)"
expect_match "explain_metrics mostra os joins, com as colunas de cada modelo" \
    'LEFT JOIN \(SELECT .*FROM sp\.customers\) _j1 ON .*LEFT JOIN \(SELECT .*FROM sp\.regions\) _j[0-9]+ ON' \
    "SELECT regexp_replace(conduit.explain_metrics(ARRAY['sp_revenue'], ARRAY['region_name']), '\s+', ' ', 'g')"
expect_value "sem dimensão de outro modelo, o SQL não faz join" "f" \
    "SELECT conduit.explain_metrics(ARRAY['sp_revenue'], ARRAY['channel']) LIKE '%JOIN%'"

# ------------------------------------------------------------------------------
section "Consulta: fanout e nomes ambíguos"
expect_error "fanout no group_by: contar clientes por canal do pedido multiplicaria clientes" \
    'group_by: fanout: "channel" \(modelo "sp_orders"\)' \
    "SELECT conduit.metrics(ARRAY['sp_customers_n'], ARRAY['channel'])"
expect_error "fanout no where" 'where: fanout: "visited_on" \(modelo "sp_visits"\)' \
    "SELECT conduit.metrics(ARRAY['sp_customers_n'], NULL, 'visited_on > ''2024-01-10''')"
expect_error "fanout de uma métrica dentro de uma consulta com várias" 'fanout: "channel"' \
    "SELECT conduit.metrics(ARRAY['sp_revenue', 'sp_customers_n'], ARRAY['channel'])"
expect_error "nome de dois modelos alcançáveis é ambíguo" 'group_by: "tier" é ambíguo: sp_customers, sp_regions' \
    "SELECT conduit.metrics(ARRAY['sp_revenue'], ARRAY['tier'])"
expect_error "dimensão que nenhum modelo ligado tem" 'group_by: "cor" não é dimensão nem entidade do modelo "sp_orders"' \
    "SELECT conduit.metrics(ARRAY['sp_revenue'], ARRAY['cor'])"

# ------------------------------------------------------------------------------
section "Consulta: derived"
same "derived sem offset, sem group_by" \
    "SELECT round(sum(amount) / NULLIF(count(*), 0), 2) FROM sp.orders" \
    "SELECT * FROM conduit.metrics_rows(ARRAY['sp_avg_order']) AS r(v NUMERIC)"
same "derived com offset_window: receita da semana menos a da anterior" \
    "WITH cur AS (SELECT date_trunc('week', ordered_at)::DATE AS w, sum(amount) AS s FROM sp.orders GROUP BY 1),
          prev AS (SELECT date_trunc('week', ordered_at + INTERVAL '1 week')::DATE AS w, sum(amount) AS s FROM sp.orders GROUP BY 1)
     SELECT COALESCE(cur.w, prev.w), cur.s, cur.s - prev.s, (cur.s - prev.s) / NULLIF(prev.s, 0)
     FROM cur FULL JOIN prev ON cur.w = prev.w" \
    "SELECT * FROM conduit.metrics_rows(ARRAY['sp_revenue', 'sp_revenue_wow', 'sp_revenue_growth'], ARRAY['metric_time'], NULL, 'week')
         AS r(w DATE, v NUMERIC, wow NUMERIC, g NUMERIC)"
same "offset_window com where em metric_time (filtra o período mostrado) e outra dimensão" \
    "WITH cur AS (SELECT date_trunc('week', ordered_at)::DATE AS w, channel, sum(amount) AS s FROM sp.orders
                  WHERE ordered_at >= '2024-02-01' GROUP BY 1, 2),
          prev AS (SELECT date_trunc('week', ordered_at + INTERVAL '1 week')::DATE AS w, channel, sum(amount) AS s FROM sp.orders
                   WHERE ordered_at + INTERVAL '1 week' >= '2024-02-01' GROUP BY 1, 2)
     SELECT COALESCE(cur.w, prev.w), COALESCE(cur.channel, prev.channel), cur.s - prev.s
     FROM cur FULL JOIN prev ON cur.w = prev.w AND cur.channel = prev.channel" \
    "SELECT * FROM conduit.metrics_rows(ARRAY['sp_revenue_wow'], ARRAY['metric_time', 'channel'], 'metric_time >= ''2024-02-01''', 'week')
         AS r(w DATE, ch TEXT, wow NUMERIC)"
expect_match "explain_metrics mostra o deslocamento da offset_window" "ordered_at \+ INTERVAL '7 days'" \
    "SELECT conduit.explain_metrics(ARRAY['sp_revenue_wow'], ARRAY['metric_time'], NULL, 'week')"
expect_error "offset_window exige metric_time" 'métrica "sp_revenue_growth": offset_window exige metric_time em group_by' \
    "SELECT conduit.metrics(ARRAY['sp_revenue_growth'], ARRAY['channel'])"

# ------------------------------------------------------------------------------
section "Consulta: cumulative sobre o time spine"
same "window de 7 dias, por dia" \
    "SELECT d::DATE, (SELECT sum(amount) FROM sp.orders WHERE ordered_at >= d - INTERVAL '6 days' AND ordered_at < d + INTERVAL '1 day')
     FROM $DAYS d" \
    "SELECT * FROM conduit.metrics_rows(ARRAY['sp_revenue_7d'], ARRAY['metric_time']) AS r(d DATE, v NUMERIC)"
same "window com where em metric_time: só os dias pedidos, mas a janela olha para trás" \
    "SELECT d::DATE, (SELECT sum(amount) FROM sp.orders WHERE ordered_at >= d - INTERVAL '6 days' AND ordered_at < d + INTERVAL '1 day')
     FROM $DAYS d WHERE d >= '2024-02-01'" \
    "SELECT * FROM conduit.metrics_rows(ARRAY['sp_revenue_7d'], ARRAY['metric_time'], 'metric_time >= ''2024-02-01''')
         AS r(d DATE, v NUMERIC)"
same "grain_to_date month, por semana (acumulado do mês até o fim de cada semana)" \
    "SELECT w, v FROM (
         SELECT w, (SELECT sum(amount) FROM sp.orders
                    WHERE ordered_at >= date_trunc('month', w + 6) AND ordered_at < w + 7) AS v
         FROM (SELECT DISTINCT date_trunc('week', d)::DATE AS w FROM $DAYS d) x) y
     WHERE v IS NOT NULL" \
    "SELECT * FROM conduit.metrics_rows(ARRAY['sp_revenue_mtd'], ARRAY['metric_time'], NULL, 'week') AS r(w DATE, v NUMERIC)"
same "desde o início, por mês e canal, junto com a métrica simple" \
    "SELECT m, ch, (SELECT sum(amount) FROM sp.orders WHERE channel = ch AND ordered_at < m + INTERVAL '1 month'),
            (SELECT sum(amount) FROM sp.orders WHERE channel = ch AND date_trunc('month', ordered_at) = m)
     FROM (SELECT DISTINCT date_trunc('month', d)::DATE AS m FROM $DAYS d) x CROSS JOIN (VALUES ('web'), ('store')) c(ch)" \
    "SELECT * FROM conduit.metrics_rows(ARRAY['sp_revenue_total', 'sp_revenue'], ARRAY['metric_time', 'channel'], NULL, 'month')
         AS r(m DATE, ch TEXT, t NUMERIC, v NUMERIC)"
expect_match "explain_metrics mostra o time spine e a janela" "FROM dag_semantic\.time_spine.*INTERVAL '7 days'" \
    "SELECT regexp_replace(conduit.explain_metrics(ARRAY['sp_revenue_7d'], ARRAY['metric_time']), '\s+', ' ', 'g')"
expect_value "explain_metrics devolve o SQL que conduit.metrics executa (joins, derived, cumulative)" "t" \
    "SELECT sp.run(conduit.explain_metrics(ARRAY['sp_revenue_mtd', 'sp_revenue_wow', 'sp_visits_n'],
                                           ARRAY['metric_time', 'segment'], 'segment = ''b2c''', 'month'))
          = conduit.metrics(ARRAY['sp_revenue_mtd', 'sp_revenue_wow', 'sp_visits_n'],
                            ARRAY['metric_time', 'segment'], 'segment = ''b2c''', 'month')"
expect_error "cumulative exige metric_time" 'métrica "sp_revenue_7d": cumulative exige metric_time em group_by' \
    "SELECT conduit.metrics(ARRAY['sp_revenue_7d'])"
expect_error "grain_to_date mais fino que o grão da consulta" 'métrica "sp_revenue_wtd": grain_to_date week é mais fino que o grão da consulta \(month\)' \
    "SELECT conduit.metrics(ARRAY['sp_revenue_wtd'], ARRAY['metric_time'], NULL, 'month')"

cleanup
finish
