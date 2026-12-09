#!/bin/bash
# ==============================================================================
# Camada semântica, fase 1 (#95, parte da #71): modelos semânticos, medidas,
# métricas simple/ratio, deploy versionado, time spine e consulta
# (conduit.metrics, conduit.metrics_rows, conduit.explain_metrics).
#
# Modelo de teste próprio (schema st), com dados determinísticos:
#   st.orders     200 pedidos em dias pares de 2024-01-01 a 2024-02-08 (dias ímpares
#                 vazios, para o preenchimento pelo time spine); canal NULL em 1/3
#   st.customers  7 clientes, com o mês de cadastro (dimensão de grão mensal)
# Cada métrica confere com o SQL escrito à mão sobre as mesmas tabelas.
# ==============================================================================
source "$(dirname "${BASH_SOURCE[0]}")/lib.sh"

cleanup() {
    sql "DELETE FROM dag_semantic.semantic_versions WHERE name LIKE 'st\_%'" >/dev/null
    sql "DROP SCHEMA IF EXISTS st CASCADE" >/dev/null
}
cleanup

out=$(sql_script <<'SQL'
CREATE SCHEMA st;
CREATE TABLE st.orders (
    order_id    INT PRIMARY KEY,
    customer_id INT NOT NULL,
    ordered_at  TIMESTAMP NOT NULL,
    shipped_on  DATE,
    status      TEXT NOT NULL,
    channel     TEXT,
    amount      NUMERIC(10,2) NOT NULL,
    is_gift     BOOLEAN NOT NULL
);
INSERT INTO st.orders
SELECT i, 1 + i % 7,
       TIMESTAMP '2024-01-01 08:00' + ((i % 20) * 2) * INTERVAL '1 day' + (i % 5) * INTERVAL '1 hour',
       CASE WHEN i % 4 <> 0 AND i % 3 <> 0 THEN DATE '2024-01-01' + (i % 20) * 2 + i % 3 END,
       CASE WHEN i % 4 = 0 THEN 'CANCELLED' WHEN i % 3 = 0 THEN 'PENDING' ELSE 'PAID' END,
       CASE i % 3 WHEN 0 THEN 'web' WHEN 1 THEN 'store' END,
       (i * 7 % 100) + 0.5,
       i % 5 = 0
FROM generate_series(1, 200) i;
CREATE TABLE st.customers (customer_id INT PRIMARY KEY, segment TEXT, signup_month DATE);
INSERT INTO st.customers SELECT c, CASE WHEN c % 2 = 0 THEN 'b2b' ELSE 'b2c' END,
                                DATE '2023-01-01' + (c || ' months')::INTERVAL
FROM generate_series(1, 7) c;
CREATE VIEW st.segments AS SELECT segment, count(*) AS customers FROM st.customers GROUP BY 1;
-- Executa o SQL de explain_metrics, para conferir que é o mesmo que conduit.metrics roda
CREATE FUNCTION st.run(p_sql TEXT) RETURNS JSONB LANGUAGE plpgsql AS $$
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

# Modelo de pedidos; $1 = medidas extras (JSON, começando com vírgula), $2 = descrição
orders_model() {
    echo "conduit.semantic_model('st_orders',
        source     => 'st.orders',
        entities   => '{\"order\": {\"type\": \"primary\", \"expr\": \"order_id\"},
                        \"customer\": {\"type\": \"foreign\", \"expr\": \"customer_id\"}}',
        dimensions => '{\"ordered_at\": {\"type\": \"time\", \"grain\": \"day\"},
                        \"shipped_on\": {\"type\": \"time\", \"grain\": \"day\"},
                        \"status\": {}, \"channel\": {\"type\": \"categorical\"}, \"is_gift\": {}}',
        measures   => '{\"orders\": {\"agg\": \"count\"},
                        \"revenue\": {\"agg\": \"sum\", \"expr\": \"amount\"},
                        \"paid_orders\": {\"agg\": \"sum_boolean\", \"expr\": \"status = ''PAID''\"},
                        \"buyers\": {\"agg\": \"count_distinct\", \"expr\": \"customer_id\"},
                        \"avg_ticket\": {\"agg\": \"avg\", \"expr\": \"amount\"},
                        \"amount_p90\": {\"agg\": \"percentile\", \"p\": 0.9, \"expr\": \"amount\"},
                        \"first_order\": {\"agg\": \"min\", \"expr\": \"ordered_at\"},
                        \"max_amount\": {\"agg\": \"max\", \"expr\": \"amount\"},
                        \"shipped_revenue\": {\"agg\": \"sum\", \"expr\": \"amount\", \"agg_time_dimension\": \"shipped_on\"}
                        ${1:-}}',
        agg_time_dimension => 'ordered_at',
        description => '${2:-pedidos}')"
}
deploy_orders() { echo "CALL conduit.deploy_semantic($(orders_model "$@"))"; }
model_versions() { echo "SELECT string_agg(version, ',' ORDER BY version_id) FROM conduit.semantic_versions
                         WHERE kind = 'semantic_model' AND name = '$1'"; }

# ------------------------------------------------------------------------------
section "Construtores"
expect_value "semantic_model monta o JSON só com os parâmetros passados" \
    'semantic_model|st_x|st.orders|{"order": "primary"}|false' \
    "SELECT m->>'kind' || '|' || (m->>'name') || '|' || (m->>'source') || '|' || (m->'entities')::TEXT || '|' || (m ? 'description')::TEXT
     FROM conduit.semantic_model('st_x', 'st.orders', entities => '{\"order\": \"primary\"}') m"
expect_value "metric ratio monta o JSON" 'metric|st_r|ratio|a|b' \
    "SELECT m->>'kind' || '|' || (m->>'name') || '|' || (m->>'type') || '|' || (m->>'numerator') || '|' || (m->>'denominator')
     FROM conduit.metric('st_r', type => 'ratio', numerator => 'a', denominator => 'b') m"

# ------------------------------------------------------------------------------
section "Deploy: validação"
expect_error "tabela inexistente é recusada" 'modelo "st_bad": source "st.nao_existe" não existe' \
    "CALL conduit.deploy_semantic(conduit.semantic_model('st_bad', 'st.nao_existe',
        measures => '{\"n\": {\"agg\": \"count\"}}'))"
expect_error "coluna inexistente numa dimensão é recusada" 'modelo "st_bad": dimensão "regiao": expressão inválida' \
    "CALL conduit.deploy_semantic(conduit.semantic_model('st_bad', 'st.orders',
        dimensions => '{\"regiao\": {}}'))"
expect_error "coluna inexistente numa medida é recusada" 'modelo "st_bad": medida "total": expressão inválida' \
    "CALL conduit.deploy_semantic(conduit.semantic_model('st_bad', 'st.orders',
        measures => '{\"total\": {\"agg\": \"sum\", \"expr\": \"valor\"}}'))"
expect_error "agregação desconhecida é recusada" 'medida "n": agg "median" inválido' \
    "CALL conduit.deploy_semantic(conduit.semantic_model('st_bad', 'st.orders',
        measures => '{\"n\": {\"agg\": \"median\", \"expr\": \"amount\"}}'))"
expect_error "percentile exige p entre 0 e 1" 'medida "p": percentile exige "p" entre 0 e 1' \
    "CALL conduit.deploy_semantic(conduit.semantic_model('st_bad', 'st.orders',
        measures => '{\"p\": {\"agg\": \"percentile\", \"expr\": \"amount\"}}'))"
expect_error "sum_boolean exige expressão booleana" 'medida "b": sum_boolean exige uma expressão booleana' \
    "CALL conduit.deploy_semantic(conduit.semantic_model('st_bad', 'st.orders',
        measures => '{\"b\": {\"agg\": \"sum_boolean\", \"expr\": \"amount\"}}'))"
expect_error "dimensão de tempo exige date ou timestamp" 'dimensão "status": tipo time exige date ou timestamp' \
    "CALL conduit.deploy_semantic(conduit.semantic_model('st_bad', 'st.orders',
        dimensions => '{\"status\": {\"type\": \"time\"}}'))"
expect_error "grão de dimensão fora de day/week/month é recusado" 'grain "hour" inválido' \
    "CALL conduit.deploy_semantic(conduit.semantic_model('st_bad', 'st.orders',
        dimensions => '{\"ordered_at\": {\"type\": \"time\", \"grain\": \"hour\"}}'))"
expect_error "nome fora do padrão é recusado" 'nome "Bad-Name" inválido' \
    "CALL conduit.deploy_semantic(conduit.semantic_model('Bad-Name', 'st.orders'))"
expect_error "nome repetido entre dimensão e medida é recusado" 'modelo "st_bad": "amount" é declarado mais de uma vez' \
    "CALL conduit.deploy_semantic(conduit.semantic_model('st_bad', 'st.orders',
        dimensions => '{\"amount\": {}}', measures => '{\"amount\": {\"agg\": \"sum\"}}'))"
expect_error "duas entidades primary no mesmo modelo são recusadas" 'modelo "st_bad": mais de uma entidade primary' \
    "CALL conduit.deploy_semantic(conduit.semantic_model('st_bad', 'st.orders',
        entities => '{\"order\": {\"type\": \"primary\", \"expr\": \"order_id\"}, \"cust\": {\"type\": \"primary\", \"expr\": \"customer_id\"}}'))"
expect_error "entidade primary que se repete nos dados não é unívoca" 'entidade "customer" \(primary\) não é unívoca em st.orders' \
    "CALL conduit.deploy_semantic(conduit.semantic_model('st_bad', 'st.orders',
        entities => '{\"customer\": {\"type\": \"primary\", \"expr\": \"customer_id\"}}'))"
expect_error "tipo de entidade desconhecido é recusado" 'entidade "order": type "key" inválido' \
    "CALL conduit.deploy_semantic(conduit.semantic_model('st_bad', 'st.orders', entities => '{\"order\": \"key\"}'))"
expect_error "expressão com ; é recusada" 'expressão de "x" não pode conter' \
    "CALL conduit.deploy_semantic(conduit.semantic_model('st_bad', 'st.orders',
        measures => '{\"x\": {\"agg\": \"sum\", \"expr\": \"amount); DROP TABLE st.orders; --\"}}'))"
expect_error "dois tempos sem agg_time_dimension: a medida fica sem tempo de agregação" 'medida "orders": defina agg_time_dimension' \
    "CALL conduit.deploy_semantic(conduit.semantic_model('st_bad', 'st.orders',
        dimensions => '{\"ordered_at\": {\"type\": \"time\"}, \"shipped_on\": {\"type\": \"time\"}}',
        measures => '{\"orders\": {\"agg\": \"count\"}}'))"
expect_value "nada foi gravado pelos deploys recusados" "0" \
    "SELECT count(*) FROM dag_semantic.semantic_versions WHERE name = 'st_bad'"
expect_error "deploy semântico não roda numa réplica" 'execute conduit.deploy_semantic no primário' \
    "SET dag_engine.test_as_replica = on; $(deploy_orders)"

# ------------------------------------------------------------------------------
section "Deploy: versões"
expect_value "validate_semantic simula o primeiro deploy sem gravar" "semantic_model|st_orders|INITIAL|v1.0.0|0" \
    "SELECT v.kind || '|' || v.name || '|' || v.bump || '|' || v.suggested_version || '|'
            || (SELECT count(*) FROM dag_semantic.semantic_versions WHERE name = 'st_orders')
     FROM conduit.validate_semantic($(orders_model)) v"
expect_ok "deploy do modelo de pedidos" "$(deploy_orders)"
expect_value "primeira versão v1.0.0, ativa" "v1.0.0|true" \
    "SELECT version || '|' || is_active FROM conduit.semantic_versions WHERE name = 'st_orders'"
expect_match "redeploy idêntico não cria versão" 'idêntic' "$(deploy_orders)"
expect_value "continua uma versão" "v1.0.0" "$(model_versions st_orders)"
expect_ok "redeploy com as dimensões na forma longa não cria versão (spec normalizado)" \
    "CALL conduit.deploy_semantic(jsonb_set($(orders_model), '{dimensions,status}', '{\"type\": \"categorical\", \"expr\": \"status\"}'))"
expect_value "ainda uma versão" "v1.0.0" "$(model_versions st_orders)"
expect_ok "medida nova é MINOR" "$(deploy_orders ', "gift_orders": {"agg": "sum_boolean", "expr": "is_gift"}')"
expect_ok "descrição nova é PATCH" "$(deploy_orders ', "gift_orders": {"agg": "sum_boolean", "expr": "is_gift"}' 'pedidos da loja')"
expect_ok "medida removida é MAJOR" "$(deploy_orders '' 'pedidos da loja')"
expect_value "histórico: v1.0.0 → v1.1.0 → v1.1.1 → v2.0.0, só a última ativa" "v1.0.0,v1.1.0,v1.1.1,v2.0.0|1" \
    "SELECT string_agg(version, ',' ORDER BY version_id) || '|' || count(*) FILTER (WHERE is_active)
     FROM conduit.semantic_versions WHERE name = 'st_orders'"
expect_match "o resumo da mudança diz o que mudou" '\[MAJOR\] \[REMOVED\] medida gift_orders' \
    "SELECT change_summary FROM conduit.semantic_versions WHERE name = 'st_orders' AND version = 'v2.0.0'"
expect_value "cada versão aponta para a anterior" "v1.1.1" \
    "SELECT parent_version FROM conduit.semantic_versions WHERE name = 'st_orders' AND version = 'v2.0.0'"
expect_value "diff_semantic entre duas versões" "MINOR|ADDED|medida gift_orders" \
    "SELECT string_agg(bump || '|' || change || '|' || item, ',')
     FROM conduit.diff_semantic((SELECT version_id FROM conduit.semantic_versions WHERE name = 'st_orders' AND version = 'v1.0.0'),
                                (SELECT version_id FROM conduit.semantic_versions WHERE name = 'st_orders' AND version = 'v1.1.0'))"
expect_value "conduit.semantic_models mostra o modelo ativo" "st_orders|v2.0.0|st.orders|9" \
    "SELECT name || '|' || version || '|' || source || '|' || (SELECT count(*) FROM jsonb_object_keys(measures))
     FROM conduit.semantic_models WHERE name = 'st_orders'"

expect_ok "deploy de várias métricas de uma vez" \
    "CALL conduit.deploy_semantic(jsonb_build_array(
        conduit.metric('st_revenue', measure => 'revenue', description => 'receita'),
        conduit.metric('st_web_revenue', measure => 'revenue', filter => 'channel = ''web'''),
        conduit.metric('st_paid_rate', type => 'ratio', numerator => 'paid_orders', denominator => 'orders'),
        conduit.metric('st_order_count', measure => 'orders'),
        conduit.metric('st_buyers', measure => 'buyers'),
        conduit.metric('st_avg_ticket', measure => 'avg_ticket'),
        conduit.metric('st_amount_p90', measure => 'amount_p90'),
        conduit.metric('st_first_order', measure => 'first_order'),
        conduit.metric('st_max_amount', measure => 'max_amount'),
        conduit.metric('st_shipped_revenue', measure => 'shipped_revenue')))"
expect_value "conduit.semantic_metrics lista as métricas ativas com o modelo" "st_paid_rate|ratio|st_orders|v1.0.0" \
    "SELECT name || '|' || type || '|' || model || '|' || version FROM conduit.semantic_metrics WHERE name = 'st_paid_rate'"
expect_error "métrica sobre medida inexistente é recusada" 'métrica "st_bad": medida "lucro" não existe' \
    "CALL conduit.deploy_semantic(conduit.metric('st_bad', measure => 'lucro'))"
expect_error "tipo de métrica ainda não suportado é recusado" 'métrica "st_bad": type "conversion" ainda não suportado' \
    "CALL conduit.deploy_semantic(conduit.metric('st_bad', type => 'conversion', measure => 'revenue'))"
expect_error "ratio sem denominador é recusada" 'métrica "st_bad": ratio exige numerator e denominator' \
    "CALL conduit.deploy_semantic(conduit.metric('st_bad', type => 'ratio', numerator => 'revenue'))"
expect_error "filtro de métrica com dimensão inexistente é recusado" 'métrica "st_bad": filter: "regiao" não é dimensão nem entidade do modelo "st_orders"' \
    "CALL conduit.deploy_semantic(conduit.metric('st_bad', measure => 'revenue', filter => 'regiao = ''sul'''))"
expect_error "modelo não pode remover medida usada por métrica" 'medida "revenue" é usada pela métrica "st_revenue"' \
    "CALL conduit.deploy_semantic(jsonb_set($(orders_model), '{measures}', (($(orders_model))->'measures') - 'revenue'))"
expect_ok "mudar o filtro de uma métrica é MINOR" \
    "CALL conduit.deploy_semantic(conduit.metric('st_web_revenue', measure => 'revenue', filter => 'channel IN (''web'')'))"
expect_value "métrica versionada por conta própria" "v1.0.0,v1.1.0" \
    "SELECT string_agg(version, ',' ORDER BY version_id) FROM conduit.semantic_versions WHERE kind = 'metric' AND name = 'st_web_revenue'"

expect_ok "modelos de clientes (grão mensal) e de segmentos (sobre uma view, sem tempo)" \
    "CALL conduit.deploy_semantic(jsonb_build_array(
        conduit.semantic_model('st_customers', 'st.customers',
            entities => '{\"customer\": {\"type\": \"primary\", \"expr\": \"customer_id\"}}',
            dimensions => '{\"segment\": {}, \"signup_month\": {\"type\": \"time\", \"grain\": \"month\"}}',
            measures => '{\"customer_count\": {\"agg\": \"count\"}}'),
        conduit.metric('st_customer_count', measure => 'customer_count'),
        conduit.semantic_model('st_segments', 'st.segments',
            entities => '{\"segment\": \"primary\"}', measures => '{\"segment_rows\": {\"agg\": \"count\"}}'),
        conduit.metric('st_segment_count', measure => 'segment_rows')))"
expect_error "a mesma entidade primary em dois modelos é ambígua" 'entidade "order" já é primary no modelo "st_orders"' \
    "CALL conduit.deploy_semantic(conduit.semantic_model('st_dup', 'st.orders',
        entities => '{\"order\": {\"type\": \"primary\", \"expr\": \"order_id\"}}'))"
expect_error "nome de medida repetido em outro modelo é recusado" 'medida "orders" já existe no modelo "st_orders"' \
    "CALL conduit.deploy_semantic(conduit.semantic_model('st_dup', 'st.customers', measures => '{\"orders\": {\"agg\": \"count\"}}'))"
expect_value "ratio entre modelos diferentes é aceita (joins por entidades, #96)" "INITIAL" \
    "SELECT bump FROM conduit.validate_semantic(conduit.metric('st_bad', type => 'ratio', numerator => 'revenue', denominator => 'customer_count'))"

# ------------------------------------------------------------------------------
section "Time spine"
expect_value "um dia por linha, com o início da semana (segunda) e do mês" "2024-01-03|2024-01-01|2024-01-01" \
    "SELECT date_day || '|' || date_week || '|' || date_month FROM dag_semantic.time_spine WHERE date_day = '2024-01-03'"
expect_true "cobre 2000 a 2099 sem lacunas" \
    "SELECT min(date_day) = '2000-01-01' AND max(date_day) = '2099-12-31' AND count(*) = max(date_day) - min(date_day) + 1
     FROM dag_semantic.time_spine"

# ------------------------------------------------------------------------------
section "Consulta: métricas conferidas com SQL à mão"
same "simple e ratio por dia e canal" \
    "SELECT ordered_at::DATE AS metric_time, channel, sum(amount)::NUMERIC AS revenue,
            (count(*) FILTER (WHERE status = 'PAID'))::NUMERIC / NULLIF(count(*), 0) AS paid_rate
     FROM st.orders GROUP BY 1, 2" \
    "SELECT * FROM conduit.metrics_rows(ARRAY['st_revenue', 'st_paid_rate'], ARRAY['metric_time', 'channel'])
         AS r(metric_time DATE, channel TEXT, revenue NUMERIC, paid_rate NUMERIC)"
same "filtro da métrica e where, por semana" \
    "SELECT date_trunc('week', ordered_at)::DATE AS metric_time,
            sum(amount) FILTER (WHERE channel = 'web') AS web, sum(amount) AS total
     FROM st.orders WHERE status <> 'CANCELLED' GROUP BY 1" \
    "SELECT * FROM conduit.metrics_rows(ARRAY['st_web_revenue', 'st_revenue'], ARRAY['metric_time'],
                                        'status <> ''CANCELLED''', 'week') AS r(t DATE, w NUMERIC, r NUMERIC)"
same "demais agregações, por status e mês" \
    "SELECT date_trunc('month', ordered_at)::DATE, status, count(*)::NUMERIC, count(DISTINCT customer_id)::NUMERIC,
            avg(amount), (percentile_cont(0.9) WITHIN GROUP (ORDER BY amount))::NUMERIC, min(ordered_at), max(amount)
     FROM st.orders GROUP BY 1, 2" \
    "SELECT * FROM conduit.metrics_rows(
         ARRAY['st_order_count', 'st_buyers', 'st_avg_ticket', 'st_amount_p90', 'st_first_order', 'st_max_amount'],
         ARRAY['metric_time', 'status'], NULL, 'month')
         AS r(t DATE, s TEXT, o NUMERIC, b NUMERIC, a NUMERIC, p NUMERIC, f TIMESTAMP, m NUMERIC)"
same "medidas com tempos de agregação diferentes (pedido × envio)" \
    "WITH a AS (SELECT ordered_at::DATE AS d, sum(amount) AS r FROM st.orders GROUP BY 1),
          b AS (SELECT shipped_on AS d, sum(amount) AS s FROM st.orders GROUP BY 1)
     SELECT COALESCE(a.d, b.d), a.r, b.s FROM a FULL JOIN b ON a.d = b.d" \
    "SELECT * FROM conduit.metrics_rows(ARRAY['st_revenue', 'st_shipped_revenue'], ARRAY['metric_time'])
         AS r(t DATE, r NUMERIC, s NUMERIC)"
same "entidade e dimensão de tempo no group_by" \
    "SELECT customer_id, date_trunc('month', shipped_on)::DATE, sum(amount) FROM st.orders GROUP BY 1, 2" \
    "SELECT * FROM conduit.metrics_rows(ARRAY['st_revenue'], ARRAY['customer', 'shipped_on'], NULL, 'month')
         AS r(c INT, s DATE, r NUMERIC)"
same "sem group_by: uma linha com o total" \
    "SELECT sum(amount), count(*)::NUMERIC FROM st.orders" \
    "SELECT * FROM conduit.metrics_rows(ARRAY['st_revenue', 'st_order_count']) AS r(r NUMERIC, o NUMERIC)"
same "where com OR, parênteses, IN, IS NULL, NOT, LIKE e metric_time" \
    "SELECT channel, sum(amount) FROM st.orders
     WHERE (channel IS NULL OR (status IN ('PAID', 'PENDING') AND NOT is_gift = TRUE AND status LIKE 'P%'))
       AND ordered_at >= '2024-01-10' AND ordered_at < '2024-01-20'
     GROUP BY 1" \
    "SELECT * FROM conduit.metrics_rows(ARRAY['st_revenue'], ARRAY['channel'],
         '(channel is null or (status in (''PAID'', ''PENDING'') and not is_gift = true and status like ''P%''))
          AND metric_time >= ''2024-01-10'' AND metric_time < ''2024-01-20''') AS r(c TEXT, r NUMERIC)"
same "where com BETWEEN e número" \
    "SELECT sum(amount) FROM st.orders WHERE customer_id BETWEEN 2 AND 4 AND customer_id <> 3" \
    "SELECT * FROM conduit.metrics_rows(ARRAY['st_revenue'], NULL, 'customer between 2 and 4 and customer != 3')
         AS r(r NUMERIC)"
same "fill_gaps: os dias sem pedidos aparecem, pelo time spine" \
    "SELECT d::DATE, (SELECT sum(amount) FROM st.orders o WHERE o.ordered_at::DATE = d)
     FROM generate_series(DATE '2024-01-01', DATE '2024-02-08', INTERVAL '1 day') d" \
    "SELECT * FROM conduit.metrics_rows(ARRAY['st_revenue'], ARRAY['metric_time'], fill_gaps => TRUE)
         AS r(t DATE, r NUMERIC)"
same "fill_gaps com outra dimensão: cada combinação em cada dia" \
    "SELECT d::DATE, s.status, c.n
     FROM generate_series(DATE '2024-01-01', DATE '2024-02-08', INTERVAL '1 day') d
     CROSS JOIN (SELECT DISTINCT status FROM st.orders) s
     LEFT JOIN (SELECT ordered_at::DATE AS dia, status, count(*)::NUMERIC AS n FROM st.orders GROUP BY 1, 2) c
            ON c.dia = d::DATE AND c.status = s.status" \
    "SELECT * FROM conduit.metrics_rows(ARRAY['st_order_count'], ARRAY['metric_time', 'status'], fill_gaps => TRUE)
         AS r(t DATE, s TEXT, o NUMERIC)"
expect_value "fill_gaps: 39 dias, 19 sem pedidos" "39|19" \
    "SELECT count(*) || '|' || count(*) FILTER (WHERE r IS NULL)
     FROM conduit.metrics_rows(ARRAY['st_revenue'], ARRAY['metric_time'], fill_gaps => TRUE) AS r(t DATE, r NUMERIC)"

expect_value "conduit.metrics devolve JSONB, uma linha por objeto, na ordem do group_by" "t" \
    "SELECT conduit.metrics(ARRAY['st_revenue', 'st_paid_rate'], ARRAY['channel']) =
            (SELECT jsonb_agg(jsonb_build_object('channel', channel, 'st_revenue', revenue, 'st_paid_rate', paid_rate)
                              ORDER BY channel)
             FROM (SELECT channel, sum(amount) AS revenue,
                          (count(*) FILTER (WHERE status = 'PAID'))::NUMERIC / NULLIF(count(*), 0) AS paid_rate
                   FROM st.orders GROUP BY 1) q)"
expect_value "conduit.metrics sem linhas devolve []" "[]" \
    "SELECT conduit.metrics(ARRAY['st_revenue'], ARRAY['channel'], 'channel = ''nenhum''')"
expect_value "explain_metrics devolve o SQL que conduit.metrics executa" "t" \
    "SELECT st.run(conduit.explain_metrics(ARRAY['st_web_revenue', 'st_paid_rate', 'st_shipped_revenue'],
                                           ARRAY['metric_time', 'channel'], 'status <> ''CANCELLED''', 'week'))
          = conduit.metrics(ARRAY['st_web_revenue', 'st_paid_rate', 'st_shipped_revenue'],
                            ARRAY['metric_time', 'channel'], 'status <> ''CANCELLED''', 'week')"
expect_match "o SQL gerado lê a tabela do modelo e cita os literais" 'channel IN \('"'"'web'"'"'\).*FROM st\.orders' \
    "SELECT regexp_replace(conduit.explain_metrics(ARRAY['st_web_revenue'], ARRAY['channel']), '\s+', ' ', 'g')"

# ------------------------------------------------------------------------------
section "Consulta: erros e where restrito"
expect_error "métrica inexistente" 'métrica "st_nada" não existe' \
    "SELECT conduit.metrics(ARRAY['st_nada'])"
same "métricas de modelos diferentes na mesma consulta (#96)" \
    "SELECT sum(amount), (SELECT count(*) FROM st.customers)::NUMERIC FROM st.orders" \
    "SELECT * FROM conduit.metrics_rows(ARRAY['st_revenue', 'st_customer_count']) AS r(r NUMERIC, c NUMERIC)"
expect_error "group_by desconhecido" '"regiao" não é dimensão nem entidade do modelo "st_orders"' \
    "SELECT conduit.metrics(ARRAY['st_revenue'], ARRAY['regiao'])"
expect_error "grão inválido" 'grain "year" inválido' \
    "SELECT conduit.metrics(ARRAY['st_revenue'], ARRAY['metric_time'], NULL, 'year')"
expect_error "grão mais fino que o da dimensão" 'dimensão "signup_month" tem grão month; a consulta pede day' \
    "SELECT conduit.metrics(ARRAY['st_customer_count'], ARRAY['signup_month'])"
expect_error "metric_time sem dimensão de tempo no modelo" 'medida "segment_rows" não tem dimensão de tempo de agregação' \
    "SELECT conduit.metrics(ARRAY['st_segment_count'], ARRAY['metric_time'])"
expect_error "fill_gaps exige metric_time" 'fill_gaps exige metric_time em group_by' \
    "SELECT conduit.metrics(ARRAY['st_revenue'], ARRAY['channel'], fill_gaps => TRUE)"
expect_error "where: ; é recusado" "where: caractere inesperado" \
    "SELECT conduit.metrics(ARRAY['st_revenue'], NULL, 'status = ''PAID''; DROP TABLE st.orders')"
expect_error "where: comentário é recusado" "where: caractere inesperado" \
    "SELECT conduit.metrics(ARRAY['st_revenue'], NULL, 'status = ''PAID'' -- x')"
expect_error "where: subconsulta é recusada" 'where: esperava um valor' \
    "SELECT conduit.metrics(ARRAY['st_revenue'], NULL, 'customer > (SELECT 0)')"
expect_error "where: função é recusada" 'where: "pg_sleep" não é dimensão nem entidade' \
    "SELECT conduit.metrics(ARRAY['st_revenue'], NULL, 'pg_sleep(1) IS NULL')"
expect_error "where: coluna que não é dimensão é recusada" 'where: "amount" não é dimensão nem entidade' \
    "SELECT conduit.metrics(ARRAY['st_revenue'], NULL, 'amount > 10')"
expect_error "where: OR solto no fim é recusado" 'where: fim inesperado' \
    "SELECT conduit.metrics(ARRAY['st_revenue'], NULL, 'status = ''PAID'' OR')"
expect_error "where: parêntese não fechado é recusado" 'where: esperava \)' \
    "SELECT conduit.metrics(ARRAY['st_revenue'], NULL, '(status = ''PAID''')"
expect_value "where: aspas dentro do literal são só texto" "[]" \
    "SELECT conduit.metrics(ARRAY['st_revenue'], ARRAY['channel'], 'channel = ''x'''' OR 1=1 --''')"

# ------------------------------------------------------------------------------
section "Agregado de desvio padrão: stddev (amostral) e stddev_pop (#125)"
# Modelo próprio sobre os mesmos pedidos; $1 = agg de amount_sd
stats_model() {
    echo "conduit.semantic_model('st_order_stats', 'st.orders',
        dimensions => '{\"ordered_at\": {\"type\": \"time\"}, \"order_id\": {}, \"status\": {}}',
        measures   => '{\"amount_sd\": {\"agg\": \"${1:-stddev}\", \"expr\": \"amount\"},
                        \"amount_sd_pop\": {\"agg\": \"stddev_pop\", \"expr\": \"amount\"},
                        \"amount_avg\": {\"agg\": \"avg\", \"expr\": \"amount\"}}')"
}
expect_error "stddev exige uma expressão numérica" 'medida "s": stddev exige uma expressão numérica \(é text\)' \
    "CALL conduit.deploy_semantic(conduit.semantic_model('st_bad', 'st.orders',
        measures => '{\"s\": {\"agg\": \"stddev\", \"expr\": \"status\"}}'))"
expect_error "stddev_pop também (timestamp)" 'medida "s": stddev_pop exige uma expressão numérica \(é timestamp' \
    "CALL conduit.deploy_semantic(conduit.semantic_model('st_bad', 'st.orders',
        measures => '{\"s\": {\"agg\": \"stddev_pop\", \"expr\": \"ordered_at\"}}'))"
expect_error "stddev não aceita p" 'medida "s": "p" só vale para percentile' \
    "CALL conduit.deploy_semantic(conduit.semantic_model('st_bad', 'st.orders',
        measures => '{\"s\": {\"agg\": \"stddev\", \"p\": 0.5, \"expr\": \"amount\"}}'))"
expect_ok "modelo com stddev e stddev_pop; métricas simple, cumulative e derived sobre elas" \
    "CALL conduit.deploy_semantic(jsonb_build_array($(stats_model),
        conduit.metric('st_amount_sd', measure => 'amount_sd'),
        conduit.metric('st_amount_sd_pop', measure => 'amount_sd_pop'),
        conduit.metric('st_amount_sd_7d', type => 'cumulative', measure => 'amount_sd', \"window\" => '7 days'),
        conduit.metric('st_amount_avg', measure => 'amount_avg'),
        conduit.metric('st_amount_cv', type => 'derived', expr => 'sd / nullif(m, 0)',
                       metrics => '[{\"name\": \"st_amount_sd\", \"alias\": \"sd\"}, {\"name\": \"st_amount_avg\", \"alias\": \"m\"}]')))"
same "stddev = stddev_samp e stddev_pop, por status e mês" \
    "SELECT date_trunc('month', ordered_at)::DATE, status, stddev_samp(amount)::NUMERIC, stddev_pop(amount)::NUMERIC
     FROM st.orders GROUP BY 1, 2" \
    "SELECT * FROM conduit.metrics_rows(ARRAY['st_amount_sd', 'st_amount_sd_pop'], ARRAY['metric_time', 'status'], NULL, 'month')
         AS r(t DATE, s TEXT, sd NUMERIC, pop NUMERIC)"
expect_value "uma linha: stddev NULL e stddev_pop 0 (como no PostgreSQL)" "NULL|0" \
    "SELECT COALESCE(sd::TEXT, 'NULL') || '|' || round(pop, 6)::TEXT
     FROM conduit.metrics_rows(ARRAY['st_amount_sd', 'st_amount_sd_pop'], NULL, 'order_id = 7') AS r(sd NUMERIC, pop NUMERIC)"
expect_value "nenhuma linha: NULL nos dois" "NULL|NULL" \
    "SELECT COALESCE(sd::TEXT, 'NULL') || '|' || COALESCE(pop::TEXT, 'NULL')
     FROM conduit.metrics_rows(ARRAY['st_amount_sd', 'st_amount_sd_pop'], NULL, 'order_id = -1') AS r(sd NUMERIC, pop NUMERIC)"
same "cumulative: o desvio das linhas da janela de 7 dias (não um acumulado dos desvios diários)" \
    "SELECT d::DATE, x.sd FROM generate_series(DATE '2024-01-01', DATE '2024-02-08', INTERVAL '1 day') d,
         LATERAL (SELECT stddev_samp(amount)::NUMERIC AS sd, count(*) AS n FROM st.orders
                  WHERE ordered_at >= d + INTERVAL '1 day' - INTERVAL '7 days' AND ordered_at < d + INTERVAL '1 day') x
     WHERE x.n > 0" \
    "SELECT * FROM conduit.metrics_rows(ARRAY['st_amount_sd_7d'], ARRAY['metric_time']) AS r(t DATE, sd NUMERIC)"
same "derived sobre stddev: coeficiente de variação por status" \
    "SELECT status, stddev_samp(amount)::NUMERIC / nullif(avg(amount), 0) FROM st.orders GROUP BY 1" \
    "SELECT * FROM conduit.metrics_rows(ARRAY['st_amount_cv'], ARRAY['status']) AS r(s TEXT, cv NUMERIC)"
expect_ok "trocar stddev por stddev_pop" "CALL conduit.deploy_semantic($(stats_model stddev_pop))"
expect_value "mudar o agg é MINOR, como nos demais agregados" "v1.0.0,v1.1.0" "$(model_versions st_order_stats)"
expect_match "o resumo diz o agg antigo e o novo" '\[MINOR\] \[CHANGED\] medida amount_sd: agg: stddev → stddev_pop' \
    "SELECT change_summary FROM conduit.semantic_versions WHERE name = 'st_order_stats' AND version = 'v1.1.0'"
same "st_amount_sd agora é populacional" \
    "SELECT status, stddev_pop(amount)::NUMERIC FROM st.orders GROUP BY 1" \
    "SELECT * FROM conduit.metrics_rows(ARRAY['st_amount_sd'], ARRAY['status']) AS r(s TEXT, sd NUMERIC)"

cleanup
finish
