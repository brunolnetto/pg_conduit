#!/bin/bash
# ==============================================================================
# Camada semântica, fase 3 (#97, parte da #71): consultas salvas e materialização.
#
#   conduit.saved_query        consulta salva (métricas × group_by × grão × where),
#                              versionada pelo deploy semântico (kind saved_query)
#   materialize => true        tabela Gold dag_medallion.gold_sq_<nome>, mantida pelo
#                              refresh de telemetria e por conduit.refresh_saved_query
#   conduit.metrics            usa a materialização quando a consulta coincide com uma
#                              salva; conduit.explain_metrics diz qual foi usada
#
# Modelo de teste próprio (schema sq): pedidos em dias pares de 2024-01-01 a 2024-02-08.
# O resultado materializado confere com o calculado na hora pelo mesmo compilador
# (dag_semantic.fn_metrics_sql), como JSONB (mesma ordem) e em linhas tipadas.
# ==============================================================================
source "$(dirname "${BASH_SOURCE[0]}")/lib.sh"

DAGS=(sq_load)
cleanup() {
    reset_dags "${DAGS[@]}"
    sql "DROP TABLE IF EXISTS dag_medallion.gold_sq_sq_weekly, dag_medallion.gold_sq_sq_totals" >/dev/null
    sql "DELETE FROM dag_semantic.saved_query_materializations WHERE name LIKE 'sq\_%'" >/dev/null 2>&1
    sql "DELETE FROM dag_semantic.semantic_versions WHERE name LIKE 'sq\_%'" >/dev/null
    sql "DROP SCHEMA IF EXISTS sq CASCADE" >/dev/null
}
cleanup

out=$(sql_script <<'SQL'
CREATE SCHEMA sq;
CREATE TABLE sq.orders (
    order_id    INT PRIMARY KEY,
    customer_id INT NOT NULL,
    ordered_at  TIMESTAMP NOT NULL,
    shipped_on  DATE,
    status      TEXT NOT NULL,
    channel     TEXT,
    amount      NUMERIC(10,2) NOT NULL
);
INSERT INTO sq.orders
SELECT i, 1 + i % 7,
       TIMESTAMP '2024-01-01 08:00' + ((i % 20) * 2) * INTERVAL '1 day' + (i % 5) * INTERVAL '1 hour',
       CASE WHEN i % 4 <> 0 AND i % 3 <> 0 THEN DATE '2024-01-01' + (i % 20) * 2 + i % 3 END,
       CASE WHEN i % 4 = 0 THEN 'CANCELLED' WHEN i % 3 = 0 THEN 'PENDING' ELSE 'PAID' END,
       CASE i % 3 WHEN 0 THEN 'web' WHEN 1 THEN 'store' END,
       (i * 7 % 100) + 0.5
FROM generate_series(1, 200) i;
-- Task do DAG de carga: pedidos novos na data da run
CREATE PROCEDURE sq.load(p DATE) LANGUAGE sql AS $$
    INSERT INTO sq.orders
    SELECT 1000 + i, 1 + i % 7, p + TIME '10:00', NULL, 'PAID', 'web', 100
    FROM generate_series(1, 5) i
$$;
-- O mesmo que conduit.metrics faz, mas sempre calculado na hora (o compilador direto)
CREATE FUNCTION sq.fresh(p_m TEXT[], p_g TEXT[] DEFAULT NULL, p_w TEXT DEFAULT NULL,
                         p_grain TEXT DEFAULT 'day', p_fill BOOLEAN DEFAULT FALSE)
RETURNS JSONB LANGUAGE plpgsql AS $$
DECLARE v JSONB;
BEGIN
    EXECUTE format('SELECT COALESCE(jsonb_agg(to_jsonb(q)%s), ''[]'') FROM (%s) q',
                   COALESCE(' ORDER BY ' || (SELECT string_agg(format('q.%I', g), ', ' ORDER BY n)
                                             FROM unnest(p_g) WITH ORDINALITY x(g, n)), ''),
                   dag_semantic.fn_metrics_sql(p_m, p_g, p_w, p_grain, p_fill))
    INTO v;
    RETURN v;
END $$;
-- Executa o SQL de explain_metrics
CREATE FUNCTION sq.run(p_sql TEXT, p_g TEXT[]) RETURNS JSONB LANGUAGE plpgsql AS $$
DECLARE v JSONB;
BEGIN
    EXECUTE format('SELECT COALESCE(jsonb_agg(to_jsonb(q)%s), ''[]'') FROM (%s) q',
                   COALESCE(' ORDER BY ' || (SELECT string_agg(format('q.%I', g), ', ' ORDER BY n)
                                             FROM unnest(p_g) WITH ORDINALITY x(g, n)), ''), p_sql)
    INTO v;
    RETURN v;
END $$;
SQL
) || { echo "falha ao montar o cenário: $out"; exit 1; }

DIMS='{"ordered_at": {"type": "time"}, "shipped_on": {"type": "time"}, "status": {}, "channel": {}}'
# Modelo de pedidos; $1 = dimensões (JSON), padrão $DIMS
model() {
    echo "conduit.semantic_model('sq_orders',
        source     => 'sq.orders',
        entities   => '{\"sq_order\": {\"type\": \"primary\", \"expr\": \"order_id\"},
                        \"sq_customer\": {\"type\": \"foreign\", \"expr\": \"customer_id\"}}',
        dimensions => '${1:-$DIMS}',
        measures   => '{\"sq_orders\": {\"agg\": \"count\"},
                        \"sq_revenue\": {\"agg\": \"sum\", \"expr\": \"amount\"},
                        \"sq_paid\": {\"agg\": \"sum_boolean\", \"expr\": \"status = ''PAID''\"},
                        \"sq_buyers\": {\"agg\": \"count_distinct\", \"expr\": \"customer_id\"},
                        \"sq_p50\": {\"agg\": \"percentile\", \"p\": 0.5, \"expr\": \"amount\"},
                        \"sq_first\": {\"agg\": \"min\", \"expr\": \"ordered_at\"},
                        \"sq_shipped\": {\"agg\": \"sum\", \"expr\": \"amount\", \"agg_time_dimension\": \"shipped_on\"}}',
        agg_time_dimension => 'ordered_at')"
}
# Consulta salva semanal; $1 = opções extras (ex.: ", materialize => true")
weekly() {
    echo "conduit.saved_query('sq_weekly',
        metrics  => ARRAY['sq_revenue', 'sq_paid_rate', 'sq_shipped', 'sq_buyers', 'sq_p50', 'sq_first'],
        group_by => ARRAY['metric_time', 'channel'],
        grain    => 'week',
        \"where\"  => 'status <> ''CANCELLED''' ${1:-})"
}
W_M="ARRAY['sq_revenue', 'sq_paid_rate', 'sq_shipped', 'sq_buyers', 'sq_p50', 'sq_first']"
W_G="ARRAY['metric_time', 'channel']"
W_ARGS="$W_M, $W_G, 'status <> ''CANCELLED''', 'week'"
# o resultado de conduit.metrics é idêntico (JSONB, mesma ordem) ao calculado na hora
same_json() { expect_true "$1" "SELECT conduit.metrics($2) = sq.fresh($2) AND jsonb_array_length(sq.fresh($2)) > 0"; }

out=$(sql "CALL conduit.deploy_semantic(jsonb_build_array($(model),
    conduit.metric('sq_revenue', measure => 'sq_revenue'),
    conduit.metric('sq_orders', measure => 'sq_orders'),
    conduit.metric('sq_buyers', measure => 'sq_buyers'),
    conduit.metric('sq_p50', measure => 'sq_p50'),
    conduit.metric('sq_first', measure => 'sq_first'),
    conduit.metric('sq_shipped', measure => 'sq_shipped'),
    conduit.metric('sq_paid_rate', type => 'ratio', numerator => 'sq_paid', denominator => 'sq_orders')))") \
    || { echo "falha ao publicar o modelo: $out"; exit 1; }

# ------------------------------------------------------------------------------
section "Construtor e validação"
expect_value "saved_query monta o JSON só com os parâmetros passados" \
    'saved_query|sq_x|["sq_revenue"]|["channel"]|month|false' \
    "SELECT q->>'kind' || '|' || (q->>'name') || '|' || (q->'metrics')::TEXT || '|' || (q->'group_by')::TEXT
            || '|' || (q->>'grain') || '|' || (q ? 'where')::TEXT
     FROM conduit.saved_query('sq_x', ARRAY['sq_revenue'], ARRAY['channel'], 'month') q"
expect_error "métrica inexistente é recusada" 'consulta salva "sq_bad": métrica "sq_nao_existe" não existe' \
    "CALL conduit.deploy_semantic(conduit.saved_query('sq_bad', ARRAY['sq_nao_existe']))"
expect_error "group_by fora do modelo é recusado" 'consulta salva "sq_bad": group_by: "regiao" não é dimensão nem entidade' \
    "CALL conduit.deploy_semantic(conduit.saved_query('sq_bad', ARRAY['sq_revenue'], ARRAY['regiao']))"
expect_error "grão inválido é recusado" 'consulta salva "sq_bad": grain "year" inválido' \
    "CALL conduit.deploy_semantic(conduit.saved_query('sq_bad', ARRAY['sq_revenue'], grain => 'year'))"
expect_error "where com SQL é recusado" 'consulta salva "sq_bad": where: caractere inesperado' \
    "CALL conduit.deploy_semantic(conduit.saved_query('sq_bad', ARRAY['sq_revenue'], \"where\" => 'status = ''PAID''; DROP TABLE sq.orders'))"
expect_error "nome fora do padrão é recusado (vira nome de tabela)" 'nome "sq_Bad\"x" inválido' \
    "CALL conduit.deploy_semantic(conduit.saved_query('sq_Bad\"x', ARRAY['sq_revenue']))"
expect_error "nome longo demais para a tabela materializada é recusado" 'consulta salva "sq_a+": nome com mais de 55 caracteres' \
    "CALL conduit.deploy_semantic(conduit.saved_query('sq_' || repeat('a', 53), ARRAY['sq_revenue']))"
expect_error "sem métricas é recusado" 'consulta salva "sq_bad": metrics' \
    "CALL conduit.deploy_semantic(conduit.saved_query('sq_bad', ARRAY[]::TEXT[]))"
expect_error "chave desconhecida é recusada" 'consulta salva "sq_bad": chave\(s\) desconhecida\(s\): extra' \
    "CALL conduit.deploy_semantic(conduit.saved_query('sq_bad', ARRAY['sq_revenue']) || '{\"extra\": 1}')"
expect_value "nada foi gravado pelos deploys recusados" "0" \
    "SELECT count(*) FROM dag_semantic.semantic_versions WHERE name LIKE 'sq\_bad%' OR name LIKE 'sq\_a%'"

# ------------------------------------------------------------------------------
section "Deploy versionado (kind saved_query)"
expect_value "validate_semantic simula sem gravar nem materializar" "saved_query|sq_weekly|INITIAL|v1.0.0|0|false" \
    "SELECT v.kind || '|' || v.name || '|' || v.bump || '|' || v.suggested_version || '|'
            || (SELECT count(*) FROM dag_semantic.semantic_versions WHERE name = 'sq_weekly') || '|'
            || (to_regclass('dag_medallion.gold_sq_sq_weekly') IS NOT NULL)::TEXT
     FROM conduit.validate_semantic($(weekly ", materialize => true")) v"
expect_ok "deploy da consulta salva (sem materializar)" "CALL conduit.deploy_semantic($(weekly))"
expect_value "versão v1.0.0, kind saved_query" "saved_query|v1.0.0|true" \
    "SELECT kind || '|' || version || '|' || is_active FROM conduit.semantic_versions WHERE name = 'sq_weekly'"
expect_match "redeploy idêntico não cria versão" 'idêntic' "CALL conduit.deploy_semantic($(weekly))"
expect_ok "redeploy com where escrito de outro jeito é a mesma consulta (where normalizado)" \
    "CALL conduit.deploy_semantic(jsonb_set($(weekly), '{where}', '\"  status  <>  ''CANCELLED''  \"'))"
expect_value "ainda uma versão" "v1.0.0" \
    "SELECT string_agg(version, ',' ORDER BY version_id) FROM conduit.semantic_versions WHERE name = 'sq_weekly'"
expect_value "conduit.semantic_saved_queries mostra a consulta, sem materialização" \
    "sq_weekly|v1.0.0|week|false||not_materialized" \
    "SELECT name || '|' || version || '|' || grain || '|' || materialize || '|' || COALESCE(materialized_table, '') || '|' || status
     FROM conduit.semantic_saved_queries WHERE name = 'sq_weekly'"
expect_true "sem materialização, explain_metrics não cita materialização" \
    "SELECT conduit.explain_metrics($W_ARGS) !~ 'materializ'"
expect_true "conduit.saved_query_metrics executa a consulta salva" \
    "SELECT conduit.saved_query_metrics('sq_weekly') = sq.fresh($W_ARGS)"
expect_error "saved_query_metrics de consulta inexistente" 'consulta salva "sq_nada" não existe' \
    "SELECT conduit.saved_query_metrics('sq_nada')"

# ------------------------------------------------------------------------------
section "Materialização"
expect_ok "materialize => true (PATCH)" "CALL conduit.deploy_semantic($(weekly ", materialize => true"))"
expect_value "materialize é PATCH: v1.0.1" "v1.0.1" \
    "SELECT version FROM conduit.semantic_versions WHERE name = 'sq_weekly' AND is_active"
expect_true "a tabela Gold existe e tem as linhas da consulta" \
    "SELECT (SELECT count(*) FROM dag_medallion.gold_sq_sq_weekly) = jsonb_array_length(sq.fresh($W_ARGS))"
expect_value "o registro aponta a tabela e a versão" "dag_medallion.gold_sq_sq_weekly|v1.0.1|fresh" \
    "SELECT materialized_table || '|' || materialized_version || '|' || status
     FROM conduit.semantic_saved_queries WHERE name = 'sq_weekly'"
expect_match "explain_metrics aponta a materialização" \
    '^-- materialização: consulta salva "sq_weekly" v1\.0\.1 \(dag_medallion\.gold_sq_sq_weekly\)' \
    "SELECT conduit.explain_metrics($W_ARGS)"
expect_match "o SQL usado lê só a tabela Gold" 'FROM dag_medallion\.gold_sq_sq_weekly' \
    "SELECT conduit.explain_metrics($W_ARGS)"
expect_true "explain_metrics não lê a tabela de origem" \
    "SELECT conduit.explain_metrics($W_ARGS) !~ 'sq\.orders'"
same_json "conduit.metrics materializado = calculado na hora (JSONB, mesma ordem)" "$W_ARGS"
expect_true "o SQL de explain_metrics, executado, dá o mesmo resultado" \
    "SELECT sq.run(conduit.explain_metrics($W_ARGS), $W_G) = conduit.metrics($W_ARGS)"
expect_value "metrics_rows materializado = calculado na hora (linhas tipadas)" "0|0" \
    "WITH a AS (SELECT * FROM conduit.metrics_rows($W_ARGS)
                AS r(metric_time DATE, channel TEXT, sq_revenue NUMERIC, sq_paid_rate NUMERIC, sq_shipped NUMERIC,
                     sq_buyers NUMERIC, sq_p50 NUMERIC, sq_first TIMESTAMP)),
          b AS (SELECT * FROM dag_medallion.gold_sq_sq_weekly WHERE FALSE
                UNION ALL SELECT (jsonb_populate_record(NULL::dag_medallion.gold_sq_sq_weekly, e)).*
                FROM jsonb_array_elements(sq.fresh($W_ARGS)) e)
     SELECT (SELECT count(*) FROM (SELECT * FROM a EXCEPT ALL SELECT * FROM b) x) || '|'
         || (SELECT count(*) FROM (SELECT * FROM b EXCEPT ALL SELECT * FROM a) y)"
expect_value "as colunas mantêm os tipos (date, text, numeric, timestamp)" \
    "metric_time:date,channel:text,sq_revenue:numeric,sq_paid_rate:numeric,sq_shipped:numeric,sq_buyers:numeric,sq_p50:numeric,sq_first:timestamp without time zone" \
    "SELECT string_agg(attname || ':' || format_type(atttypid, atttypmod), ',' ORDER BY attnum)
     FROM pg_attribute WHERE attrelid = 'dag_medallion.gold_sq_sq_weekly'::regclass AND attnum > 0 AND NOT attisdropped"

# Coincidência: mesmas métricas e group_by (em qualquer ordem), grão e where normalizados
R_ARGS="ARRAY['sq_first', 'sq_p50', 'sq_buyers', 'sq_shipped', 'sq_paid_rate', 'sq_revenue'], ARRAY['channel', 'metric_time'], 'STATUS<>''CANCELLED''', 'WEEK'"
expect_match "métricas e group_by em outra ordem, where e grão escritos de outro jeito: usa a materialização" \
    '^-- materialização: consulta salva "sq_weekly"' "SELECT conduit.explain_metrics($R_ARGS)"
same_json "e o resultado é o calculado na hora para aquela ordem" "$R_ARGS"
expect_true "outro where: calculado na hora" \
    "SELECT conduit.explain_metrics($W_M, $W_G, 'status = ''PAID''', 'week') !~ 'materializ'"
expect_true "outro grão: calculado na hora" \
    "SELECT conduit.explain_metrics($W_M, $W_G, 'status <> ''CANCELLED''', 'month') !~ 'materializ'"
expect_true "só parte das métricas: calculado na hora" \
    "SELECT conduit.explain_metrics(ARRAY['sq_revenue'], $W_G, 'status <> ''CANCELLED''', 'week') !~ 'materializ'"
expect_true "fill_gaps diferente: calculado na hora" \
    "SELECT conduit.explain_metrics($W_ARGS, TRUE) !~ 'materializ'"

# ------------------------------------------------------------------------------
section "Refresh"
sql "INSERT INTO sq.orders VALUES (900, 1, '2024-01-03 09:00', '2024-01-04', 'PAID', 'web', 50)" >/dev/null
expect_true "dados novos na origem: a materialização ainda tem os antigos (é ela que responde)" \
    "SELECT conduit.metrics($W_ARGS) <> sq.fresh($W_ARGS)"
expect_ok "conduit.refresh_saved_query atualiza à mão" "CALL conduit.refresh_saved_query('sq_weekly')"
same_json "depois do refresh, igual ao calculado na hora" "$W_ARGS"
expect_error "refresh de consulta não materializada" 'consulta salva "sq_nada" não está materializada' \
    "CALL conduit.refresh_saved_query('sq_nada')"
expect_error "refresh não roda numa réplica" 'execute conduit.refresh_saved_query no primário' \
    "SET dag_engine.test_as_replica = on; CALL conduit.refresh_saved_query()"

deploy "$(spec sq_load '[{"task_name":"sq_carga","call_fn":"sq.load"}]')"
expect_ok "uma run carrega pedidos novos" "CALL conduit.run('sq_load', '2024-01-10')"
expect_value "a run gravou na origem" "5" "SELECT count(*) FROM sq.orders WHERE order_id > 1000"
same_json "o refresh de telemetria da run atualizou a materialização" "$W_ARGS"
expect_true "refreshed_at avançou com a run" \
    "SELECT refreshed_at >= (SELECT max(end_ts) FROM dag_engine.dag_runs WHERE dag_name = 'sq_load') - INTERVAL '1 minute'
     FROM dag_semantic.saved_query_materializations WHERE name = 'sq_weekly'"

sql "ALTER TABLE sq.orders RENAME TO orders_off" >/dev/null
expect_ok "refresh global com a origem quebrada não falha (só avisa)" "CALL dag_medallion.proc_refresh_global_telemetry()"
expect_value "o erro fica no registro" "error|true" \
    "SELECT status || '|' || (last_error IS NOT NULL) FROM conduit.semantic_saved_queries WHERE name = 'sq_weekly'"
sql "ALTER TABLE sq.orders_off RENAME TO orders" >/dev/null
expect_ok "refresh de todas as materializadas" "CALL conduit.refresh_saved_query()"
expect_value "o próximo refresh limpa o erro" "fresh|true" \
    "SELECT status || '|' || (last_error IS NULL) FROM conduit.semantic_saved_queries WHERE name = 'sq_weekly'"

# ------------------------------------------------------------------------------
section "Versão: o redeploy rematerializa"
expect_ok "redeploy com uma métrica a mais (MAJOR)" \
    "CALL conduit.deploy_semantic(conduit.saved_query('sq_weekly',
        metrics  => ARRAY['sq_revenue', 'sq_paid_rate', 'sq_shipped', 'sq_buyers', 'sq_p50', 'sq_first', 'sq_orders'],
        group_by => ARRAY['metric_time', 'channel'], grain => 'week',
        \"where\" => 'status <> ''CANCELLED''', materialize => true))"
N_ARGS="ARRAY['sq_revenue', 'sq_paid_rate', 'sq_shipped', 'sq_buyers', 'sq_p50', 'sq_first', 'sq_orders'], $W_G, 'status <> ''CANCELLED''', 'week'"
expect_value "métricas mudam o formato: MAJOR v2.0.0" "v2.0.0" \
    "SELECT version FROM conduit.semantic_versions WHERE name = 'sq_weekly' AND is_active"
expect_true "a tabela ganhou a coluna nova" \
    "SELECT EXISTS (SELECT 1 FROM pg_attribute WHERE attrelid = 'dag_medallion.gold_sq_sq_weekly'::regclass AND attname = 'sq_orders')"
expect_match "explain_metrics aponta a versão nova" '^-- materialização: consulta salva "sq_weekly" v2\.0\.0' \
    "SELECT conduit.explain_metrics($N_ARGS)"
same_json "e o resultado da versão nova é o calculado na hora" "$N_ARGS"
expect_true "a consulta da versão anterior não usa mais a materialização" \
    "SELECT conduit.explain_metrics($W_ARGS) !~ 'materializ'"

expect_ok "redeploy da métrica (filtro novo) muda o SQL" \
    "CALL conduit.deploy_semantic(conduit.metric('sq_revenue', measure => 'sq_revenue', filter => 'channel IS NOT NULL'))"
same_json "o deploy da métrica rematerializou a consulta salva" "$N_ARGS"
expect_match "e a materialização segue em uso" '^-- materialização: consulta salva "sq_weekly"' \
    "SELECT conduit.explain_metrics($N_ARGS)"

sql "UPDATE dag_semantic.saved_query_materializations SET sql_hash = 'x' WHERE name = 'sq_weekly'" >/dev/null
expect_match "materialização de outro SQL: calculada na hora, e explain_metrics diz por quê" \
    '^-- consulta salva "sq_weekly": materialização desatualizada; calculada na hora' \
    "SELECT conduit.explain_metrics($N_ARGS)"
same_json "o resultado continua correto" "$N_ARGS"
expect_value "status stale" "stale" "SELECT status FROM conduit.semantic_saved_queries WHERE name = 'sq_weekly'"
expect_ok "refresh resolve" "CALL conduit.refresh_saved_query('sq_weekly')"
expect_value "status fresh" "fresh" "SELECT status FROM conduit.semantic_saved_queries WHERE name = 'sq_weekly'"

expect_error "o modelo não pode remover uma dimensão usada por consulta salva ativa" \
    'consulta salva "sq_weekly": where: "status" não é dimensão nem entidade' \
    "CALL conduit.deploy_semantic($(model '{"ordered_at": {"type": "time"}, "shipped_on": {"type": "time"}, "channel": {}}'))"
expect_value "e nada mudou no modelo" "v1.0.0" "SELECT version FROM conduit.semantic_models WHERE name = 'sq_orders'"

# Uma consulta sem group_by também materializa (uma linha)
expect_ok "consulta salva sem group_by materializada" \
    "CALL conduit.deploy_semantic(conduit.saved_query('sq_totals', ARRAY['sq_orders', 'sq_revenue'], materialize => true))"
same_json "sem group_by: idêntica ao calculado na hora" "ARRAY['sq_orders', 'sq_revenue']"

# ------------------------------------------------------------------------------
section "Remoção"
expect_ok "materialize => false apaga a tabela" \
    "CALL conduit.deploy_semantic(conduit.saved_query('sq_totals', ARRAY['sq_orders', 'sq_revenue']))"
expect_value "tabela e registro saem" "false|0" \
    "SELECT (to_regclass('dag_medallion.gold_sq_sq_totals') IS NOT NULL)::TEXT || '|'
         || (SELECT count(*) FROM dag_semantic.saved_query_materializations WHERE name = 'sq_totals')"
expect_ok "drop_saved_query remove a consulta salva" "CALL conduit.drop_saved_query('sq_weekly')"
expect_value "sem versão ativa, tabela e registro; o histórico fica" "0|false|0|3" \
    "SELECT (SELECT count(*) FROM dag_semantic.semantic_versions WHERE name = 'sq_weekly' AND is_active) || '|'
         || (to_regclass('dag_medallion.gold_sq_sq_weekly') IS NOT NULL)::TEXT || '|'
         || (SELECT count(*) FROM dag_semantic.saved_query_materializations WHERE name = 'sq_weekly') || '|'
         || (SELECT count(*) FROM conduit.semantic_versions WHERE name = 'sq_weekly')"
same_json "a consulta segue respondendo, calculada na hora" "$N_ARGS"
expect_error "drop de consulta inexistente" 'consulta salva "sq_weekly" não existe' \
    "CALL conduit.drop_saved_query('sq_weekly')"
expect_error "drop não roda numa réplica" 'execute conduit.drop_saved_query no primário' \
    "SET dag_engine.test_as_replica = on; CALL conduit.drop_saved_query('sq_totals')"

# ------------------------------------------------------------------------------
section "consulta salva sobre métrica derived (fase 2) no mesmo deploy"
# a consulta salva vem antes, no array, da métrica derived que ela usa: o deploy publica
# modelos, depois métricas (derived depois das entradas) e só então as consultas salvas
expect_ok "array com a consulta salva antes da derived" \
    "CALL conduit.deploy_semantic(jsonb_build_array(
         conduit.saved_query('sq_avg_ticket', ARRAY['sq_ticket'], ARRAY['metric_time'], grain => 'month', materialize => true),
         conduit.metric('sq_ticket', type => 'derived', expr => 'sq_revenue / sq_orders',
                        metrics => '[\"sq_revenue\", \"sq_orders\"]')))"
expect_true "a materialização da derived é igual ao cálculo na hora" \
    "SELECT conduit.metrics(ARRAY['sq_ticket'], ARRAY['metric_time'], NULL, 'month')
          = sq.fresh(ARRAY['sq_ticket'], ARRAY['metric_time'], NULL, 'month')"
expect_ok "trocar as métricas da consulta salva" \
    "CALL conduit.deploy_semantic(conduit.saved_query('sq_avg_ticket', ARRAY['sq_ticket', 'sq_orders'], ARRAY['metric_time'],
                                                      grain => 'month', materialize => true))"
expect_value "métricas de uma consulta salva mudam o formato do resultado: MAJOR" "v2.0.0" \
    "SELECT version FROM conduit.semantic_versions WHERE name = 'sq_avg_ticket' AND is_active"

cleanup
finish
