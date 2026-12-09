#!/bin/bash
# ==============================================================================
# conduit.health sobre as métricas do motor (#125, follow-up da #98)
# ==============================================================================
# health_score usa o desvio padrão (amostral) da duração; com o agregado stddev na
# camada semântica (engine/16), a saúde por task passa a ler métricas engine_* do cubo
# de execução (engine/18), como task_performance, version_impact, reliability e dora:
#   - execuções, sucesso, retry, p50, p95 e desvio padrão das execuções finais por task
#     física (engine_executions, engine_execution_duration_*_ms);
#   - o score composto, os arredondamentos e o rótulo continuam na função;
#   - resultado idêntico ao de antes: comparado com a implementação anterior
#     (dag_medallion.gold_pipeline_health, que saiu na #142), copiada aqui como referência.
#
# Cenário (datas de 2021-06, para o contador de t.flaky não colidir com outros testes):
#   hl_main  a (duração bimodal: o desvio passa de p50/2 e o score é penalizado)
#            → r (t.flaky: retry nas datas pares) → b (falha em 2021-06-03)
#            a → c (2 chunks: duas tasks físicas)
#            12 runs, mais uma disparada por hl_orq
#   hl_orq   go → dispara hl_main (família)
#   hl_one   uma run (desvio NULL, calibrando)
#   hl_empty sem runs
# ==============================================================================
source "$(dirname "${BASH_SOURCE[0]}")/lib.sh"

DAGS=(hl_orq hl_main hl_one hl_empty)
cleanup() {
    reset_dags "${DAGS[@]}"
    sql "DELETE FROM t.attempts WHERE task = 'flaky' AND run_date BETWEEN '2021-06-01' AND '2021-06-30'" >/dev/null
    sql "DROP SCHEMA IF EXISTS t_hl CASCADE" >/dev/null
}
cleanup

out=$(sql_script <<'SQL'
CREATE SCHEMA t_hl;
-- dag_medallion.gold_pipeline_health (engine/05), que saiu na #142
CREATE VIEW t_hl.old_gold_pipeline_health AS
WITH base AS (
    SELECT
        f.task_name,
        MAX(dt.topological_layer)                                        AS topological_layer,
        COUNT(*)                                                         AS total_runs,
        ROUND(100.0 * SUM(CASE WHEN f.final_status = 'SUCCESS' THEN 1 ELSE 0 END) / COUNT(*), 2)
                                                                         AS success_rate,
        ROUND(100.0 * SUM(CASE WHEN f.had_retry THEN 1 ELSE 0 END) / COUNT(*), 2)
                                                                         AS retry_rate,
        ROUND(AVG(f.duration_ms), 2)                                     AS avg_ms,
        ROUND(PERCENTILE_CONT(0.50) WITHIN GROUP (ORDER BY f.duration_ms)::NUMERIC, 2)
                                                                         AS p50_ms,
        ROUND(STDDEV(f.duration_ms), 2)                                  AS stddev_ms,
        ROUND(PERCENTILE_CONT(0.95) WITHIN GROUP (ORDER BY f.duration_ms)::NUMERIC, 2)
                                                                         AS p95_ms,
        f.dag_name                                                       -- task_name é único só no DAG (#28)
    FROM dag_medallion.fato_task_exec f
    JOIN dag_medallion.dim_task dt ON dt.task_sk = f.task_sk
    WHERE f.is_final_attempt                                             -- execuções, não tentativas
    GROUP BY f.dag_name, f.task_name
),
scored AS (
    SELECT *,
        ROUND(
            ( (success_rate * 0.60)
              + ((100 - retry_rate) * 0.20)
              + CASE 
                  WHEN COALESCE(stddev_ms, 0) > (p50_ms * 0.5) THEN 
                      (100 * 0.20 / (1 + (stddev_ms - (p50_ms * 0.5)) / NULLIF(p50_ms, 0)))
                  ELSE 20.00 
                END
            ) * CASE WHEN total_runs < 10 THEN (total_runs::NUMERIC / 10) ELSE 1.0 END
        , 2) AS health_score
    FROM base
)
SELECT *,
    CASE
        WHEN total_runs < 10    THEN '🔵 CALIBRANDO'
        WHEN health_score >= 95 THEN '🟢 SAUDÁVEL'
        WHEN health_score >= 70 THEN '🟡 ATENÇÃO'
        ELSE                        '🔴 CRÍTICO'
    END AS health_label
FROM scored
ORDER BY topological_layer ASC;
-- conduit.health antes da #125 (engine/13), a referência de equivalência
CREATE FUNCTION t_hl.old_health(dag_name TEXT)
RETURNS TABLE (dag_name TEXT, task_name TEXT, total_runs BIGINT, success_rate NUMERIC, retry_rate NUMERIC,
               p50_ms NUMERIC, p95_ms NUMERIC, health_score NUMERIC, health_label TEXT)
LANGUAGE sql STABLE AS $$
    SELECT ft.dag_name, h.task_name::TEXT, h.total_runs::BIGINT, h.success_rate::NUMERIC, h.retry_rate::NUMERIC,
           h.p50_ms::NUMERIC, h.p95_ms::NUMERIC, h.health_score::NUMERIC, h.health_label::TEXT
    FROM dag_engine.fn_dag_family_tasks(old_health.dag_name) ft
    JOIN t_hl.old_gold_pipeline_health h ON h.dag_name = ft.dag_name AND h.task_name = ft.task_name
    ORDER BY ft.dag_name, h.health_score, h.task_name;
$$;
-- t.flaky sucede de primeira nas datas ímpares (o contador já passou do limite)
INSERT INTO t.attempts SELECT 'flaky', d, 5 FROM generate_series(DATE '2021-06-01', DATE '2021-06-13', INTERVAL '2 days') d;
SQL
) || { echo "falha ao montar o cenário: $out"; exit 1; }

deploy "$(spec hl_main '[{"task_name":"a","call_fn":"t.ok"},
    {"task_name":"r","call_fn":"t.flaky","call_args":["$1",1],"max_retries":1,"retry_delay_seconds":0,"dependencies":["a"]},
    {"task_name":"b","call_fn":"t.fail_on","call_args":["$1",{"literal":"2021-06-03"}],"dependencies":["r"]},
    {"task_name":"c","call_fn":"t.with_filter","call_args":["$1","$chunk_filter"],"dependencies":["a"],
     "chunk_config":{"column":"id","method":"hash","buckets":2}}]')"
deploy "$(spec hl_orq '[{"task_name":"go","trigger":"hl_main"}]')"
deploy "$(spec hl_one '[{"task_name":"so","call_fn":"t.ok"}]')"
deploy "$(spec hl_empty '[{"task_name":"nada","call_fn":"t.ok"}]')"
for d in $(seq -f '2021-06-%02g' 1 12); do sql "CALL conduit.run('hl_main', '$d')" >/dev/null 2>&1; done
sql "CALL conduit.run('hl_orq', '2021-06-13')" >/dev/null 2>&1
sql "CALL conduit.run('hl_one', '2021-06-01')" >/dev/null 2>&1

# Durações controladas (o tempo real de cada task é ruído), as mesmas no fato e no cubo
out=$(sql_script <<'SQL'
UPDATE dag_medallion.fato_task_exec f
SET duration_ms = CASE WHEN f.task_name = 'a' THEN CASE WHEN extract(day FROM f.run_date)::INT % 3 = 0 THEN 1000 ELSE 100 END
                                                   + extract(day FROM f.run_date)::INT
                       WHEN f.task_name = 'r' THEN 300 + extract(day FROM f.run_date)::INT
                       WHEN f.task_name = 'b' THEN 200 + (extract(day FROM f.run_date)::INT % 2) * 150
                       ELSE 40 + extract(day FROM f.run_date)::INT * 7.5 END
WHERE f.dag_name IN ('hl_main', 'hl_orq', 'hl_one') AND f.duration_ms IS NOT NULL;
UPDATE dag_medallion.gold_execution_cube c SET duration_ms = f.duration_ms
FROM dag_medallion.fato_task_exec f
WHERE f.run_id = c.run_id AND f.task_name = c.task_name AND f.attempt = c.attempt
  AND c.dag_name IN ('hl_main', 'hl_orq', 'hl_one');
SQL
) || { echo "falha ao controlar as durações: $out"; exit 1; }

expect_value "cenário: 13 runs de hl_main (uma falha), todas no cubo de execução" "13|1|13" \
    "SELECT count(*) || '|' || count(*) FILTER (WHERE status = 'FAILED') || '|'
            || (SELECT count(DISTINCT run_id) FROM dag_medallion.gold_execution_cube WHERE dag_name = 'hl_main')
     FROM dag_engine.dag_runs WHERE dag_name = 'hl_main'"
expect_true "o cenário cobre desvio acima de p50/2, retry, falha, chunks, desvio NULL e calibração" \
    "SELECT bool_or(task_name = 'a' AND stddev_ms > p50_ms * 0.5 AND total_runs >= 10)
        AND bool_or(task_name = 'r' AND retry_rate > 0 AND retry_rate < 100)
        AND bool_or(task_name = 'b' AND success_rate < 100)
        AND bool_or(task_name = 'c_chunk_1')
        AND bool_or(dag_name = 'hl_one' AND stddev_ms IS NULL AND health_label LIKE '%CALIBRANDO')
     FROM t_hl.old_gold_pipeline_health WHERE dag_name IN ('hl_main', 'hl_one')"

# ------------------------------------------------------------------------------
section "Resultado idêntico ao de antes (colunas, tipos, ordem, arredondamento, NULLs)"
expect_value "health = implementação anterior, para cada DAG (família, sozinho, uma run, sem runs)" "" \
    "SELECT string_agg(d, ',') FROM unnest(ARRAY['hl_orq', 'hl_main', 'hl_one', 'hl_empty']) d
     WHERE (SELECT array_agg(x::TEXT) FROM conduit.health(d) x) IS DISTINCT FROM (SELECT array_agg(x::TEXT) FROM t_hl.old_health(d) x)"
expect_value "família: o orquestrador e o DAG disparado" "hl_main,hl_orq" \
    "SELECT string_agg(DISTINCT dag_name, ',' ORDER BY dag_name) FROM conduit.health('hl_orq')"
expect_true "a penalidade do desvio aparece (a: score < 95) e a task de uma run fica calibrando" \
    "SELECT (SELECT health_score < 95 AND health_label NOT LIKE '%CALIBRANDO' FROM conduit.health('hl_main') WHERE task_name = 'a')
        AND (SELECT health_label LIKE '%CALIBRANDO' FROM conduit.health('hl_one'))"
expect_value "DAG sem runs: vazio" "0" "SELECT count(*) FROM conduit.health('hl_empty')"

# ------------------------------------------------------------------------------
section "Métricas do motor"
expect_value "health é uma consulta do motor, com a função e os tipos declarados" \
    "conduit.health|{dag_name,task_name}|{TEXT,TEXT,NUMERIC,NUMERIC,NUMERIC,NUMERIC,NUMERIC,NUMERIC}" \
    "SELECT consumer || '|' || group_by::TEXT || '|' || types::TEXT FROM dag_semantic.engine_queries WHERE name = 'health'"
expect_value "as métricas de health" \
    "engine_executions,engine_execution_success_rate,engine_execution_retry_rate,engine_execution_duration_p50_ms,engine_execution_duration_p95_ms,engine_execution_duration_stddev_ms" \
    "SELECT array_to_string(metrics, ',') FROM dag_semantic.engine_queries WHERE name = 'health'"
expect_value "engine_execution_duration_stddev_ms: stddev amostral das execuções finais (todas, não só as bem-sucedidas)" "" \
    "SELECT string_agg(m.task_name, ',') FROM conduit.metrics_rows(
         ARRAY['engine_execution_duration_stddev_ms', 'engine_execution_duration_p50_ms', 'engine_execution_duration_p95_ms'],
         ARRAY['task_name'], 'dag_name = ''hl_main''') AS m(task_name TEXT, sd NUMERIC, p50 NUMERIC, p95 NUMERIC)
     FULL JOIN (SELECT c.task_name::TEXT AS task_name, stddev_samp(c.duration_ms) AS sd,
                       percentile_cont(0.5) WITHIN GROUP (ORDER BY c.duration_ms)::NUMERIC AS p50,
                       percentile_cont(0.95) WITHIN GROUP (ORDER BY c.duration_ms)::NUMERIC AS p95
                FROM dag_medallion.gold_execution_cube c WHERE c.dag_name = 'hl_main' AND c.is_final_attempt
                GROUP BY 1) e USING (task_name)
     WHERE (m.sd, m.p50, m.p95) IS DISTINCT FROM (e.sd, e.p50, e.p95)"
expect_value "uma execução só: desvio NULL" "NULL" \
    "SELECT COALESCE(sd::TEXT, 'NULL') FROM conduit.metrics_rows(ARRAY['engine_execution_duration_stddev_ms'], NULL,
         'dag_name = ''hl_one''') AS m(sd NUMERIC)"

# Numa transação desfeita no fim (pelo caminho interno do motor: o público recusa engine_*)
OUT=$(sql_script <<'SQL'
\pset tuples_only on
\pset format unaligned
BEGIN;
CREATE TEMP TABLE antes AS SELECT array_agg(x::TEXT) AS r FROM conduit.health('hl_orq') x;
SELECT count(*) FROM dag_semantic.fn_deploy_semantic(
    conduit.metric('engine_execution_duration_stddev_ms', measure => 'engine_exec_final_stddev', filter => 'outcome = ''NENHUM'''),
    'teste #125', FALSE);
SELECT 'mudou:' || ((SELECT r FROM antes) IS DISTINCT FROM (SELECT array_agg(x::TEXT) FROM conduit.health('hl_orq') x));
SELECT 'sem_penalidade:' || (health_score = round((success_rate * 0.60 + (100 - retry_rate) * 0.20 + 20.00), 2))
FROM conduit.health('hl_main') WHERE task_name = 'a';
ROLLBACK;
SQL
)
grep -q "^mudou:true$" <<<"$OUT" && pass "redefinir a métrica de desvio muda conduit.health" \
    || fail "redefinir a métrica de desvio muda conduit.health" "$OUT"
grep -q "^sem_penalidade:true$" <<<"$OUT" && pass "sem desvio (NULL), o score de a não tem penalidade" \
    || fail "sem desvio (NULL), o score de a não tem penalidade" "$OUT"
expect_error "o tipo de cada coluna é verificado na compilação (consulta health)" \
    'métrica "engine_execution_duration_stddev_ms" passaria a dar numeric, mas conduit.health a declara integer' \
    "BEGIN; UPDATE dag_semantic.engine_queries SET types[8] = 'INT' WHERE name = 'health';
     SELECT dag_semantic.fn_check_engine_query_types(q, q.sql) FROM dag_semantic.engine_queries q WHERE q.name = 'health';
     ROLLBACK;"
expect_value "nada foi publicado" "0" "SELECT count(*) FROM dag_semantic.semantic_versions WHERE change_summary = 'teste #125'"

cleanup
finish
