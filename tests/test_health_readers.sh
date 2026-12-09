#!/bin/bash
# ==============================================================================
# Leitores da saúde por task sem as views antigas (#142, follow-up da #125)
# ==============================================================================
# conduit.health lê as métricas engine_execution_* do cubo de execução desde o #137
# (#125). As views dag_medallion.gold_pipeline_health e mgold_pipeline_health (e o
# refresh da materializada no fim de cada run) saem, e os outros leitores passam a ler
# a mesma consulta do motor (health), pela função interna dag_semantic.fn_engine_health:
#   - engine/07: bitmap de saúde (proc_upsert_health_cumulative, os dois caminhos) e
#     array mensal (proc_upsert_health_array), chamados dentro da run: a mesma consulta em
#     SQL estático (dag_medallion.fn_task_health), comparada aqui com fn_engine_health;
#   - engine/06: rpt_monthly_sla_delivery (tasks fora de calibração; lia a materializada);
#   - engine/08: cores de saúde do Mermaid (fn_dag_to_mermaid);
#   - engine/12: alerta HEALTH_DEGRADED (fn_check_alerts), sobre todos os DAGs.
# Cada leitor é comparado com a implementação anterior, copiada aqui como referência
# (a view antiga e os leitores sobre ela), com o mesmo histórico.
#
# Cenário (datas de 2021-08, para o contador de t.flaky não colidir com outros testes):
#   hr_main  a (duração bimodal: desvio acima de p50/2) → r (t.flaky: retry nas datas
#            pares) → b (falha em 2021-08-03); a → c (2 chunks); 12 runs + 1 de hr_orq
#   hr_orq   go → dispara hr_main
#   hr_bad   sempre falha, 10 runs (sai da calibração no limite, com score crítico)
#   hr_one   uma run (desvio NULL, calibrando)
# ==============================================================================
source "$(dirname "${BASH_SOURCE[0]}")/lib.sh"
PROJECT_ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
# shellcheck source=../scripts/expand_sql.sh
source "$PROJECT_ROOT/scripts/expand_sql.sh"

DAGS=(hr_orq hr_main hr_bad hr_one)
cleanup() {
    reset_dags "${DAGS[@]}"
    sql "DELETE FROM t.attempts WHERE task = 'flaky' AND run_date BETWEEN '2021-08-01' AND '2021-08-31'" >/dev/null
    sql "DROP SCHEMA IF EXISTS t_hr CASCADE" >/dev/null
}
cleanup

# Referências: a view antiga (engine/05) e os leitores sobre ela antes da #142, copiados
# sem mudança a não ser o nome (schema t_hr) e a view lida
out=$(sql_script <<'SQL'
CREATE SCHEMA t_hr;
-- ── engine/05: dag_medallion.gold_pipeline_health ──────────────────────────────
CREATE VIEW t_hr.old_gold_pipeline_health AS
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

-- ── engine/06: dag_semantic.rpt_monthly_sla_delivery ───────────────────────────
CREATE VIEW t_hr.old_rpt_monthly_sla_delivery AS
WITH monthly_runs AS (
    SELECT
        dag_name,
        DATE_TRUNC('month', run_date)::DATE                             AS mes_referencia,
        COUNT(*)                                                        AS total_runs,
        COUNT(*) FILTER (WHERE status = 'SUCCESS')                      AS ok_runs,
        ROUND(
            100.0 * COUNT(*) FILTER (WHERE status = 'SUCCESS') / COUNT(*), 2
        )                                                               AS success_rate_mes
    FROM dag_engine.dag_runs
    WHERE run_type = 'INCREMENTAL'
    GROUP BY dag_name, DATE_TRUNC('month', run_date)::DATE
),
-- Contagem histórica total de runs por task — guarda min_runs_for_sla (10)
task_run_count AS (
    SELECT dr.dag_name, f.task_name, COUNT(*) AS total_historical_runs
    FROM dag_medallion.fato_task_exec f
    JOIN dag_engine.dag_runs dr ON dr.run_id = f.run_id
    WHERE f.run_type = 'INCREMENTAL' AND f.is_final_attempt
    GROUP BY dr.dag_name, f.task_name
),
monthly_sla AS (
    SELECT
        dr.dag_name,
        DATE_TRUNC('month', sb.run_date)::DATE                          AS mes_referencia,
        sb.task_name,
        COUNT(*) FILTER (WHERE sb.sla_status != '🟢 DENTRO DO SLA')    AS breach_count,
        COUNT(*)                                                        AS total_checked,
        ROUND(
            100.0 * COUNT(*) FILTER (WHERE sb.sla_status != '🟢 DENTRO DO SLA') / COUNT(*), 2
        )                                                               AS breach_rate_pct
    FROM dag_medallion.mgold_sla_breach sb
    -- gold_sla_breach não tem run_id: a execução SUCCESS do mesmo (run_date, dag_name,
    -- task_name) é única (índice único de mgold_sla_breach) e leva à run
    JOIN dag_medallion.fato_task_exec f
      ON f.run_date = sb.run_date AND f.dag_name IS NOT DISTINCT FROM sb.dag_name
     AND f.task_name = sb.task_name AND f.final_status = 'SUCCESS'
    JOIN dag_engine.dag_runs dr ON dr.run_id = f.run_id
    GROUP BY dr.dag_name, DATE_TRUNC('month', sb.run_date)::DATE, sb.task_name
),
agg_sla AS (
    SELECT
        m.dag_name,
        m.mes_referencia,
        -- Apenas tasks com baseline estável (≥ 10 runs históricas em fato_task_exec)
        COUNT(DISTINCT m.task_name) FILTER (
            WHERE m.breach_count > 0
              AND COALESCE(trc.total_historical_runs, 0) >= 10
        )                                                               AS tasks_com_breach,
        COUNT(DISTINCT m.task_name) FILTER (
            WHERE COALESCE(trc.total_historical_runs, 0) < 10
        )                                                               AS tasks_calibrating,
        ROUND(AVG(m.breach_rate_pct) FILTER (
            WHERE COALESCE(trc.total_historical_runs, 0) >= 10
        ), 2)                                                           AS avg_breach_rate_pct,
        ROUND(
            100.0
            * COUNT(DISTINCT m.task_name) FILTER (
                WHERE m.breach_count = 0
                  AND COALESCE(trc.total_historical_runs, 0) >= 10
              )
            / NULLIF(COUNT(DISTINCT m.task_name) FILTER (
                WHERE COALESCE(trc.total_historical_runs, 0) >= 10
              ), 0), 2
        )                                                               AS tasks_dentro_sla_pct
    FROM monthly_sla m
    LEFT JOIN task_run_count trc ON trc.dag_name = m.dag_name AND trc.task_name = m.task_name
    GROUP BY m.dag_name, m.mes_referencia
),
agg_health AS (
    SELECT
        v.dag_name,
        h.mes_referencia,
        ROUND(AVG(h.score_medio_mes), 2)                                AS avg_health_score,
        ROUND(MIN(h.score_minimo_mes), 2)                               AS min_health_score,
        COUNT(DISTINCT h.task_name)                                     AS tasks_monitoradas
    FROM dag_medallion.task_health_array_mensal h
    JOIN dag_engine.dag_versions v ON v.version_id = h.version_id
    -- Exclui tasks em calibração; usa mview para performance
    JOIN t_hr.old_gold_pipeline_health gph ON gph.dag_name = v.dag_name AND gph.task_name = h.task_name
    WHERE gph.health_label != '🔵 CALIBRANDO'
    GROUP BY v.dag_name, h.mes_referencia
)
SELECT
    mr.dag_name,
    mr.mes_referencia,
    mr.total_runs,
    mr.ok_runs,
    mr.success_rate_mes,
    COALESCE(asl.tasks_dentro_sla_pct, 100)                            AS pct_tasks_dentro_sla,
    COALESCE(asl.tasks_com_breach, 0)                                  AS tasks_com_breach_sla,
    COALESCE(asl.tasks_calibrating, 0)                                 AS tasks_calibrating,
    COALESCE(asl.avg_breach_rate_pct, 0)                               AS avg_breach_rate_pct,
    COALESCE(ah.avg_health_score, 0)                                   AS avg_health_score,
    COALESCE(ah.min_health_score, 0)                                   AS min_health_score,
    CASE
        WHEN mr.success_rate_mes >= 99.5
         AND COALESCE(asl.tasks_dentro_sla_pct, 100) >= 95             THEN '✅ SLA Cumprido'
        WHEN mr.success_rate_mes >= 97
         AND COALESCE(asl.tasks_dentro_sla_pct, 100) >= 80             THEN '⚠️ SLA Parcial'
        ELSE                                                                 '🔴 SLA Violado'
    END                                                                 AS commitment_status
FROM monthly_runs mr
LEFT JOIN agg_sla    asl ON asl.dag_name = mr.dag_name AND asl.mes_referencia = mr.mes_referencia
LEFT JOIN agg_health ah  ON ah.dag_name  = mr.dag_name AND ah.mes_referencia  = mr.mes_referencia
ORDER BY mr.dag_name, mr.mes_referencia DESC;

-- ── engine/07: dag_medallion.proc_upsert_health_cumulative e _array ───────────
CREATE OR REPLACE PROCEDURE t_hr.old_proc_upsert_health_cumulative(p_run_id INT)
LANGUAGE plpgsql AS $$
DECLARE
    v_run_date   DATE;
    v_run_type   VARCHAR(20);
    v_version_id INT;
    v_schedule   TEXT;
BEGIN
    SELECT dr.run_date, dr.run_type, dr.version_id, dv.schedule
    INTO v_run_date, v_run_type, v_version_id, v_schedule
    FROM dag_engine.dag_runs dr
    LEFT JOIN dag_engine.dag_versions dv ON dv.version_id = dr.version_id
    WHERE dr.run_id = p_run_id;

    -- ── GUARDA 0: version_id NULL = DAG sem versão registrada ───────────────
    -- Ocorre quando dag_versions está vazia (deploy sem proc_deploy_dag prévio).
    -- Não há bitmap a acumular sem rastreabilidade de versão.
    IF v_version_id IS NULL THEN
        RAISE NOTICE '⏭️ [health_cumulative] Ignorado: version_id NULL (run_id=%).', p_run_id;
        RETURN;
    END IF;

    -- ── GUARDA 1: Backfill nunca alimenta o bitmap operacional ──────────────
    -- Runs de backfill representam dados históricos, não o comportamento atual
    -- do pipeline em produção. Misturar os dois regimes corromperia o streak.
    IF v_run_type = 'BACKFILL' THEN
        RAISE NOTICE '⏭️ [health_cumulative] Ignorado: run BACKFILL (%).', v_run_date;
        RETURN;
    END IF;

    -- ── GUARDA 2: Mesmo (version_id, data_snapshot) = sobrescreve sem shift ──
    -- Garante idempotência: reprocessar o mesmo dia não desloca o bitmap.
    -- Apenas corrige o bit 31 (hoje) para refletir o score atual.
    IF EXISTS (
        SELECT 1 FROM dag_medallion.task_health_cumulative
        WHERE version_id    = v_version_id
          AND data_snapshot = v_run_date
    ) THEN
        RAISE NOTICE '⏭️ [health_cumulative] Reprocessamento de % (v%). Sobrescrevendo sem shift.',
            v_run_date, v_version_id;
        UPDATE dag_medallion.task_health_cumulative thc
        SET health_bitmap_32d = CASE
                WHEN g.health_label != '🔵 CALIBRANDO' AND g.health_score >= 95
                THEN (thc.health_bitmap_32d |  (1::BIGINT << 31))
                ELSE (thc.health_bitmap_32d & ~(1::BIGINT << 31))
            END
        FROM t_hr.old_gold_pipeline_health g
        WHERE thc.task_name     = g.task_name
          AND g.dag_name        = (SELECT v.dag_name FROM dag_engine.dag_versions v WHERE v.version_id = v_version_id)
          AND thc.version_id    = v_version_id
          AND thc.data_snapshot = v_run_date;
        RETURN;
    END IF;

    -- ── Acumulação principal ─────────────────────────────────────────────────
    -- yesterday é scoped por version_id: se esta é a primeira run da versão,
    -- o CTE retorna zero linhas e o FULL OUTER JOIN preenche tudo com zero.
    -- O reset de versão é emergente — não há lógica especial necessária.
    WITH yesterday AS (
        SELECT task_name, health_bitmap_32d, datas_saudavel
        FROM dag_medallion.task_health_cumulative
        WHERE version_id    = v_version_id
          AND data_snapshot = dag_engine.fn_prev_scheduled_date(
                                  COALESCE(v_schedule, '0 0 * * *'),
                                  v_run_date
                              )
    ),
    today AS (
        -- gold_pipeline_health cobre todos os DAGs: só as tasks desta run entram
        SELECT task_name,
               health_score >= 95
               AND health_label != '🔵 CALIBRANDO' AS is_healthy
        FROM t_hr.old_gold_pipeline_health
        WHERE dag_name = (SELECT r.dag_name FROM dag_engine.dag_runs r WHERE r.run_id = p_run_id)
          AND task_name IN (SELECT ti.task_name FROM dag_engine.task_instances ti WHERE ti.run_id = p_run_id)
    ),
    merged AS (
        SELECT
            COALESCE(y.task_name, t.task_name)   AS task_name,
            v_version_id                          AS version_id,
            v_run_date                            AS data_snapshot,
            'INCREMENTAL'::VARCHAR(20)            AS run_type,
            dag_medallion.shift_health_bitmap(
                y.health_bitmap_32d,
                COALESCE(t.is_healthy, FALSE)
            )                                     AS health_bitmap_32d,
            COALESCE(y.datas_saudavel, ARRAY[]::DATE[])
            || CASE WHEN COALESCE(t.is_healthy, FALSE)
                    THEN ARRAY[v_run_date]
                    ELSE ARRAY[]::DATE[]
               END                                AS datas_saudavel
        FROM yesterday y
        FULL OUTER JOIN today t ON y.task_name = t.task_name
    )
    INSERT INTO dag_medallion.task_health_cumulative
        (task_name, version_id, data_snapshot, run_type, health_bitmap_32d, datas_saudavel)
    SELECT task_name, version_id, data_snapshot, run_type, health_bitmap_32d, datas_saudavel
    FROM merged
    ON CONFLICT (task_name, version_id, data_snapshot) DO UPDATE SET
        health_bitmap_32d = EXCLUDED.health_bitmap_32d,
        datas_saudavel    = EXCLUDED.datas_saudavel;
END;
$$;

CREATE OR REPLACE PROCEDURE t_hr.old_proc_upsert_health_array(p_run_id INT)
LANGUAGE plpgsql AS $$
DECLARE
    v_run_date     DATE;
    v_run_type     VARCHAR(20);
    v_version_id   INT;
    v_primeiro_dia DATE;
    v_dia_do_mes   INT;
BEGIN
    SELECT run_date, run_type, version_id
    INTO v_run_date, v_run_type, v_version_id
    FROM dag_engine.dag_runs WHERE run_id = p_run_id;

    -- Espelha GUARDA 0: sem version_id não há rastreabilidade de versão
    IF v_version_id IS NULL THEN
        RAISE NOTICE '⏭️ [health_array] Ignorado: version_id NULL (run_id=%).', p_run_id;
        RETURN;
    END IF;

    -- Espelha GUARDA 1: arrays mensais também ignoram BACKFILL
    IF v_run_type = 'BACKFILL' THEN
        RAISE NOTICE '⏭️ [health_array] Ignorado: run BACKFILL (%).', v_run_date;
        RETURN;
    END IF;

    v_primeiro_dia := DATE_TRUNC('month', v_run_date)::DATE;
    v_dia_do_mes   := EXTRACT(DAY FROM v_run_date)::INT;

    WITH yesterday AS (
        SELECT task_name, scores_diarios
        FROM dag_medallion.task_health_array_mensal
        WHERE version_id     = v_version_id
          AND mes_referencia = v_primeiro_dia
    ),
    today AS (
        -- gold_pipeline_health cobre todos os DAGs: só as tasks desta run entram
        SELECT task_name, health_score
        FROM t_hr.old_gold_pipeline_health
        WHERE dag_name = (SELECT r.dag_name FROM dag_engine.dag_runs r WHERE r.run_id = p_run_id)
          AND task_name IN (SELECT ti.task_name FROM dag_engine.task_instances ti WHERE ti.run_id = p_run_id)
    ),
    merged AS (
        SELECT
            COALESCE(y.task_name, t.task_name) AS task_name,
            v_version_id                        AS version_id,
            v_primeiro_dia                      AS mes_referencia,
            -- Posição no array = dia do mês. O score de hoje é ESCRITO na posição do
            -- dia (dias anteriores e posteriores preservados, lacunas = NULL): rodar o
            -- mesmo dia de novo substitui o valor em vez de acrescentar outro.
            COALESCE(y.scores_diarios[1:v_dia_do_mes - 1], '{}'::NUMERIC[])
            || CASE
                 WHEN v_dia_do_mes - 1
                      - COALESCE(array_length(y.scores_diarios[1:v_dia_do_mes - 1], 1), 0) > 0
                 THEN array_fill(
                        NULL::NUMERIC,
                        ARRAY[v_dia_do_mes - 1
                              - COALESCE(array_length(y.scores_diarios[1:v_dia_do_mes - 1], 1), 0)]
                      )
                 ELSE '{}'::NUMERIC[]
               END
            || ARRAY[t.health_score]
            || COALESCE(y.scores_diarios[v_dia_do_mes + 1:], '{}'::NUMERIC[]) AS scores_diarios
        FROM yesterday y
        FULL OUTER JOIN today t ON y.task_name = t.task_name
    )
    INSERT INTO dag_medallion.task_health_array_mensal
        (task_name, version_id, mes_referencia, scores_diarios, score_minimo_mes, score_medio_mes)
    SELECT
        task_name,
        version_id,
        mes_referencia,
        scores_diarios,
        (SELECT MIN(v)   FROM unnest(scores_diarios) AS v WHERE v IS NOT NULL),
        ROUND((SELECT AVG(v) FROM unnest(scores_diarios) AS v WHERE v IS NOT NULL)::NUMERIC, 2)
    FROM merged
    ON CONFLICT (task_name, version_id, mes_referencia) DO UPDATE SET
        scores_diarios   = EXCLUDED.scores_diarios,
        score_minimo_mes = EXCLUDED.score_minimo_mes,
        score_medio_mes  = EXCLUDED.score_medio_mes;
END;
$$;
SQL
) || { echo "falha ao montar as referências: $out"; exit 1; }
# rpt_monthly_sla_delivery lia mgold_pipeline_health, refeita no fim de cada run
# não-BACKFILL e do catchup: depois da run, igual à view (a referência lê a view).

out=$(sql_script <<'SQL'
-- t.flaky sucede de primeira nas datas ímpares (o contador já passou do limite)
INSERT INTO t.attempts SELECT 'flaky', d, 5 FROM generate_series(DATE '2021-08-01', DATE '2021-08-13', INTERVAL '2 days') d;
SQL
) || { echo "falha ao montar o cenário: $out"; exit 1; }
deploy "$(spec hr_main '[{"task_name":"a","call_fn":"t.ok"},
    {"task_name":"r","call_fn":"t.flaky","call_args":["$1",1],"max_retries":1,"retry_delay_seconds":0,"dependencies":["a"]},
    {"task_name":"b","call_fn":"t.fail_on","call_args":["$1",{"literal":"2021-08-03"}],"dependencies":["r"]},
    {"task_name":"c","call_fn":"t.with_filter","call_args":["$1","$chunk_filter"],"dependencies":["a"],
     "chunk_config":{"column":"id","method":"hash","buckets":2}}]')"
deploy "$(spec hr_orq '[{"task_name":"go","trigger":"hr_main"}]')"
deploy "$(spec hr_bad '[{"task_name":"ruim","call_fn":"t.always_fail"}]')"
deploy "$(spec hr_one '[{"task_name":"so","call_fn":"t.ok"}]')"
for d in $(seq -f '2021-08-%02g' 1 12); do sql "CALL conduit.run('hr_main', '$d')" >/dev/null 2>&1; done
for d in $(seq -f '2021-08-%02g' 1 10); do sql "CALL conduit.run('hr_bad', '$d', raise_on_failure => false)" >/dev/null 2>&1; done
sql "CALL conduit.run('hr_orq', '2021-08-13')" >/dev/null 2>&1
sql "CALL conduit.run('hr_one', '2021-08-01')" >/dev/null 2>&1

# Durações controladas (o tempo real de cada task é ruído), as mesmas no fato e no cubo
out=$(sql_script <<'SQL'
UPDATE dag_medallion.fato_task_exec f
SET duration_ms = CASE WHEN f.task_name = 'a' THEN CASE WHEN extract(day FROM f.run_date)::INT % 3 = 0 THEN 1000 ELSE 100 END
                                                   + extract(day FROM f.run_date)::INT
                       WHEN f.task_name = 'r' THEN 300 + extract(day FROM f.run_date)::INT
                       WHEN f.task_name = 'b' THEN 200 + (extract(day FROM f.run_date)::INT % 2) * 150
                       ELSE 40 + extract(day FROM f.run_date)::INT * 7.5 END
WHERE f.dag_name IN ('hr_main', 'hr_orq', 'hr_bad', 'hr_one') AND f.duration_ms IS NOT NULL;
UPDATE dag_medallion.gold_execution_cube c SET duration_ms = f.duration_ms
FROM dag_medallion.fato_task_exec f
WHERE f.run_id = c.run_id AND f.task_name = c.task_name AND f.attempt = c.attempt
  AND c.dag_name IN ('hr_main', 'hr_orq', 'hr_bad', 'hr_one');
SQL
) || { echo "falha ao controlar as durações: $out"; exit 1; }

expect_value "cenário: 13 runs de hr_main (uma falha) e 10 de hr_bad, todas no cubo de execução" "13|1|13|10" \
    "SELECT count(*) FILTER (WHERE dag_name = 'hr_main') || '|'
            || count(*) FILTER (WHERE dag_name = 'hr_main' AND status = 'FAILED') || '|'
            || (SELECT count(DISTINCT run_id) FROM dag_medallion.gold_execution_cube WHERE dag_name = 'hr_main') || '|'
            || (SELECT count(DISTINCT run_id) FROM dag_medallion.gold_execution_cube WHERE dag_name = 'hr_bad')
     FROM dag_engine.dag_runs WHERE dag_name IN ('hr_main', 'hr_bad')"
expect_true "o cenário tem tasks saudáveis, em atenção, críticas (no limite de 10) e calibrando" \
    "SELECT bool_or(health_label LIKE '%SAUDÁVEL') AND bool_or(health_label LIKE '%ATENÇÃO')
        AND bool_or(dag_name = 'hr_bad' AND total_runs = 10 AND health_label LIKE '%CRÍTICO')
        AND bool_or(dag_name = 'hr_one' AND stddev_ms IS NULL AND health_label LIKE '%CALIBRANDO')
        AND bool_or(task_name = 'a' AND stddev_ms > p50_ms * 0.5)
     FROM t_hr.old_gold_pipeline_health WHERE dag_name LIKE 'hr\_%'"

# ------------------------------------------------------------------------------
section "Saúde por task: as métricas do motor e a forma estática da run"
expect_value "fn_engine_health = a view antiga (todas as colunas), por DAG" "" \
    "SELECT string_agg(d, ',') FROM unnest(ARRAY['hr_main', 'hr_orq', 'hr_bad', 'hr_one']) d
     WHERE (SELECT array_agg(x::TEXT ORDER BY x::TEXT) FROM dag_semantic.fn_engine_health(ARRAY[d]) x)
           IS DISTINCT FROM
           (SELECT array_agg(x::TEXT ORDER BY x::TEXT)
            FROM (SELECT dag_name::TEXT, task_name::TEXT, total_runs, success_rate, retry_rate, p50_ms, p95_ms, stddev_ms,
                         health_score, health_label FROM t_hr.old_gold_pipeline_health WHERE dag_name = d) x)"
expect_value "fn_task_health (estática, dentro da run) = fn_engine_health (métricas do motor), por DAG" "" \
    "SELECT string_agg(d, ',') FROM unnest(ARRAY['hr_main', 'hr_orq', 'hr_bad', 'hr_one']) d
     WHERE (SELECT array_agg(x::TEXT ORDER BY x::TEXT) FROM dag_medallion.fn_task_health(d) x)
           IS DISTINCT FROM (SELECT array_agg(x::TEXT ORDER BY x::TEXT) FROM dag_semantic.fn_engine_health(ARRAY[d]) x)"
expect_value "vários DAGs numa chamada: a união das chamadas por DAG" "t" \
    "SELECT (SELECT array_agg(x::TEXT ORDER BY x::TEXT) FROM dag_semantic.fn_engine_health(ARRAY['hr_main', 'hr_bad']) x)
          = (SELECT array_agg(x::TEXT ORDER BY x::TEXT) FROM (SELECT * FROM dag_medallion.fn_task_health('hr_main')
                                                               UNION ALL SELECT * FROM dag_medallion.fn_task_health('hr_bad')) x)"
expect_value "sem DAG, só NULL ou DAG sem execução: vazio" "0|0|0|0" \
    "SELECT (SELECT count(*) FROM dag_semantic.fn_engine_health('{}')) || '|'
            || (SELECT count(*) FROM dag_semantic.fn_engine_health(ARRAY[NULL::TEXT])) || '|'
            || (SELECT count(*) FROM dag_semantic.fn_engine_health(ARRAY['hr_nada'])) || '|'
            || (SELECT count(*) FROM dag_medallion.fn_task_health(NULL))"

# ------------------------------------------------------------------------------
section "Versionamento: bitmap de saúde e array mensal (engine/07)"
# Mesma run, mesmo estado inicial (desfeito entre as duas): a procedure do motor e a
# referência gravam as mesmas linhas. <prep> prepara o caminho; <proc> é o sufixo.
compare_proc() {  # $1 = nome, $2 = DAG, $3 = proc, $4 = prep (SQL), $5 = linhas comparadas (SQL)
    local out
    out=$(sql_script <<SQL
\pset tuples_only on
\pset format unaligned
SET client_min_messages = warning;
BEGIN;
SELECT run_id AS r, run_date AS d, version_id AS v FROM dag_engine.dag_runs
WHERE dag_name = '$2' AND run_type = 'INCREMENTAL' ORDER BY run_id DESC LIMIT 1 \gset
$4
SAVEPOINT antes;
CALL dag_medallion.$3(:r);
SELECT COALESCE(string_agg(x::TEXT, ';' ORDER BY x::TEXT), '<vazio>') AS novo FROM ($5) x \gset
ROLLBACK TO SAVEPOINT antes;
CALL t_hr.old_$3(:r);
SELECT 'igual:' || (:'novo' = COALESCE((SELECT string_agg(x::TEXT, ';' ORDER BY x::TEXT) FROM ($5) x), '<vazio>'));
SELECT 'linhas:' || (SELECT count(*) FROM ($5) x);
ROLLBACK;
SQL
)
    if grep -q "^igual:true$" <<<"$out" && ! grep -q "^linhas:0$" <<<"$out"; then pass "$1"
    else fail "$1" "$out"; fi
}
CUM="SELECT task_name, data_snapshot, health_bitmap_32d, datas_saudavel FROM dag_medallion.task_health_cumulative WHERE version_id = :v"
ARR="SELECT task_name, mes_referencia, scores_diarios, score_minimo_mes, score_medio_mes FROM dag_medallion.task_health_array_mensal WHERE version_id = :v"
for dag in hr_main hr_bad hr_one; do
    compare_proc "bitmap, acumulação principal ($dag)" "$dag" proc_upsert_health_cumulative \
        "DELETE FROM dag_medallion.task_health_cumulative WHERE version_id = :v AND data_snapshot = :'d';" "$CUM"
    compare_proc "bitmap, reprocessamento do mesmo dia: corrige o bit de hoje ($dag)" "$dag" proc_upsert_health_cumulative \
        "UPDATE dag_medallion.task_health_cumulative SET health_bitmap_32d = health_bitmap_32d # (1::BIGINT << 31)
         WHERE version_id = :v AND data_snapshot = :'d';" "$CUM"
    compare_proc "array mensal: o score do dia na posição do dia ($dag)" "$dag" proc_upsert_health_array \
        "UPDATE dag_medallion.task_health_array_mensal SET scores_diarios[extract(day FROM :'d'::DATE)::INT] = -1
         WHERE version_id = :v;" "$ARR"
done

# ------------------------------------------------------------------------------
section "Relatório mensal: tasks fora de calibração (engine/06)"
expect_value "rpt_monthly_sla_delivery = implementação anterior" "" \
    "SELECT string_agg(x, ' | ') FROM (
         (SELECT r::TEXT FROM dag_semantic.rpt_monthly_sla_delivery r WHERE r.dag_name LIKE 'hr\_%'
          EXCEPT ALL SELECT o::TEXT FROM t_hr.old_rpt_monthly_sla_delivery o WHERE o.dag_name LIKE 'hr\_%')
         UNION ALL
         (SELECT o::TEXT FROM t_hr.old_rpt_monthly_sla_delivery o WHERE o.dag_name LIKE 'hr\_%'
          EXCEPT ALL SELECT r::TEXT FROM dag_semantic.rpt_monthly_sla_delivery r WHERE r.dag_name LIKE 'hr\_%')) d(x)"
# Score diário de hr_bad > 0 (40 × execuções/10) e de hr_one 10: só a calibrando sai da média
expect_value "a task calibrando fica de fora (hr_one); a de 10 execuções entra (hr_bad)" "hr_bad:true|hr_main:true|hr_one:false" \
    "SELECT string_agg(dag_name || ':' || (avg_health_score > 0), '|' ORDER BY dag_name)
     FROM dag_semantic.rpt_monthly_sla_delivery WHERE dag_name IN ('hr_main', 'hr_bad', 'hr_one')"

# ------------------------------------------------------------------------------
section "Cores de saúde do Mermaid (engine/08)"
# A referência: o laço de fn_dag_to_mermaid sobre a view. Até a #145 o CASE procurava
# ANOMALIA/MODERADO, que os rótulos nunca têm, e toda task com execução ficava health_ok.
# Desde a #145 cada rótulo tem a sua classe (tests/test_mermaid_health.sh): a referência
# usa o mesmo mapeamento sobre os rótulos da view. Compara-se o conjunto de linhas.
for dag in hr_main hr_bad hr_orq; do
    expect_value "linhas class … health_* de $dag = view antiga com as classes da #145" "" \
        "WITH novo AS (SELECT m[1] AS l FROM regexp_matches(dag_engine.fn_dag_to_mermaid('$dag'),
                                                           '^(    class \\S+ health_\\w+)\$', 'gn') m),
              antigo AS (SELECT '    class ' || replace(replace(t.task_name, '-', '_'), '.', '_') || ' '
                                || CASE g.health_label WHEN '🔴 CRÍTICO'    THEN 'health_critical'
                                                       WHEN '🟡 ATENÇÃO'    THEN 'health_warn'
                                                       WHEN '🔵 CALIBRANDO' THEN 'health_calibrating'
                                                       ELSE 'health_ok' END AS l
                         FROM dag_engine.vw_topological_sort t
                         JOIN t_hr.old_gold_pipeline_health g ON g.dag_name = '$dag' AND g.task_name = t.task_name
                         WHERE t.dag_name = '$dag')
         SELECT string_agg(l, ',') FROM ((SELECT l FROM novo EXCEPT ALL SELECT l FROM antigo)
                                         UNION ALL (SELECT l FROM antigo EXCEPT ALL SELECT l FROM novo)) d"
done
expect_value "hr_main colore a, r, b e os dois chunks de c" "5" \
    "SELECT count(*) FROM regexp_matches(dag_engine.fn_dag_to_mermaid('hr_main'), '^    class \\S+ health_\\w+\$', 'gn')"

# ------------------------------------------------------------------------------
section "Alerta HEALTH_DEGRADED (engine/12)"
# fn_check_alerts num log de alertas vazio (desfeito no fim): os HEALTH_DEGRADED (sem o
# ts) são os que a referência daria com a view, para os dois limiares
for thr in 70 100; do
    OUT=$(sql_script <<SQL
\pset tuples_only on
\pset format unaligned
SET client_min_messages = warning;
BEGIN;
DELETE FROM dag_engine.alert_log;
SELECT 'n:' || (dag_engine.fn_check_alerts($thr, 60) >= 0);
SELECT 'igual:' || (
    (SELECT COALESCE(string_agg((payload - 'ts')::TEXT, ';' ORDER BY dag_name, task_name), '')
     FROM dag_engine.alert_log WHERE alert_type = 'HEALTH_DEGRADED' AND dag_name LIKE 'hr\_%')
    = (SELECT COALESCE(string_agg(jsonb_build_object(
                  'alert_type', 'HEALTH_DEGRADED', 'dag', dag_name, 'task', task_name,
                  'health_score', health_score, 'label', health_label, 'success_rate', success_rate,
                  'retry_rate', retry_rate, 'total_runs', total_runs)::TEXT, ';' ORDER BY dag_name, task_name), '')
       FROM t_hr.old_gold_pipeline_health
       WHERE health_score < $thr AND health_label != '🔵 CALIBRANDO' AND dag_name LIKE 'hr\_%'));
SELECT 'tasks:' || string_agg(task_name, ',' ORDER BY dag_name, task_name)
FROM dag_engine.alert_log WHERE alert_type = 'HEALTH_DEGRADED' AND dag_name LIKE 'hr\_%';
ROLLBACK;
SQL
)
    grep -q "^igual:true$" <<<"$OUT" && pass "limiar $thr: os mesmos alertas, com o mesmo payload" \
        || fail "limiar $thr: os mesmos alertas, com o mesmo payload" "$OUT"
    case $thr in
        70)  exp="tasks:ruim" ;;
        100) exp="tasks:ruim,a,b,r" ;;   # c: estável e sem falha (score 100)
    esac
    grep -qx "$exp" <<<"$OUT" && pass "limiar $thr: $exp" || fail "limiar $thr: $exp" "$OUT"
done

# ------------------------------------------------------------------------------
section "As views antigas saíram"
expect_value "gold_pipeline_health e mgold_pipeline_health não existem" "||" \
    "SELECT COALESCE(to_regclass('dag_medallion.gold_pipeline_health')::TEXT, '') || '|'
            || COALESCE(to_regclass('dag_medallion.mgold_pipeline_health')::TEXT, '') || '|'"
expect_value "nenhuma rotina, view ou consulta do motor cita as views (nem o refresh)" "" \
    "SELECT string_agg(o, ',') FROM (
         SELECT p.oid::regprocedure::TEXT FROM pg_proc p JOIN pg_namespace n ON n.oid = p.pronamespace
         WHERE n.nspname IN ('conduit', 'dag_engine', 'dag_medallion', 'dag_semantic') AND p.prosrc LIKE '%pipeline\_health%'
         UNION ALL
         SELECT c.oid::regclass::TEXT FROM pg_class c JOIN pg_namespace n ON n.oid = c.relnamespace
         WHERE n.nspname IN ('conduit', 'dag_engine', 'dag_medallion', 'dag_semantic') AND c.relkind IN ('v', 'm')
           AND pg_get_viewdef(c.oid) LIKE '%pipeline\_health%') d(o)"
expect_ok "proc_refresh_gold_views continua" "CALL dag_medallion.proc_refresh_gold_views()"

section "Recarga do motor sobre uma instalação com as views antigas"
if [[ "${INSTALL:-script}" == "extension" ]]; then
    # ALTER EXTENSION UPDATE reaplica o mesmo script: coberto por scripts/test_extension.sh
    pass "instalação por extensão: recarga testada em scripts/test_extension.sh"
else
    # Como antes da #142: a view, a materializada e o relatório mensal dependendo dela
    out=$(sql_script <<'SQL'
CREATE VIEW dag_medallion.gold_pipeline_health AS SELECT * FROM t_hr.old_gold_pipeline_health;
CREATE MATERIALIZED VIEW dag_medallion.mgold_pipeline_health AS SELECT * FROM dag_medallion.gold_pipeline_health;
CREATE OR REPLACE VIEW dag_semantic.rpt_monthly_sla_delivery AS
    SELECT * FROM t_hr.old_rpt_monthly_sla_delivery WHERE EXISTS (SELECT 1 FROM dag_medallion.mgold_pipeline_health);
SQL
    ) || fail "views antigas recriadas" "$out"
    if OUT=$(expand_sql "$PROJECT_ROOT/pg_conduit.sql" | $PSQL -X -q -v ON_ERROR_STOP=1 2>&1 >/dev/null); then
        pass "pg_conduit.sql reaplicado (DROP sem CASCADE, depois do relatório que dependia delas)"
    else fail "pg_conduit.sql reaplicado (DROP sem CASCADE, depois do relatório que dependia delas)" "$OUT"; fi
    expect_value "as duas views saíram na recarga" "||" \
        "SELECT COALESCE(to_regclass('dag_medallion.gold_pipeline_health')::TEXT, '') || '|'
                || COALESCE(to_regclass('dag_medallion.mgold_pipeline_health')::TEXT, '') || '|'"
    expect_value "rpt_monthly_sla_delivery voltou à definição do motor" "f" \
        "SELECT pg_get_viewdef('dag_semantic.rpt_monthly_sla_delivery'::regclass) LIKE '%t_hr%'"
fi

cleanup
finish
