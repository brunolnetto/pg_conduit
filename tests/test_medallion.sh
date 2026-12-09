#!/bin/bash
# ==============================================================================
# Telemetria medallion: bronze, silver, gold, materialized views e saúde (bitmap)
# ==============================================================================
# Constrói um histórico realista e verifica a semântica de cada camada:
#
#   md_fan (schedule "0 2 * * *"):
#       md_extract ─┬─ md_clean_a (falha 2023-03-05 e 2023-03-12: relation missing)
#                   ├─ md_clean_b (t.flaky: 1 falha transitória/dia, max_retries 2)
#                   └─ md_slow    (100 ms na v1, 200 ms na v2)
#                         └──────── md_join (fan-in, folha)
#     • catchup 2023-03-01..20 (BACKFILL, 2 dias com falha)
#     • runs INCREMENTAL 2023-03-21..25 na v1 (alimentam o bitmap de saúde)
#     • redeploy (v2: md_slow 2x mais lento) e INCREMENTAL 2023-03-26..30
#   md_side (sem schedule): md_side_src → md_side_sink (sempre TIMEOUT), 2023-04-01..05
#
# Datas em 2023 para não colidir com os outros arquivos (que usam 2024-01-*),
# pois algumas views correlacionam por run_date entre DAGs.
# ==============================================================================
source "$(dirname "${BASH_SOURCE[0]}")/lib.sh"

cleanup() {
    reset_dags md_fan md_side md_third md_fourth md_twin
    sql "DELETE FROM t.attempts WHERE task = 'flaky' AND run_date BETWEEN '2023-03-01' AND '2023-03-31'" >/dev/null
    sql "DROP SCHEMA IF EXISTS t_medallion CASCADE" >/dev/null
}

cleanup
sql_script >/dev/null <<'SQL'
CREATE SCHEMA t_medallion;
-- Trabalho com duração controlada; falha (relation missing) nas datas de `bad`;
-- informa o volume com conduit.report_rows (10x em 2023-03-15)
CREATE PROCEDURE t_medallion.work(p DATE, task TEXT, secs NUMERIC, bad TEXT DEFAULT NULL, nrows INT DEFAULT NULL)
LANGUAGE plpgsql AS $$
BEGIN
    PERFORM pg_sleep(secs);
    IF p::TEXT = ANY(string_to_array(bad, ',')) THEN
        EXECUTE 'SELECT 1 FROM t_medallion.tabela_inexistente';
    END IF;
    IF nrows IS NOT NULL THEN
        PERFORM conduit.report_rows(CASE WHEN p = '2023-03-15' THEN nrows * 10 ELSE nrows END);
    END IF;
END $$;
CREATE PROCEDURE t_medallion.timeout(p DATE)
LANGUAGE plpgsql AS $$
BEGIN RAISE EXCEPTION 'canceling statement due to statement timeout (simulado em %)', p; END $$;
SQL

fan_spec() {  # $1 = segundos de md_slow
    spec md_fan '[
      {"task_name":"md_extract","call_fn":"t_medallion.work","call_args":["$1",{"literal":"md_extract"},0.04,null,100],"sla_ms_override":1},
      {"task_name":"md_clean_a","call_fn":"t_medallion.work","call_args":["$1",{"literal":"md_clean_a"},0.05,{"literal":"2023-03-05,2023-03-12"}],"dependencies":["md_extract"]},
      {"task_name":"md_clean_b","call_fn":"t.flaky","call_args":["$1",1],"dependencies":["md_extract"],"max_retries":2,"retry_delay_seconds":0},
      {"task_name":"md_slow","call_fn":"t_medallion.work","call_args":["$1",{"literal":"md_slow"},'"$1"'],"dependencies":["md_extract"]},
      {"task_name":"md_join","call_fn":"t_medallion.work","call_args":["$1",{"literal":"md_join"},0.01],"dependencies":["md_clean_a","md_clean_b","md_slow"]}
    ]' '"schedule": "0 2 * * *"'
}
run_of() { echo "(SELECT run_id FROM dag_engine.dag_runs WHERE dag_name = '${2:-md_fan}' AND run_date = '$1')"; }
FAN_RUNS="(SELECT run_id FROM dag_engine.dag_runs WHERE dag_name = 'md_fan')"

# ==============================================================================
section "Funções de bitmap"
expect_value "shift_health_bitmap: NULL + saudável liga só o bit 31" "2147483648" \
    "SELECT dag_medallion.shift_health_bitmap(NULL, TRUE)"
expect_value "shift_health_bitmap desloca o histórico 1 dia e liga hoje" "3221225472" \
    "SELECT dag_medallion.shift_health_bitmap(2147483648, TRUE)"
expect_value "shift_health_bitmap: dia não saudável deixa o bit 31 desligado" "1073741824" \
    "SELECT dag_medallion.shift_health_bitmap(2147483648, FALSE)"
expect_value "shift_health_bitmap descarta o dia mais antigo (janela de 32 dias)" "0" \
    "SELECT dag_medallion.shift_health_bitmap(1, FALSE)"
expect_value "was_healthy_on_day lê o bit do dia N atrás" "false|true|false" \
    "SELECT dag_medallion.was_healthy_on_day(1073741824, 0) || '|' || dag_medallion.was_healthy_on_day(1073741824, 1)
            || '|' || dag_medallion.was_healthy_on_day(1073741824, 2)"
expect_value "was_healthy_on_day(…, 31) é o bit 0" "t" "SELECT dag_medallion.was_healthy_on_day(1, 31)"

# ==============================================================================
section "Histórico: catchup (BACKFILL) com falhas, retries e volumes"
expect_ok "deploy do DAG fan-out/fan-in" "$(deploy_sql "$(fan_spec 0.1)")"
V1=$(value "SELECT version_id FROM dag_engine.dag_versions WHERE dag_name = 'md_fan' AND is_active")
expect_error "catchup de 20 dias reporta os 2 dias com falha" \
    '2 dia\(s\) com falha: 2023-03-05 \(FAILED\), 2023-03-12 \(FAILED\)' \
    "CALL conduit.catchup('md_fan', '2023-03-01', '2023-03-20')"
expect_value "20 runs BACKFILL (18 SUCCESS, 2 FAILED)" "20|18|2" \
    "SELECT COUNT(*) || '|' || COUNT(*) FILTER (WHERE status = 'SUCCESS') || '|' || COUNT(*) FILTER (WHERE status = 'FAILED')
     FROM dag_engine.dag_runs WHERE dag_name = 'md_fan' AND run_type = 'BACKFILL'"

section "Bronze"
expect_value "brnz_task_instances_snap espelha task_instances da run" "5|5" \
    "SELECT (SELECT COUNT(*) FROM dag_medallion.brnz_task_instances_snap WHERE run_id = $(run_of 2023-03-05)) || '|' ||
            (SELECT COUNT(*) FROM dag_engine.task_instances WHERE run_id = $(run_of 2023-03-05))"
expect_value "brnz_state_transitions_snap espelha state_transitions da run" "t" \
    "SELECT (SELECT COUNT(*) FROM dag_medallion.brnz_state_transitions_snap WHERE run_id = $(run_of 2023-03-05))
          = (SELECT COUNT(*) FROM dag_engine.state_transitions WHERE run_id = $(run_of 2023-03-05))
        AND (SELECT COUNT(*) FROM dag_engine.state_transitions WHERE run_id = $(run_of 2023-03-05)) > 0"
expect_value "snapshot bronze preserva status/erro da task" "FAILED|true" \
    "SELECT status || '|' || (error_text LIKE '%tabela_inexistente%does not exist%')
     FROM dag_medallion.brnz_task_instances_snap WHERE run_id = $(run_of 2023-03-05) AND task_name = 'md_clean_a'"
RUN05=$(value "SELECT $(run_of 2023-03-05)")
expect_ok "proc_ingest_bronze reexecutado" "CALL dag_medallion.proc_ingest_bronze($RUN05)"
expect_value "proc_ingest_bronze é idempotente (não duplica)" "5" \
    "SELECT COUNT(*) FROM dag_medallion.brnz_task_instances_snap WHERE run_id = $(run_of 2023-03-05)"

section "Silver: dim_task"
expect_value "dim_task: raiz, camadas, folha e dependências" \
    "md_clean_a|1|1|false|false,md_clean_b|1|1|false|false,md_extract|0|0|true|false,md_join|2|3|false|true,md_slow|1|1|false|false" \
    "SELECT string_agg(task_name || '|' || topological_layer || '|' || dependency_count || '|' || is_root || '|' || is_leaf, ',' ORDER BY task_name)
     FROM dag_medallion.dim_task WHERE task_name LIKE 'md\_%' AND task_name NOT LIKE 'md\_side%'"
expect_value "dim_task copia política de retry" "2|0" \
    "SELECT max_retries || '|' || retry_delay_seconds FROM dag_medallion.dim_task WHERE task_name = 'md_clean_b'"
expect_ok "proc_upsert_dim_task reexecutado" "CALL dag_medallion.proc_upsert_dim_task()"
expect_value "proc_upsert_dim_task é idempotente (1 linha por task)" "5" \
    "SELECT COUNT(*) FROM dag_medallion.dim_task WHERE task_name IN ('md_extract','md_clean_a','md_clean_b','md_slow','md_join')"

section "Silver: fato_task_exec"
expect_value "fato: 1 linha final por run × task (20 runs × 5 tasks)" "100" \
    "SELECT COUNT(*) FROM dag_medallion.fato_task_exec WHERE run_id IN $FAN_RUNS AND is_final_attempt"
expect_value "fato: mais 1 linha por tentativa que falhou (md_clean_b, 1 por dia)" "20|md_clean_b|RETRY" \
    "SELECT COUNT(*) || '|' || MAX(task_name) || '|' || MAX(final_status)
     FROM dag_medallion.fato_task_exec WHERE run_id IN $FAN_RUNS AND NOT is_final_attempt"
expect_value "fato: falha classificada como RELATION_MISSING" "FAILED|RELATION_MISSING|false" \
    "SELECT f.final_status || '|' || ec.error_class_name || '|' || f.is_upstream_victim
     FROM dag_medallion.fato_task_exec f JOIN dag_medallion.dim_error_class ec USING (error_class_sk)
     WHERE f.run_id = $(run_of 2023-03-05) AND f.task_name = 'md_clean_a'"
expect_value "fato: vítima downstream marcada UPSTREAM_FAILED/is_upstream_victim" "UPSTREAM_FAILED|true|UNKNOWN" \
    "SELECT f.final_status || '|' || f.is_upstream_victim || '|' || ec.error_class_name
     FROM dag_medallion.fato_task_exec f JOIN dag_medallion.dim_error_class ec USING (error_class_sk)
     WHERE f.run_id = $(run_of 2023-03-05) AND f.task_name = 'md_join'"
expect_value "fato: task flaky sucede na 2ª tentativa com had_retry" "20|2|true" \
    "SELECT COUNT(*) || '|' || MAX(attempt) || '|' || bool_and(had_retry AND final_status = 'SUCCESS')
     FROM dag_medallion.fato_task_exec WHERE task_name = 'md_clean_b' AND run_id IN $FAN_RUNS AND is_final_attempt"
expect_value "fato: run_type, task_sk, queue_wait e timestamps preenchidos" "t" \
    "SELECT bool_and(run_type = 'BACKFILL' AND task_sk IS NOT NULL AND queue_wait_ms >= 0 AND end_ts >= start_ts)
     FROM dag_medallion.fato_task_exec WHERE run_id IN $FAN_RUNS AND final_status = 'SUCCESS'"
expect_value "fato: md_slow dura ≥ 100 ms" "t" \
    "SELECT bool_and(duration_ms >= 100) FROM dag_medallion.fato_task_exec WHERE task_name = 'md_slow'"
RUN12=$(value "SELECT $(run_of 2023-03-12)")
expect_ok "proc_upsert_fato_task_exec reexecutado (ON CONFLICT)" "CALL dag_medallion.proc_upsert_fato_task_exec($RUN12)"
expect_value "proc_upsert_fato_task_exec é idempotente (5 tasks + 1 tentativa de retry)" "6" \
    "SELECT COUNT(*) FROM dag_medallion.fato_task_exec WHERE run_id = $(run_of 2023-03-12)"

section "Silver: dim_run e dim_dependency_edge"
expect_value "dim_run: 1 linha por run" "20" "SELECT COUNT(*) FROM dag_medallion.dim_run WHERE dag_name = 'md_fan'"
expect_value "dim_run: atributos de calendário (2023-03-06 é segunda)" "1|6|2023-03-01|Monday|BACKFILL|v1.0.0" \
    "SELECT day_of_week || '|' || day_of_month || '|' || mes_ref || '|' || week_segment || '|' || run_type || '|' || version_tag
     FROM dag_medallion.dim_run WHERE run_id = $(run_of 2023-03-06)"
expect_value "dim_run: sexta e meio de semana" "Friday|Midweek" \
    "SELECT (SELECT week_segment FROM dag_medallion.dim_run WHERE run_id = $(run_of 2023-03-03)) || '|' ||
            (SELECT week_segment FROM dag_medallion.dim_run WHERE run_id = $(run_of 2023-03-08))"
RUN06=$(value "SELECT $(run_of 2023-03-06)")
expect_ok "proc_upsert_dim_run reexecutado" "CALL dag_medallion.proc_upsert_dim_run($RUN06)"
expect_value "proc_upsert_dim_run é idempotente" "1" \
    "SELECT COUNT(*) FROM dag_medallion.dim_run WHERE run_id = $(run_of 2023-03-06)"
expect_value "dim_dependency_edge: 6 arestas parent→child da v1" \
    "md_clean_a>md_join,md_clean_b>md_join,md_extract>md_clean_a,md_extract>md_clean_b,md_extract>md_slow,md_slow>md_join" \
    "SELECT string_agg(parent_task || '>' || child_task, ',' ORDER BY parent_task, child_task)
     FROM dag_medallion.dim_dependency_edge WHERE dag_name = 'md_fan' AND version_id = $V1"
expect_ok "proc_populate_dim_dependency_edge reexecutado" "CALL dag_medallion.proc_populate_dim_dependency_edge()"
expect_value "proc_populate_dim_dependency_edge é idempotente" "6" \
    "SELECT COUNT(*) FROM dag_medallion.dim_dependency_edge WHERE dag_name = 'md_fan'"

section "Saúde: BACKFILL não alimenta bitmap nem array"
expect_value "nenhuma linha de saúde para runs BACKFILL" "0|0" \
    "SELECT (SELECT COUNT(*) FROM dag_medallion.task_health_cumulative WHERE version_id = $V1) || '|' ||
            (SELECT COUNT(*) FROM dag_medallion.task_health_array_mensal WHERE version_id = $V1)"

# ==============================================================================
# O bitmap de saúde registra, a cada run INCREMENTAL, se gold_pipeline_health considerava a
# task saudável (score ≥ 95 e fora de calibração). O score tem um termo de estabilidade
# (stddev vs p50) sensível a ruído de tempo da máquina, então capturamos o veredito do gold
# logo após cada run (t_medallion.health_seen) e verificamos que bitmap, datas_saudavel,
# streaks e array mensal o refletem exatamente. Onde o veredito independe do tempo
# (md_clean_b com 100% de retry; md_clean_a nos dias 21–23) o valor esperado é fixo.
sql "CREATE TABLE t_medallion.health_seen (version_id INT, d DATE, task_name TEXT, healthy BOOLEAN, score NUMERIC,
                                           PRIMARY KEY (version_id, d, task_name))" >/dev/null
run_and_capture() {  # $1 = data, $2 = version_id
    expect_ok "run incremental $1" "CALL conduit.run('md_fan', '$1')"
    sql "DELETE FROM t_medallion.health_seen WHERE version_id = $2 AND d = '$1';
         INSERT INTO t_medallion.health_seen
         SELECT $2, '$1', task_name, health_score >= 95 AND health_label <> '🔵 CALIBRANDO', health_score
         FROM dag_medallion.gold_pipeline_health
         WHERE task_name IN ('md_extract','md_clean_a','md_clean_b','md_slow','md_join')" >/dev/null
}
# Bitmap esperado: bit (31 - dias_atrás) ligado para cada dia saudável capturado
expected_bitmap() {  # $1 = version_id, $2 = snapshot, $3 = task
    echo "(SELECT COALESCE(SUM(1::BIGINT << (31 - ('$2'::DATE - d))), 0)::BIGINT FROM t_medallion.health_seen
           WHERE version_id = $1 AND task_name = '$3' AND healthy)"
}
# Streaks esperadas (gaps-and-islands sobre as capturas), no formato da view
expected_streaks() {  # $1 = version_id, $2 = task
    echo "(WITH s AS (SELECT d, CASE WHEN healthy THEN 'SAUDAVEL' ELSE 'DEGRADADO' END AS st,
                             SUM(1) OVER (ORDER BY d) - SUM(1) OVER (PARTITION BY healthy ORDER BY d) AS grp
                      FROM t_medallion.health_seen WHERE version_id = $1 AND task_name = '$2')
           SELECT string_agg(x, ';' ORDER BY ini) FROM (
               SELECT MIN(d) AS ini, st || '|' || MIN(d) || '|' || MAX(d) || '|' || COUNT(*) || '|' ||
                      (MAX(d) = (SELECT MAX(d) FROM s)) AS x
               FROM s GROUP BY st, grp) q)"
}
actual_streaks() {  # $1 = version_id, $2 = task
    echo "(SELECT string_agg(health_state || '|' || streak_start || '|' || streak_end || '|' || streak_days || '|' || is_current, ';' ORDER BY streak_start)
           FROM dag_medallion.gold_degradation_streaks WHERE task_name = '$2' AND version_id = $1)"
}
bitmap_of() { echo "(SELECT health_bitmap_32d FROM dag_medallion.task_health_cumulative WHERE version_id = $1 AND data_snapshot = '$2' AND task_name = '$3')"; }

section "Runs INCREMENTAL na v1 (2023-03-21..25)"
for d in 21 22 23 24 25; do run_and_capture "2023-03-$d" "$V1"; done

# Score: success*0.6 + (100-retry)*0.2 + estabilidade (≤ 20). md_clean_a tem 2 falhas:
# 19/21, 20/22, 21/23 → no máximo 94.78 (nunca saudável); md_clean_b: 100% retry → ≤ 80.
expect_value "md_clean_a não saudável em 21–23 (≤ 94.78) e md_clean_b nunca" "0|0" \
    "SELECT COUNT(*) FILTER (WHERE task_name = 'md_clean_a' AND d <= '2023-03-23' AND healthy) || '|' ||
            COUNT(*) FILTER (WHERE task_name = 'md_clean_b' AND healthy)
     FROM t_medallion.health_seen WHERE version_id = $V1"
expect_value "bitmap v1: md_clean_b (100% retry) zerado, sem datas saudáveis" "0|{}" \
    "SELECT health_bitmap_32d || '|' || datas_saudavel::TEXT FROM dag_medallion.task_health_cumulative
     WHERE version_id = $V1 AND data_snapshot = '2023-03-25' AND task_name = 'md_clean_b'"
expect_value "bitmap v1: md_clean_a com bits 27–29 (dias 21–23) desligados" "0" \
    "SELECT $(bitmap_of $V1 2023-03-25 md_clean_a) & (7::BIGINT << 27)"
for task in md_extract md_clean_a md_slow md_join; do
    expect_true "bitmap v1 de $task reflete os 5 vereditos diários" \
        "SELECT $(bitmap_of $V1 2023-03-25 $task) = $(expected_bitmap $V1 2023-03-25 $task)"
done
expect_true "bitmap é acumulado dia a dia (snapshot de 23 = vereditos de 21..23)" \
    "SELECT $(bitmap_of $V1 2023-03-23 md_extract) =
            (SELECT COALESCE(SUM(1::BIGINT << (31 - ('2023-03-23'::DATE - d))), 0) FROM t_medallion.health_seen
             WHERE version_id = $V1 AND task_name = 'md_extract' AND healthy AND d <= '2023-03-23')"
expect_true "datas_saudavel / total_dias_saudavel = dias saudáveis capturados" \
    "SELECT h.datas_saudavel = (SELECT COALESCE(array_agg(d ORDER BY d), '{}') FROM t_medallion.health_seen
                                WHERE version_id = $V1 AND task_name = 'md_clean_a' AND healthy)
        AND h.total_dias_saudavel = cardinality(h.datas_saudavel)
     FROM dag_medallion.task_health_cumulative h
     WHERE version_id = $V1 AND data_snapshot = '2023-03-25' AND task_name = 'md_clean_a'"
expect_value "um snapshot por dia incremental" "5" \
    "SELECT COUNT(DISTINCT data_snapshot) FROM dag_medallion.task_health_cumulative WHERE version_id = $V1 AND task_name = 'md_extract'"

expect_true "gold_health_streak decodifica os bits (d0 = dia 25, d1 = dia 24, d7/d30 sem run)" \
    "SELECT g.healthy_d0 = (SELECT healthy FROM t_medallion.health_seen WHERE version_id = $V1 AND task_name = 'md_clean_a' AND d = '2023-03-25')
        AND g.healthy_d1 = (SELECT healthy FROM t_medallion.health_seen WHERE version_id = $V1 AND task_name = 'md_clean_a' AND d = '2023-03-24')
        AND NOT g.healthy_d7 AND NOT g.healthy_d14 AND NOT g.healthy_d30
        AND g.bitmap_visual = $(expected_bitmap $V1 2023-03-25 md_clean_a)::BIT(32)
        AND g.total_dias_saudavel = (SELECT COUNT(*) FILTER (WHERE healthy) FROM t_medallion.health_seen WHERE version_id = $V1 AND task_name = 'md_clean_a')
     FROM dag_medallion.gold_health_streak g WHERE g.task_name = 'md_clean_a' AND g.version_id = $V1 AND g.data_snapshot = '2023-03-25'"
expect_value "gold_health_streak: 1 linha por snapshot INCREMENTAL" "5" \
    "SELECT COUNT(*) FROM dag_medallion.gold_health_streak WHERE task_name = 'md_extract' AND version_id = $V1"
expect_match "gold_degradation_streaks: md_clean_a começa DEGRADADO em 21 por ≥ 3 dias" '^DEGRADADO\|2023-03-21\|2023-03-2[3-5]\|[345]\|' \
    "SELECT $(actual_streaks $V1 md_clean_a)"
expect_value "gold_degradation_streaks: md_clean_b degradado o tempo todo" "DEGRADADO|2023-03-21|2023-03-25|5|true" \
    "SELECT $(actual_streaks $V1 md_clean_b)"
for task in md_extract md_clean_a md_slow; do
    expect_true "gold_degradation_streaks de $task = ilhas dos vereditos capturados" \
        "SELECT $(actual_streaks $V1 $task) = $(expected_streaks $V1 $task)"
done

expect_value "array mensal: posição = dia do mês (20 NULLs de padding + 5 scores)" "25|20|true" \
    "SELECT array_length(a.scores_diarios, 1) || '|' ||
            (SELECT COUNT(*) FROM unnest(a.scores_diarios) v WHERE v IS NULL) || '|' ||
            (a.scores_diarios[21:25] = (SELECT array_agg(score ORDER BY d) FROM t_medallion.health_seen
                                        WHERE version_id = $V1 AND task_name = 'md_extract'))
     FROM dag_medallion.task_health_array_mensal a WHERE task_name = 'md_extract' AND version_id = $V1 AND mes_referencia = '2023-03-01'"
expect_value "array mensal: mínimo e média do mês de md_clean_b (≤ 80)" "t" \
    "SELECT score_minimo_mes <= score_medio_mes AND score_medio_mes <= 80
            AND score_minimo_mes = (SELECT MIN(v) FROM unnest(scores_diarios) v)
            AND score_medio_mes = ROUND((SELECT AVG(v) FROM unnest(scores_diarios) v), 2)
     FROM dag_medallion.task_health_array_mensal WHERE task_name = 'md_clean_b' AND version_id = $V1"

section "Reprocessamento do mesmo dia (GUARDA 2: sem shift)"
sql "DELETE FROM t.attempts WHERE task = 'flaky' AND run_date = '2023-03-25'" >/dev/null
expect_ok "clear_run 2023-03-25" "CALL conduit.clear_run('md_fan', '2023-03-25')"
run_and_capture "2023-03-25" "$V1"
for task in md_extract md_clean_a md_clean_b; do
    expect_true "rerun não desloca o bitmap de $task (só reavalia o bit 31)" \
        "SELECT $(bitmap_of $V1 2023-03-25 $task) = $(expected_bitmap $V1 2023-03-25 $task)"
done
expect_value "rerun não cria snapshot novo" "5" \
    "SELECT COUNT(*) FROM dag_medallion.task_health_cumulative WHERE version_id = $V1 AND task_name = 'md_extract'"
expect_value "array mensal não cresce no reprocessamento (posição 25 = dia 25)" "25|20" \
    "SELECT array_length(scores_diarios, 1) || '|' || (SELECT COUNT(*) FROM unnest(scores_diarios) v WHERE v IS NULL)
     FROM dag_medallion.task_health_array_mensal WHERE task_name = 'md_extract' AND version_id = $V1"
for task in md_extract md_clean_a md_clean_b; do
    expect_true "array mensal de $task: rerun substitui o dia 25 e preserva 21..24" \
        "SELECT a.scores_diarios[21:25] = (SELECT array_agg(score ORDER BY d) FROM t_medallion.health_seen
                                           WHERE version_id = $V1 AND task_name = '$task')
            AND a.score_minimo_mes = (SELECT MIN(score) FROM t_medallion.health_seen WHERE version_id = $V1 AND task_name = '$task')
            AND a.score_medio_mes = (SELECT ROUND(AVG(score), 2) FROM t_medallion.health_seen WHERE version_id = $V1 AND task_name = '$task')
         FROM dag_medallion.task_health_array_mensal a WHERE a.task_name = '$task' AND a.version_id = $V1 AND a.mes_referencia = '2023-03-01'"
done
expect_value "clear_run remove dim_run da run apagada (1 linha, run_id vigente)" "1|0" \
    "SELECT (SELECT COUNT(*) FROM dag_medallion.dim_run WHERE dag_name = 'md_fan' AND run_date = '2023-03-25'
              AND run_id = $(run_of 2023-03-25)) || '|' ||
            (SELECT COUNT(*) FROM dag_medallion.dim_run d WHERE d.dag_name = 'md_fan'
              AND NOT EXISTS (SELECT 1 FROM dag_engine.dag_runs r WHERE r.run_id = d.run_id))"
expect_value "dim_run sem duplicata por (dag, data) após rerun" "1" \
    "SELECT COUNT(*) FROM dag_medallion.dim_run WHERE dag_name = 'md_fan' AND run_date = '2023-03-25'"

# ==============================================================================
section "Redeploy (v2: md_slow 2x mais lento) e INCREMENTAL 2023-03-26..30"
expect_ok "redeploy com md_slow em 200 ms" "$(deploy_sql "$(fan_spec 0.2)")"
V2=$(value "SELECT version_id FROM dag_engine.dag_versions WHERE dag_name = 'md_fan' AND is_active")
V2TAG=$(value "SELECT version_tag FROM dag_engine.dag_versions WHERE version_id = $V2")
expect_value "nova versão ativa com tag nova (mudança de call_args)" "t" "SELECT $V2 > $V1 AND '$V2TAG' <> 'v1.0.0'"
for d in 26 27 28 29 30; do run_and_capture "2023-03-$d" "$V2"; done
expect_true "bitmap reinicia na nova versão (só dias da v2) e a v1 fica intacta" \
    "SELECT $(bitmap_of $V2 2023-03-30 md_extract) = $(expected_bitmap $V2 2023-03-30 md_extract)
        AND $(bitmap_of $V2 2023-03-30 md_extract) & ((1::BIGINT << 27) - 1) = 0
        AND $(bitmap_of $V1 2023-03-25 md_extract) = $(expected_bitmap $V1 2023-03-25 md_extract)"
expect_value "1º snapshot da v2 não herda o histórico da v1" "t" \
    "SELECT $(bitmap_of $V2 2023-03-26 md_clean_b) = 0
        AND $(bitmap_of $V2 2023-03-26 md_extract) IN (0, 2147483648)"
expect_true "gold_degradation_streaks v2: md_clean_a = vereditos da v2" \
    "SELECT $(actual_streaks $V2 md_clean_a) = $(expected_streaks $V2 md_clean_a)"
expect_value "array mensal da v2 começa no dia 26" "30|25" \
    "SELECT array_length(scores_diarios, 1) || '|' || (SELECT COUNT(*) FROM unnest(scores_diarios) v WHERE v IS NULL)
     FROM dag_medallion.task_health_array_mensal WHERE task_name = 'md_extract' AND version_id = $V2"
expect_value "dim_run: versão e run_type das runs incrementais" "$V2TAG|INCREMENTAL" \
    "SELECT version_tag || '|' || run_type FROM dag_medallion.dim_run WHERE run_id = $(run_of 2023-03-28)"
expect_value "dim_dependency_edge materializa as arestas da v2" "6" \
    "SELECT COUNT(*) FROM dag_medallion.dim_dependency_edge WHERE dag_name = 'md_fan' AND version_id = $V2"

# ==============================================================================
section "DAG lateral md_side (TIMEOUT sistemático)"
expect_ok "deploy md_side" "$(deploy_sql "$(spec md_side '[{"task_name":"md_side_src","call_fn":"t.ok"},{"task_name":"md_side_sink","call_fn":"t_medallion.timeout","dependencies":["md_side_src"]}]')")"
expect_error "catchup md_side falha nos 5 dias" '5 dia\(s\) com falha' \
    "CALL conduit.catchup('md_side', '2023-04-01', '2023-04-05')"
expect_value "falha classificada como TIMEOUT" "TIMEOUT" \
    "SELECT DISTINCT ec.error_class_name FROM dag_medallion.fato_task_exec f JOIN dag_medallion.dim_error_class ec USING (error_class_sk)
     WHERE f.task_name = 'md_side_sink'"

section "Isolamento entre DAGs"
VSIDE=$(value "SELECT version_id FROM dag_engine.dag_versions WHERE dag_name = 'md_side' AND is_active")
expect_ok "run INCREMENTAL de md_side (falha registrada, sem erro)" \
    "CALL conduit.run('md_side', '2023-04-10', raise_on_failure => false)"
expect_value "saúde cumulativa da versão de md_side só tem tasks de md_side" "md_side_sink,md_side_src" \
    "SELECT string_agg(task_name, ',' ORDER BY task_name) FROM dag_medallion.task_health_cumulative WHERE version_id = $VSIDE"
expect_value "array mensal da versão de md_side só tem tasks de md_side" "md_side_sink,md_side_src" \
    "SELECT string_agg(task_name, ',' ORDER BY task_name) FROM dag_medallion.task_health_array_mensal WHERE version_id = $VSIDE"
expect_value "run de md_side não toca a saúde de md_fan" "0" \
    "SELECT COUNT(*) FROM dag_medallion.task_health_cumulative h JOIN dag_engine.dag_versions v USING (version_id)
     WHERE h.task_name LIKE 'md\_side%' AND v.dag_name <> 'md_side'"
expect_value "md_side_sink nunca saudável (100% falha); posição 10 do array de abril" "0|10" \
    "SELECT (SELECT health_bitmap_32d FROM dag_medallion.task_health_cumulative WHERE version_id = $VSIDE AND task_name = 'md_side_sink')
     || '|' || (SELECT array_length(scores_diarios, 1) FROM dag_medallion.task_health_array_mensal WHERE version_id = $VSIDE AND task_name = 'md_side_sink')"

expect_ok "deploy md_third (schedule @daily) depois de md_side" \
    "$(deploy_sql "$(spec md_third '[{"task_name":"md_third_a","call_fn":"t.ok"}]' '"schedule": "@daily"')")"
expect_ok "deploy md_fourth (schedule \"30 seconds\")" \
    "$(deploy_sql "$(spec md_fourth '[{"task_name":"md_fourth_a","call_fn":"t.ok"}]' '"schedule": "30 seconds"')")"
sql "DELETE FROM dag_medallion.dim_dependency_edge WHERE dag_name = 'md_side'" >/dev/null
expect_ok "run de md_side (deployado antes de md_third/md_fourth)" \
    "CALL conduit.run('md_side', '2023-04-11', raise_on_failure => false)"
expect_value "arestas de md_side são materializadas mesmo não sendo o último deploy" "md_side_src>md_side_sink|$VSIDE" \
    "SELECT string_agg(parent_task || '>' || child_task || '|' || version_id, ',') FROM dag_medallion.dim_dependency_edge WHERE dag_name = 'md_side'"
expect_value "arestas de todas as versões ativas continuam (md_fan v2: 6)" "6" \
    "SELECT COUNT(*) FROM dag_medallion.dim_dependency_edge WHERE dag_name = 'md_fan' AND version_id = $V2"

section "Schedules não-cron nas views de agendamento"
expect_value "fn_cron_field_int: hora de '0 2 * * *'" "2" "SELECT dag_engine.fn_cron_field_int('0 2 * * *', 2)"
expect_value "fn_cron_field_int: minuto de '0 2 * * *'" "0" "SELECT dag_engine.fn_cron_field_int('0 2 * * *', 1)"
expect_value "fn_cron_field_int: passo (*/5) → NULL" "" "SELECT dag_engine.fn_cron_field_int('*/5 * * * *', 1)"
expect_value "fn_cron_field_int: '*' → NULL" "" "SELECT dag_engine.fn_cron_field_int('*/5 * * * *', 2)"
expect_value "fn_cron_field_int: atalho @daily → NULL" "" "SELECT dag_engine.fn_cron_field_int('@daily', 2)"
expect_value "fn_cron_field_int: '30 seconds' → NULL" "" "SELECT dag_engine.fn_cron_field_int('30 seconds', 1)"
expect_ok "run de md_third (@daily)" "CALL conduit.run('md_third', '2023-05-01')"
expect_ok "run de md_fourth (30 seconds)" "CALL conduit.run('md_fourth', '2023-05-01')"
expect_value "gold_schedule_adherence consultável; @daily/30 seconds sem horário planejado" \
    "md_fourth|30 seconds|||🔵 SEM AGENDAMENTO;md_third|@daily|||🔵 SEM AGENDAMENTO" \
    "SELECT string_agg(dag_name || '|' || schedule || '|' || COALESCE(planned_start_ts::TEXT, '') || '|' || COALESCE(delay_minutes::TEXT, '')
                       || '|' || adherence_status, ';' ORDER BY dag_name)
     FROM dag_medallion.gold_schedule_adherence WHERE dag_name IN ('md_third', 'md_fourth')"
expect_value "gold_data_freshness consultável; @daily/30 seconds sem deadline de SLA" \
    "md_fourth|||🔵 SEM SLA;md_third|||🔵 SEM SLA" \
    "SELECT string_agg(dag_name || '|' || COALESCE(sla_deadline_ts::TEXT, '') || '|' || COALESCE(sla_breach_minutes::TEXT, '')
                       || '|' || freshness_status, ';' ORDER BY dag_name)
     FROM dag_medallion.gold_data_freshness WHERE dag_name IN ('md_third', 'md_fourth')"

# ==============================================================================
# Durações controladas de md_fan (#134): daqui em diante as views comparam durações entre
# tasks e versões (caminho crítico, regressão, eficiência da wave, anomalias), e as do
# pg_sleep variam com a carga da máquina. Como em test_semantic_observability, gravadas
# depois das runs em fato_task_exec (fonte das views Silver/Gold; end_ts acompanha a
# duração) e em task_instances (fonte de v_task_health/anomalias): base da task + (dia mod 5),
# para nenhuma task ter desvio-padrão zero. Bases: md_extract 40, md_clean_a 50,
# md_clean_b 20, md_slow 100 na v1 e 200 na v2, md_join 10.
CTL_MS="CASE task_name WHEN 'md_extract' THEN 40 WHEN 'md_clean_a' THEN 50 WHEN 'md_clean_b' THEN 20 WHEN 'md_join' THEN 10
                       ELSE CASE WHEN version_id = $V2 THEN 200 ELSE 100 END END
        + EXTRACT(DAY FROM run_date)::INT % 5"
expect_ok "durações controladas de md_fan em fato_task_exec e task_instances" "$(cat <<SQL
WITH ctl AS (
    SELECT f.run_id, f.task_name, f.attempt, $CTL_MS AS ms
    FROM dag_medallion.fato_task_exec f JOIN dag_engine.dag_runs r USING (run_id, run_date)
    WHERE r.dag_name = 'md_fan' AND f.duration_ms IS NOT NULL
), u1 AS (
    UPDATE dag_engine.task_instances ti SET duration_ms = c.ms
    FROM (SELECT ti.run_id, ti.task_name, $CTL_MS AS ms
          FROM dag_engine.task_instances ti JOIN dag_engine.dag_runs r USING (run_id)
          WHERE r.dag_name = 'md_fan' AND ti.duration_ms IS NOT NULL) c
    WHERE ti.run_id = c.run_id AND ti.task_name = c.task_name
)
UPDATE dag_medallion.fato_task_exec f
SET duration_ms = ctl.ms, end_ts = f.start_ts + ctl.ms * INTERVAL '1 millisecond'
FROM ctl WHERE f.run_id = ctl.run_id AND f.task_name = ctl.task_name AND f.attempt = ctl.attempt
SQL
)"

# ==============================================================================
section "Silver analytics"
expect_value "silver_retry_waste: 1 retry desperdiçado por dia em md_clean_b" "30|1|true|true" \
    "SELECT COUNT(*) || '|' || MAX(num_retries) || '|' || bool_and(estimated_wasted_ms = ROUND(final_attempt_ms, 2) AND baseline_ms IS NULL)
            || '|' || bool_and(error_text LIKE 'Retry | Último erro: falha transitória 1 de 1')
     FROM dag_medallion.silver_retry_waste WHERE task_name = 'md_clean_b'"
expect_value "silver_retry_waste só contém tasks com retry" "md_clean_b" \
    "SELECT string_agg(DISTINCT task_name, ',') FROM dag_medallion.silver_retry_waste WHERE task_name LIKE 'md\_%'"
expect_value "silver_wave_efficiency: só a wave 1 é paralela (3 tasks; 2 nos dias com falha)" "1|28|2|true" \
    "SELECT string_agg(DISTINCT wave::TEXT, ',') || '|' || COUNT(*) FILTER (WHERE tasks_in_wave = 3) || '|' || COUNT(*) FILTER (WHERE tasks_in_wave = 2)
            || '|' || bool_and(parallelism_pct > 33 AND parallelism_pct <= 100 AND max_task_ms >= avg_task_ms AND dispatch_spread_ms >= 0)
     FROM dag_medallion.silver_wave_efficiency WHERE run_id IN $FAN_RUNS"
expect_value "silver_wave_efficiency: a task mais longa da wave é md_slow (≥ 100 ms)" "t" \
    "SELECT bool_and(max_task_ms >= 100) FROM dag_medallion.silver_wave_efficiency WHERE run_id IN $FAN_RUNS AND tasks_in_wave = 3"
expect_value "silver_wave_efficiency: wave 1 de 2023-03-10 (md_slow 100, md_clean_a 50, md_clean_b 20 ms)" "100.00|170.00|58.82" \
    "SELECT max_task_ms || '|' || sum_task_ms || '|' || parallelism_pct FROM dag_medallion.silver_wave_efficiency
     WHERE run_id = $(run_of 2023-03-10) AND wave = 1"
expect_value "silver_error_recurrence: TIMEOUT de md_side_sink fica SISTEMÁTICO no 5º dia" \
    "1|🟢 ESPORÁDICO;3|🟡 RECORRENTE;5|🔴 SISTEMÁTICO" \
    "SELECT string_agg(recurrence_last_7_runs || '|' || recurrence_label, ';' ORDER BY run_date)
     FROM dag_medallion.silver_error_recurrence WHERE task_name = 'md_side_sink' AND run_date IN ('2023-04-01','2023-04-03','2023-04-05')"
expect_value "silver_error_recurrence: falhas esporádicas de md_clean_a" "RELATION_MISSING|2|2|🟢 ESPORÁDICO" \
    "SELECT error_class_name || '|' || MAX(recurrence_last_7_runs) || '|' || MAX(total_occurrences) || '|' || MAX(recurrence_label)
     FROM dag_medallion.silver_error_recurrence WHERE task_name = 'md_clean_a' GROUP BY error_class_name"
expect_value "silver_upstream_blame: md_clean_a culpado por 2 runs, vítima md_join" "2|2|1|2023-03-12|md_join" \
    "SELECT runs_as_root_cause || '|' || total_downstream_victims || '|' || distinct_victims || '|' || last_incident || '|' || victim_tasks
     FROM dag_medallion.silver_upstream_blame WHERE blamed_task = 'md_clean_a'"
expect_value "silver_upstream_blame: task SUCCESS e folha que falha não são culpadas" "0|0" \
    "SELECT (SELECT COUNT(*) FROM dag_medallion.silver_upstream_blame WHERE blamed_task IN ('md_side_src', 'md_extract')) || '|' ||
            (SELECT COUNT(*) FROM dag_medallion.silver_upstream_blame WHERE blamed_task = 'md_side_sink')"
expect_value "silver_throughput: 30 linhas de md_extract (SUCCESS com rows_processed)" "30" \
    "SELECT COUNT(*) FROM dag_medallion.silver_throughput WHERE task_name = 'md_extract'"
expect_value "silver_throughput: pico de volume em 2023-03-15 é anomalia >3σ, resto normal" "2023-03-15|1000|🔴 ANOMALIA DE VOLUME (>3σ)|29" \
    "SELECT MAX(run_date) FILTER (WHERE volume_status <> '🟢 NORMAL') || '|' || MAX(rows_processed) || '|' ||
            MAX(volume_status) FILTER (WHERE volume_status <> '🟢 NORMAL') || '|' || COUNT(*) FILTER (WHERE volume_status = '🟢 NORMAL')
     FROM dag_medallion.silver_throughput WHERE task_name = 'md_extract'"
expect_value "silver_throughput: rows_per_ms = rows / duration" "t" \
    "SELECT bool_and(rows_per_ms = ROUND(rows_processed::NUMERIC / duration_ms, 4) AND volume_zscore IS NOT NULL)
     FROM dag_medallion.silver_throughput WHERE task_name = 'md_extract'"

# ==============================================================================
section "Gold views"
expect_value "gold_pipeline_health: md_extract 30 runs, 100% sucesso, sem retry" "30|100.00|0.00" \
    "SELECT total_runs || '|' || success_rate || '|' || retry_rate FROM dag_medallion.gold_pipeline_health WHERE task_name = 'md_extract'"
expect_true "gold_pipeline_health: score = 0.6·sucesso + 0.2·(100-retry) + estabilidade; label coerente" \
    "SELECT bool_and(health_score = ROUND(success_rate * 0.60 + (100 - retry_rate) * 0.20
                                          + CASE WHEN COALESCE(stddev_ms, 0) > p50_ms * 0.5
                                                 THEN 100 * 0.20 / (1 + (stddev_ms - p50_ms * 0.5) / p50_ms) ELSE 20 END, 2)
                     AND health_label = CASE WHEN health_score >= 95 THEN '🟢 SAUDÁVEL' WHEN health_score >= 70 THEN '🟡 ATENÇÃO' ELSE '🔴 CRÍTICO' END)
     FROM dag_medallion.gold_pipeline_health WHERE task_name IN ('md_extract','md_clean_a','md_clean_b','md_slow','md_join')"
expect_value "gold_pipeline_health: md_clean_b penalizado por retry (score ≤ 80, não saudável)" "100.00|100.00|true|true" \
    "SELECT success_rate || '|' || retry_rate || '|' || (health_score <= 80) || '|' || (health_label IN ('🟡 ATENÇÃO', '🔴 CRÍTICO'))
     FROM dag_medallion.gold_pipeline_health WHERE task_name = 'md_clean_b'"
expect_value "gold_pipeline_health: md_clean_a 28/30 sucesso" "93.33" \
    "SELECT success_rate FROM dag_medallion.gold_pipeline_health WHERE task_name = 'md_clean_a'"
expect_value "gold_pipeline_health: < 10 runs → CALIBRANDO com score proporcional" "7|0.00|🔵 CALIBRANDO|true" \
    "SELECT total_runs || '|' || success_rate || '|' || health_label || '|' || (health_score <= 50)
     FROM dag_medallion.gold_pipeline_health WHERE task_name = 'md_side_sink'"
expect_value "gold_pipeline_health: percentis ordenados" "t" \
    "SELECT bool_and(p50_ms <= p95_ms AND topological_layer IS NOT NULL) FROM dag_medallion.gold_pipeline_health WHERE task_name LIKE 'md\_%'"

expect_value "gold_sla_breach: sla_ms_override=1 em md_extract → toda run é CRÍTICA e manual" "30|true|🔴 SLA CRÍTICO (>2x)|1" \
    "SELECT COUNT(*) || '|' || bool_and(is_manual_sla AND breach_ms > 0) || '|' || MAX(sla_status) || '|' || MAX(sla_target_ms)
     FROM dag_medallion.gold_sla_breach WHERE task_name = 'md_extract'"
expect_value "gold_sla_breach: SLA automático = p95 dos sucessos; só SUCCESS entra" "28|false|0" \
    "SELECT COUNT(*) || '|' || bool_or(is_manual_sla) || '|' || COUNT(*) FILTER (WHERE sla_target_ms IS NULL)
     FROM dag_medallion.gold_sla_breach WHERE task_name = 'md_clean_a'"
expect_value "gold_sla_breach: alvo automático = p95 das durações SUCCESS da task" "t" \
    "SELECT bool_and(g.sla_target_ms = (SELECT ROUND(PERCENTILE_CONT(0.95) WITHIN GROUP (ORDER BY duration_ms)::NUMERIC, 2)
                                        FROM dag_medallion.fato_task_exec WHERE task_name = 'md_clean_a' AND final_status = 'SUCCESS'))
     FROM dag_medallion.gold_sla_breach g WHERE g.task_name = 'md_clean_a'"
expect_value "gold_sla_breach: no máximo 5% das runs de md_clean_a acima do p95" "t" \
    "SELECT COUNT(*) FILTER (WHERE sla_status <> '🟢 DENTRO DO SLA') <= 2 FROM dag_medallion.gold_sla_breach WHERE task_name = 'md_clean_a'"

expect_match "gold_error_taxonomy: RELATION_MISSING inclui md_clean_a" "^[0-9]+\|.*md_clean_a" \
    "SELECT total_failures || '|' || tasks_lista FROM dag_medallion.gold_error_taxonomy WHERE error_class_name = 'RELATION_MISSING'"
expect_value "gold_error_taxonomy: TIMEOUT ≥ 5 falhas em ≥ 5 runs, inclui md_side_sink" "t" \
    "SELECT total_failures >= 5 AND runs_afetadas >= 5 AND tasks_lista LIKE '%md_side_sink%' AND ultima_ocorrencia >= '2023-04-05'
     FROM dag_medallion.gold_error_taxonomy WHERE error_class_name = 'TIMEOUT'"
expect_value "gold_error_taxonomy: vítimas UPSTREAM_FAILED caem em UNKNOWN" "t" \
    "SELECT tasks_lista LIKE '%md_join%' AND tasks_lista NOT LIKE '%md_clean_a%' FROM dag_medallion.gold_error_taxonomy WHERE error_class_name = 'UNKNOWN'"
expect_value "gold_error_taxonomy: percentuais somam 100" "100.00" \
    "SELECT ROUND(SUM(pct_do_total), 0)::NUMERIC(5,2) FROM dag_medallion.gold_error_taxonomy"

expect_value "gold_critical_path: md_slow é a task mais cara do md_fan" "md_slow" \
    "SELECT task_name FROM dag_medallion.gold_critical_path WHERE task_name IN ('md_extract','md_clean_a','md_clean_b','md_slow','md_join')
     ORDER BY pct_pipeline_time DESC LIMIT 1"
# md_slow: 25 runs da v1 (100 + dia mod 5 → 2550 ms) e 5 da v2 (200 + dia mod 5 → 1010 ms): 3560 / 30
expect_value "gold_critical_path: md_slow média 118.67 ms; é o único CRITICAL PATH de md_fan" "118.67|true|md_slow" \
    "SELECT (SELECT avg_duration_ms || '|' || (avg_cumulative_ms > avg_duration_ms) FROM dag_medallion.gold_critical_path WHERE task_name = 'md_slow')
     || '|' || (SELECT string_agg(task_name, ',') FROM dag_medallion.gold_critical_path WHERE dag_name = 'md_fan' AND critical_flag = '⭐ CRITICAL PATH')"

expect_value "gold_blast_radius: md_extract derruba 4 tasks em até 2 hops, sem falhas" "4|2|0|0.00" \
    "SELECT downstream_count || '|' || max_cascade_depth || '|' || historical_failures || '|' || risk_score
     FROM dag_medallion.gold_blast_radius WHERE source_task = 'md_extract'"
expect_value "gold_blast_radius: md_clean_a 1 downstream × 2 falhas" "1|md_join|2|2.00" \
    "SELECT downstream_count || '|' || downstream_chain || '|' || historical_failures || '|' || risk_score
     FROM dag_medallion.gold_blast_radius WHERE source_task = 'md_clean_a'"
expect_value "gold_blast_radius: folhas não aparecem como fonte" "0" \
    "SELECT COUNT(*) FROM dag_medallion.gold_blast_radius WHERE source_task IN ('md_join', 'md_side_sink')"

expect_true "gold_performance_timelapse: variação dia a dia e média móvel de 7 dias de md_slow" \
    "WITH f AS (SELECT run_date, duration_ms FROM dag_medallion.fato_task_exec WHERE task_name = 'md_slow' AND final_status = 'SUCCESS')
     SELECT g.actual_duration > 200
        AND g.day_over_day_pct = ROUND((g.actual_duration / (SELECT duration_ms FROM f WHERE run_date = '2023-03-25') - 1) * 100, 2)
        AND g.moving_avg_7d = (SELECT ROUND(AVG(duration_ms), 2) FROM f WHERE run_date BETWEEN '2023-03-20' AND '2023-03-26')
     FROM dag_medallion.gold_performance_timelapse g WHERE g.task_name = 'md_slow' AND g.run_date = '2023-03-26'"
expect_value "gold_performance_timelapse: 1ª run sem dia anterior; só SUCCESS" "|28" \
    "SELECT (SELECT COALESCE(day_over_day_pct::TEXT, '') FROM dag_medallion.gold_performance_timelapse WHERE task_name = 'md_slow' AND run_date = '2023-03-01')
     || '|' || (SELECT COUNT(*) FROM dag_medallion.gold_performance_timelapse WHERE task_name = 'md_join')"

expect_value "gold_version_regression: md_slow compara v1 (25 runs, 102 ms) com a v2 (5 runs, 202 ms)" "v1.0.0|$V2TAG|5|true|102.00|202.00" \
    "SELECT prev_version || '|' || curr_version || '|' || curr_run_count || '|' || (curr_avg_ms > prev_avg_ms AND delta_pct > 0)
            || '|' || prev_avg_ms || '|' || curr_avg_ms
     FROM dag_medallion.gold_version_regression WHERE task_name = 'md_slow'"
expect_true "gold_version_regression: médias, σ e label recalculados das runs por versão" \
    "WITH v AS (SELECT r.version_id, AVG(f.duration_ms) a, STDDEV(f.duration_ms) sd FROM dag_medallion.fato_task_exec f
                JOIN dag_engine.dag_runs r USING (run_id) WHERE f.task_name = 'md_slow' AND f.final_status = 'SUCCESS' GROUP BY 1),
          p AS (SELECT ROUND(a, 2) a, ROUND(sd, 2) sd FROM v WHERE version_id = $V1),
          c AS (SELECT ROUND(a, 2) a FROM v WHERE version_id = $V2)
     SELECT g.prev_avg_ms = p.a AND g.curr_avg_ms = c.a
        AND g.regression_sigma = ROUND((c.a - p.a) / p.sd, 2)
        AND g.delta_pct = ROUND((c.a - p.a) / p.a * 100, 2)
        AND g.regression_label = CASE WHEN (c.a - p.a) / p.sd > 2 THEN '🔴 REGRESSÃO CRÍTICA (>2σ)'
                                      WHEN (c.a - p.a) / p.sd > 1 THEN '🟡 REGRESSÃO LEVE (>1σ)' ELSE g.regression_label END
     FROM dag_medallion.gold_version_regression g, p, c WHERE g.task_name = 'md_slow'"
expect_value "gold_version_regression: uma linha por task com 2 versões" "5" \
    "SELECT COUNT(*) FROM dag_medallion.gold_version_regression WHERE task_name IN ('md_extract','md_clean_a','md_clean_b','md_slow','md_join')"

expect_value "gold_schedule_adherence: horário planejado = dia seguinte 02:00; atraso crítico" "30|2023-03-11 02:00:00|🔴 ATRASADO CRÍTICO (>30min)|true" \
    "SELECT COUNT(*) || '|' || MAX(planned_start_ts) FILTER (WHERE run_date = '2023-03-10') || '|' || MAX(adherence_status) || '|' || bool_and(delay_minutes > 30)
     FROM dag_medallion.gold_schedule_adherence WHERE dag_name = 'md_fan'"
expect_value "gold_schedule_adherence: DAG sem schedule não aparece" "0" \
    "SELECT COUNT(*) FROM dag_medallion.gold_schedule_adherence WHERE dag_name = 'md_side'"

expect_value "gold_data_freshness: só runs com folha SUCCESS; deadline = cron + 2h" "28|false|2023-03-11 04:00:00|🔴 SLA VIOLADO" \
    "SELECT COUNT(*) || '|' || bool_or(run_date IN ('2023-03-05','2023-03-12')) || '|' ||
            MAX(sla_deadline_ts) FILTER (WHERE run_date = '2023-03-10') || '|' || MAX(freshness_status)
     FROM dag_medallion.gold_data_freshness WHERE dag_name = 'md_fan'"
expect_value "gold_data_freshness: duração da pipeline coerente" "t" \
    "SELECT bool_and(data_ready_ts > run_start_ts
                     AND pipeline_duration_minutes = ROUND(EXTRACT(EPOCH FROM (data_ready_ts - run_start_ts)) / 60, 2)
                     AND pipeline_duration_minutes < 5 AND sla_breach_minutes > 0)
     FROM dag_medallion.gold_data_freshness WHERE dag_name = 'md_fan'"

expect_value "gold_cross_run_correlation: pares com runs em comum (md_clean_a só 28)" "30|28" \
    "SELECT (SELECT shared_runs FROM dag_medallion.gold_cross_run_correlation WHERE task_a = 'md_extract' AND task_b = 'md_slow')
     || '|' || (SELECT shared_runs FROM dag_medallion.gold_cross_run_correlation WHERE task_a = 'md_clean_a' AND task_b = 'md_slow')"
expect_true "gold_cross_run_correlation: pearson_r e r_vs_total recalculados por run" \
    "WITH m AS (SELECT run_id, task_name, duration_ms FROM dag_medallion.fato_task_exec WHERE final_status = 'SUCCESS' AND duration_ms IS NOT NULL),
          t AS (SELECT run_id, SUM(duration_ms) tot FROM m GROUP BY 1)
     SELECT g.dag_name = 'md_fan'
        AND g.pearson_r = (SELECT ROUND(CORR(a.duration_ms, b.duration_ms)::NUMERIC, 4) FROM m a JOIN m b USING (run_id)
                           WHERE a.task_name = 'md_extract' AND b.task_name = 'md_slow')
        AND g.task_b_r_vs_total = (SELECT ROUND(CORR(m.duration_ms, t.tot)::NUMERIC, 4) FROM m JOIN t USING (run_id) WHERE m.task_name = 'md_slow')
        AND g.correlation_label = CASE WHEN g.pearson_r > 0.8 THEN '🔴 ACOPLAMENTO FORTE (r>0.8)' WHEN g.pearson_r > 0.5 THEN '🟡 CORRELAÇÃO MODERADA (r>0.5)'
                                       WHEN g.pearson_r < -0.5 THEN '🔵 CORRELAÇÃO NEGATIVA (r<-0.5)' ELSE '⬜ SEM CORRELAÇÃO' END
     FROM dag_medallion.gold_cross_run_correlation g WHERE g.task_a = 'md_extract' AND g.task_b = 'md_slow'"
expect_value "gold_cross_run_correlation: pares só com task_a < task_b" "0" \
    "SELECT COUNT(*) FROM dag_medallion.gold_cross_run_correlation WHERE task_a >= task_b"

# ==============================================================================
section "Materialized views e refresh"
expect_ok "proc_refresh_gold_views" "CALL dag_medallion.proc_refresh_gold_views()"
expect_value "mgold_pipeline_health = gold_pipeline_health" "0" \
    "SELECT COUNT(*) FROM ((SELECT task_name, total_runs, health_score FROM dag_medallion.mgold_pipeline_health
                            EXCEPT SELECT task_name, total_runs, health_score FROM dag_medallion.gold_pipeline_health)
                           UNION ALL
                           (SELECT task_name, total_runs, health_score FROM dag_medallion.gold_pipeline_health
                            EXCEPT SELECT task_name, total_runs, health_score FROM dag_medallion.mgold_pipeline_health)) d"
expect_value "mgold_sla_breach materializa as breaches de md_extract" "30" \
    "SELECT COUNT(*) FROM dag_medallion.mgold_sla_breach WHERE task_name = 'md_extract' AND sla_status = '🔴 SLA CRÍTICO (>2x)'"
expect_true "mgold_version_regression = gold_version_regression (md_slow)" \
    "SELECT m.regression_label = g.regression_label AND m.curr_avg_ms = g.curr_avg_ms AND m.curr_version = '$V2TAG'
     FROM dag_medallion.mgold_version_regression m JOIN dag_medallion.gold_version_regression g USING (task_name, curr_version)
     WHERE m.task_name = 'md_slow'"
expect_value "mgold_cross_run_correlation = gold_cross_run_correlation" "t" \
    "SELECT (SELECT COUNT(*) FROM dag_medallion.mgold_cross_run_correlation) = (SELECT COUNT(*) FROM dag_medallion.gold_cross_run_correlation)
        AND (SELECT shared_runs FROM dag_medallion.mgold_cross_run_correlation WHERE task_a = 'md_extract' AND task_b = 'md_slow') = 30"
# Anomalia = run SUCCESS com z-score > 1 dentro da task (v_task_health). Durações de tasks
# rápidas têm ruído de máquina, então não se recalcula o z aqui: a materialized view, após
# o refresh, tem de ser idêntica à view de origem, e as runs lentas de md_slow aparecem.
sql "CALL dag_medallion.proc_refresh_gold_views()" >/dev/null
expect_value "mgold_anomaly_feed = vw_anomaly_feed (runs do md_fan), com versão e flag coerentes" "0|true" \
    "WITH e AS (SELECT run_id, task_name FROM dag_semantic.vw_anomaly_feed WHERE run_id IN $FAN_RUNS),
          a AS (SELECT run_id, task_name FROM dag_medallion.mgold_anomaly_feed WHERE run_id IN $FAN_RUNS)
     SELECT (SELECT COUNT(*) FROM ((SELECT * FROM e EXCEPT SELECT * FROM a) UNION ALL (SELECT * FROM a EXCEPT SELECT * FROM e)) d)
            || '|' || (SELECT bool_and(version_tag IN ('v1.0.0', '$V2TAG') AND health_flag IN ('🔴 ANOMALIA ESTATISTICA (Lento)', '🟡 DEGRADACAO LENTA')
                                       AND z_score > 1 AND (z_score > 2) = (health_flag = '🔴 ANOMALIA ESTATISTICA (Lento)'))
                       FROM dag_medallion.mgold_anomaly_feed WHERE run_id IN $FAN_RUNS)"
expect_value "mgold_anomaly_feed: z_score > 1 e dag_name preenchido" "t" \
    "SELECT bool_and(z_score > 1 AND dag_name = 'md_fan') FROM dag_medallion.mgold_anomaly_feed WHERE task_name = 'md_slow'"

section "proc_run_medallion"
RUN10=$(value "SELECT $(run_of 2023-03-10)")
expect_ok "proc_run_medallion reprocessa uma run BACKFILL" "CALL dag_medallion.proc_run_medallion($RUN10)"
expect_value "reprocessamento medallion é idempotente (fato com a tentativa de retry, bronze, dim_run)" "6|5|1" \
    "SELECT (SELECT COUNT(*) FROM dag_medallion.fato_task_exec WHERE run_id = $(run_of 2023-03-10)) || '|' ||
            (SELECT COUNT(*) FROM dag_medallion.brnz_task_instances_snap WHERE run_id = $(run_of 2023-03-10)) || '|' ||
            (SELECT COUNT(*) FROM dag_medallion.dim_run WHERE run_id = $(run_of 2023-03-10))"
expect_value "sem tabela particionada nem criação de partições por run" "0|0" \
    "SELECT (SELECT COUNT(*) FROM pg_class c JOIN pg_namespace n ON n.oid = c.relnamespace
             WHERE n.nspname = 'dag_medallion' AND c.relkind IN ('r', 'p')
               AND c.relname ~ '^fato_task_exec_(partitioned|\\d{4}_\\d{2})$') || '|' ||
            (SELECT COUNT(*) FROM pg_proc WHERE proname = 'proc_ensure_partition')"

section "Grão por DAG: outro DAG nos mesmos dias"
# durações diferentes: com as duas em 0.05 s os percentuais empatavam em 50,00 e ambas eram CRITICAL PATH
deploy "$(spec md_twin '[{"task_name":"md_twin_a","call_fn":"t.sleep","call_args":["$1",0.05]},
                          {"task_name":"md_twin_b","call_fn":"t.sleep","call_args":["$1",0.1],"dependencies":["md_twin_a"]}]')"
expect_ok "catchup de md_twin nos 6 primeiros dias de md_fan" "CALL conduit.catchup('md_twin', '2023-03-01', '2023-03-06')"
expect_value "gold_cross_run_correlation: só pares do mesmo DAG; md_fan intacto" "0|6|30" \
    "SELECT (SELECT COUNT(*) FROM dag_medallion.gold_cross_run_correlation
             WHERE (task_a LIKE 'md\_twin%') <> (task_b LIKE 'md\_twin%')) || '|' ||
            (SELECT shared_runs FROM dag_medallion.gold_cross_run_correlation WHERE dag_name = 'md_twin') || '|' ||
            (SELECT shared_runs FROM dag_medallion.gold_cross_run_correlation WHERE task_a = 'md_extract' AND task_b = 'md_slow')"
expect_value "gold_cross_run_correlation: total do pipeline é o da run, não o do dia" "t" \
    "SELECT task_a_r_vs_total = (SELECT ROUND(CORR(f.duration_ms, t.tot)::NUMERIC, 4)
                                 FROM dag_medallion.fato_task_exec f
                                 JOIN (SELECT run_id, SUM(duration_ms) tot FROM dag_medallion.fato_task_exec
                                       WHERE final_status = 'SUCCESS' GROUP BY run_id) t USING (run_id)
                                 WHERE f.task_name = 'md_extract' AND f.final_status = 'SUCCESS')
     FROM dag_medallion.gold_cross_run_correlation WHERE task_a = 'md_extract' AND task_b = 'md_slow'"
expect_value "mgold_cross_run_correlation materializa o par de md_twin (índice único por DAG)" "md_twin|md_twin_a|md_twin_b" \
    "SELECT dag_name || '|' || task_a || '|' || task_b FROM dag_medallion.mgold_cross_run_correlation WHERE dag_name = 'md_twin'"
expect_value "gold_critical_path: um CRITICAL PATH por DAG; percentuais somam 100 dentro de cada DAG" "md_fan:1:true|md_twin:1:true" \
    "SELECT string_agg(dag_name || ':' || n || ':' || (ABS(pct - 100) <= 0.05), '|' ORDER BY dag_name)
     FROM (SELECT dag_name, COUNT(*) FILTER (WHERE critical_flag <> '') AS n, SUM(pct_pipeline_time) AS pct
           FROM dag_medallion.gold_critical_path WHERE dag_name IN ('md_fan', 'md_twin') GROUP BY dag_name) x"
expect_value "gold_critical_path: md_twin aparece com as próprias tasks, sob o próprio dag_name" "md_twin_a,md_twin_b" \
    "SELECT string_agg(task_name, ',' ORDER BY task_name) FROM dag_medallion.gold_critical_path WHERE dag_name = 'md_twin'"

for d in 2023-03-21 2023-03-22 2023-03-23; do
    sql "CALL conduit.run('md_twin', '$d')" >/dev/null
done
expect_value "rpt_monthly_sla_delivery: md_twin (3 runs INCREMENTAL em março) só conta as próprias tasks" "3|2" \
    "SELECT total_runs || '|' || tasks_calibrating FROM dag_semantic.rpt_monthly_sla_delivery
     WHERE dag_name = 'md_twin' AND mes_referencia = '2023-03-01'"
expect_value "rpt_monthly_sla_delivery: md_fan no mesmo mês não herda as tasks de md_twin" "t" \
    "SELECT r.tasks_calibrating = (SELECT COUNT(*) FROM (
                SELECT f.task_name FROM dag_medallion.fato_task_exec f JOIN dag_engine.dag_runs dr USING (run_id)
                WHERE dr.dag_name = 'md_fan' AND f.run_type = 'INCREMENTAL' AND f.is_final_attempt
                  AND f.task_name IN (SELECT task_name FROM dag_medallion.mgold_sla_breach WHERE run_date >= '2023-03-01' AND run_date < '2023-04-01')
                GROUP BY f.task_name HAVING COUNT(*) < 10) x)
     FROM dag_semantic.rpt_monthly_sla_delivery r WHERE r.dag_name = 'md_fan' AND r.mes_referencia = '2023-03-01'"
expect_value "rpt_monthly_sla_delivery: SLA e saúde diferem entre os DAGs do mesmo mês" "2" \
    "SELECT COUNT(DISTINCT (tasks_calibrating, avg_health_score)) FROM dag_semantic.rpt_monthly_sla_delivery
     WHERE dag_name IN ('md_fan', 'md_twin') AND mes_referencia = '2023-03-01'"

expect_value "v_throughput_metrics: uma linha por DAG no mesmo dia, sem somar os dois" "md_fan:5|md_twin:2" \
    "SELECT string_agg(dag_name || ':' || tasks_total, '|' ORDER BY dag_name)
     FROM dag_engine.v_throughput_metrics WHERE run_date = '2023-03-02'"
expect_value "v_throughput_metrics: média de 7 dias só com runs do mesmo DAG" "t" \
    "SELECT ABS(throughput_7d_avg - (SELECT AVG(tasks_per_run_hour) FROM dag_engine.v_throughput_metrics
                                     WHERE dag_name = 'md_twin' AND run_date BETWEEN '2023-02-24' AND '2023-03-03')) <= 0.01
     FROM dag_engine.v_throughput_metrics WHERE dag_name = 'md_twin' AND run_date = '2023-03-03'"

[[ -n "${MD_KEEP:-}" ]] || cleanup
finish
