#!/bin/bash
# ==============================================================================
# Camada semântica e observabilidade proativa
# ==============================================================================
# Cobre engine/06_semantic.sql (views dag_semantic, proc_emit_reports,
# proc_refresh_dashboard_config, dashboard_config), engine/12_proactive_observability.sql
# (fn_check_alerts, alert_log, v_alert_log, v_queue_depth_timeline, v_throughput_metrics),
# os helpers de engine/03_runner_helpers.sql (fn_prev_scheduled_date, v_task_health,
# v_task_percentiles, fn_is_valid_schedule) e dag_engine.proc_register_cron_job.
#
# Histórico construído (B = CURRENT_DATE - 25, D(k) = B + k):
#   so_main  v1  BACKFILL    D0..D9   (catchup)  so_flaky com retry em D2 e D8,
#                                                so_extract+so_transform lentos em D3 (CASCADE),
#                                                so_transform+so_side lentos em D6 (INFRASTRUCTURE),
#                                                so_load falha em D5
#            v1  INCREMENTAL D10..D16 (run)      so_load falha em D12
#            v2  INCREMENTAL D17..D24 (run)      so_transform mais lento (regressão),
#                                                volume 10x em D20, so_report lento em D24 (SLA)
#   so_alert     INCREMENTAL 10 dias de 2025-01  task que sempre falha (alertas de saúde)
#   so_wk        INCREMENTAL 12 dias úteis de 2025-03, schedule '0 2 * * 1-5'
#
# Determinismo: as rotinas dormem de verdade (para o histórico ser realista), mas depois
# das runs as durações de so_main e so_wk são gravadas com valores controlados em
# task_instances e fato_task_exec (e as materialized views são recalculadas). Assim
# z-scores, incidentes, SLA, health score e versão não dependem do relógio da máquina.
#   so_main: 100 ms por task; so_transform 250 ms na v2; outliers de 5000 ms em
#            so_extract (D3), so_transform (D3, D6), so_side (D6) e so_report (D24)
#   so_wk:   400 ms em todas as runs
# ==============================================================================
source "$(dirname "${BASH_SOURCE[0]}")/lib.sh"

TEST_DAGS=(so_main so_alert so_wk so_badsched)

cleanup() {
    for d in "${TEST_DAGS[@]}"; do sql "CALL dag_engine.proc_reset_dag('$d', false)" >/dev/null; done
    sql "DELETE FROM dag_engine.alert_log WHERE task_name LIKE 'so\_%'" >/dev/null
    sql "DROP SCHEMA IF EXISTS t_semantic CASCADE" >/dev/null
}

cleanup
sql_script >/dev/null <<'EOF'
CREATE SCHEMA t_semantic;
CREATE TABLE t_semantic.sink (run_date DATE, n INT);
-- Rotina de negócio que informa o volume processado com conduit.report_rows
CREATE PROCEDURE t_semantic.volume(p DATE, n INT)
LANGUAGE plpgsql AS $$
DECLARE v_n BIGINT;
BEGIN
    INSERT INTO t_semantic.sink SELECT p, g FROM generate_series(1, n) g;
    GET DIAGNOSTICS v_n = ROW_COUNT;
    PERFORM conduit.report_rows(v_n);
END $$;
EOF

B=$(value "SELECT CURRENT_DATE - 25")
D() { value "SELECT DATE '$B' + $1"; }
D2=$(D 2); D3=$(D 3); D5=$(D 5); D6=$(D 6); D8=$(D 8); D9=$(D 9)
D10=$(D 10); D12=$(D 12); D16=$(D 16); D17=$(D 17); D20=$(D 20); D24=$(D 24)

# so_main: transform_base é o tempo normal de so_transform (muda na v2)
main_spec() {
    local transform_base=$1
    spec so_main "[
      {\"task_name\":\"so_extract\",\"call_fn\":\"t.sleep\",
       \"call_args\":[\"\$1\",{\"sql\":\"CASE WHEN \$1 = DATE '$D3' THEN 0.2 ELSE 0.01 END\"}]},
      {\"task_name\":\"so_transform\",\"call_fn\":\"t.sleep\",\"dependencies\":[\"so_extract\"],
       \"call_args\":[\"\$1\",{\"sql\":\"CASE WHEN \$1 IN (DATE '$D3', DATE '$D6') THEN 0.2 ELSE $transform_base END\"}]},
      {\"task_name\":\"so_side\",\"call_fn\":\"t.sleep\",\"dependencies\":[\"so_extract\"],
       \"call_args\":[\"\$1\",{\"sql\":\"CASE WHEN \$1 = DATE '$D6' THEN 0.2 ELSE 0.01 END\"}]},
      {\"task_name\":\"so_flaky\",\"call_fn\":\"t.flaky\",\"dependencies\":[\"so_extract\"],
       \"max_retries\":1,\"retry_delay_seconds\":0,
       \"call_args\":[\"\$1\",{\"sql\":\"CASE WHEN \$1 IN (DATE '$D2', DATE '$D8') THEN 1 ELSE 0 END\"}]},
      {\"task_name\":\"so_volume\",\"call_fn\":\"t_semantic.volume\",\"dependencies\":[\"so_extract\"],
       \"call_args\":[\"\$1\",{\"sql\":\"CASE WHEN \$1 = DATE '$D20' THEN 1000 ELSE 100 END\"}]},
      {\"task_name\":\"so_load\",\"call_fn\":\"t.fail_on\",
       \"dependencies\":[\"so_transform\",\"so_side\",\"so_flaky\",\"so_volume\"],
       \"call_args\":[\"\$1\",{\"sql\":\"CASE WHEN \$1 IN (DATE '$D5', DATE '$D12') THEN \$1::DATE ELSE DATE '1900-01-01' END\"}]},
      {\"task_name\":\"so_report\",\"call_fn\":\"t.sleep\",\"dependencies\":[\"so_load\"],
       \"call_args\":[\"\$1\",{\"sql\":\"CASE WHEN \$1 = DATE '$D24' THEN 0.2 ELSE 0.01 END\"}]}
    ]" "\"schedule\": \"0 2 * * *\", \"description\": \"$2\""
}

# ------------------------------------------------------------------------------
section "Histórico"
expect_ok "deploy so_main v1" "$(deploy_sql "$(main_spec 0.01 "pipeline diario")")"
expect_error "catchup D0..D9 registra a falha de D5 e sinaliza no fim" "$D5" \
    "CALL conduit.catchup('so_main', DATE '$B', DATE '$D9')"
for k in $(seq 10 16); do
    if [[ $k -eq 12 ]]; then
        expect_error "run incremental D12 falha (so_load)" 'FAILED' "CALL conduit.run('so_main', DATE '$D12')"
    else
        sql "CALL conduit.run('so_main', DATE '$B' + $k)" >/dev/null || echo "run D$k falhou" >&2
    fi
done
expect_ok "redeploy so_main v2 (so_transform mais lento)" "$(deploy_sql "$(main_spec 0.05 "transform reescrito")")"
for k in $(seq 17 24); do
    sql "CALL conduit.run('so_main', DATE '$B' + $k)" >/dev/null || echo "run D$k falhou" >&2
done
expect_value "so_main: 25 runs, falhas apenas em D5 e D12" "25|$D5,$D12" \
    "SELECT COUNT(*), string_agg(run_date::TEXT, ',' ORDER BY run_date) FILTER (WHERE status = 'FAILED')
     FROM dag_engine.dag_runs WHERE dag_name = 'so_main'"

V1=$(value "SELECT version_tag FROM dag_engine.dag_versions WHERE dag_name = 'so_main' ORDER BY version_id LIMIT 1")
V2=$(value "SELECT version_tag FROM dag_engine.dag_versions WHERE dag_name = 'so_main' AND is_active")
expect_true "redeploy (call_args + description) gera bump MINOR v1.1.0, usado a partir de D17" \
    "SELECT COUNT(DISTINCT v.version_id) = 2 AND '$V1' = 'v1.0.0' AND '$V2' = 'v1.1.0'
            AND bool_and((r.run_date >= DATE '$D17') = v.is_active)
     FROM dag_engine.dag_runs r JOIN dag_engine.dag_versions v USING (version_id) WHERE r.dag_name = 'so_main'"

# Durações controladas de so_main (ver cabeçalho) + recálculo das materialized views
expect_ok "durações controladas gravadas em task_instances e fato_task_exec" "$(cat <<SQL
WITH ctl AS (
    SELECT ti.run_id, ti.task_name,
           CASE WHEN ti.task_name = 'so_extract'   AND r.run_date = DATE '$D3'                  THEN 5000
                WHEN ti.task_name = 'so_transform' AND r.run_date IN (DATE '$D3', DATE '$D6')   THEN 5000
                WHEN ti.task_name = 'so_side'      AND r.run_date = DATE '$D6'                  THEN 5000
                WHEN ti.task_name = 'so_report'    AND r.run_date = DATE '$D24'                 THEN 5000
                WHEN ti.task_name = 'so_transform' AND r.run_date >= DATE '$D17'                THEN 250
                ELSE 100 END AS ms
    FROM dag_engine.task_instances ti JOIN dag_engine.dag_runs r USING (run_id)
    WHERE r.dag_name = 'so_main' AND ti.status IN ('SUCCESS', 'FAILED')
), u1 AS (
    UPDATE dag_engine.task_instances ti SET duration_ms = ctl.ms
    FROM ctl WHERE ti.run_id = ctl.run_id AND ti.task_name = ctl.task_name
)
-- Na fato, end_ts acompanha a duração: o wall da task lógica em rpt_version_impact vem dos
-- timestamps (task_instances fica com os reais: a linha do tempo de fila depende deles)
UPDATE dag_medallion.fato_task_exec f
SET duration_ms = ctl.ms, end_ts = f.start_ts + ctl.ms * INTERVAL '1 millisecond'
FROM ctl WHERE f.run_id = ctl.run_id AND f.task_name = ctl.task_name
SQL
)"
expect_ok "materialized views recalculadas" "CALL dag_medallion.proc_refresh_gold_views()"

# so_alert: task que sempre falha, 10 runs INCREMENTAL (a 10ª sai de calibração)
expect_ok "deploy so_alert" "$(deploy_sql "$(spec so_alert '[{"task_name":"so_alert_fail","call_fn":"t.always_fail"}]')")"
for k in $(seq 0 8); do
    sql "CALL conduit.run('so_alert', DATE '2025-01-01' + $k, raise_on_failure => false)" >/dev/null
done

# so_wk: dias úteis, duração controlada de 400 ms (fica saudável a partir da 10ª run)
WK_SPEC=$(spec so_wk '[{"task_name":"so_wk_task","call_fn":"t.sleep","call_args":["$1","0.05"]}]' '"schedule": "0 2 * * 1-5"')
WK_DATES=(2025-03-03 2025-03-04 2025-03-05 2025-03-06 2025-03-07 2025-03-10 2025-03-11 2025-03-12 2025-03-13 2025-03-14 2025-03-17 2025-03-18)

# ------------------------------------------------------------------------------
section "Schedule: validação, pg_cron e fn_prev_scheduled_date"
expect_value "fn_is_valid_schedule aceita cron, atalhos, intervalos, nomes e faixas" "t|t|t|t|t|t|t" \
    "SELECT dag_engine.fn_is_valid_schedule('0 2 * * *'), dag_engine.fn_is_valid_schedule('*/5 * * * *'),
            dag_engine.fn_is_valid_schedule('@daily'), dag_engine.fn_is_valid_schedule('30 seconds'),
            dag_engine.fn_is_valid_schedule('0 0 1 jan,jul *'), dag_engine.fn_is_valid_schedule('0 2 * * mon-fri'),
            dag_engine.fn_is_valid_schedule('0 2 * * 1-5')"
expect_value "fn_is_valid_schedule recusa campos faltando, texto livre, nomes inválidos e NULL" "f|f|f|f|f" \
    "SELECT dag_engine.fn_is_valid_schedule('0 2 * *'), dag_engine.fn_is_valid_schedule('todo dia'),
            dag_engine.fn_is_valid_schedule('0 2 * * xyz'), dag_engine.fn_is_valid_schedule('60 seconds'),
            COALESCE(dag_engine.fn_is_valid_schedule(NULL), false)"
expect_error "deploy com schedule inválido é recusado" 'schedule inválido: "0 2 \* \*"' \
    "$(deploy_sql "$(spec so_badsched '[{"task_name":"so_bad_task","call_fn":"t.ok"}]' '"schedule": "0 2 * *"')")"
expect_error "deploy com schedule em texto livre é recusado" 'schedule inválido: "todo dia"' \
    "$(deploy_sql "$(spec so_badsched '[{"task_name":"so_bad_task","call_fn":"t.ok"}]' '"schedule": "todo dia"')")"
expect_value "deploy recusado não criou versão nem tasks" "0|0" \
    "SELECT (SELECT COUNT(*) FROM dag_engine.dag_versions WHERE dag_name = 'so_badsched'),
            (SELECT COUNT(*) FROM dag_engine.tasks WHERE dag_name = 'so_badsched')"

HAS_CRON=$(value "SELECT EXISTS (SELECT 1 FROM pg_available_extensions WHERE name = 'pg_cron')
                         AND EXISTS (SELECT 1 FROM pg_extension WHERE extname = 'pg_cron')")
if [[ "$HAS_CRON" == "t" ]]; then
    expect_match "deploy com schedule registra o job pg_cron" 'pg_cron job "dag_run_so_wk" registrado' "$(deploy_sql "$WK_SPEC")"
    expect_value "cron.job tem dag_run_so_wk com o schedule do manifest" "0 2 * * 1-5" \
        "SELECT schedule FROM cron.job WHERE jobname = 'dag_run_so_wk'"
else
    echo "    (pg_cron não instalado: caso cron.job pulado; cobrindo o caminho sem pg_cron)"
    expect_match "deploy com schedule sem pg_cron conclui e avisa" 'pg_cron não disponível. Job "dag_run_so_wk" não agendado' \
        "$(deploy_sql "$WK_SPEC")"
    expect_match "proc_register_cron_job direto: aviso sem pg_cron" 'pg_cron não disponível. Job "dag_run_so_wk" não agendado' \
        "CALL dag_engine.proc_register_cron_job('so_wk')"
fi
expect_value "schedule ficou registrado na versão ativa" "0 2 * * 1-5" \
    "SELECT schedule FROM dag_engine.dag_versions WHERE dag_name = 'so_wk' AND is_active"

expect_value "fn_prev_scheduled_date: dias úteis — segunda volta para sexta, terça para segunda" "2025-03-14|2025-03-17|2025-03-13" \
    "SELECT dag_engine.fn_prev_scheduled_date('0 2 * * 1-5', DATE '2025-03-17'),
            dag_engine.fn_prev_scheduled_date('0 2 * * 1-5', DATE '2025-03-18'),
            dag_engine.fn_prev_scheduled_date('30 6 * * 1-5', DATE '2025-03-14')"
expect_value "fn_prev_scheduled_date: demais schedules retornam D-1 (inclusive fim de semana)" "2025-03-16|2025-03-15|2025-03-16" \
    "SELECT dag_engine.fn_prev_scheduled_date('0 2 * * *', DATE '2025-03-17'),
            dag_engine.fn_prev_scheduled_date('@daily', DATE '2025-03-16'),
            dag_engine.fn_prev_scheduled_date('*/5 * * * *', DATE '2025-03-17')"
expect_value "fn_prev_scheduled_date: dia da semana por nome, faixa de nomes, lista e passo" "2025-03-14|2025-03-14|2025-03-16|2025-03-14|2025-03-17" \
    "SELECT dag_engine.fn_prev_scheduled_date('0 2 * * mon-fri', DATE '2025-03-17'),
            dag_engine.fn_prev_scheduled_date('0 2 * * 1,2,3,4,5', DATE '2025-03-17'),
            dag_engine.fn_prev_scheduled_date('0 2 * * sun', DATE '2025-03-17'),
            dag_engine.fn_prev_scheduled_date('0 2 * * FRI', DATE '2025-03-17'),
            dag_engine.fn_prev_scheduled_date('0 2 * * 1-5/2', DATE '2025-03-19')"
expect_value "fn_prev_scheduled_date: domingo como 0 ou 7, um único dia volta 7 dias" "2025-03-16|2025-03-16|2025-03-10|2025-03-16" \
    "SELECT dag_engine.fn_prev_scheduled_date('0 2 * * 0', DATE '2025-03-17'),
            dag_engine.fn_prev_scheduled_date('0 2 * * 7', DATE '2025-03-17'),
            dag_engine.fn_prev_scheduled_date('0 2 * * 1', DATE '2025-03-17'),
            dag_engine.fn_prev_scheduled_date('@daily', DATE '2025-03-17')"

# Após cada run: duração controlada (400 ms) e reprocessamento da saúde do dia (o motor
# sobrescreve só o bit de hoje, sem deslocar o bitmap) com o health score já determinístico.
for d in "${WK_DATES[@]}"; do
    sql "CALL conduit.run('so_wk', DATE '$d')" >/dev/null || echo "run so_wk $d falhou" >&2
    rid=$(value "SELECT run_id FROM dag_engine.dag_runs WHERE dag_name = 'so_wk' AND run_date = DATE '$d'")
    sql "UPDATE dag_engine.task_instances SET duration_ms = 400 WHERE run_id = $rid" >/dev/null
    sql "UPDATE dag_medallion.fato_task_exec SET duration_ms = 400 WHERE run_id = $rid" >/dev/null
    sql "CALL dag_medallion.proc_upsert_health_cumulative($rid)" >/dev/null
done
expect_value "so_wk: 12 runs INCREMENTAL em dias úteis, todas SUCCESS" "12|0" \
    "SELECT COUNT(*), COUNT(*) FILTER (WHERE status <> 'SUCCESS' OR EXTRACT(DOW FROM run_date) IN (0, 6))
     FROM dag_engine.dag_runs WHERE dag_name = 'so_wk' AND run_type = 'INCREMENTAL'"

# ------------------------------------------------------------------------------
section "dag_engine.v_task_health / v_task_percentiles"
expect_value "v_task_health: so_report lento em D24 é anomalia estatística" "🔴 ANOMALIA ESTATISTICA (Lento)|t" \
    "SELECT vh.health_flag, vh.z_score > 2 FROM dag_engine.v_task_health vh
     JOIN dag_engine.dag_runs r USING (run_id) WHERE r.dag_name = 'so_main' AND r.run_date = DATE '$D24' AND vh.task_name = 'so_report'"
expect_value "v_task_health: so_extract é anômalo só em D3" "$D3" \
    "SELECT string_agg(r.run_date::TEXT, ',') FROM dag_engine.v_task_health vh
     JOIN dag_engine.dag_runs r USING (run_id) WHERE vh.task_name = 'so_extract' AND vh.z_score > 2"
expect_value "v_task_health: só instâncias SUCCESS (so_load tem 23 de 25)" "23" \
    "SELECT COUNT(*) FROM dag_engine.v_task_health WHERE task_name = 'so_load'"
expect_value "v_task_percentiles: num_execucoes por task (SUCCESS) e total do DAG" "so_load=23,so_report=23,so_transform=25,total=171" \
    "SELECT string_agg(CASE WHEN step_name LIKE '---%' THEN 'total' ELSE step_name END || '=' || num_execucoes, ',' ORDER BY step_name LIKE '---%', step_name)
     FROM dag_engine.v_task_percentiles WHERE pipeline_name = 'so_main' AND (step_name IN ('so_load', 'so_report', 'so_transform') OR step_name LIKE '---%')"
expect_true "v_task_percentiles: p25 <= p50 <= p75 <= p90 <= p95 <= p99 em todas as linhas" \
    "SELECT bool_and(p25_ms <= p50_mediana_ms AND p50_mediana_ms <= p75_ms AND p75_ms <= p90_ms
                     AND p90_ms <= p95_ms AND p95_ms <= p99_ms) AND COUNT(*) = 8
     FROM dag_engine.v_task_percentiles WHERE pipeline_name = 'so_main'"
expect_true "v_task_percentiles: pct_total das tasks soma 100% e a linha total tem 100%" \
    "SELECT abs(SUM(pct_total) FILTER (WHERE step_name NOT LIKE '---%') - 100) <= 0.1
        AND MAX(pct_total) FILTER (WHERE step_name LIKE '---%') = 100
     FROM dag_engine.v_task_percentiles WHERE pipeline_name = 'so_main'"
expect_value "v_task_percentiles: so_report (22 x 100 ms + 1 x 5000 ms) — mediana 100, p99 interpolado" "100.00|100.00|3922.00|7200.00" \
    "SELECT p50_mediana_ms, p95_ms, p99_ms, sum_ms FROM dag_engine.v_task_percentiles
     WHERE pipeline_name = 'so_main' AND step_name = 'so_report'"

# ------------------------------------------------------------------------------
section "dag_engine.v_queue_depth_timeline / v_throughput_metrics"
expect_value "queue depth: uma linha por transição (7 tasks x 3) na run de D24" "21" \
    "SELECT COUNT(*) FROM dag_engine.v_queue_depth_timeline q JOIN dag_engine.dag_runs r USING (run_id)
     WHERE r.dag_name = 'so_main' AND q.run_date = DATE '$D24'"
expect_value "queue depth: no início só a raiz está elegível; 6 bloqueadas por deps" "7|1|6|0" \
    "SELECT total_pending, queued_pending, blocked_by_deps, concurrent_running
     FROM dag_engine.v_queue_depth_timeline q JOIN dag_engine.dag_runs r USING (run_id)
     WHERE r.dag_name = 'so_main' AND q.run_date = DATE '$D24' ORDER BY transition_ts LIMIT 1"
expect_value "queue depth: ao fim nada pendente nem rodando" "0|0|0" \
    "SELECT total_pending, concurrent_running, total_active
     FROM dag_engine.v_queue_depth_timeline q JOIN dag_engine.dag_runs r USING (run_id)
     WHERE r.dag_name = 'so_main' AND q.run_date = DATE '$D24' ORDER BY transition_ts DESC LIMIT 1"
expect_true "queue depth: paralelismo nunca excede a largura do DAG (4 tasks na camada 1)" \
    "SELECT MAX(concurrent_running) BETWEEN 1 AND 4 AND MAX(total_active) <= 4
     FROM dag_engine.v_queue_depth_timeline q JOIN dag_engine.dag_runs r USING (run_id)
     WHERE r.dag_name = 'so_main' AND q.run_date = DATE '$D24'"
expect_value "queue depth: retry em D2 gera 2 transições extras para so_flaky (5 no total)" "5" \
    "SELECT COUNT(*) FROM dag_engine.v_queue_depth_timeline q JOIN dag_engine.dag_runs r USING (run_id)
     WHERE r.dag_name = 'so_main' AND q.run_date = DATE '$D2' AND q.trigger_task = 'so_flaky'"
expect_value "throughput: dia normal tem 7 tasks, 100% de sucesso" "7|7|0|100.00" \
    "SELECT tasks_total, tasks_succeeded, tasks_failed, success_rate_pct FROM dag_engine.v_throughput_metrics WHERE dag_name = 'so_main' AND run_date = DATE '$D24'"
expect_value "throughput: dia de falha conta FAILED e UPSTREAM_FAILED (5 de 7)" "7|5|1|1|71.43" \
    "SELECT tasks_total, tasks_succeeded, tasks_failed, tasks_upstream_failed, success_rate_pct
     FROM dag_engine.v_throughput_metrics WHERE dag_name = 'so_main' AND run_date = DATE '$D5'"
expect_value "throughput: UPSTREAM_FAILED só nos dias de falha (D5, D12)" "$D5,$D12" \
    "SELECT string_agg(run_date::TEXT, ',' ORDER BY run_date) FROM dag_engine.v_throughput_metrics
     WHERE dag_name = 'so_main' AND tasks_upstream_failed > 0 AND run_date BETWEEN DATE '$B' AND DATE '$D24'"
expect_value "throughput: CPU da run em minutos vem das durações (5 x 100 + 250 + 5000 ms em D24)" "0.0958" \
    "SELECT total_task_cpu_min FROM dag_engine.v_throughput_metrics WHERE dag_name = 'so_main' AND run_date = DATE '$D24'"
expect_value "throughput: retries contados só nos dias de flaky" "$D2,$D8" \
    "SELECT string_agg(run_date::TEXT, ',' ORDER BY run_date) FROM dag_engine.v_throughput_metrics
     WHERE dag_name = 'so_main' AND tasks_with_retry > 0 AND run_date BETWEEN DATE '$B' AND DATE '$D24'"
expect_true "throughput: paralelismo efetivo > 0, média 7d e variação diária calculadas" \
    "SELECT bool_and(avg_parallelism > 0 AND tasks_per_run_hour > 0 AND throughput_7d_avg > 0)
        AND COUNT(throughput_dod_pct) >= COUNT(*) - 1
     FROM dag_engine.v_throughput_metrics WHERE dag_name = 'so_main' AND run_date BETWEEN DATE '$B' AND DATE '$D24'"

# ------------------------------------------------------------------------------
section "dag_semantic: relatórios"
expect_value "rpt_oncall_handoff: última run de so_main OK c/ SLA breach em so_report" \
    "$D24|SUCCESS|🟡 OK c/ SLA BREACH|7|7|0|0|1|so_report (🔴 SLA CRÍTICO (>2x))|so_report [z=4.59] 🔴 ANOMALIA ESTATISTICA (Lento)|5750.00" \
    "SELECT run_date, run_status, status_icon, total_tasks, ok_tasks, failed_tasks, upstream_fail_tasks,
            sla_breach_count, sla_breach_detail, anomaly_detail, total_work_ms
     FROM dag_semantic.rpt_oncall_handoff WHERE dag_name = 'so_main'"
expect_value "rpt_oncall_handoff: so_alert falhou com detalhe do erro" "2025-01-09|🔴 FALHOU|1|so_alert_fail: sempre falha (2025-01-09)" \
    "SELECT run_date, status_icon, failed_tasks, failure_detail FROM dag_semantic.rpt_oncall_handoff WHERE dag_name = 'so_alert'"

expect_value "rpt_weekly_reliability: só runs INCREMENTAL (15) com 1 falha" "15|14|1" \
    "SELECT SUM(total_runs), SUM(ok_runs), SUM(failed_runs) FROM dag_semantic.rpt_weekly_reliability WHERE dag_name = 'so_main'"
expect_true "rpt_weekly_reliability: semana de D12 tem a falha e não é Excelente" \
    "SELECT failed_runs = 1 AND success_rate = ROUND(100.0 * (total_runs - 1) / total_runs, 2)
            AND weekly_signal <> '🟢 Excelente'
     FROM dag_semantic.rpt_weekly_reliability WHERE dag_name = 'so_main' AND week_start = DATE_TRUNC('week', DATE '$D12')::DATE"
expect_true "rpt_weekly_reliability: primeira semana sem histórico anterior (delta 0)" \
    "SELECT prev_4w_avg_success_rate IS NULL AND success_rate_delta = 0
     FROM dag_semantic.rpt_weekly_reliability WHERE dag_name = 'so_main' ORDER BY week_start LIMIT 1"
expect_value "rpt_weekly_reliability: janela de 8 semanas exclui runs antigas (2025)" "0" \
    "SELECT COUNT(*) FROM dag_semantic.rpt_weekly_reliability WHERE dag_name IN ('so_wk', 'so_alert')"

expect_value "rpt_monthly_sla_delivery: totais INCREMENTAL do mês somam 15/14" "15|14" \
    "SELECT SUM(total_runs), SUM(ok_runs) FROM dag_semantic.rpt_monthly_sla_delivery WHERE dag_name = 'so_main'"
expect_value "rpt_monthly_sla_delivery: mês com a falha de D12 viola o SLA" "🔴 SLA Violado|t" \
    "SELECT commitment_status, success_rate_mes < 97 FROM dag_semantic.rpt_monthly_sla_delivery
     WHERE dag_name = 'so_main' AND mes_referencia = DATE_TRUNC('month', DATE '$D12')::DATE"
expect_value "rpt_monthly_sla_delivery: so_alert (9 runs, 0% de sucesso) viola o SLA" "9|0|🔴 SLA Violado" \
    "SELECT total_runs, ok_runs, commitment_status FROM dag_semantic.rpt_monthly_sla_delivery WHERE dag_name = 'so_alert'"

expect_value "rpt_version_impact: so_transform na v2 é regressão de performance" "$V1|7|8|🔴 Regressão de Performance" \
    "SELECT prev_version_tag, (SELECT total_execs FROM dag_semantic.rpt_version_impact WHERE task_name = 'so_transform' AND version_tag = '$V1'),
            total_execs, impact_signal
     FROM dag_semantic.rpt_version_impact WHERE task_name = 'so_transform' AND version_tag = '$V2'"
expect_value "rpt_version_impact: primeira versão e queda de sucesso de so_load (6/7)" "🆕 Primeira Versão|7|6|85.71" \
    "SELECT impact_signal, total_execs, ok_execs, success_rate FROM dag_semantic.rpt_version_impact
     WHERE task_name = 'so_load' AND version_tag = '$V1'"

expect_value "rpt_historical_incidents: D3 é CASCADE (extract → transform, camadas 0 e 1)" "CASCADE|so_extract, so_transform|2|4.80|$V1" \
    "SELECT incident_type, affected_tasks, task_count, max_z_score, version_tag
     FROM dag_semantic.rpt_historical_incidents WHERE dag_name = 'so_main' AND run_date = DATE '$D3'"
expect_value "rpt_historical_incidents: D6 é INFRASTRUCTURE (side e transform em paralelo, mesma camada)" "INFRASTRUCTURE|so_side, so_transform|2" \
    "SELECT incident_type, affected_tasks, task_count
     FROM dag_semantic.rpt_historical_incidents WHERE dag_name = 'so_main' AND run_date = DATE '$D6'"
expect_value "rpt_historical_incidents: só D3 e D6 (D24 tem 1 task anômala; não é incidente)" "$D6,$D3" \
    "SELECT string_agg(run_date::TEXT, ',' ORDER BY run_date DESC) FROM dag_semantic.rpt_historical_incidents WHERE dag_name = 'so_main'"

# ------------------------------------------------------------------------------
section "dag_semantic: views analíticas"
expect_value "vw_anomaly_feed: so_report em D24 com a versão da run" "$V2|🔴 ANOMALIA ESTATISTICA (Lento)" \
    "SELECT version_tag, health_flag FROM dag_semantic.vw_anomaly_feed WHERE dag_name = 'so_main' AND run_date = DATE '$D24' AND task_name = 'so_report'"
expect_value "vw_anomaly_feed: exatamente os 5 outliers, mais recentes primeiro" \
    "so_report@$D24,so_side@$D6,so_transform@$D6,so_extract@$D3,so_transform@$D3" \
    "SELECT string_agg(task_name || '@' || run_date, ',' ORDER BY run_date DESC, z_score DESC) FROM dag_semantic.vw_anomaly_feed WHERE dag_name = 'so_main'"

expect_value "vw_audit_trail: so_load em D12 PENDING → RUNNING → FAILED com o erro" \
    "NONE>PENDING,PENDING>RUNNING,RUNNING>FAILED|FAILED|falha proposital em $D12|$V1" \
    "SELECT string_agg(old_state || '>' || new_state, ',' ORDER BY transition_ts), MAX(final_status), MAX(error_text), MAX(version_tag)
     FROM dag_semantic.vw_audit_trail WHERE dag_name = 'so_main' AND run_date = DATE '$D12' AND task_name = 'so_load'"
expect_value "vw_audit_trail: retry de so_flaky em D2 (RUNNING → PENDING → RUNNING), sucesso na tentativa 2" \
    "NONE>PENDING,PENDING>RUNNING,RUNNING>PENDING,PENDING>RUNNING,RUNNING>SUCCESS|SUCCESS|2" \
    "SELECT string_agg(old_state || '>' || new_state, ',' ORDER BY transition_ts), MAX(final_status), MAX(attempt)
     FROM dag_semantic.vw_audit_trail WHERE dag_name = 'so_main' AND run_date = DATE '$D2' AND task_name = 'so_flaky'"
expect_value "vw_audit_trail: so_report em D12 vira UPSTREAM_FAILED sem rodar" "NONE>PENDING,PENDING>UPSTREAM_FAILED|Propagado de: so_load" \
    "SELECT string_agg(old_state || '>' || new_state, ',' ORDER BY transition_ts), MAX(error_text)
     FROM dag_semantic.vw_audit_trail WHERE dag_name = 'so_main' AND run_date = DATE '$D12' AND task_name = 'so_report'"

expect_value "vw_blast_radius_historical: so_load derruba so_report; 2 falhas históricas" "1|so_report|1|2|2.00" \
    "SELECT downstream_count, downstream_chain, max_cascade_depth, historical_failures, risk_score
     FROM dag_semantic.vw_blast_radius_historical WHERE source_task = 'so_load'"
expect_value "vw_blast_radius_historical: so_extract alcança 6 tasks em 3 níveis, sem falhas" "6|3|0|0|" \
    "SELECT downstream_count, max_cascade_depth, historical_failures, historical_victim_count, avg_victims_per_failure
     FROM dag_semantic.vw_blast_radius_historical WHERE source_task = 'so_extract'"
expect_value "vw_blast_radius_historical: vítimas CAUSADAS por so_load (so_report em D5 e D12)" "2|$D12|1.00" \
    "SELECT historical_victim_count, latest_victim_date, avg_victims_per_failure
     FROM dag_semantic.vw_blast_radius_historical WHERE source_task = 'so_load'"
expect_value "vw_blast_radius_historical: so_report (vítima, sem descendentes) não aparece como fonte" "0" \
    "SELECT COUNT(*) FROM dag_semantic.vw_blast_radius_historical WHERE source_task = 'so_report'"

expect_value "vw_rows_throughput: volume 10x em D20 é anomalia alta; demais dias OK" "25|$D20|🔴 VOLUME ANOMALIA (Alto)|24" \
    "SELECT COUNT(*), MAX(run_date) FILTER (WHERE rows_processed = 1000),
            MAX(volume_flag) FILTER (WHERE rows_processed = 1000),
            COUNT(*) FILTER (WHERE volume_flag = '🟢 VOLUME OK')
     FROM dag_semantic.vw_rows_throughput WHERE task_name = 'so_volume'"
expect_value "vw_rows_throughput: dag/versão e só tasks que reportam volume" "so_main|$V2|1" \
    "SELECT MAX(dag_name), MAX(version_tag) FILTER (WHERE run_date = DATE '$D20'), COUNT(DISTINCT task_name)
     FROM dag_semantic.vw_rows_throughput WHERE dag_name = 'so_main'"

expect_value "vw_master: 1 linha por (run, task) de so_main" "175|25" \
    "SELECT COUNT(*), COUNT(DISTINCT run_id) FROM dag_semantic.vw_master WHERE dag_name = 'so_main'"
expect_value "vw_master: is_latest_run só nas 7 tasks de D24" "7|$D24" \
    "SELECT COUNT(*), MAX(run_date) FROM dag_semantic.vw_master WHERE dag_name = 'so_main' AND is_latest_run"
expect_value "vw_master: had_retry só em so_flaky nos dias D2 e D8" "so_flaky:$D2,so_flaky:$D8" \
    "SELECT string_agg(task_name || ':' || run_date, ',' ORDER BY run_date) FROM dag_semantic.vw_master WHERE dag_name = 'so_main' AND had_retry"
expect_value "vw_master: falhas, vítimas e versão por data" "2|2|17|8" \
    "SELECT COUNT(*) FILTER (WHERE final_status = 'FAILED' AND task_name = 'so_load'),
            COUNT(*) FILTER (WHERE is_upstream_victim AND task_name = 'so_report'),
            COUNT(DISTINCT run_date) FILTER (WHERE version_tag = '$V1'),
            COUNT(DISTINCT run_date) FILTER (WHERE version_tag = '$V2' AND run_date >= DATE '$D17')
     FROM dag_semantic.vw_master WHERE dag_name = 'so_main'"
expect_value "vw_master: topologia (raiz, folha, camada) e SLA de so_report em D24" "t|t|3|🔴 SLA CRÍTICO (>2x)|0 2 * * *" \
    "SELECT (SELECT bool_and(is_root) FROM dag_semantic.vw_master WHERE task_name = 'so_extract'),
            is_leaf, topological_layer, sla_status, schedule
     FROM dag_semantic.vw_master WHERE dag_name = 'so_main' AND task_name = 'so_report' AND run_date = DATE '$D24'"
expect_true "vw_master: colunas derivadas de data coerentes" \
    "SELECT bool_and(is_weekend = (EXTRACT(DOW FROM run_date) IN (0, 6))
                     AND year_month = TO_CHAR(run_date, 'YYYY-MM')
                     AND run_age_days = (SELECT MAX(run_date) FROM dag_engine.dag_runs) - run_date
                     AND total_elapsed_ms >= duration_ms
                     AND logical_task_name = task_name AND NOT is_chunk)
     FROM dag_semantic.vw_master WHERE dag_name = 'so_main'"

# ------------------------------------------------------------------------------
section "dag_semantic.vw_health_calendar (bitmap de saúde, schedule de dias úteis)"
expect_value "so_wk_task: segunda 17/03 herda a saúde de sexta 14/03 (fim de semana pulado)" "t|t|f" \
    "SELECT d0, d1, d2 FROM dag_semantic.vw_health_calendar WHERE logical_task_name = 'so_wk_task' AND data_snapshot = DATE '2025-03-17'"
expect_value "so_wk_task: terça 18/03 tem 3 dias saudáveis seguidos (14, 17, 18)" "t|t|t|f" \
    "SELECT d0, d1, d2, d3 FROM dag_semantic.vw_health_calendar
     WHERE logical_task_name = 'so_wk_task' AND data_snapshot = DATE '2025-03-18'"
expect_value "so_wk_task: calibrando (< 10 runs) nunca é saudável" "9|0" \
    "SELECT COUNT(*), COUNT(*) FILTER (WHERE d0) FROM dag_semantic.vw_health_calendar
     WHERE logical_task_name = 'so_wk_task' AND data_snapshot < DATE '2025-03-14'"
expect_value "vw_health_calendar: só snapshots INCREMENTAL (sem os dias de catchup)" "0" \
    "SELECT COUNT(*) FROM dag_semantic.vw_health_calendar WHERE logical_task_name = 'so_extract' AND data_snapshot BETWEEN DATE '$B' AND DATE '$D9'"
expect_value "vw_health_calendar: so_extract tem um snapshot por run INCREMENTAL de so_main" "15" \
    "SELECT COUNT(*) FROM dag_semantic.vw_health_calendar WHERE logical_task_name = 'so_extract' AND data_snapshot BETWEEN DATE '$B' AND DATE '$D24'"
expect_value "saúde cumulativa: cada versão só tem snapshots das tasks do próprio DAG" "0|0" \
    "SELECT (SELECT COUNT(*) FROM dag_medallion.task_health_cumulative c
             JOIN dag_engine.dag_versions v USING (version_id) JOIN dag_engine.tasks t ON t.task_name = c.task_name
             WHERE v.dag_name LIKE 'so\_%' AND t.dag_name <> v.dag_name),
            (SELECT COUNT(*) FROM dag_medallion.task_health_array_mensal c
             JOIN dag_engine.dag_versions v USING (version_id) JOIN dag_engine.tasks t ON t.task_name = c.task_name
             WHERE v.dag_name LIKE 'so\_%' AND t.dag_name <> v.dag_name)"
expect_value "saúde cumulativa: versão de so_wk tem só so_wk_task, um snapshot por run" "so_wk_task|12" \
    "SELECT string_agg(DISTINCT c.task_name, ','), COUNT(*) FROM dag_medallion.task_health_cumulative c
     JOIN dag_engine.dag_versions v USING (version_id) WHERE v.dag_name = 'so_wk'"

# ------------------------------------------------------------------------------
section "dag_engine.fn_check_alerts / alert_log / v_alert_log"
alerts() {  # alerts <tipo> <task> → nº de linhas em alert_log
    value "SELECT COUNT(*) FROM dag_engine.alert_log WHERE alert_type = '$1' AND task_name = '$2'"
}
expect_true "threshold 100 dispara para tasks com histórico (so_load: 92% de sucesso)" \
    "SELECT dag_engine.fn_check_alerts(100, 0) >= 1"
expect_value "so_load recebeu HEALTH_DEGRADED; so_alert_fail (9 runs, calibrando) não" "1|0" \
    "SELECT (SELECT COUNT(*) FROM dag_engine.alert_log WHERE alert_type = 'HEALTH_DEGRADED' AND task_name = 'so_load'),
            (SELECT COUNT(*) FROM dag_engine.alert_log WHERE alert_type = 'HEALTH_DEGRADED' AND task_name = 'so_alert_fail')"
expect_value "SLA_BREACH de so_report em D24 (D-1) registrado com o run_date" "1|$D24" \
    "SELECT COUNT(*), MAX(run_date) FROM dag_engine.alert_log WHERE alert_type = 'SLA_BREACH' AND task_name = 'so_report'"
expect_true "DEGRADATION_STREAK de so_alert_fail (>= 3 dias degradado na versão corrente)" \
    "SELECT COUNT(*) = 1 AND bool_and((payload->>'streak_days')::INT >= 3)
            AND bool_and((payload->>'version_id')::INT = (SELECT version_id FROM dag_engine.dag_versions WHERE dag_name = 'so_alert' AND is_active))
     FROM dag_engine.alert_log WHERE alert_type = 'DEGRADATION_STREAK' AND task_name = 'so_alert_fail'"

sql "CALL conduit.run('so_alert', DATE '2025-01-10', raise_on_failure => false)" >/dev/null
expect_value "so_alert_fail sai da calibração com 10 runs e score crítico" "10|🔴 CRÍTICO|t" \
    "SELECT total_runs, health_label, health_score < 70 FROM dag_medallion.gold_pipeline_health WHERE task_name = 'so_alert_fail'"
sql "SELECT dag_engine.fn_check_alerts(0, 60)" >/dev/null
expect_value "threshold 0: nenhum HEALTH_DEGRADED; streak e SLA não repetem (cooldown / por run_date)" "0|1|1" \
    "SELECT $(alerts HEALTH_DEGRADED so_alert_fail), $(alerts DEGRADATION_STREAK so_alert_fail), $(alerts SLA_BREACH so_report)"
sql "SELECT dag_engine.fn_check_alerts()" >/dev/null
expect_value "threshold padrão (70): so_alert_fail dispara HEALTH_DEGRADED uma vez" "1" \
    "SELECT COUNT(*) FROM dag_engine.alert_log WHERE alert_type = 'HEALTH_DEGRADED' AND task_name = 'so_alert_fail'"
expect_value "segunda verificação dentro do cooldown não dispara nada" "0" \
    "SELECT dag_engine.fn_check_alerts()"
expect_value "alertas continuam únicos após a verificação suprimida" "1|1|1" \
    "SELECT $(alerts HEALTH_DEGRADED so_alert_fail), $(alerts DEGRADATION_STREAK so_alert_fail), $(alerts SLA_BREACH so_report)"
sql "SELECT dag_engine.fn_check_alerts(70, 0)" >/dev/null
expect_value "cooldown 0 re-dispara saúde e streak; SLA segue único por (task, run_date)" "2|2|1" \
    "SELECT $(alerts HEALTH_DEGRADED so_alert_fail), $(alerts DEGRADATION_STREAK so_alert_fail), $(alerts SLA_BREACH so_report)"
expect_value "v_alert_log: HEALTH_DEGRADED com label e score do payload" "🔴 CRÍTICO|t|t" \
    "SELECT MAX(health_label), bool_and(health_score < 70), bool_and(fired_hour = date_trunc('hour', fired_at))
     FROM dag_engine.v_alert_log WHERE alert_type = 'HEALTH_DEGRADED' AND task_name = 'so_alert_fail'"
expect_value "v_alert_log: SLA_BREACH com status e breach_pct do payload" "$D24|🔴 SLA CRÍTICO (>2x)|t" \
    "SELECT run_date, sla_status, breach_pct > 100 FROM dag_engine.v_alert_log WHERE alert_type = 'SLA_BREACH' AND task_name = 'so_report'"
# ------------------------------------------------------------------------------
section "dag_semantic.proc_emit_reports / dashboard_config"
LAST_RUN=$(value "SELECT run_id FROM dag_engine.dag_runs WHERE dag_name = 'so_main' AND run_date = DATE '$D24'")
OLD_RUN=$(value "SELECT run_id FROM dag_engine.dag_runs WHERE dag_name = 'so_main' AND run_date = DATE '$D10'")
out=$(sql_script <<SQL
LISTEN dag_reports;
CALL dag_semantic.proc_emit_reports($LAST_RUN);
CALL dag_semantic.proc_emit_reports($OLD_RUN);
SELECT 1;
SQL
)
if grep -qF '"event": "oncall_handoff"' <<<"$out" \
   && grep -qE "\"run_id\": $LAST_RUN,.*\"payload\": \[\{.*\"dag_name\": \"so_main\".*\"run_status\": \"SUCCESS\"" <<<"$out"; then
    pass "proc_emit_reports notifica dag_reports com o oncall_handoff da última run"
else fail "proc_emit_reports notifica dag_reports com o oncall_handoff da última run" "$out"; fi
if grep -qE "\"run_id\": $OLD_RUN, \"payload\": \[\]" <<<"$out"; then
    pass "proc_emit_reports de run antiga (fora do oncall) envia payload vazio"
else fail "proc_emit_reports de run antiga (fora do oncall) envia payload vazio" "$out"; fi

expect_value "dashboard_config: datas refletem dag_runs e parâmetros padrão presentes" "t|t|10|70|10" \
    "SELECT (SELECT value FROM dag_semantic.dashboard_config WHERE key = 'latest_run_date') = (SELECT MAX(run_date)::TEXT FROM dag_engine.dag_runs),
            (SELECT value FROM dag_semantic.dashboard_config WHERE key = 'oldest_run_date') = (SELECT MIN(run_date)::TEXT FROM dag_engine.dag_runs),
            (SELECT value FROM dag_semantic.dashboard_config WHERE key = 'sla_min_runs'),
            (SELECT value FROM dag_semantic.dashboard_config WHERE key = 'health_threshold'),
            (SELECT value FROM dag_semantic.dashboard_config WHERE key = 'calibration_runs')"
sql "UPDATE dag_semantic.dashboard_config SET value = 'x', updated_at = '2000-01-01' WHERE key IN ('latest_run_date', 'oldest_run_date', 'health_threshold')" >/dev/null
expect_ok "proc_refresh_dashboard_config executa" "CALL dag_semantic.proc_refresh_dashboard_config()"
expect_value "proc_refresh_dashboard_config recalcula só as datas (e o updated_at)" "t|t|x|t" \
    "SELECT (SELECT value FROM dag_semantic.dashboard_config WHERE key = 'latest_run_date') = (SELECT MAX(run_date)::TEXT FROM dag_engine.dag_runs),
            (SELECT value FROM dag_semantic.dashboard_config WHERE key = 'oldest_run_date') = (SELECT MIN(run_date)::TEXT FROM dag_engine.dag_runs),
            (SELECT value FROM dag_semantic.dashboard_config WHERE key = 'health_threshold'),
            (SELECT updated_at > '2000-01-01' FROM dag_semantic.dashboard_config WHERE key = 'latest_run_date')"
sql "UPDATE dag_semantic.dashboard_config SET value = '70' WHERE key = 'health_threshold'" >/dev/null

cleanup
finish
