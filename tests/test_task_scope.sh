#!/bin/bash
# ==============================================================================
# task_name com escopo de DAG (#28): dois DAGs com tasks de mesmo nome convivem —
# deploy, redeploy, runs, telemetria (dim_task, fato_task_exec, views gold/semantic),
# alertas, diagnóstico por DAG, reset_dag — sem que um DAG veja o outro.
# ==============================================================================
source "$(dirname "${BASH_SOURCE[0]}")/lib.sh"

DAGS=(sc_a sc_b)
reset_dags "${DAGS[@]}"

sql_script >/dev/null <<'SQL'
DROP SCHEMA IF EXISTS t_sc CASCADE;
CREATE SCHEMA t_sc;
CREATE TABLE t_sc.out (dag TEXT, d DATE, n INT);
CREATE TABLE t_sc.falha (dag TEXT, d DATE);
-- p_dag distingue os dois DAGs; falha quando (dag, data) está em t_sc.falha
CREATE PROCEDURE t_sc.carregar(p DATE, p_dag TEXT) LANGUAGE plpgsql AS $$
BEGIN
    IF EXISTS (SELECT 1 FROM t_sc.falha WHERE dag = p_dag AND d = p) THEN
        RAISE EXCEPTION 'falha de % em %', p_dag, p;
    END IF;
    IF p = current_date - 1 THEN PERFORM pg_sleep(0.3); END IF;  -- lenta: SLA breach recente
    DELETE FROM t_sc.out WHERE dag = p_dag AND d = p;
    INSERT INTO t_sc.out SELECT p_dag, p, g FROM generate_series(1, CASE p_dag WHEN 'sc_a' THEN 2 ELSE 5 END) g;
    PERFORM conduit.report_rows(CASE p_dag WHEN 'sc_a' THEN 2 ELSE 5 END);
END $$;
CREATE PROCEDURE t_sc.publicar(p DATE) LANGUAGE sql AS $$ SELECT 1 $$;
SQL

tasks() {  # tasks <dag> [task extra]
    printf '[{"task_name":"carregar","call_fn":"t_sc.carregar","call_args":["$1",{"literal":"%s"}]},
             {"task_name":"publicar","call_fn":"t_sc.publicar","dependencies":["carregar"]}%s]' "$1" "${2:+,$2}"
}

section "Deploy: o mesmo task_name em dois DAGs"
expect_ok "sc_a com carregar → publicar" "$(deploy_sql "$(spec sc_a "$(tasks sc_a)")")"
expect_ok "sc_b com os mesmos nomes" "$(deploy_sql "$(spec sc_b "$(tasks sc_b)")")"
expect_value "dag_engine.tasks: uma linha por (DAG, task)" "sc_a:carregar,sc_a:publicar,sc_b:carregar,sc_b:publicar" \
    "SELECT string_agg(dag_name || ':' || task_name, ',' ORDER BY dag_name, task_name) FROM dag_engine.tasks WHERE dag_name IN ('sc_a', 'sc_b')"
expect_value "dependências continuam por nome, dentro do DAG" "{carregar}|{carregar}" \
    "SELECT string_agg(dependencies::TEXT, '|' ORDER BY dag_name) FROM dag_engine.tasks WHERE task_name = 'publicar' AND dag_name IN ('sc_a', 'sc_b')"
expect_ok "redeploy de sc_a com uma task a mais" \
    "$(deploy_sql "$(spec sc_a "$(tasks sc_a '{"task_name":"extra","call_fn":"t_sc.publicar","dependencies":["publicar"]}')")")"
expect_value "o redeploy de sc_a não mexe em sc_b" "sc_a:3|sc_b:2|carregar:sc_b:t_sc.carregar" \
    "SELECT (SELECT 'sc_a:' || count(*) FROM dag_engine.tasks WHERE dag_name = 'sc_a') || '|'
         || (SELECT 'sc_b:' || count(*) FROM dag_engine.tasks WHERE dag_name = 'sc_b') || '|'
         || (SELECT 'carregar:sc_b:' || call_fn FROM dag_engine.tasks WHERE dag_name = 'sc_b' AND task_name = 'carregar')"
expect_value "mermaid de cada DAG só com as próprias tasks" "true|false" \
    "SELECT (conduit.mermaid('sc_a') LIKE '%extra%')::TEXT || '|' || (conduit.mermaid('sc_b') LIKE '%extra%')::TEXT"

section "Runs e telemetria separadas por DAG"
for d in 01 02 03; do
    expect_ok "sc_a e sc_b em 2024-06-$d" "CALL conduit.run('sc_a', '2024-06-$d')"
    sql "CALL conduit.run('sc_b', '2024-06-$d')" >/dev/null
done
sql "INSERT INTO t_sc.falha VALUES ('sc_b', '2024-06-04')" >/dev/null
expect_ok "sc_a ok e sc_b falhando em 2024-06-04" "CALL conduit.run('sc_a', '2024-06-04')"
sql "CALL conduit.run('sc_b', '2024-06-04', raise_on_failure => false)" >/dev/null
expect_value "run_status de cada DAG" "SUCCESS|FAILED" \
    "SELECT (SELECT status FROM conduit.run_status('sc_a', '2024-06-04') WHERE task_name = 'carregar') || '|'
         || (SELECT status FROM conduit.run_status('sc_b', '2024-06-04') WHERE task_name = 'carregar')"
expect_value "dim_task: uma linha por (DAG, task)" "sc_a:carregar,sc_b:carregar" \
    "SELECT string_agg(dag_name || ':' || task_name, ',' ORDER BY dag_name) FROM dag_medallion.dim_task WHERE task_name = 'carregar'"
expect_value "fato_task_exec: cada execução no DAG certo" "sc_a:4:8|sc_b:4:15" \
    "SELECT string_agg(f.dag_name || ':' || count || ':' || rows, '|' ORDER BY f.dag_name)
     FROM (SELECT f.dag_name, count(*), sum(f.rows_processed) AS rows FROM dag_medallion.fato_task_exec f
           WHERE f.task_name = 'carregar' AND f.dag_name IN ('sc_a', 'sc_b') GROUP BY 1) f"
expect_value "fato_task_exec aponta para o dim_task do próprio DAG" "0" \
    "SELECT count(*) FROM dag_medallion.fato_task_exec f JOIN dag_medallion.dim_task dt ON dt.task_sk = f.task_sk
     WHERE f.dag_name IS DISTINCT FROM dt.dag_name"

section "Views gold/semantic agrupam por (DAG, task)"
expect_value "saúde por task (conduit.health; era gold_pipeline_health, #142)" "sc_a:4:100.00|sc_b:4:75.00" \
    "SELECT string_agg(dag_name || ':' || total_runs || ':' || success_rate, '|' ORDER BY dag_name)
     FROM (SELECT * FROM conduit.health('sc_a') UNION ALL SELECT * FROM conduit.health('sc_b')) h WHERE task_name = 'carregar'"
expect_value "gold_sla_breach: uma linha por (DAG, task, dia) — 4 + 3 sucessos" "7" \
    "SELECT count(*) FROM dag_medallion.gold_sla_breach WHERE task_name = 'carregar' AND dag_name IN ('sc_a', 'sc_b')"
expect_value "gold_performance_timelapse" "sc_a:4|sc_b:3" \
    "SELECT string_agg(dag_name || ':' || n, '|' ORDER BY dag_name) FROM (
        SELECT dag_name, count(*) n FROM dag_medallion.gold_performance_timelapse
        WHERE task_name = 'carregar' AND dag_name IN ('sc_a', 'sc_b') GROUP BY 1) x"
expect_value "silver_throughput: volume de cada DAG" "sc_a:2|sc_b:5" \
    "SELECT string_agg(DISTINCT dag_name || ':' || rows_processed, '|') FROM dag_medallion.silver_throughput
     WHERE task_name = 'carregar' AND dag_name IN ('sc_a', 'sc_b') AND rows_processed IS NOT NULL"
expect_value "gold_version_regression: sem pares entre DAGs" "0" \
    "SELECT count(*) FROM dag_medallion.gold_version_regression r
     WHERE r.task_name = 'carregar' AND r.dag_name NOT IN (SELECT dag_name FROM conduit.versions v WHERE v.version = r.curr_version)"
expect_value "vw_anomaly_feed: cada linha com o DAG da run" "0" \
    "SELECT count(*) FROM dag_semantic.vw_anomaly_feed a JOIN dag_engine.dag_runs r USING (run_id)
     WHERE a.task_name = 'carregar' AND a.dag_name <> r.dag_name"
expect_value "v_task_percentiles: uma linha por (DAG, task)" "sc_a|sc_b" \
    "SELECT string_agg(pipeline_name, '|' ORDER BY pipeline_name) FROM dag_engine.v_task_percentiles
     WHERE step_name = 'carregar' AND pipeline_name IN ('sc_a', 'sc_b')"
expect_value "gold_degradation_streaks e gold_health_streak trazem o DAG da versão (#62)" "sc_a|sc_b;sc_a|sc_b;0" \
    "SELECT (SELECT string_agg(DISTINCT dag_name, '|') FROM dag_medallion.gold_degradation_streaks
             WHERE task_name = 'carregar' AND dag_name IN ('sc_a', 'sc_b'))
         || ';' || (SELECT string_agg(DISTINCT dag_name, '|') FROM dag_medallion.gold_health_streak
             WHERE task_name = 'carregar' AND dag_name IN ('sc_a', 'sc_b'))
         || ';' || (SELECT count(*) FROM dag_medallion.gold_degradation_streaks s
                    JOIN dag_engine.dag_versions v USING (version_id) WHERE s.dag_name IS DISTINCT FROM v.dag_name)"

section "Diagnóstico e alertas por DAG"
expect_value "conduit.health de cada DAG" "carregar:4:100.00|carregar:4:75.00" \
    "SELECT (SELECT task_name || ':' || total_runs || ':' || success_rate FROM conduit.health('sc_a') WHERE task_name = 'carregar')
         || '|' || (SELECT task_name || ':' || total_runs || ':' || success_rate FROM conduit.health('sc_b') WHERE task_name = 'carregar')"
expect_value "conduit.run_profile: SLA e anomalia sem cruzar DAGs" "1|1" \
    "SELECT (SELECT count(*) FROM conduit.run_profile('sc_a', '2024-06-03') WHERE task_name = 'carregar') || '|'
         || (SELECT count(*) FROM conduit.run_profile('sc_b', '2024-06-03') WHERE task_name = 'carregar')"
expect_value "conduit.report: falha só no DAG que falhou" "sc_a:0|sc_b:1" \
    "SELECT (SELECT dag_name || ':' || failed_tasks FROM conduit.report('sc_a')) || '|' || (SELECT dag_name || ':' || failed_tasks FROM conduit.report('sc_b'))"
YESTERDAY=$(value "SELECT current_date - 1")
expect_ok "sc_a lenta ontem" "CALL conduit.run('sc_a', '$YESTERDAY')"
expect_ok "sc_b lenta ontem" "CALL conduit.run('sc_b', '$YESTERDAY')"
# Durações controladas (#134): o SLA automático é o p95 dos sucessos, e o breach de ontem
# não pode depender de as runs rápidas terem ficado abaixo dos 0,3 s do pg_sleep sob carga
expect_ok "durações controladas de carregar: 10 ms, 300 ms ontem" \
    "UPDATE dag_medallion.fato_task_exec
     SET duration_ms = CASE WHEN run_date = '$YESTERDAY' THEN 300 ELSE 10 END,
         end_ts = start_ts + CASE WHEN run_date = '$YESTERDAY' THEN 300 ELSE 10 END * INTERVAL '1 millisecond'
     WHERE task_name = 'carregar' AND dag_name IN ('sc_a', 'sc_b') AND final_status = 'SUCCESS'"
sql "DELETE FROM dag_engine.alert_log WHERE task_name = 'carregar'" >/dev/null
expect_ok "verificação de alertas" "SELECT dag_engine.fn_check_alerts(0, 60)"
expect_value "um SLA_BREACH por DAG no mesmo dia (o cooldown não confunde as tasks)" "sc_a:sc_a|sc_b:sc_b" \
    "SELECT string_agg(dag_name || ':' || (payload->>'dag'), '|' ORDER BY dag_name) FROM dag_engine.alert_log
     WHERE alert_type = 'SLA_BREACH' AND task_name = 'carregar' AND run_date = '$YESTERDAY'"
expect_value "o cooldown segura a repetição de cada DAG" "0" "SELECT dag_engine.fn_check_alerts(0, 60)"
expect_error "verificações concorrentes são serializadas (a 2ª espera a 1ª gravar)" "lock timeout|bloqueio" \
    "SELECT dblink_connect('sc_alerts', dag_engine.fn_worker_dsn());
     SELECT dblink_exec('sc_alerts', 'BEGIN');
     SELECT * FROM dblink('sc_alerts', 'SELECT dag_engine.fn_check_alerts(0, 60)') AS t(n INT);
     SET lock_timeout = '300ms';
     SELECT dag_engine.fn_check_alerts(0, 60);"
sql "SELECT dblink_disconnect('sc_alerts')" >/dev/null 2>&1
expect_value "v_alert_log mostra o DAG" "sc_a,sc_b" \
    "SELECT string_agg(dag_name, ',' ORDER BY dag_name) FROM dag_engine.v_alert_log WHERE task_name = 'carregar' AND alert_type = 'SLA_BREACH'"

section "reset_dag remove só o próprio DAG"
expect_ok "reset_dag sc_a" "CALL conduit.reset_dag('sc_a')"
expect_value "sc_b intacto: tasks, dim_task, telemetria, alertas" "2|2|10|1" \
    "SELECT (SELECT count(*) FROM dag_engine.tasks WHERE dag_name = 'sc_b') || '|'
         || (SELECT count(*) FROM dag_medallion.dim_task WHERE dag_name = 'sc_b') || '|'
         || (SELECT count(*) FROM dag_medallion.fato_task_exec WHERE dag_name = 'sc_b') || '|'
         || (SELECT count(*) FROM dag_engine.alert_log WHERE dag_name = 'sc_b' AND task_name = 'carregar' AND alert_type = 'SLA_BREACH')"
expect_value "sc_a sem resto" "0|0|0" \
    "SELECT (SELECT count(*) FROM dag_medallion.dim_task WHERE dag_name = 'sc_a') || '|'
         || (SELECT count(*) FROM dag_medallion.fato_task_exec WHERE dag_name = 'sc_a') || '|'
         || (SELECT count(*) FROM dag_engine.alert_log WHERE dag_name = 'sc_a')"

reset_dags "${DAGS[@]}"
sql "DROP SCHEMA t_sc CASCADE" >/dev/null
finish
