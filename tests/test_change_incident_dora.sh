#!/bin/bash
# ==============================================================================
# Modelagem analítica (#67, #93): cubo de mudança (gold_change_cube), cubo de
# incidentes (gold_incident_cube), conduit.changes, conduit.incidents e conduit.dora.
#
# Cenário com horários fixos (janeiro de 2023), para que as métricas DORA sejam exatas.
# As versões vêm de deploys de verdade (o diff é o do motor), com deployed_at fixado
# depois; runs e alertas são inseridos direto:
#   v1.0.0  deploy 01-02 08:00   R1 09:00–09:10 SUCCESS                → lead time 1h10
#   v1.1.0  deploy 01-03 08:00   R2 09:00–09:05 FAILED                 → falha por mudança
#                                Rp 09:04–09:40 SUCCESS                → lead time 1h40
#           alertas 09:06 (HEALTH_DEGRADED, b) e 09:30 (SLA_BREACH, a) → incidente 1
#                                R3 10:00–10:20 SUCCESS                → recupera: 1h14
#           (Rp já rodava quando o alerta disparou: não conta como recuperação)
#   v2.0.0  deploy 01-04 08:00   R4, R5, R6 SUCCESS, R7 (4ª run) FAILED → lead time 1h01
#           alerta 01-05 12:00                                        → incidente 2, aberto
#   dr_other: alerta sem run depois (não se mistura com dr_ops)
#   dr_orq dispara dr_ops (família do orquestrador)
# ==============================================================================
source "$(dirname "${BASH_SOURCE[0]}")/lib.sh"

DAGS=(dr_orq dr_ops dr_other)
cleanup() { reset_dags "${DAGS[@]}"; }
cleanup

sql_script >/dev/null <<'SQL'
DROP SCHEMA IF EXISTS t_dr CASCADE;
CREATE SCHEMA t_dr;
CREATE TABLE t_dr.fato (d DATE, id INT);
CREATE PROCEDURE t_dr.carga(p DATE) LANGUAGE sql AS $$
    DELETE FROM t_dr.fato WHERE d = p;
    INSERT INTO t_dr.fato SELECT p, g FROM generate_series(1, 3) g;
$$;
SQL

A='{"task_name":"a","call_fn":"t_dr.carga"}'
B='{"task_name":"b","call_fn":"t.ok","dependencies":["a"]}'
B2='{"task_name":"b","call_fn":"t.ok","dependencies":["a"],"max_retries":2}'
C='{"task_name":"c","call_fn":"t.ok","dependencies":["b"]}'
contract() { printf '"contracts": [{"table": "t_dr.fato", "partition": "d", %s}]' "$1"; }
WIN="'2023-01-02', '2023-01-09'"

section "Cubo de mudança: carga no deploy"
deploy "$(spec dr_ops "[$A,$B]" "$(contract '"rows": {"min": 1}')")"
deploy "$(spec dr_ops "[$A,$B2,$C]" "$(contract '"rows": {"min": 1}, "columns": {"id": {"not_null": true}}')")"
deploy "$(spec dr_ops "[$A,$B2]" "\"schedule\": \"0 3 * * *\", $(contract '"rows": {"min": 1}, "columns": {"id": {"not_null": true}}')")"
deploy "$(spec dr_other '[{"task_name":"x","call_fn":"t.ok"}]')"
deploy "$(spec dr_orq '[{"task_name":"go","trigger":"dr_ops"}]')"

expect_value "uma linha por versão publicada, carregada no deploy" "3" \
    "SELECT count(*) FROM dag_medallion.gold_change_cube WHERE dag_name = 'dr_ops'"
expect_value "versão, bump, tipos de mudança, tasks e contratos (contra a versão pai)" \
    "v1.0.0:-:INITIAL:{INITIAL}:2:2:0:0:0:0,v1.1.0:v1.0.0:MINOR:{ADDED,CONFIG_CHANGED,CONTRACT_TIGHTENED}:3:1:0:1:1:0,v2.0.0:v1.1.0:MAJOR:{REMOVED,SCHEDULE_CHANGED}:2:0:1:0:0:0" \
    "SELECT string_agg(concat_ws(':', version_tag, COALESCE(parent_version_tag, '-'), bump, change_types, tasks_total,
                                 tasks_added, tasks_removed, tasks_changed, contracts_tightened, contracts_loosened), ','
                       ORDER BY version_id)
     FROM dag_medallion.gold_change_cube WHERE dag_name = 'dr_ops'"
expect_true "deployed_by e a data do deploy" \
    "SELECT bool_and(deployed_by = current_user AND deploy_date = deployed_at::DATE)
     FROM dag_medallion.gold_change_cube WHERE dag_name = 'dr_ops'"

sql_script >/dev/null <<'SQL'
UPDATE dag_engine.dag_versions v SET deployed_at = x.ts::TIMESTAMP
FROM (VALUES ('v1.0.0', '2023-01-02 08:00'), ('v1.1.0', '2023-01-03 08:00'), ('v2.0.0', '2023-01-04 08:00')) x(tag, ts)
WHERE v.dag_name = 'dr_ops' AND v.version_tag = x.tag;
SQL
expect_ok "recarga de uma versão" \
    "DO \$\$ DECLARE v INT; BEGIN FOR v IN SELECT version_id FROM dag_engine.dag_versions WHERE dag_name = 'dr_ops' LOOP
         CALL dag_medallion.proc_upsert_change_cube(v); END LOOP; END \$\$"
expect_value "a recarga é idempotente e lê o deployed_at atual" \
    "v1.0.0:2023-01-02 08:00:00:1,v1.1.0:2023-01-03 08:00:00:2,v2.0.0:2023-01-04 08:00:00:3" \
    "SELECT string_agg(version_tag || ':' || deployed_at || ':' || day_of_week, ',' ORDER BY version_id)
     FROM dag_medallion.gold_change_cube WHERE dag_name = 'dr_ops'"
sql "DELETE FROM dag_medallion.gold_change_cube WHERE dag_name = 'dr_ops' AND version_tag = 'v1.0.0'" >/dev/null
expect_ok "sem argumento: carrega as versões que faltam (o que a carga do motor faz)" \
    "CALL dag_medallion.proc_upsert_change_cube()"
expect_value "a versão que faltava volta" "3" \
    "SELECT count(*) FROM dag_medallion.gold_change_cube WHERE dag_name = 'dr_ops'"

# ------------------------------------------------------------------------------
out=$(sql_script <<'SQL'
INSERT INTO dag_engine.dag_runs (dag_name, run_date, status, start_ts, end_ts, version_id)
SELECT 'dr_ops', x.d::DATE, x.st, x.s::TIMESTAMP, x.e::TIMESTAMP, v.version_id
FROM (VALUES ('R1', 'v1.0.0', '2023-01-01', 'SUCCESS', '2023-01-02 09:00', '2023-01-02 09:10'),
             ('R2', 'v1.1.0', '2023-01-02', 'FAILED',  '2023-01-03 09:00', '2023-01-03 09:05'),
             ('Rp', 'v1.1.0', '2023-01-20', 'SUCCESS', '2023-01-03 09:04', '2023-01-03 09:40'),
             ('R3', 'v1.1.0', '2023-01-03', 'SUCCESS', '2023-01-03 10:00', '2023-01-03 10:20'),
             ('R4', 'v2.0.0', '2023-01-04', 'SUCCESS', '2023-01-04 09:00', '2023-01-04 09:01'),
             ('R5', 'v2.0.0', '2023-01-05', 'SUCCESS', '2023-01-05 09:00', '2023-01-05 09:01'),
             ('R6', 'v2.0.0', '2023-01-06', 'SUCCESS', '2023-01-05 10:00', '2023-01-05 10:01'),
             ('R7', 'v2.0.0', '2023-01-07', 'FAILED',  '2023-01-05 11:00', '2023-01-05 11:05')) x(r, tag, d, st, s, e)
JOIN dag_engine.dag_versions v ON v.dag_name = 'dr_ops' AND v.version_tag = x.tag;
DO $$ DECLARE r INT; BEGIN
    FOR r IN SELECT run_id FROM dag_engine.dag_runs WHERE dag_name = 'dr_ops' LOOP
        CALL dag_medallion.proc_upsert_run_cube(r);
    END LOOP;
END $$;
INSERT INTO dag_engine.alert_log (alert_type, dag_name, task_name, payload, fired_at) VALUES
    ('HEALTH_DEGRADED', 'dr_ops',   'b', '{}', '2023-01-03 09:06'),
    ('SLA_BREACH',      'dr_ops',   'a', '{}', '2023-01-03 09:30'),
    ('HEALTH_DEGRADED', 'dr_other', 'x', '{}', '2023-01-03 09:10'),
    ('HEALTH_DEGRADED', 'dr_ops',   'b', '{}', '2023-01-05 12:00');
SQL
) || echo "falha ao montar o cenário: $out" >&2

section "Cubo de incidentes: carga no refresh global"
expect_ok "refresh global" "CALL dag_medallion.proc_refresh_global_telemetry()"
INC="SELECT string_agg(concat_ws(':', to_char(opened_at, 'MM-DD HH24:MI'), alert_type, task_name, COALESCE(version_tag, '-'), alerts_count,
                                 alert_types, COALESCE(to_char(recovered_at, 'MM-DD HH24:MI'), '-'),
                                 COALESCE(time_to_recover_ms::BIGINT::TEXT, '-'), is_open), ',' ORDER BY opened_at)"
expect_value "do primeiro alerta à primeira run saudável iniciada depois dele; alertas no meio entram no mesmo incidente" \
    "01-03 09:06:HEALTH_DEGRADED:b:v1.1.0:2:{HEALTH_DEGRADED,SLA_BREACH}:01-03 10:20:4440000:false,01-05 12:00:HEALTH_DEGRADED:b:v2.0.0:1:{HEALTH_DEGRADED}:-:-:true" \
    "$INC FROM dag_medallion.gold_incident_cube WHERE dag_name = 'dr_ops'"
expect_value "a run de recuperação é R3, não a que já rodava quando o alerta disparou" "2023-01-03" \
    "SELECT r.run_date FROM dag_medallion.gold_incident_cube c JOIN dag_engine.dag_runs r ON r.run_id = c.recovery_run_id
     WHERE c.dag_name = 'dr_ops'"
expect_value "cada DAG tem os seus incidentes; sem versão publicada até o alerta, sem versão" "01-03 09:10:HEALTH_DEGRADED:x:-:1:{HEALTH_DEGRADED}:-:-:true" \
    "$INC FROM dag_medallion.gold_incident_cube WHERE dag_name = 'dr_other'"
expect_value "dimensões de data" "2023-01-03:2:2023-01-01" \
    "SELECT opened_date || ':' || day_of_week || ':' || month FROM dag_medallion.gold_incident_cube
     WHERE dag_name = 'dr_ops' AND NOT is_open"

section "API: conduit.changes e conduit.incidents"
expect_value "por versão: primeira run bem-sucedida, lead time e falha nas N primeiras runs" \
    "v1.0.0:4200000:1:0:false,v1.1.0:6000000:3:1:true,v2.0.0:3660000:3:0:false" \
    "SELECT string_agg(concat_ws(':', version, lead_time_ms::BIGINT, first_runs, first_runs_failed, change_failed), ','
                       ORDER BY version_id)
     FROM conduit.changes('dr_ops')"
expect_value "com a família do orquestrador, dag_name em cada linha" "dr_ops:3|dr_orq:1" \
    "SELECT string_agg(dag_name || ':' || n, '|' ORDER BY dag_name)
     FROM (SELECT dag_name, count(*) n FROM conduit.changes('dr_orq') GROUP BY dag_name) x"
expect_value "incidentes do DAG" "2|1" \
    "SELECT count(*) || '|' || count(*) FILTER (WHERE is_open) FROM conduit.incidents('dr_ops')"
expect_value "incidentes com a família do orquestrador" "dr_ops" \
    "SELECT string_agg(DISTINCT dag_name, ',') FROM conduit.incidents('dr_orq')"
expect_error "changes: DAG inexistente" 'DAG "dr_nada" não encontrado' "SELECT * FROM conduit.changes('dr_nada')"
expect_error "incidents: DAG inexistente" 'DAG "dr_nada" não encontrado' "SELECT * FROM conduit.incidents('dr_nada')"

section "API: conduit.dora"
DORA="concat_ws(':', deployments, deploys_per_week, lead_time_median_ms::BIGINT, lead_time_avg_ms::BIGINT,
                changes_evaluated, changes_failed, change_failure_rate, failure_window_runs, incidents,
                incidents_recovered, incidents_open, COALESCE(time_to_restore_median_ms::BIGINT::TEXT, '-'),
                COALESCE(time_to_restore_avg_ms::BIGINT::TEXT, '-'))"
expect_value "frequência, lead time, taxa de falha por mudança e tempo de recuperação" \
    "3:3.00:4200000:4620000:3:1:33.33:3:2:1:1:4440000:4440000" \
    "SELECT $DORA FROM conduit.dora('dr_ops', $WIN)"
expect_value "N por GUC: com 4 runs, a 4ª run de v2.0.0 (falha) conta" "3:2:66.67:4" \
    "SET dag_engine.change_failure_runs = 4;
     SELECT concat_ws(':', changes_evaluated, changes_failed, change_failure_rate, failure_window_runs) FROM conduit.dora('dr_ops', $WIN)"
expect_value "janela menor: só o que caiu nela" "1:1.40:3660000:3660000:1:0:0.00:3:1:0:1:-:-" \
    "SELECT $DORA FROM conduit.dora('dr_ops', '2023-01-04', '2023-01-09')"
expect_value "com a família do orquestrador, uma linha por DAG" "dr_ops:3|dr_orq:0" \
    "SELECT string_agg(dag_name || ':' || deployments, '|' ORDER BY dag_name) FROM conduit.dora('dr_orq', $WIN)"
expect_true "sem janela: os últimos dag_engine.analytics_window_days dias até agora" \
    "SELECT to_ts = localtimestamp AND from_ts = localtimestamp - INTERVAL '30 days' AND deployments = 0
     FROM conduit.dora('dr_ops')"
expect_error "DAG inexistente" 'DAG "dr_nada" não encontrado' "SELECT * FROM conduit.dora('dr_nada')"
expect_error "janela invertida" "to_ts" "SELECT * FROM conduit.dora('dr_ops', '2023-01-09', '2023-01-02')"

section "conduit.diagnose"
expect_true "seção dora: as linhas de conduit.dora" \
    "SELECT d->'dora' = (SELECT jsonb_agg(to_jsonb(x)) FROM conduit.dora('dr_orq') x)
     FROM conduit.diagnose('dr_orq') d"
MD=$(value "SELECT conduit.diagnose('dr_ops', 'markdown')")
if grep -q '^## Métricas DORA$' <<<"$MD" \
   && grep -q '^| dag_name | deployments | deploys_per_week | lead_time_median_ms | changes_evaluated | changes_failed | change_failure_rate | incidents | incidents_open | time_to_restore_median_ms |$' <<<"$MD" \
   && grep -q '^| dr_ops | 0 | 0.00 |' <<<"$MD"; then
    pass "markdown: seção DORA com as colunas e a linha"
else fail "markdown: seção DORA com as colunas e a linha" "$MD"; fi

section "Carga incremental, clear_run e reset_dag"
LOADED="SELECT loaded_at FROM dag_medallion.gold_incident_cube WHERE dag_name = 'dr_ops' AND NOT is_open"
before=$(value "$LOADED")
out=$(sql_script <<'SQL'
INSERT INTO dag_engine.dag_runs (dag_name, run_date, status, start_ts, end_ts, version_id)
SELECT 'dr_ops', '2023-01-08', 'SUCCESS', '2023-01-05 13:00', '2023-01-05 13:30', version_id
FROM dag_engine.dag_versions WHERE dag_name = 'dr_ops' AND version_tag = 'v2.0.0';
DO $$ DECLARE r INT; BEGIN
    SELECT run_id INTO r FROM dag_engine.dag_runs WHERE dag_name = 'dr_ops' AND run_date = '2023-01-08';
    CALL dag_medallion.proc_upsert_run_cube(r);
END $$;
SQL
) || echo "falha ao inserir a run: $out" >&2
expect_ok "refresh global" "CALL dag_medallion.proc_refresh_global_telemetry()"
expect_value "o incidente aberto fecha na run saudável seguinte" "01-05 13:30:5400000:false" \
    "SELECT to_char(recovered_at, 'MM-DD HH24:MI') || ':' || time_to_recover_ms::BIGINT || ':' || is_open
     FROM dag_medallion.gold_incident_cube WHERE dag_name = 'dr_ops' AND opened_at = '2023-01-05 12:00'"
expect_value "o incidente já fechado não é recarregado" "$before" \
    "SELECT loaded_at FROM dag_medallion.gold_incident_cube WHERE dag_name = 'dr_ops' AND opened_at = '2023-01-03 09:06'"
expect_ok "clear_run da run de recuperação" "CALL conduit.clear_run('dr_ops', '2023-01-03')"
expect_value "o incidente passa a se recuperar na próxima run saudável" "01-04 09:01:86100000|01-05 13:30:5400000" \
    "SELECT string_agg(to_char(recovered_at, 'MM-DD HH24:MI') || ':' || time_to_recover_ms::BIGINT, '|' ORDER BY opened_at)
     FROM dag_medallion.gold_incident_cube WHERE dag_name = 'dr_ops'"
expect_value "clear_run não mexe no cubo de mudança" "3" \
    "SELECT count(*) FROM dag_medallion.gold_change_cube WHERE dag_name = 'dr_ops'"

section "Run de verdade"
expect_ok "run do orquestrador" "CALL conduit.run('dr_orq', '2023-02-01')"
expect_true "o deploy do orquestrador tem lead time até a primeira run bem-sucedida" \
    "SELECT lead_time_ms > 0 AND change_failed = FALSE FROM conduit.changes('dr_orq') WHERE dag_name = 'dr_orq'"

cleanup
expect_value "reset_dag apaga as mudanças e os incidentes do DAG" "0|0" \
    "SELECT (SELECT count(*) FROM dag_medallion.gold_change_cube WHERE dag_name LIKE 'dr\_%') || '|' ||
            (SELECT count(*) FROM dag_medallion.gold_incident_cube WHERE dag_name LIKE 'dr\_%')"
sql "DROP SCHEMA t_dr CASCADE" >/dev/null
finish
