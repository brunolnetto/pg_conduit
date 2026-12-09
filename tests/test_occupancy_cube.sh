#!/bin/bash
# ==============================================================================
# Modelagem analítica (#67, #94): cubo de ocupação (gold_occupancy_cube) e
# conduit.occupancy(dag, from_ts, to_ts, grain).
#
# Cenário montado direto nas transições, com horários fixos (2022-07-01, 10:00–10:06),
# para que as medidas sejam exatas:
#   oc_ops   run 1 (10:00–10:03:30): a rodando 10:00:30–10:02:30 (atravessa 3 minutos);
#                                    b depende de a: na fila 10:02:30–10:02:45, roda até 10:03
#            run 2 (10:01–10:01:40): a rodando 10:01:00–10:01:30 (sobreposta à run 1)
#            run 3 (10:04, RUNNING): c rodando desde 10:04 sem terminar; a falha às 10:04:10,
#                                    retry com atraso 10 s × 2 → na fila 10:04:30–10:04:40
#   oc_other x rodando 10:04:20–10:04:45 (o slot é do cluster, não do DAG)
#   oc_orq   dispara oc_ops (família do orquestrador)
# dag_engine.worker_slots = 2 durante o cenário.
# ==============================================================================
source "$(dirname "${BASH_SOURCE[0]}")/lib.sh"

DAGS=(oc_orq oc_ops oc_other)
cleanup() { reset_dags "${DAGS[@]}"; }
cleanup
set_db_guc()   { sql "DO \$\$ BEGIN EXECUTE format('ALTER DATABASE %I SET $1 = %L', current_database(), '$2'); END \$\$" >/dev/null; }
reset_db_guc() { sql "DO \$\$ BEGIN EXECUTE format('ALTER DATABASE %I RESET $1', current_database()); END \$\$" >/dev/null; }

T0="2022-07-01 10:00"
# minuto:segundos-task rodando:pico rodando:segundos-task na fila:pico na fila:tempo com fila:tempo sem slot
cube_of() {
    echo "SELECT string_agg(to_char(bucket_start, 'HH24:MI') || ':' || running_task_seconds::INT || ':' || running_peak
                         || ':' || queued_task_seconds::INT || ':' || queued_peak || ':' || queued_seconds::INT
                         || ':' || saturated_seconds::INT, ',' ORDER BY bucket_start)
          FROM dag_medallion.gold_occupancy_cube WHERE dag_name = '$1' AND bucket_start >= '$T0' AND bucket_start < '$T0'::TIMESTAMP + INTERVAL '1 hour'"
}

deploy "$(spec oc_ops '[{"task_name":"a","call_fn":"t.ok"},{"task_name":"b","call_fn":"t.ok","dependencies":["a"]},
    {"task_name":"c","call_fn":"t.ok"}]' '"allow_disconnected": true')"
deploy "$(spec oc_other '[{"task_name":"x","call_fn":"t.ok"}]')"
deploy "$(spec oc_orq '[{"task_name":"go","trigger":"oc_ops"}]')"

out=$(sql_script <<'SQL'
INSERT INTO dag_engine.dag_runs (dag_name, run_date, status, start_ts, end_ts) VALUES
    ('oc_ops',   '2022-07-01', 'SUCCESS', '2022-07-01 10:00:00', '2022-07-01 10:03:30'),
    ('oc_ops',   '2022-07-02', 'SUCCESS', '2022-07-01 10:01:00', '2022-07-01 10:01:40'),
    ('oc_ops',   '2022-07-03', 'RUNNING', '2022-07-01 10:04:00', NULL),
    ('oc_other', '2022-07-01', 'SUCCESS', '2022-07-01 10:04:20', '2022-07-01 10:04:45');
INSERT INTO dag_engine.task_instances (run_id, task_name, status, attempt, dependencies, retry_delay_seconds)
SELECT r.run_id, x.task, x.st, x.att, x.deps::VARCHAR(100)[], x.delay
FROM (VALUES ('oc_ops', '2022-07-01', 'a', 'SUCCESS', 1, '{}', 5), ('oc_ops', '2022-07-01', 'b', 'SUCCESS', 1, '{a}', 5),
             ('oc_ops', '2022-07-02', 'a', 'SUCCESS', 1, '{}', 5),
             ('oc_ops', '2022-07-03', 'a', 'SUCCESS', 2, '{}', 10), ('oc_ops', '2022-07-03', 'c', 'RUNNING', 1, '{}', 5),
             ('oc_other', '2022-07-01', 'x', 'SUCCESS', 1, '{}', 5)) x(dag, d, task, st, att, deps, delay)
JOIN dag_engine.dag_runs r ON r.dag_name = x.dag AND r.run_date = x.d::DATE;
-- as transições geradas pelos triggers (agora) dão lugar às do cenário
DELETE FROM dag_engine.state_transitions
WHERE run_id IN (SELECT run_id FROM dag_engine.dag_runs WHERE dag_name IN ('oc_ops', 'oc_other'));
INSERT INTO dag_engine.state_transitions (run_id, task_name, old_state, new_state, attempt, error_text, transition_ts)
SELECT r.run_id, x.task, x.o, x.n, x.att, x.err, ('2022-07-01 ' || x.t)::TIMESTAMP
FROM (VALUES
    (1,  'oc_ops', '2022-07-01', 'a', 'NONE',    'PENDING', 1, NULL, '10:00:00'),
    (2,  'oc_ops', '2022-07-01', 'b', 'NONE',    'PENDING', 1, NULL, '10:00:00'),
    (3,  'oc_ops', '2022-07-01', 'a', 'PENDING', 'RUNNING', 1, NULL, '10:00:30'),
    (4,  'oc_ops', '2022-07-02', 'a', 'NONE',    'PENDING', 1, NULL, '10:01:00'),
    (5,  'oc_ops', '2022-07-02', 'a', 'PENDING', 'RUNNING', 1, NULL, '10:01:00'),
    (6,  'oc_ops', '2022-07-02', 'a', 'RUNNING', 'SUCCESS', 1, NULL, '10:01:30'),
    (7,  'oc_ops', '2022-07-01', 'a', 'RUNNING', 'SUCCESS', 1, NULL, '10:02:30'),
    (8,  'oc_ops', '2022-07-01', 'b', 'PENDING', 'RUNNING', 1, NULL, '10:02:45'),
    (9,  'oc_ops', '2022-07-01', 'b', 'RUNNING', 'SUCCESS', 1, NULL, '10:03:00'),
    (10, 'oc_ops', '2022-07-03', 'a', 'NONE',    'PENDING', 1, NULL, '10:04:00'),
    (11, 'oc_ops', '2022-07-03', 'c', 'NONE',    'PENDING', 1, NULL, '10:04:00'),
    (12, 'oc_ops', '2022-07-03', 'a', 'PENDING', 'RUNNING', 1, NULL, '10:04:00'),
    (13, 'oc_ops', '2022-07-03', 'c', 'PENDING', 'RUNNING', 1, NULL, '10:04:00'),
    (14, 'oc_ops', '2022-07-03', 'a', 'RUNNING', 'PENDING', 1, 'falha transitória', '10:04:10'),
    (15, 'oc_other', '2022-07-01', 'x', 'NONE',    'PENDING', 1, NULL, '10:04:20'),
    (16, 'oc_other', '2022-07-01', 'x', 'PENDING', 'RUNNING', 1, NULL, '10:04:20'),
    (17, 'oc_ops', '2022-07-03', 'a', 'PENDING', 'RUNNING', 2, NULL, '10:04:40'),
    (18, 'oc_other', '2022-07-01', 'x', 'RUNNING', 'SUCCESS', 1, NULL, '10:04:45'),
    (19, 'oc_ops', '2022-07-03', 'a', 'RUNNING', 'SUCCESS', 2, NULL, '10:04:50')
) x(seq, dag, d, task, o, n, att, err, t)
JOIN dag_engine.dag_runs r ON r.dag_name = x.dag AND r.run_date = x.d::DATE
ORDER BY x.seq;
SQL
) || echo "falha ao montar o cenário: $out" >&2

set_db_guc dag_engine.worker_slots 2

# ------------------------------------------------------------------------------
section "Gold: gold_occupancy_cube (janela 10:00–10:06)"
expect_ok "carga da janela" "CALL dag_medallion.proc_upsert_occupancy_cube('$T0', '2022-07-01 10:06')"
expect_value "um intervalo por minuto com atividade; a task que atravessa minutos conta em cada um" \
    "10:00:30:1:30:1:30:0,10:01:90:2:0:0:0:0,10:02:45:1:15:1:15:0,10:04:80:2:10:1:10:10,10:05:60:1:0:0:0:0" \
    "$(cube_of oc_ops)"
expect_value "runs sobrepostas: o pico soma as duas" "2" \
    "SELECT running_peak FROM dag_medallion.gold_occupancy_cube WHERE dag_name = 'oc_ops' AND bucket_start = '2022-07-01 10:01'"
expect_value "na fila só depois que a dependência termina, e o retry só depois do atraso" "15|10" \
    "SELECT string_agg(queued_task_seconds::INT::TEXT, '|' ORDER BY bucket_start) FROM dag_medallion.gold_occupancy_cube
     WHERE dag_name = 'oc_ops' AND bucket_start IN ('2022-07-01 10:02', '2022-07-01 10:04')"
expect_value "task ainda RUNNING conta até o fim da janela" "60" \
    "SELECT running_task_seconds::INT FROM dag_medallion.gold_occupancy_cube WHERE dag_name = 'oc_ops' AND bucket_start = '2022-07-01 10:05'"
expect_value "sem slot livre: a fila conta só enquanto o cluster ocupa todos os slots" "10" \
    "SELECT saturated_seconds::INT FROM dag_medallion.gold_occupancy_cube WHERE dag_name = 'oc_ops' AND bucket_start = '2022-07-01 10:04'"
expect_value "ocupação dos workers sobre os slots do momento da carga" "2|75.00" \
    "SELECT worker_slots || '|' || occupancy_pct FROM dag_medallion.gold_occupancy_cube
     WHERE dag_name = 'oc_ops' AND bucket_start = '2022-07-01 10:01'"
expect_value "cada DAG tem as suas linhas" "10:04:25:1:0:0:0:0" "$(cube_of oc_other)"
expect_value "intervalo sem atividade não é gravado" "0" \
    "SELECT count(*) FROM dag_medallion.gold_occupancy_cube WHERE bucket_start = '2022-07-01 10:03'"
expect_ok "carga da janela reexecutada" "CALL dag_medallion.proc_upsert_occupancy_cube('$T0', '2022-07-01 10:06')"
expect_value "é idempotente" "10:00:30:1:30:1:30:0,10:01:90:2:0:0:0:0,10:02:45:1:15:1:15:0,10:04:80:2:10:1:10:10,10:05:60:1:0:0:0:0" \
    "$(cube_of oc_ops)"
expect_error "janela sem fim" "fim posterior ao início" \
    "CALL dag_medallion.proc_upsert_occupancy_cube('$T0', NULL)"

# ------------------------------------------------------------------------------
section "API: conduit.occupancy"
expect_value "por minuto, intervalo sem atividade com zero" \
    "10:00:0.500:1:25.00,10:01:1.500:2:75.00,10:02:0.750:1:37.50,10:03:0.000:0:0.00,10:04:1.333:2:66.67,10:05:1.000:1:50.00" \
    "SELECT string_agg(to_char(bucket_start, 'HH24:MI') || ':' || running_avg || ':' || running_peak || ':' || occupancy_pct, ','
                       ORDER BY bucket_start)
     FROM conduit.occupancy('oc_ops', '$T0', '2022-07-01 10:06') WHERE dag_name = 'oc_ops'"
expect_value "fila: média, pico e tempo; tempo sem slot livre" "10:00:0.500:1:30:0,10:02:0.250:1:15:0,10:04:0.167:1:10:10" \
    "SELECT string_agg(to_char(bucket_start, 'HH24:MI') || ':' || queued_avg || ':' || queued_peak || ':'
                       || queued_seconds::INT || ':' || saturated_seconds::INT, ',' ORDER BY bucket_start)
     FROM conduit.occupancy('oc_ops', '$T0', '2022-07-01 10:06') WHERE dag_name = 'oc_ops' AND queued_peak > 0"
expect_value "grão de 5 minutos: média sobre o intervalo, pico máximo, tempos somados" \
    "10:00-10:05:0.817:2:55:10,10:05-10:10:0.200:1:0:0" \
    "SELECT string_agg(to_char(bucket_start, 'HH24:MI') || '-' || to_char(bucket_end, 'HH24:MI') || ':' || running_avg || ':'
                       || running_peak || ':' || queued_seconds::INT || ':' || saturated_seconds::INT, ',' ORDER BY bucket_start)
     FROM conduit.occupancy('oc_ops', '$T0', '2022-07-01 10:10', '5 minutes')"
expect_value "com a família do orquestrador, dag_name em cada linha" "oc_ops:6:2|oc_orq:6:0" \
    "SELECT string_agg(dag_name || ':' || n || ':' || p, '|' ORDER BY dag_name)
     FROM (SELECT dag_name, count(*) n, max(running_peak) p
           FROM conduit.occupancy('oc_orq', '$T0', '2022-07-01 10:06') GROUP BY dag_name) x"
expect_error "DAG inexistente" 'DAG "oc_nada" não encontrado' \
    "SELECT * FROM conduit.occupancy('oc_nada', '$T0', '2022-07-01 10:06')"
expect_error "grão menor que 1 minuto" "grain" \
    "SELECT * FROM conduit.occupancy('oc_ops', '$T0', '2022-07-01 10:06', '30 seconds')"
expect_error "grão em meses" "grain" \
    "SELECT * FROM conduit.occupancy('oc_ops', '$T0', '2022-07-01 10:06', '1 month')"
expect_error "fim antes do início" "to_ts" \
    "SELECT * FROM conduit.occupancy('oc_ops', '2022-07-01 10:06', '$T0')"

# ------------------------------------------------------------------------------
section "Carga incremental e clear_run"
sql "UPDATE dag_engine.dag_runs SET status = 'SUCCESS', end_ts = '2022-07-01 10:06'
     WHERE dag_name = 'oc_ops' AND run_date = '2022-07-03'" >/dev/null
sql "DELETE FROM dag_medallion.gold_occupancy_cube WHERE dag_name IN ('oc_ops', 'oc_other');
     INSERT INTO dag_medallion.gold_occupancy_watermark (loaded_until) VALUES ('$T0')
     ON CONFLICT (id) DO UPDATE SET loaded_until = EXCLUDED.loaded_until" >/dev/null
expect_ok "clear_run de uma run sobreposta" "CALL conduit.clear_run('oc_ops', '2022-07-02')"
expect_value "clear_run carrega os intervalos fechados antes de limpar, e a ocupação passada fica" \
    "10:00:30:1:30:1:30:0,10:01:90:2:0:0:0:0,10:02:45:1:15:1:15:0,10:04:80:2:10:1:10:10,10:05:60:1:0:0:0:0" \
    "$(cube_of oc_ops)"
expect_true "a marca d'água avança até o último minuto fechado" \
    "SELECT loaded_until BETWEEN date_trunc('minute', clock_timestamp()) - INTERVAL '2 minutes' AND clock_timestamp()
     FROM dag_medallion.gold_occupancy_watermark"
sql "DELETE FROM dag_medallion.gold_occupancy_cube WHERE dag_name = 'oc_ops' AND bucket_start = '$T0'" >/dev/null
expect_ok "refresh global" "CALL dag_medallion.proc_refresh_global_telemetry()"
expect_value "o refresh global carrega só os intervalos novos" "4" \
    "SELECT count(*) FROM dag_medallion.gold_occupancy_cube WHERE dag_name = 'oc_ops' AND bucket_start >= '$T0'
       AND bucket_start < '2022-07-02'"
expect_ok "reprocessar a janela" "CALL dag_medallion.proc_upsert_occupancy_cube('$T0', '2022-07-01 10:06')"
expect_value "o reprocessamento lê só as transições que restam (a run limpa sai)" "10:00:30:1|10:01:60:1" \
    "SELECT string_agg(to_char(bucket_start, 'HH24:MI') || ':' || running_task_seconds::INT || ':' || running_peak, '|' ORDER BY bucket_start)
     FROM dag_medallion.gold_occupancy_cube WHERE dag_name = 'oc_ops' AND bucket_start < '2022-07-01 10:02' AND bucket_start >= '$T0'"
expect_ok "reset_dag" "CALL conduit.reset_dag('oc_other')"
expect_value "reset_dag apaga a ocupação do DAG" "0" \
    "SELECT count(*) FROM dag_medallion.gold_occupancy_cube WHERE dag_name = 'oc_other'"
reset_db_guc dag_engine.worker_slots

# ------------------------------------------------------------------------------
section "Run de verdade"
expect_ok "run" "CALL conduit.run('oc_ops', '2022-07-10')"
RUN_WIN="(SELECT date_trunc('minute', start_ts) AS f, date_trunc('minute', end_ts) + INTERVAL '1 minute' AS t
          FROM dag_engine.dag_runs WHERE dag_name = 'oc_ops' AND run_date = '2022-07-10')"
expect_ok "carga da janela da run" \
    "DO \$\$ DECLARE w RECORD; BEGIN SELECT * INTO w FROM $RUN_WIN x;
         CALL dag_medallion.proc_upsert_occupancy_cube(w.f, w.t); END \$\$"
expect_true "as tasks da run aparecem rodando" \
    "SELECT sum(c.running_task_seconds) > 0 AND max(c.running_peak) >= 1
     FROM dag_medallion.gold_occupancy_cube c, $RUN_WIN w
     WHERE c.dag_name = 'oc_ops' AND c.bucket_start >= w.f AND c.bucket_start < w.t"

# #110: sem dag_engine.worker_slots a capacidade é desconhecida; o motor não a inventa
# a partir de max_connections (a ocupação sairia sempre baixa e nunca haveria saturação)
expect_true "sem worker_slots: slots, ocupação e saturação ficam NULL no cubo" \
    "SELECT bool_and(c.worker_slots IS NULL AND c.occupancy_pct IS NULL AND c.saturated_seconds IS NULL)
     FROM dag_medallion.gold_occupancy_cube c, $RUN_WIN w
     WHERE c.dag_name = 'oc_ops' AND c.bucket_start >= w.f AND c.bucket_start < w.t"
expect_true "sem worker_slots: conduit.occupancy dá ocupação e saturação NULL e mantém as medidas absolutas" \
    "SELECT bool_and(o.worker_slots IS NULL AND o.occupancy_pct IS NULL AND o.saturated_seconds IS NULL)
            AND count(*) > 0 AND bool_and(o.queued_seconds IS NOT NULL)
     FROM $RUN_WIN w, conduit.occupancy('oc_ops', w.f, w.t) o WHERE o.running_peak > 0"
expect_match "o diagnóstico em Markdown sugere configurar dag_engine.worker_slots" "dag_engine\.worker_slots" \
    "SELECT conduit.diagnose('oc_ops', 'markdown')"
expect_true "as linhas carregadas antes com slots configurados continuam com eles" \
    "SELECT count(*) > 0 AND bool_and(worker_slots = 2) FROM dag_medallion.gold_occupancy_cube
     WHERE dag_name = 'oc_ops' AND bucket_start >= '$T0' AND bucket_start < '2022-07-01 10:06'"

cleanup
finish
