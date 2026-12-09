#!/bin/bash
# ==============================================================================
# Leituras numa réplica com o estado transitório UNLOGGED (#138, follow-up da #133)
# ==============================================================================
# Uma réplica não lê tabela UNLOGGED, e o PostgreSQL recusa já no planejamento a consulta
# que a cita ("cannot access temporary or unlogged relations during recovery"), mesmo com
# um filtro constante. conduit.runs, report, anomalies e run_profile liam task_instances
# (direto ou por dag_engine.v_task_health). Agora leem dag_engine.fn_task_instances, que
# no primário devolve as linhas de task_instances (resultado idêntico ao de antes) e numa
# réplica com o estado UNLOGGED devolve a tentativa final de cada task das runs já
# carregadas na fato (dag_medallion.fato_task_exec): a run em andamento, ou terminada à
# espera da carga, fica de fora. As quatro avisam por NOTICE, e conduit.diagnose as lista
# em node.partial_sections. concurrency e audit_trail leem as transições vivas, que não
# têm cópia durável: seguem indisponíveis na réplica (cobertas por ci/topologies/replica.sh).
#
# A réplica é simulada por dag_engine.test_as_replica (a escolha da fonte); o erro do
# planejador só existe num hot standby de verdade, coberto por ci/topologies/replica.sh.
#
# Cenário: ru_main (a → b), 2 runs carregadas (2024-03-01 e 02) e, numa transação
# desfeita, uma run em andamento (2024-03-03: a em SUCCESS com 1 s, b RUNNING), fora da fato.
# ==============================================================================
source "$(dirname "${BASH_SOURCE[0]}")/lib.sh"

DAGS=(ru_main)
cleanup() {
    sql "CALL conduit.set_unlogged_state(false)" >/dev/null 2>&1
    sql "DELETE FROM dag_engine.state_storage" >/dev/null 2>&1
    reset_dags "${DAGS[@]}"
}
cleanup

deploy "$(spec ru_main '[{"task_name":"a","call_fn":"t.ok"},
                         {"task_name":"b","call_fn":"t.ok","dependencies":["a"]}]')"
for d in 2024-03-01 2024-03-02; do sql "CALL conduit.run('ru_main', '$d')" >/dev/null 2>&1; done
expect_value "cenário: 2 runs de ru_main carregadas na fato" "2" \
    "SELECT count(DISTINCT run_id) FROM dag_medallion.fato_task_exec WHERE dag_name = 'ru_main'"

OPEN_RUN="
INSERT INTO dag_engine.dag_runs (dag_name, run_date, status, start_ts, version_id, run_type)
SELECT 'ru_main', '2024-03-03', 'RUNNING', clock_timestamp() - INTERVAL '2 seconds', v.version_id, 'INCREMENTAL'
FROM dag_engine.dag_versions v WHERE v.dag_name = 'ru_main' AND v.is_active;
INSERT INTO dag_engine.task_instances (run_id, task_name, status, attempt, start_ts, end_ts, duration_ms, dependencies)
SELECT r.run_id, x.task, x.st, 1, clock_timestamp() - INTERVAL '2 seconds', x.fim, x.ms, x.deps::VARCHAR(100)[]
FROM dag_engine.dag_runs r,
     (VALUES ('a', 'SUCCESS', clock_timestamp() - INTERVAL '1 second', 1000, '{}'),
             ('b', 'RUNNING', NULL, NULL, '{a}')) x(task, st, fim, ms, deps)
WHERE r.dag_name = 'ru_main' AND r.run_date = '2024-03-03';"

# Numa transação desfeita: a run aberta, o resultado no primário (tabela temporária) e,
# depois do modo pedido (réplica ou não), as leituras e os NOTICEs
probe() {  # probe <SET LOCAL ... ou vazio>
    sql_script <<SQL
\pset tuples_only on
\pset format unaligned
BEGIN;
$OPEN_RUN
-- run_profile de uma run carregada: tudo menos a anomalia, cujo z-score na réplica sai só
-- das runs carregadas (com durações de milissegundos, o arredondamento de média e desvio
-- em v_task_health pode virar o sinal)
CREATE TEMP TABLE prim ON COMMIT DROP AS
SELECT 'rp02' AS k, (SELECT array_agg(ROW(x.dag_name, x.task_name, x.status, x.attempt, x.start_offset_ms, x.queue_wait_ms, x.duration_ms, x.rows_processed, x.sla_status)::TEXT ORDER BY x.task_name) FROM conduit.run_profile('ru_main', '2024-03-02') x) AS v
UNION ALL
SELECT 'runs', (SELECT array_agg(x::TEXT ORDER BY x.run_id) FROM conduit.runs x
                WHERE x.dag_name = 'ru_main' AND x.run_date < '2024-03-03');
$1
SELECT 'runs:' || string_agg(x.run_date || '=' || x.status || ':' || x.tasks_total || '/' || x.tasks_succeeded || '/'
                             || x.tasks_pending, ',' ORDER BY x.run_date)
       || '|fechadas_iguais:' || ((SELECT array_agg(y::TEXT ORDER BY y.run_id) FROM conduit.runs y
                                   WHERE y.dag_name = 'ru_main' AND y.run_date < '2024-03-03')
                                  = (SELECT v FROM prim WHERE k = 'runs'))
FROM conduit.runs x WHERE x.dag_name = 'ru_main';
SELECT 'runs2:' || count(*) FROM conduit.runs x WHERE x.dag_name = 'ru_main';
SELECT 'rep:' || run_status || '|' || (anomaly_detail IS NOT NULL) FROM conduit.report('ru_main');
SELECT 'anom03:' || count(*) FROM conduit.anomalies('ru_main') WHERE run_date = '2024-03-03' AND kind = 'duration';
SELECT 'rp:' || count(*) FROM conduit.run_profile('ru_main');
SELECT 'rp02_igual:' || ((SELECT array_agg(ROW(x.dag_name, x.task_name, x.status, x.attempt, x.start_offset_ms, x.queue_wait_ms, x.duration_ms, x.rows_processed, x.sla_status)::TEXT ORDER BY x.task_name) FROM conduit.run_profile('ru_main', '2024-03-02') x)
                         = (SELECT v FROM prim WHERE k = 'rp02'));
SELECT 'rp02_dif: primário ' || p.v::TEXT || ' / agora ' || a.v::TEXT
FROM prim p, (SELECT array_agg(ROW(x.dag_name, x.task_name, x.status, x.attempt, x.start_offset_ms, x.queue_wait_ms, x.duration_ms, x.rows_processed, x.sla_status)::TEXT ORDER BY x.task_name) v FROM conduit.run_profile('ru_main', '2024-03-02') x) a
WHERE p.k = 'rp02' AND p.v IS DISTINCT FROM a.v;
SELECT 'parcial:' || (d#>>'{node,partial_sections}') || '|indisponivel:' || (d#>>'{node,unavailable_sections}')
FROM conduit.diagnose('ru_main') d;
SELECT 'md:' || (length(m) - length(replace(m, 'parcial nesta réplica', ''))) / length('parcial nesta réplica')
FROM conduit.diagnose('ru_main', 'markdown') m;
ROLLBACK;
SQL
}
# expect_value_tx <nome> <esperado> <sql de várias instruções, com BEGIN ... ROLLBACK>: o
# SQL vai pela entrada padrão, numa sessão (psql -c com várias instruções mostra só o
# último resultado até o PG 14)
expect_value_tx() {
    local got
    got=$($PSQL -X -q -At -v ON_ERROR_STOP=1 2>&1 <<<"$3")
    if [[ "$got" == "$2" ]]; then pass "$1"
    else fail "$1" "esperado: $2"$'\n'"obtido:   $got"; fi
}
R="SET LOCAL dag_engine.test_as_replica = on;"
notice_re() { echo "NOTICE: +conduit\.$1: réplica com o estado transitório UNLOGGED"; }
has()  { grep -qE -- "$2" <<<"$OUT" && pass "$1" || fail "$1" "$OUT"; }
hasnt() { grep -qE -- "$2" <<<"$OUT" && fail "$1" "$OUT" || pass "$1"; }

# Resultado completo (estado vivo legível): a run em andamento conta em todas
full_checks() {  # full_checks <rótulo>
    has "$1: conduit.runs conta as tasks da run em andamento" \
        "^runs:2024-03-01=SUCCESS:2/2/0,2024-03-02=SUCCESS:2/2/0,2024-03-03=RUNNING:2/1/1\|fechadas_iguais:true$"
    has "$1: report da run em andamento, com a anomalia de a (1 s)" "^rep:RUNNING\|true$"
    has "$1: anomalies inclui a run em andamento" "^anom03:1$"
    has "$1: run_profile da última run (em andamento)" "^rp:2$"
    has "$1: run_profile de uma run carregada" "^rp02_igual:true$"
    has "$1: diagnose sem seção parcial" '^parcial:\[\]\|indisponivel:\[\]$'
    has "$1: o Markdown não marca seção parcial" "^md:0$"
    hasnt "$1: sem NOTICE de resultado parcial" "NOTICE: .*réplica com o estado transitório UNLOGGED"
}

# ------------------------------------------------------------------------------
section "Estado LOGGED (padrão): a réplica lê task_instances"
OUT=$(probe "$R")
full_checks "réplica LOGGED"

# ------------------------------------------------------------------------------
section "Estado UNLOGGED no primário: nada muda"
expect_match "conduit.set_unlogged_state(true)" "estado transitório UNLOGGED" "CALL conduit.set_unlogged_state(true)"
OUT=$(probe "")
full_checks "primário UNLOGGED"

# ------------------------------------------------------------------------------
section "Estado UNLOGGED numa réplica: só as runs carregadas na fato, com aviso"
OUT=$(probe "$R")
has "réplica UNLOGGED: conduit.runs traz todas as runs; as contagens só das carregadas (iguais às do primário)" \
    "^runs:2024-03-01=SUCCESS:2/2/0,2024-03-02=SUCCESS:2/2/0,2024-03-03=RUNNING:0/0/0\|fechadas_iguais:true$"
n=$(grep -cE "$(notice_re runs)" <<<"$OUT")
[[ "$n" == 2 ]] && pass "réplica UNLOGGED: conduit.runs avisa uma vez por consulta (2 consultas de várias linhas, 2 NOTICEs)" \
    || fail "réplica UNLOGGED: conduit.runs avisa uma vez por consulta (2 consultas de várias linhas, 2 NOTICEs)" "obtido: $n"$'\n'"$OUT"
has "réplica UNLOGGED: report da última run, sem a run em andamento nas anomalias" "^rep:RUNNING\|false$"
has "réplica UNLOGGED: anomalies sem a run em andamento" "^anom03:0$"
has "réplica UNLOGGED: run_profile da run em andamento vazio, sem erro" "^rp:0$"
grep -q "^rp02_igual:true$" <<<"$OUT" && pass "réplica UNLOGGED: run_profile de uma run carregada igual ao do primário (exceto a anomalia)" \
    || fail "réplica UNLOGGED: run_profile de uma run carregada igual ao do primário (exceto a anomalia)" "$(grep "^rp02" <<<"$OUT")"
for f in report anomalies run_profile; do
    has "réplica UNLOGGED: NOTICE de conduit.$f" "$(notice_re "$f")"
done
has "réplica UNLOGGED: diagnose lista as quatro seções em node.partial_sections" \
    '^parcial:\["report", "run_profile", "task_performance", "anomalies"\]\|indisponivel:\[\]$'
has "réplica UNLOGGED: o Markdown marca as quatro seções como parciais" "^md:4$"

expect_value_tx "réplica UNLOGGED: anomalies igual à do primário sem a run em andamento" "t" \
    "CREATE TEMP TABLE an AS SELECT array_agg(x::TEXT ORDER BY x::TEXT) a FROM conduit.anomalies('ru_main') x;
     BEGIN; $OPEN_RUN
     SET LOCAL dag_engine.test_as_replica = on; SET LOCAL client_min_messages = warning;
     SELECT a IS NOT DISTINCT FROM (SELECT array_agg(x::TEXT ORDER BY x::TEXT) FROM conduit.anomalies('ru_main') x) FROM an;
     ROLLBACK;"
expect_value "réplica UNLOGGED: fn_task_instances devolve a tentativa final de cada task das runs carregadas" "4|0" \
    "SET dag_engine.test_as_replica = on;
     SELECT count(*) || '|' || count(*) FILTER (WHERE (t.run_id, t.task_name, t.status, t.attempt, t.duration_ms)
                                          NOT IN (SELECT f.run_id, f.task_name, f.final_status, f.attempt, f.duration_ms
                                                  FROM dag_medallion.fato_task_exec f WHERE f.is_final_attempt))
     FROM dag_engine.fn_task_instances() t
     JOIN dag_engine.dag_runs r ON r.run_id = t.run_id WHERE r.dag_name = 'ru_main'"

# ------------------------------------------------------------------------------
section "No primário, o resultado é o de antes"
# As consultas antigas de conduit.runs e de v_task_health, sobre task_instances
OLD_RUNS="SELECT r.run_id, r.dag_name, r.run_date, r.run_type, r.status, v.version_tag AS version,
    r.start_ts AS started_at, r.end_ts AS finished_at,
    ROUND(EXTRACT(EPOCH FROM (r.end_ts - r.start_ts)) * 1000)::BIGINT AS duration_ms,
    COUNT(ti.instance_id) AS tasks_total,
    COUNT(*) FILTER (WHERE ti.status = 'SUCCESS') AS tasks_succeeded,
    COUNT(*) FILTER (WHERE ti.status IN ('FAILED', 'UPSTREAM_FAILED')) AS tasks_failed,
    COUNT(*) FILTER (WHERE ti.status IN ('PENDING', 'RUNNING')) AS tasks_pending,
    (array_agg(ti.task_name || ': ' || ti.error_text ORDER BY ti.end_ts) FILTER (WHERE ti.status = 'FAILED'))[1] AS first_error,
    r.parent_run_id, r.trigger_source
FROM dag_engine.dag_runs r
LEFT JOIN dag_engine.dag_versions v ON v.version_id = r.version_id
LEFT JOIN dag_engine.task_instances ti ON ti.run_id = r.run_id
GROUP BY r.run_id, v.version_tag"
OLD_HEALTH="WITH stats AS (
    SELECT ti.task_name, ti.run_id, ti.duration_ms, dr.dag_name,
        ROUND(AVG(ti.duration_ms) OVER (PARTITION BY dr.dag_name, ti.task_name), 2) AS media_ms,
        ROUND(STDDEV(ti.duration_ms) OVER (PARTITION BY dr.dag_name, ti.task_name), 2) AS stddev_ms
    FROM dag_engine.task_instances ti JOIN dag_engine.dag_runs dr ON dr.run_id = ti.run_id
    WHERE ti.status = 'SUCCESS'),
scored AS (SELECT *, ROUND((duration_ms - media_ms) / NULLIF(stddev_ms, 0), 2) AS z_score FROM stats)
SELECT task_name, run_id, duration_ms, media_ms, stddev_ms, z_score,
    CASE WHEN z_score > 2.0 THEN '🔴 ANOMALIA ESTATISTICA (Lento)'
         WHEN z_score > 1.0 THEN '🟡 DEGRADACAO LENTA'
         ELSE '🟢 OK / DENTRO DO NORMAL' END AS health_flag,
    dag_name
FROM scored"
expect_value_tx "conduit.runs (todas as runs, com a em andamento) igual à consulta antiga" "true|true" \
    "BEGIN; $OPEN_RUN
     SELECT ((SELECT array_agg(x::TEXT ORDER BY x::TEXT) FROM conduit.runs x)
             = (SELECT array_agg(x::TEXT ORDER BY x::TEXT) FROM ($OLD_RUNS) x)) || '|'
            || ((SELECT count(*) FROM conduit.runs) > 2);
     ROLLBACK;"
expect_value_tx "dag_engine.v_task_health igual à consulta antiga" "true|true" \
    "BEGIN; $OPEN_RUN
     SELECT ((SELECT array_agg(x::TEXT ORDER BY x::TEXT) FROM dag_engine.v_task_health x)
             = (SELECT array_agg(x::TEXT ORDER BY x::TEXT) FROM ($OLD_HEALTH) x)) || '|'
            || ((SELECT count(*) FROM dag_engine.v_task_health) > 4);
     ROLLBACK;"
expect_value "fn_task_instances: as linhas de task_instances (todas e as de uma run)" "true|true" \
    "SELECT ((SELECT array_agg(x::TEXT ORDER BY x.instance_id) FROM dag_engine.fn_task_instances() x)
             = (SELECT array_agg((ti.instance_id, ti.run_id, ti.task_name, ti.status, ti.attempt, ti.start_ts, ti.end_ts,
                                  ti.duration_ms, ti.rows_processed, ti.error_text)::TEXT ORDER BY ti.instance_id)
                FROM dag_engine.task_instances ti)) || '|'
            || ((SELECT array_agg(x::TEXT ORDER BY x.instance_id) FROM dag_engine.dag_runs r,
                        dag_engine.fn_task_instances(r.run_id) x WHERE r.dag_name = 'ru_main')
                = (SELECT array_agg((ti.instance_id, ti.run_id, ti.task_name, ti.status, ti.attempt, ti.start_ts, ti.end_ts,
                                     ti.duration_ms, ti.rows_processed, ti.error_text)::TEXT ORDER BY ti.instance_id)
                   FROM dag_engine.task_instances ti JOIN dag_engine.dag_runs r USING (run_id) WHERE r.dag_name = 'ru_main'))"

# ------------------------------------------------------------------------------
section "As consultas não citam task_instances"
# O erro da réplica vem do planejamento: o texto da consulta não pode citar a tabela
# UNLOGGED. A escolha da fonte fica dentro de dag_engine.fn_task_instances (plpgsql: só o
# ramo executado é planejado).
expect_value "conduit.runs, v_task_health, vw_anomaly_feed, rpt_oncall_handoff e rpt_historical_incidents" \
    "false|false|false|false|false" \
    "SELECT string_agg((pg_get_viewdef(v::regclass) ~ '\\mtask_instances')::TEXT, '|' ORDER BY o)
     FROM unnest(ARRAY['conduit.runs', 'dag_engine.v_task_health', 'dag_semantic.vw_anomaly_feed',
                       'dag_semantic.rpt_oncall_handoff', 'dag_semantic.rpt_historical_incidents']) WITH ORDINALITY u(v, o)"
expect_value "run_profile, report e anomalies" "false|false|false" \
    "SELECT string_agg((p.prosrc ~ '\\mtask_instances')::TEXT, '|' ORDER BY p.proname DESC)
     FROM pg_proc p WHERE p.pronamespace = 'conduit'::regnamespace AND p.proname IN ('run_profile', 'report', 'anomalies')"

cleanup
finish
