#!/bin/bash
# ==============================================================================
# Modelagem analítica, parte 2 (#91, #67): cubo de run (gold_run_cube, snapshot
# acumulativo, uma linha por run), dag_runs.trigger_source e conduit.run_facts.
#
#   rc_dag   : a → (b, c) → d, com durações controladas no fato (paralelismo e caminho crítico)
#   rc_chunk : uma task com chunk_config (wall de task_performance)
#   rc_retry : rc_flaky (falha 2x, sucede na 3ª)
#   rc_fail  : rc_bad falha em 2023-03-02, rc_after vira UPSTREAM_FAILED
#   rc_orq   : dispara rc_kid (origem orchestrator, família em conduit.run_facts)
#   rc_bf    : catchup (BACKFILL também carrega o cubo, origem catchup)
#   rc_cr    : o caminho do job do pg_cron (dag_engine.proc_scheduled_run)
#
# A gravação de trigger_source pelo job do pg_cron, por conduit.recover_runs e pelo
# trigger remoto também é verificada em test_cron.sh, test_failover_recovery.sh e
# test_remote_trigger.sh.
# ==============================================================================
source "$(dirname "${BASH_SOURCE[0]}")/lib.sh"

DAGS=(rc_dag rc_chunk rc_retry rc_fail rc_orq rc_kid rc_bf rc_cr)
cleanup() {
    reset_dags "${DAGS[@]}"
    sql "DELETE FROM t.attempts WHERE task = 'flaky' AND run_date BETWEEN '2023-03-01' AND '2023-03-31'" >/dev/null
}
cleanup
run_of() { echo "(SELECT run_id FROM dag_engine.dag_runs WHERE dag_name = '$1' AND run_date = '$2')"; }
source_of() { echo "SELECT COALESCE(trigger_source, '<null>') FROM dag_engine.dag_runs WHERE dag_name = '$1' AND run_date = '$2'"; }

deploy "$(spec rc_dag '[{"task_name":"a","call_fn":"t.sleep","call_args":["$1",0.1]},
    {"task_name":"b","call_fn":"t.sleep","call_args":["$1",0.25],"dependencies":["a"]},
    {"task_name":"c","call_fn":"t.sleep","call_args":["$1",0.15],"dependencies":["a"]},
    {"task_name":"d","call_fn":"t.ok","dependencies":["b","c"]}]')"
deploy "$(spec rc_chunk '[{"task_name":"rc_c","call_fn":"t.with_filter","call_args":["$1","$chunk_filter"],
    "chunk_config":{"column":"id","method":"hash","buckets":2}}]')"
deploy "$(spec rc_retry '[{"task_name":"rc_flaky","call_fn":"t.flaky","call_args":["$1",2],"max_retries":2,"retry_delay_seconds":0}]')"
deploy "$(spec rc_fail '[{"task_name":"rc_bad","call_fn":"t.fail_on","call_args":["$1",{"literal":"2023-03-02"}]},
    {"task_name":"rc_after","call_fn":"t.ok","dependencies":["rc_bad"]}]')"
deploy "$(spec rc_kid '[{"task_name":"k1","call_fn":"t.ok"}]')"
deploy "$(spec rc_orq '[{"task_name":"go","trigger":"rc_kid"}]')"
deploy "$(spec rc_bf '[{"task_name":"rc_b","call_fn":"t.ok"}]')"
deploy "$(spec rc_cr '[{"task_name":"rc_cr_a","call_fn":"t.ok"}]')"

# ------------------------------------------------------------------------------
section "OLTP: dag_runs.trigger_source em cada ponto de entrada"
expect_ok "conduit.run" "CALL conduit.run('rc_dag', '2023-03-01')"
expect_value "conduit.run grava manual" "manual" "$(source_of rc_dag 2023-03-01)"
expect_ok "orquestrador" "CALL conduit.run('rc_orq', '2023-03-01')"
expect_value "o orquestrador é manual, a run que ele dispara é orchestrator" "manual|orchestrator" \
    "SELECT ($(source_of rc_orq 2023-03-01)) || '|' || ($(source_of rc_kid 2023-03-01))"
expect_ok "conduit.catchup" "CALL conduit.catchup('rc_bf', '2023-03-01', '2023-03-03')"
expect_value "conduit.catchup grava catchup" "catchup,catchup,catchup" \
    "SELECT string_agg(trigger_source, ',' ORDER BY run_date) FROM dag_engine.dag_runs WHERE dag_name = 'rc_bf'"
expect_ok "o caminho do job do pg_cron" "CALL dag_engine.proc_scheduled_run('rc_cr', '2023-03-05')"
expect_value "o job do pg_cron grava cron" "cron" "$(source_of rc_cr 2023-03-05)"
expect_ok "proc_run_dag direto (compatibilidade)" "CALL dag_engine.proc_run_dag('rc_cr', '2023-03-06', FALSE)"
expect_value "proc_run_dag direto, sem origem na sessão: manual" "manual" "$(source_of rc_cr 2023-03-06)"
expect_error "origem desconhecida na sessão é recusada" "trigger_source .*inválido" \
    "SET conduit.trigger_source = 'xyz'; SELECT 1 FROM dag_engine.fn_trigger_source('INCREMENTAL')"
expect_error "a coluna só aceita as origens conhecidas" "trigger_source" \
    "UPDATE dag_engine.dag_runs SET trigger_source = 'xyz' WHERE run_id = $(run_of rc_cr 2023-03-06)"
expect_value "run antiga, sem origem gravada: NULL" "<null>" \
    "UPDATE dag_engine.dag_runs SET trigger_source = NULL WHERE run_id = $(run_of rc_cr 2023-03-06);
     $(source_of rc_cr 2023-03-06)"

# ------------------------------------------------------------------------------
section "Gold: gold_run_cube"
expect_ok "run de rc_dag no dia 2" "CALL conduit.run('rc_dag', '2023-03-02')"
expect_ok "run de rc_chunk" "CALL conduit.run('rc_chunk', '2023-03-01')"
expect_ok "run com retries" "CALL conduit.run('rc_retry', '2023-03-01')"
for d in 01 02; do sql "CALL conduit.run('rc_fail', '2023-03-$d', raise_on_failure => false)" >/dev/null; done

expect_value "uma linha por run" "2" "SELECT count(*) FROM dag_medallion.gold_run_cube WHERE dag_name = 'rc_dag'"

# Durações controladas de rc_dag (#134): caminho crítico e paralelismo dependem das durações,
# e as do pg_sleep variam com a carga da máquina (b e c podem trocar de ordem, ou o despacho
# serializá-las). Gravadas no fato (de onde o cubo é carregado) a partir do início real da
# primeira task, com o cubo recarregado em seguida. Ficam abaixo das reais (a ≥ 100 ms,
# b ≥ 250, c ≥ 150): a linha do tempo controlada termina antes do fim real da run.
#   dia 1: a 0–80, b 80–280, c 80–200, d 280–300 → caminho a → b → d = 300, trabalho 420
#   dia 2: a 0–80, b 80–200, c 80–290, d 290–310 → caminho a → c → d = 310, trabalho 430
expect_ok "durações controladas de rc_dag no fato e cubo recarregado" "$(cat <<SQL
WITH ctl (run_date, task_name, off_ms, ms) AS (
    VALUES (DATE '2023-03-01', 'a', 0, 80), ('2023-03-01', 'b', 80, 200), ('2023-03-01', 'c', 80, 120),
           ('2023-03-01', 'd', 280, 20),
           ('2023-03-02', 'a', 0, 80), ('2023-03-02', 'b', 80, 120), ('2023-03-02', 'c', 80, 210),
           ('2023-03-02', 'd', 290, 20)
), t0 AS (
    SELECT run_id, run_date, min(start_ts) AS t0 FROM dag_medallion.fato_task_exec
    WHERE dag_name = 'rc_dag' GROUP BY run_id, run_date
)
UPDATE dag_medallion.fato_task_exec f
SET start_ts    = t0.t0 + ctl.off_ms * INTERVAL '1 millisecond',
    end_ts      = t0.t0 + (ctl.off_ms + ctl.ms) * INTERVAL '1 millisecond',
    duration_ms = ctl.ms
FROM ctl JOIN t0 USING (run_date)
WHERE f.run_id = t0.run_id AND f.task_name = ctl.task_name;
CALL dag_medallion.proc_upsert_run_cube($(value "SELECT $(run_of rc_dag 2023-03-01)"));
CALL dag_medallion.proc_upsert_run_cube($(value "SELECT $(run_of rc_dag 2023-03-02)"));
SQL
)"
expect_true "os marcos são preenchidos na ordem: criada, primeira task, última task, fim, carga do Gold" \
    "SELECT bool_and(created_at <= first_task_start_at AND first_task_start_at <= last_task_end_at
                     AND last_task_end_at <= finished_at AND finished_at <= loaded_at)
            AND count(*) >= 10
     FROM dag_medallion.gold_run_cube WHERE dag_name LIKE 'rc\_%'"
expect_value "o wall do cubo é o de conduit.runs" "0" \
    "SELECT count(*) FROM dag_medallion.gold_run_cube c JOIN conduit.runs r USING (run_id)
     WHERE c.dag_name LIKE 'rc\_%' AND round(c.wall_ms)::BIGINT IS DISTINCT FROM r.duration_ms"
expect_value "o wall das tasks é o de task_performance (chunks: do primeiro início ao último fim)" "true|true" \
    "SELECT (round(c.tasks_wall_ms, 1) = p.avg_wall_ms) || '|' || (round(c.work_ms, 1) = p.avg_work_ms)
     FROM dag_medallion.gold_run_cube c, conduit.task_performance('rc_chunk') p WHERE c.dag_name = 'rc_chunk'"
expect_true "wall não é soma: as tasks em paralelo fazem o trabalho passar do wall" \
    "SELECT bool_and(work_ms > tasks_wall_ms AND avg_parallelism > 1 AND tasks_wall_ms <= wall_ms)
     FROM dag_medallion.gold_run_cube WHERE dag_name = 'rc_dag'"
expect_value "wall das tasks, trabalho e paralelismo das durações controladas" \
    "2023-03-01:300:420:1.40|2023-03-02:310:430:1.39" \
    "SELECT string_agg(concat_ws(':', run_date, round(tasks_wall_ms), round(work_ms), avg_parallelism), '|' ORDER BY run_date)
     FROM dag_medallion.gold_run_cube WHERE dag_name = 'rc_dag'"
expect_true "trabalho = soma das durações; paralelismo = trabalho / wall das tasks" \
    "SELECT bool_and(c.work_ms = f.work AND c.avg_parallelism = round(f.work / c.tasks_wall_ms, 2))
     FROM dag_medallion.gold_run_cube c
     JOIN (SELECT run_id, sum(duration_ms) AS work FROM dag_medallion.fato_task_exec GROUP BY run_id) f USING (run_id)
     WHERE c.dag_name LIKE 'rc\_%'"
expect_true "caminho crítico: a → b → d no dia 1, a → c → d no dia 2 (a cadeia mais longa)" \
    "SELECT bool_and(c.critical_path_ms = (SELECT sum(f.duration_ms) FROM dag_medallion.fato_task_exec f
                                           WHERE f.run_id = c.run_id
                                             AND f.task_name IN ('a', CASE c.run_date WHEN '2023-03-01' THEN 'b' ELSE 'c' END, 'd')))
     FROM dag_medallion.gold_run_cube c WHERE c.dag_name = 'rc_dag'"
expect_value "caminho crítico: 80 + 200 + 20 no dia 1, 80 + 210 + 20 no dia 2" "2023-03-01:300|2023-03-02:310" \
    "SELECT string_agg(run_date || ':' || round(critical_path_ms), '|' ORDER BY run_date)
     FROM dag_medallion.gold_run_cube WHERE dag_name = 'rc_dag'"
expect_true "fila total = soma da fila das execuções" \
    "SELECT bool_and(c.queue_ms = (SELECT sum(f.queue_wait_ms) FROM dag_medallion.fato_task_exec f
                                   WHERE f.run_id = c.run_id AND f.is_final_attempt))
     FROM dag_medallion.gold_run_cube c WHERE c.dag_name LIKE 'rc\_%'"
expect_value "tasks por status, retries e volume (retry)" "SUCCESS|1|1|0|0|0|2|0" \
    "SELECT concat_ws('|', run_status, tasks_total, tasks_succeeded, tasks_failed, tasks_upstream_failed,
                      tasks_skipped, retries, rows_processed)
     FROM dag_medallion.gold_run_cube WHERE dag_name = 'rc_retry'"
expect_value "tasks por status (falha e vítima)" "2023-03-01:SUCCESS:2:2:0:0,2023-03-02:FAILED:2:0:1:1" \
    "SELECT string_agg(concat_ws(':', run_date, run_status, tasks_total, tasks_succeeded, tasks_failed,
                                 tasks_upstream_failed), ',' ORDER BY run_date)
     FROM dag_medallion.gold_run_cube WHERE dag_name = 'rc_fail'"
expect_value "dimensões: versão, data, tipo de run, origem e trigger_source" \
    "rc_dag|v1.0.0|2023-03-01|3|2023-03-01|INCREMENTAL|direct||manual" \
    "SELECT concat_ws('|', dag_name, version_tag, run_date, day_of_week, month, run_type, origin,
                      COALESCE(parent_dag_name, ''), trigger_source)
     FROM dag_medallion.gold_run_cube WHERE run_id = $(run_of rc_dag 2023-03-01)"
expect_value "origem orchestrator: a run do orquestrador" "orchestrator|rc_orq|orchestrator|t" \
    "SELECT concat_ws('|', origin, parent_dag_name, trigger_source, parent_run_id = $(run_of rc_orq 2023-03-01))
     FROM dag_medallion.gold_run_cube WHERE dag_name = 'rc_kid'"
expect_value "BACKFILL também carrega o cubo" "3|BACKFILL|catchup" \
    "SELECT count(*) || '|' || max(run_type) || '|' || max(trigger_source) FROM dag_medallion.gold_run_cube WHERE dag_name = 'rc_bf'"
expect_value "cron no cubo" "cron" \
    "SELECT trigger_source FROM dag_medallion.gold_run_cube WHERE run_id = $(run_of rc_cr 2023-03-05)"
expect_ok "proc_upsert_run_cube reexecutado (run antiga, sem origem)" \
    "CALL dag_medallion.proc_upsert_run_cube($(value "SELECT $(run_of rc_cr 2023-03-06)"))"
expect_value "é idempotente; a run sem origem fica NULL no cubo" "1|<null>" \
    "SELECT count(*) || '|' || COALESCE(max(trigger_source), '<null>') FROM dag_medallion.gold_run_cube
     WHERE run_id = $(run_of rc_cr 2023-03-06)"
expect_ok "clear_run" "CALL conduit.clear_run('rc_fail', '2023-03-02')"
expect_value "clear_run limpa a linha do cubo" "1" "SELECT count(*) FROM dag_medallion.gold_run_cube WHERE dag_name = 'rc_fail'"

# ------------------------------------------------------------------------------
section "API: conduit.run_facts e conduit.diagnose"
expect_value "as runs do DAG" "2" "SELECT count(*) FROM conduit.run_facts('rc_dag')"
expect_value "com a família do orquestrador, dag_name em cada linha" "rc_kid:orchestrator,rc_orq:manual" \
    "SELECT string_agg(dag_name || ':' || trigger_source, ',' ORDER BY dag_name) FROM conduit.run_facts('rc_orq')"
expect_true "as medidas do cubo na saída" \
    "SELECT bool_and(f.wall_ms = c.wall_ms AND f.critical_path_ms = c.critical_path_ms AND f.version = c.version_tag)
     FROM conduit.run_facts('rc_dag') f JOIN dag_medallion.gold_run_cube c USING (run_id)"
expect_error "DAG inexistente" 'DAG "rc_nada" não encontrado' "SELECT * FROM conduit.run_facts('rc_nada')"
expect_value "diagnose: seção run_facts com as runs da família" "2|rc_kid,rc_orq" \
    "SELECT jsonb_array_length(d->'run_facts') || '|' ||
            (SELECT string_agg(DISTINCT e->>'dag_name', ',' ORDER BY e->>'dag_name') FROM jsonb_array_elements(d->'run_facts') e)
     FROM conduit.diagnose('rc_orq') d"
expect_match "diagnose em Markdown: a seção e as colunas" '## Fatos por run' \
    "SELECT conduit.diagnose('rc_orq', 'markdown')"

expect_ok "reset_dag" "CALL conduit.reset_dag('rc_dag')"
expect_value "reset_dag limpa o cubo do DAG" "0" "SELECT count(*) FROM dag_medallion.gold_run_cube WHERE dag_name = 'rc_dag'"

cleanup
finish
