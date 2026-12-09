#!/bin/bash
# ==============================================================================
# Recuperação de runs após failover (#73): a morte do coordenador (e do worker) no
# meio de uma run é simulada com pg_terminate_backend. A run fica RUNNING sem
# coordenador vivo; dag_engine.fn_orphaned_runs a detecta e conduit.recover_runs a
# retoma (requeue: tasks RUNNING voltam a PENDING com tentativa nova; as SUCCESS não
# rodam de novo) ou a fecha (fail). conduit.run recupera a órfã do mesmo dia e recusa
# a de um coordenador vivo; o job do pg_cron (opt-in por dag_engine.auto_recover)
# chama dag_engine.proc_auto_recover.
# ==============================================================================
source "$(dirname "${BASH_SOURCE[0]}")/lib.sh"

DAGS=(fr_dag)
reset_dags "${DAGS[@]}"
sql_script >/dev/null <<'SQL'
DROP SCHEMA IF EXISTS t_fr CASCADE;
CREATE SCHEMA t_fr;
CREATE TABLE t_fr.log (task TEXT, d DATE);
CREATE PROCEDURE t_fr.step(p DATE, name TEXT) LANGUAGE sql AS $$ INSERT INTO t_fr.log VALUES (name, p) $$;
-- Task b só termina quando o teste abre o portão do dia (#134): com um pg_sleep fixo, sob
-- carga ela podia terminar antes de o teste matar o coordenador, e a run fechava SUCCESS.
-- O teto de 60 s só evita um worker pendurado se o teste abortar.
CREATE TABLE t_fr.gate (d DATE PRIMARY KEY);
CREATE PROCEDURE t_fr.nap(p DATE) LANGUAGE plpgsql AS $$
BEGIN
    FOR i IN 1 .. 600 LOOP
        EXIT WHEN EXISTS (SELECT 1 FROM t_fr.gate WHERE d = p);
        IF i = 600 THEN RAISE EXCEPTION 'portão de % não abriu em 60 s', p; END IF;
        PERFORM pg_sleep(0.1);
    END LOOP;
    INSERT INTO t_fr.log VALUES ('b', p);
END $$;
SQL
deploy "$(spec fr_dag '[{"task_name":"a","call_fn":"t_fr.step","call_args":["$1",{"literal":"a"}]},
    {"task_name":"b","call_fn":"t_fr.nap","dependencies":["a"]},
    {"task_name":"c","call_fn":"t_fr.step","call_args":["$1",{"literal":"c"}],"dependencies":["b"]}]')"

NAP="SELECT pid FROM pg_stat_activity WHERE query LIKE '%fn_bgw_task%' AND query LIKE '%t_fr.nap%' AND pid <> pg_backend_pid()"
open_gate() { sql "INSERT INTO t_fr.gate VALUES ('$1') ON CONFLICT DO NOTHING" >/dev/null; }
# start_run <data>: dispara a run em segundo plano e espera a task b começar (b fica
# esperando o portão do dia, fechado até open_gate)
start_run() {
    $PSQL -X -q -c "CALL conduit.run('fr_dag', '$1')" >/dev/null 2>&1 &
    BG=$!
    for _ in $(seq 1 100); do [[ -n "$(value "$NAP")" ]] && return 0; sleep 0.1; done
    echo "    (b não começou em 10 s)"
}
# kill_mid_run <data>: a "queda do primário": morrem o coordenador e o worker de b, com b
# ainda no portão; só depois de os dois processos sumirem o portão abre (para a retomada)
kill_mid_run() {
    local coord gone=""
    start_run "$1"
    coord=$(value "SELECT pid FROM conduit.coordinators WHERE dag_name = 'fr_dag' AND run_date = '$1'")
    [[ "$coord" =~ ^[0-9]+$ ]] || echo "    (coordenador da run de $1 não encontrado: $coord)"
    value "SELECT pg_terminate_backend($coord)" >/dev/null
    value "SELECT pg_terminate_backend(pid) FROM ($NAP) w" >/dev/null
    wait "$BG" 2>/dev/null
    for _ in $(seq 1 100); do
        [[ "$(value "SELECT NOT EXISTS (SELECT 1 FROM pg_stat_activity WHERE pid = $coord) AND NOT EXISTS ($NAP)")" == "t" ]] \
            && { gone=1; break; }
        sleep 0.1
    done
    [[ -n "$gone" ]] || echo "    (coordenador $coord ou worker de b ainda vivos após 10 s)"
    open_gate "$1"
}
RUN() { echo "(SELECT run_id FROM dag_engine.dag_runs WHERE dag_name = 'fr_dag' AND run_date = '$1')"; }
logs() { echo "SELECT string_agg(task || '=' || n, ',' ORDER BY task) FROM (SELECT task, count(*) n FROM t_fr.log WHERE d = '$1' GROUP BY task) x"; }

# ------------------------------------------------------------------------------
section "identidade de quem executa"
open_gate 2024-07-10
expect_ok "run normal" "CALL conduit.run('fr_dag', '2024-07-10')"
expect_true "dag_runs grava nó, timeline, endereço e pid do coordenador" \
    "SELECT coordinator_pid IS NOT NULL AND coordinator_timeline >= 1 AND coordinator_system_identifier IS NOT NULL
     FROM dag_engine.dag_runs WHERE run_id = $(RUN 2024-07-10)"

# ------------------------------------------------------------------------------
section "detecção: coordenador morto no meio da run"
kill_mid_run 2024-07-01
expect_value "a run ficou RUNNING com a task b RUNNING" "RUNNING|RUNNING" \
    "SELECT r.status || '|' || ti.status FROM dag_engine.dag_runs r JOIN dag_engine.task_instances ti USING (run_id)
     WHERE r.run_id = $(RUN 2024-07-01) AND ti.task_name = 'b'"
expect_match "fn_orphaned_runs lista a run: o pid do coordenador não existe" "fr_dag\|2024-07-01\|.*coordenador .*não existe" \
    "SELECT dag_name || '|' || run_date || '|' || reason FROM dag_engine.fn_orphaned_runs()"
expect_value "run de coordenador vivo não é órfã (a de ontem já terminou)" "0" \
    "SELECT count(*) FROM dag_engine.fn_orphaned_runs() WHERE run_date = '2024-07-10'"

# ------------------------------------------------------------------------------
section "requeue: retoma a run sem refazer o que já deu certo"
expect_ok "recover_runs (padrão requeue)" "CALL conduit.recover_runs()"
expect_value "a run terminou SUCCESS" "SUCCESS" "SELECT status FROM conduit.runs WHERE run_id = $(RUN 2024-07-01)"
expect_value "a run retomada passa a ter trigger_source = recovery (#91)" "recovery" \
    "SELECT trigger_source FROM dag_engine.dag_runs WHERE run_id = $(RUN 2024-07-01)"
expect_value "a rodou uma vez, b e c uma vez cada (b morreu antes de gravar)" "a=1,b=1,c=1" "$(logs 2024-07-01)"
expect_value "b está na tentativa 2" "2" \
    "SELECT attempt FROM dag_engine.task_instances WHERE run_id = $(RUN 2024-07-01) AND task_name = 'b'"
expect_value "a transição RUNNING → PENDING de b está na trilha de auditoria" "1" \
    "SELECT count(*) FROM dag_engine.state_transitions WHERE run_id = $(RUN 2024-07-01)
     AND task_name = 'b' AND old_state = 'RUNNING' AND new_state = 'PENDING'"
expect_value "alerta FAILOVER_RECOVERY com o modo e o motivo" "FAILOVER_RECOVERY|requeue|true" \
    "SELECT alert_type || '|' || (payload->>'mode') || '|' || (payload->>'reason' LIKE '%não existe%')
     FROM dag_engine.alert_log WHERE dag_name = 'fr_dag' AND run_date = '2024-07-01'"
expect_value "e aparece em conduit.alerts" "FAILOVER_RECOVERY" \
    "SELECT alert_type FROM conduit.alerts('fr_dag') WHERE run_date = '2024-07-01'"
expect_value "nada mais órfão" "0" "SELECT count(*) FROM dag_engine.fn_orphaned_runs()"

# ------------------------------------------------------------------------------
section "fail: fecha a run com erro de failover"
kill_mid_run 2024-07-02
expect_ok "recover_runs(mode => 'fail')" "CALL conduit.recover_runs(mode => 'fail')"
expect_match "run FAILED com o erro de failover" "^FAILED\|b: .*failover" \
    "SELECT status || '|' || first_error FROM conduit.runs WHERE run_id = $(RUN 2024-07-02)"
expect_value "c não rodou" "a=1" "$(logs 2024-07-02)"
expect_value "nenhuma task ficou RUNNING ou PENDING" "0" \
    "SELECT count(*) FROM dag_engine.task_instances WHERE run_id = $(RUN 2024-07-02) AND status IN ('RUNNING', 'PENDING')"
expect_error "modo inválido" "mode deve ser requeue ou fail" "CALL conduit.recover_runs(mode => 'x')"

# ------------------------------------------------------------------------------
section "conduit.run recupera a órfã do mesmo dia"
kill_mid_run 2024-07-03
expect_ok "conduit.run no dia da run órfã" "CALL conduit.run('fr_dag', '2024-07-03')"
expect_value "a run terminou SUCCESS sem refazer a" "SUCCESS|a=1,b=1,c=1" \
    "SELECT (SELECT status FROM conduit.runs WHERE run_id = $(RUN 2024-07-03)) || '|' || ($(logs 2024-07-03))"
expect_value "retomada por conduit.run também é recovery (#91)" "recovery" \
    "SELECT trigger_source FROM dag_engine.dag_runs WHERE run_id = $(RUN 2024-07-03)"

# ------------------------------------------------------------------------------
section "conduit.run recusa a run de um coordenador vivo"
start_run 2024-07-04
expect_error "a mesma run, com o coordenador vivo" "já está RUNNING em 2024-07-04, coordenada por" \
    "CALL conduit.run('fr_dag', '2024-07-04')"
open_gate 2024-07-04
wait "$BG"
expect_value "a run original termina normalmente" "SUCCESS|a=1,b=1,c=1" \
    "SELECT (SELECT status FROM conduit.runs WHERE run_id = $(RUN 2024-07-04)) || '|' || ($(logs 2024-07-04))"

# ------------------------------------------------------------------------------
section "task_instances perdidas no failover (tabela UNLOGGED)"
kill_mid_run 2024-07-05
sql "DELETE FROM dag_engine.async_workers WHERE run_id = $(RUN 2024-07-05)" >/dev/null
sql "DELETE FROM dag_engine.state_transitions WHERE run_id = $(RUN 2024-07-05)" >/dev/null
sql "DELETE FROM dag_engine.task_instances WHERE run_id = $(RUN 2024-07-05)" >/dev/null
expect_ok "requeue reconstrói a topologia da versão da run" "CALL conduit.recover_runs()"
expect_value "a run termina com as três tasks em SUCCESS" "SUCCESS|3" \
    "SELECT status || '|' || tasks_succeeded FROM conduit.runs WHERE run_id = $(RUN 2024-07-05)"

# ------------------------------------------------------------------------------
section "run de uma timeline anterior"
kill_mid_run 2024-07-06
sql "UPDATE dag_engine.coordinator_lease SET timeline = 999 WHERE run_id = $(RUN 2024-07-06)" >/dev/null
expect_match "o motivo é a timeline" "timeline 999" \
    "SELECT reason FROM dag_engine.fn_orphaned_runs() WHERE run_date = '2024-07-06'"
expect_ok "fecha" "CALL conduit.recover_runs(mode => 'fail')"

# ------------------------------------------------------------------------------
section "automação (job do pg_cron, opt-in)"
kill_mid_run 2024-07-07
expect_ok "proc_auto_recover sem dag_engine.auto_recover não faz nada" "CALL dag_engine.proc_auto_recover()"
expect_value "a run continua RUNNING" "RUNNING" "SELECT status FROM conduit.runs WHERE run_id = $(RUN 2024-07-07)"
out=$(sql_script <<'SQL'
SET dag_engine.auto_recover = on;
CALL dag_engine.proc_auto_recover();
SQL
)
if ! grep -q ERROR <<<"$out"; then pass "com auto_recover = on, recupera"; else fail "com auto_recover = on, recupera" "$out"; fi
expect_value "a run terminou SUCCESS" "SUCCESS" "SELECT status FROM conduit.runs WHERE run_id = $(RUN 2024-07-07)"
expect_error "réplica: recover_runs vai para o primário" "execute conduit.recover_runs no primário" \
    "SET dag_engine.test_as_replica = on; CALL conduit.recover_runs()"

reset_dags "${DAGS[@]}"
sql "DROP SCHEMA t_fr CASCADE" >/dev/null
finish
