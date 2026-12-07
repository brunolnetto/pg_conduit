#!/bin/bash
# ==============================================================================
# Lease de coordenador e fencing por timeline (#75): cada run tem um dono
# (system_identifier, timeline, pid) com prazo, renovado pelo loop do coordenador.
# Só o dono avança a run; um coordenador que perde o lease, ou cuja timeline muda
# (promoção), aborta com erro claro. Dois coordenadores são simulados com sessões
# diferentes e identidades falsas (GUCs dag_engine.test_system_identifier e
# dag_engine.test_timeline).
# ==============================================================================
source "$(dirname "${BASH_SOURCE[0]}")/lib.sh"

DAGS=(cl_dag cl_steal cl_slow)
reset_dags "${DAGS[@]}"
sql_script >/dev/null <<'SQL'
DROP SCHEMA IF EXISTS t_cl CASCADE;
CREATE SCHEMA t_cl;
CREATE TABLE t_cl.seen (run_id INT, pid INT, timeline INT, system_identifier TEXT, dag_name TEXT,
                        remaining INTERVAL, expires_at TIMESTAMP, seen_at TIMESTAMP DEFAULT clock_timestamp());
CREATE TABLE t_cl.ran (task TEXT);
-- Registra o lease da run corrente, visto de dentro da task
CREATE PROCEDURE t_cl.peek(p DATE) LANGUAGE sql AS $$
    INSERT INTO t_cl.seen (run_id, pid, timeline, system_identifier, dag_name, remaining, expires_at)
    SELECT run_id, pid, timeline, system_identifier, dag_name, remaining, expires_at
    FROM conduit.coordinators WHERE run_id = conduit.run_id() $$;
-- Outro coordenador toma o lease da run corrente (pid 0, prazo longo)
CREATE PROCEDURE t_cl.steal(p DATE) LANGUAGE sql AS $$
    UPDATE dag_engine.coordinator_lease SET pid = 0, expires_at = clock_timestamp() + INTERVAL '1 hour'
    WHERE run_id = conduit.run_id() $$;
CREATE PROCEDURE t_cl.mark(p DATE, name TEXT) LANGUAGE sql AS $$ INSERT INTO t_cl.ran VALUES (name) $$;
CREATE PROCEDURE t_cl.nap(p DATE) LANGUAGE sql AS $$ SELECT pg_sleep(2.5) $$;
SQL

# ------------------------------------------------------------------------------
section "a run tem um lease enquanto executa e o libera no fim"
deploy "$(spec cl_dag '[{"task_name":"peek","call_fn":"t_cl.peek"}]')"
expect_ok "run" "CALL conduit.run('cl_dag', '2024-06-01')"
expect_value "a task viu o lease da própria run, com o DAG" "1|cl_dag" \
    "SELECT count(*) || '|' || max(dag_name) FROM t_cl.seen
     WHERE run_id = (SELECT run_id FROM conduit.runs WHERE dag_name = 'cl_dag' AND run_date = '2024-06-01')"
expect_true "o dono é o coordenador (outro pid, não o do worker), com prazo no futuro" \
    "SELECT pid IS NOT NULL AND pid <> 0 AND remaining > INTERVAL '0' FROM t_cl.seen LIMIT 1"
expect_true "a timeline e o system_identifier do nó estão gravados" \
    "SELECT timeline IS NOT NULL AND system_identifier IS NOT NULL FROM t_cl.seen LIMIT 1"
expect_true "fn_node_identity no nó real (sem GUC de teste): timeline do WAL corrente" \
    "SELECT timeline >= 1 FROM dag_engine.fn_node_identity()"
expect_value "TTL padrão do lease" "00:00:30" "SELECT dag_engine.fn_lease_ttl()"
expect_value "lease liberado ao fim da run" "0" \
    "SELECT count(*) FROM conduit.coordinators WHERE dag_name = 'cl_dag'"

# ------------------------------------------------------------------------------
section "dois coordenadores disputando a mesma run: só um fica com ela"
RUN="(SELECT run_id FROM dag_engine.dag_runs WHERE dag_name = 'cl_dag' AND run_date = '2024-06-01')"
sql "UPDATE dag_engine.dag_runs SET status = 'RUNNING' WHERE run_id = $RUN" >/dev/null
expect_true "o primeiro coordenador adquire" \
    "SET dag_engine.test_system_identifier = '111'; SET dag_engine.test_timeline = '1';
     SELECT dag_engine.fn_lease_acquire($RUN)"
expect_error "o segundo (outra sessão, outro nó) é recusado com erro claro" \
    "lease da run [0-9]+ pertence a outro coordenador" \
    "SET dag_engine.test_system_identifier = '222'; SET dag_engine.test_timeline = '1';
     SELECT dag_engine.fn_lease_acquire($RUN)"
expect_value "o dono continua o primeiro" "111" \
    "SELECT system_identifier FROM conduit.coordinators WHERE run_id = $RUN"
expect_true "lease vencido pode ser assumido por outro coordenador" \
    "UPDATE dag_engine.coordinator_lease SET expires_at = clock_timestamp() - INTERVAL '1 second' WHERE run_id = $RUN;
     SET dag_engine.test_system_identifier = '222'; SELECT dag_engine.fn_lease_acquire($RUN)"
expect_value "o dono agora é o segundo, com lease válido" "222|false" \
    "SELECT system_identifier || '|' || expired FROM conduit.coordinators WHERE run_id = $RUN"

# ------------------------------------------------------------------------------
section "fencing por timeline: promoção no meio da run aborta o coordenador"
out=$(sql_script <<SQL
SET dag_engine.test_timeline = '7';
SELECT dag_engine.fn_lease_acquire($RUN, true);
SELECT dag_engine.fn_lease_check($RUN);
SET dag_engine.test_timeline = '8';
SELECT dag_engine.fn_lease_check($RUN);
SQL
)
if grep -qE "timeline mudou de 7 para 8" <<<"$out"; then pass "fn_lease_check recusa a timeline nova"
else fail "fn_lease_check recusa a timeline nova" "$out"; fi
sql "UPDATE dag_engine.dag_runs SET status = 'SUCCESS' WHERE run_id = $RUN" >/dev/null
sql "DELETE FROM dag_engine.coordinator_lease WHERE run_id = $RUN" >/dev/null

# ------------------------------------------------------------------------------
section "coordenador que perde o lease no meio da run aborta"
deploy "$(spec cl_steal '[{"task_name":"steal","call_fn":"t_cl.steal"},
    {"task_name":"after","call_fn":"t_cl.mark","call_args":["$1",{"literal":"after"}],"dependencies":["steal"]}]')"
expect_error "a run termina com erro de lease perdido" "perdeu o lease da run" \
    "CALL conduit.run('cl_steal', '2024-06-01')"
expect_value "a task seguinte não rodou" "0" "SELECT count(*) FROM t_cl.ran WHERE task = 'after'"
expect_value "a run fica com o novo dono (RUNNING), sem ser fechada por quem perdeu" "RUNNING|PENDING" \
    "SELECT r.status || '|' || (SELECT status FROM conduit.run_status('cl_steal', '2024-06-01') WHERE task_name = 'after')
     FROM conduit.runs r WHERE dag_name = 'cl_steal'"
sql "UPDATE dag_engine.dag_runs SET status = 'FAILED' WHERE dag_name = 'cl_steal'" >/dev/null

# ------------------------------------------------------------------------------
section "renovação: run mais longa que o TTL mantém o lease"
deploy "$(spec cl_slow '[{"task_name":"nap","call_fn":"t_cl.nap"},
    {"task_name":"peek","call_fn":"t_cl.peek","dependencies":["nap"]}]')"
out=$(sql_script <<'SQL'
SET dag_engine.lease_ttl = '2 seconds';
CALL conduit.run('cl_slow', '2024-06-01');
SQL
)
if [[ -z "$(grep ERROR <<<"$out")" ]]; then pass "run de 2,5 s com TTL de 2 s termina"
else fail "run de 2,5 s com TTL de 2 s termina" "$out"; fi
expect_true "depois do sono o lease ainda vale (foi renovado)" \
    "SELECT s.expires_at > s.seen_at FROM t_cl.seen s JOIN conduit.runs r USING (run_id) WHERE r.dag_name = 'cl_slow'"

# ------------------------------------------------------------------------------
section "limpeza"
expect_ok "clear_run remove o lease junto com a run" "CALL conduit.clear_run('cl_steal', '2024-06-01')"
expect_value "nenhum lease órfão" "0" \
    "SELECT count(*) FROM dag_engine.coordinator_lease l WHERE NOT EXISTS (SELECT 1 FROM dag_engine.dag_runs r WHERE r.run_id = l.run_id)"

reset_dags "${DAGS[@]}"
sql "DROP SCHEMA t_cl CASCADE" >/dev/null
finish
