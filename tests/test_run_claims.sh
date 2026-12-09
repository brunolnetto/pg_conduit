#!/bin/bash
# ==============================================================================
# Reivindicação de run por chave natural (#103, multi-primário #76): antes de criar a
# run de (DAG, data), o coordenador grava em dag_engine.run_claims (replicada) que a
# data é do seu nó. A reivindicação de outro nó é recusada com erro claro; com
# multi-primário (ou dag_engine.claim_settle explícito) o coordenador espera a janela
# de assentamento e relê a reivindicação antes de criar a run; no meio da run,
# fn_lease_check confere que ela continua do nó. Outro nó é simulado com o GUC
# dag_engine.test_system_identifier (#75).
# ==============================================================================
source "$(dirname "${BASH_SOURCE[0]}")/lib.sh"

DAGS=(clm_dag clm_orch clm_steal)
reset_dags "${DAGS[@]}"
sql "DELETE FROM dag_engine.node_config" >/dev/null 2>&1
sql_script >/dev/null <<'SQL'
DROP SCHEMA IF EXISTS t_clm CASCADE;
CREATE SCHEMA t_clm;
CREATE TABLE t_clm.ran (dag TEXT, d DATE, task TEXT, ts TIMESTAMP DEFAULT clock_timestamp());
CREATE PROCEDURE t_clm.mark(p DATE, name TEXT) LANGUAGE sql AS $$
    INSERT INTO t_clm.ran (dag, d, task) VALUES (conduit.dag_name(), p, name) $$;
-- Um conflito de replicação aplicado no meio da run dá a data a outro nó (999)
CREATE PROCEDURE t_clm.steal(p DATE) LANGUAGE sql AS $$
    UPDATE dag_engine.run_claims SET system_identifier = 999
    WHERE dag_name = conduit.dag_name() AND run_date = p $$;
SQL

ME=$(value "SELECT system_identifier FROM dag_engine.fn_node_identity()")
# Outro nó e a janela de assentamento pela conexão: rotinas com COMMIT interno não
# podem vir junto de um SET na mesma mensagem
other()  { PGOPTIONS="-c dag_engine.test_system_identifier=999 ${PGOPTIONS:-}" "$@"; }
settle() { PGOPTIONS="-c dag_engine.claim_settle=$1 ${PGOPTIONS:-}" "${@:2}"; }
CLAIM() { echo "SELECT COALESCE(max(system_identifier)::TEXT, 'nenhuma') FROM conduit.run_claims WHERE dag_name = '$1' AND run_date = '$2'"; }
RUNS()  { echo "SELECT count(*) FROM dag_engine.dag_runs WHERE dag_name = '$1' AND run_date = '$2'"; }
RAN()   { echo "SELECT count(*) FROM t_clm.ran WHERE dag = '$1' AND d = '$2'"; }

deploy "$(spec clm_dag '[{"task_name":"clm_a","call_fn":"t_clm.mark","call_args":["$1",{"literal":"a"}]}]')"
deploy "$(spec clm_orch '[{"task_name":"clm_child","trigger":"clm_dag"}]')"

# ------------------------------------------------------------------------------
section "nó único: a run reivindica a data, sem janela de assentamento"
expect_value "sem multi-primário e sem GUC, a janela é zero" "00:00:00" "SELECT dag_engine.fn_claim_settle()"
expect_value "com node_count > 1, a janela padrão é 2 s" "00:00:02" \
    "INSERT INTO dag_engine.node_config (node_index, node_count) VALUES (0, 2);
     SELECT dag_engine.fn_claim_settle()"
expect_value "o GUC explícito vale mesmo com multi-primário (0 desliga)" "00:00:00" \
    "SET dag_engine.claim_settle = '0'; SELECT dag_engine.fn_claim_settle()"
sql "DELETE FROM dag_engine.node_config" >/dev/null
expect_value "o GUC explícito liga a janela num nó só" "00:00:00.3" \
    "SET dag_engine.claim_settle = '300ms'; SELECT dag_engine.fn_claim_settle()"

expect_ok "run" "CALL conduit.run('clm_dag', '2024-07-01')"
expect_value "a reivindicação é deste nó, ligada à run" "$ME|true|SUCCESS" \
    "SELECT c.system_identifier || '|' || c.is_this_node || '|' || c.run_status
     FROM conduit.run_claims c JOIN conduit.runs r USING (run_id)
     WHERE c.dag_name = 'clm_dag' AND c.run_date = '2024-07-01'"
expect_true "sem espera: a task rodou logo depois da reivindicação" \
    "SELECT max(t.ts) - max(c.claimed_at) < INTERVAL '1 second'
     FROM t_clm.ran t, dag_engine.run_claims c
     WHERE t.dag = 'clm_dag' AND t.d = '2024-07-01' AND c.dag_name = 'clm_dag' AND c.run_date = '2024-07-01'"
expect_error "a mesma data de novo: a run já existe, como antes" "Run já existe" \
    "CALL conduit.run('clm_dag', '2024-07-01')"

# ------------------------------------------------------------------------------
section "reivindicação de outro nó: recusa clara"
other expect_value "outro nó reivindica 2024-07-02 (a run dele ainda não chegou aqui)" "00:00:00" \
    "SELECT dag_engine.fn_claim_acquire('clm_dag', '2024-07-02')"
expect_value "conduit.run_claims: do nó 999, sem run" "999|false|" \
    "SELECT system_identifier || '|' || is_this_node || '|' || COALESCE(run_id::TEXT, '')
     FROM conduit.run_claims WHERE dag_name = 'clm_dag' AND run_date = '2024-07-02'"
expect_error "conduit.run recusa" "a run de clm_dag em 2024-07-02 pertence ao nó 999" \
    "CALL conduit.run('clm_dag', '2024-07-02')"
expect_value "nada foi criado nem rodou" "0|0" "SELECT ($(RUNS clm_dag 2024-07-02)) || '|' || ($(RAN clm_dag 2024-07-02))"
expect_error "conduit.trigger_dag: o orquestrador falha" "terminou com status FAILED" \
    "CALL conduit.run('clm_orch', '2024-07-02')"
expect_match "o erro da task diz de quem é a data" "a run de clm_dag em 2024-07-02 pertence ao nó 999" \
    "SELECT first_error FROM conduit.runs WHERE dag_name = 'clm_orch' AND run_date = '2024-07-02'"
expect_error "catchup: o dia do outro nó vira falha, sem ser limpo" "2024-07-02 \(pertence ao nó 999" \
    "CALL conduit.catchup('clm_dag', '2024-07-02', '2024-07-03')"
expect_value "catchup: os outros dias rodam" "SUCCESS" \
    "SELECT status FROM conduit.runs WHERE dag_name = 'clm_dag' AND run_date = '2024-07-03'"
expect_value "catchup: a reivindicação do outro nó continua" "999" "$(CLAIM clm_dag 2024-07-02)"

# Run FAILED de outro nó: trigger_dag não a limpa para refazer aqui
sql_script >/dev/null <<'SQL'
UPDATE dag_engine.dag_runs SET status = 'FAILED' WHERE dag_name = 'clm_dag' AND run_date = '2024-07-03';
UPDATE dag_engine.run_claims SET system_identifier = 999 WHERE dag_name = 'clm_dag' AND run_date = '2024-07-03';
SQL
expect_error "trigger_dag não refaz a run FAILED de outro nó" "terminou com status FAILED" \
    "CALL conduit.run('clm_orch', '2024-07-03')"
expect_match "o erro da task diz de quem é a data" "a run de clm_dag em 2024-07-03 pertence ao nó 999" \
    "SELECT first_error FROM conduit.runs WHERE dag_name = 'clm_orch' AND run_date = '2024-07-03'"
expect_value "a run do outro nó ficou intacta" "FAILED|999" \
    "SELECT r.status || '|' || c.system_identifier FROM dag_engine.dag_runs r
     JOIN dag_engine.run_claims c USING (dag_name, run_date) WHERE r.dag_name = 'clm_dag' AND r.run_date = '2024-07-03'"

expect_ok "clear_run libera a data (reivindicação sem run)" "CALL conduit.clear_run('clm_dag', '2024-07-02')"
expect_value "a reivindicação saiu" "nenhuma" "$(CLAIM clm_dag 2024-07-02)"
expect_ok "a data roda neste nó" "CALL conduit.run('clm_dag', '2024-07-02')"
expect_value "e é deste nó" "$ME" "$(CLAIM clm_dag 2024-07-02)"
expect_ok "clear_run de uma run remove a reivindicação junto" "CALL conduit.clear_run('clm_dag', '2024-07-02')"
expect_value "sem reivindicação" "nenhuma" "$(CLAIM clm_dag 2024-07-02)"

# ------------------------------------------------------------------------------
section "janela de assentamento"
settle 1s expect_ok "run com claim_settle = 1 s" "CALL conduit.run('clm_dag', '2024-07-04')"
expect_true "a primeira task só rodou depois da janela" \
    "SELECT min(t.ts) - max(c.claimed_at) >= INTERVAL '1 second'
     FROM t_clm.ran t, dag_engine.run_claims c
     WHERE t.dag = 'clm_dag' AND t.d = '2024-07-04' AND c.dag_name = 'clm_dag' AND c.run_date = '2024-07-04'"

# Durante a janela, um conflito de replicação aplica a reivindicação de outro nó, mais
# antiga: ela vence o desempate (menor claimed_at, system_identifier)
(
    for _ in $(seq 1 100); do
        n=$(value "UPDATE dag_engine.run_claims SET system_identifier = 999, claimed_at = claimed_at - INTERVAL '1 second'
                   WHERE dag_name = 'clm_dag' AND run_date = '2024-07-05' RETURNING 1")
        [[ "$n" == "1" ]] && break
        sleep 0.05
    done
) &
settle 3s expect_error "reivindicação sobrescrita na janela: o coordenador desiste" \
    "a run de clm_dag em 2024-07-05 pertence ao nó 999" "CALL conduit.run('clm_dag', '2024-07-05')"
wait
expect_value "a run não foi criada e nada foi despachado" "0|0" \
    "SELECT ($(RUNS clm_dag 2024-07-05)) || '|' || ($(RAN clm_dag 2024-07-05))"
expect_value "a data fica com o outro nó" "999" "$(CLAIM clm_dag 2024-07-05)"
expect_error "fn_claim_check: reivindicação removida durante a janela" "foi removida" \
    "SELECT dag_engine.fn_claim_check('clm_dag', '2024-07-09')"

# ------------------------------------------------------------------------------
# Desempate na própria tabela (#104): o Spock 5 só resolve conflitos por
# last_update_wins (fica a reivindicação commitada por último), e a replicação nativa
# para no primeiro conflito. Por isso cada nó grava a sua linha, (DAG, data, nó), e
# a dona da data é a de menor (claimed_at, system_identifier), em qualquer nó, sem
# conflito de replicação.
section "cada nó grava a sua reivindicação; a menor (claimed_at, system_identifier) vence"
# claim_from_other <data> <deslocamento>: quando a reivindicação deste nó aparece, a do
# nó 999 chega pela "replicação", ao lado dela, com claimed_at deslocado
claim_from_other() {
    for _ in $(seq 1 100); do
        n=$(value "INSERT INTO dag_engine.run_claims (dag_name, run_date, system_identifier, claimed_at)
                   SELECT dag_name, run_date, 999, claimed_at + INTERVAL '$2'
                   FROM dag_engine.run_claims WHERE dag_name = 'clm_dag' AND run_date = '$1' AND system_identifier = $ME
                   RETURNING 1")
        [[ "$n" == "1" ]] && break
        sleep 0.05
    done
}
claim_from_other 2024-07-07 '-1 second' &
settle 3s expect_error "a reivindicação mais antiga de outro nó chega na janela: este nó desiste" \
    "a run de clm_dag em 2024-07-07 pertence ao nó 999" "CALL conduit.run('clm_dag', '2024-07-07')"
wait
expect_value "as duas reivindicações ficam lado a lado" "2" \
    "SELECT count(*) FROM dag_engine.run_claims WHERE dag_name = 'clm_dag' AND run_date = '2024-07-07'"
expect_value "a run não foi criada e nada foi despachado" "0|0" \
    "SELECT ($(RUNS clm_dag 2024-07-07)) || '|' || ($(RAN clm_dag 2024-07-07))"
expect_value "conduit.run_claims mostra só a dona, o outro nó" "1|999" \
    "SELECT count(*) || '|' || max(system_identifier) FROM conduit.run_claims WHERE dag_name = 'clm_dag' AND run_date = '2024-07-07'"

claim_from_other 2024-07-08 '1 second' &
settle 2s expect_ok "a reivindicação mais nova de outro nó não toma a data" "CALL conduit.run('clm_dag', '2024-07-08')"
wait
expect_value "duas reivindicações; a run é deste nó" "2|SUCCESS|1" \
    "SELECT (SELECT count(*) FROM dag_engine.run_claims WHERE dag_name = 'clm_dag' AND run_date = '2024-07-08')
            || '|' || (SELECT status FROM conduit.runs WHERE dag_name = 'clm_dag' AND run_date = '2024-07-08')
            || '|' || ($(RAN clm_dag 2024-07-08))"
expect_value "conduit.run_claims: a dona é este nó" "$ME|true" \
    "SELECT system_identifier || '|' || is_this_node FROM conduit.run_claims WHERE dag_name = 'clm_dag' AND run_date = '2024-07-08'"
expect_value "empate em claimed_at: vence o menor system_identifier" "999" \
    "INSERT INTO dag_engine.run_claims (dag_name, run_date, system_identifier, claimed_at)
     VALUES ('clm_dag', '2024-07-10', $ME, '2024-07-10 00:00'), ('clm_dag', '2024-07-10', 999, '2024-07-10 00:00');
     SELECT system_identifier FROM conduit.run_claims WHERE dag_name = 'clm_dag' AND run_date = '2024-07-10'"
expect_ok "clear_run remove a reivindicação de todos os nós" "CALL conduit.clear_run('clm_dag', '2024-07-10')"
expect_value "nenhuma linha da data" "0" \
    "SELECT count(*) FROM dag_engine.run_claims WHERE dag_name = 'clm_dag' AND run_date = '2024-07-10'"

# ------------------------------------------------------------------------------
section "reivindicação sobrescrita no meio da run: o coordenador aborta"
deploy "$(spec clm_steal '[{"task_name":"clm_s","call_fn":"t_clm.steal"},
    {"task_name":"clm_after","call_fn":"t_clm.mark","call_args":["$1",{"literal":"after"}],"dependencies":["clm_s"]}]')"
expect_error "a run termina com erro de reivindicação perdida" \
    "a reivindicação da run [0-9]+ \(clm_steal em 2024-07-01\) passou ao nó 999" \
    "CALL conduit.run('clm_steal', '2024-07-01')"
expect_value "a task seguinte não rodou" "0" "$(RAN clm_steal 2024-07-01)"
expect_value "a run não é órfã: a data é do outro nó, recover_runs não a toma de volta" "0" \
    "SELECT count(*) FROM dag_engine.fn_orphaned_runs() WHERE dag_name = 'clm_steal'"
sql "UPDATE dag_engine.dag_runs SET status = 'FAILED' WHERE dag_name = 'clm_steal'" >/dev/null

# ------------------------------------------------------------------------------
section "recover_runs transfere a reivindicação da run órfã de outro nó"
expect_ok "run" "CALL conduit.run('clm_dag', '2024-07-06')"
# O nó 999 coordenava a run e caiu: RUNNING, sem lease, reivindicação dele
sql_script >/dev/null <<'SQL'
UPDATE dag_engine.dag_runs SET status = 'RUNNING', end_ts = NULL, coordinator_system_identifier = 999
WHERE dag_name = 'clm_dag' AND run_date = '2024-07-06';
UPDATE dag_engine.run_claims SET system_identifier = 999 WHERE dag_name = 'clm_dag' AND run_date = '2024-07-06';
SQL
expect_value "a run é órfã" "1" "SELECT count(*) FROM dag_engine.fn_orphaned_runs() WHERE dag_name = 'clm_dag'"
expect_ok "recover_runs" "CALL conduit.recover_runs()"
expect_value "a run terminou, e a data passou a este nó" "SUCCESS|$ME" \
    "SELECT r.status || '|' || c.system_identifier FROM conduit.runs r
     JOIN conduit.run_claims c USING (dag_name, run_date) WHERE r.dag_name = 'clm_dag' AND r.run_date = '2024-07-06'"
expect_value "a reivindicação do nó que caiu saiu: uma linha só" "1" \
    "SELECT count(*) FROM dag_engine.run_claims WHERE dag_name = 'clm_dag' AND run_date = '2024-07-06'"

# ------------------------------------------------------------------------------
section "reset_dag remove as reivindicações do DAG"
expect_true "há reivindicações de clm_dag" "SELECT count(*) > 0 FROM conduit.run_claims WHERE dag_name = 'clm_dag'"
reset_dags "${DAGS[@]}"
expect_value "nenhuma depois do reset" "0" \
    "SELECT count(*) FROM dag_engine.run_claims WHERE dag_name IN ('clm_dag', 'clm_orch', 'clm_steal')"

sql "DROP SCHEMA t_clm CASCADE" >/dev/null
finish
