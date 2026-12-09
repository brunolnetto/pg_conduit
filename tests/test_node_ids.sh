#!/bin/bash
# ==============================================================================
# IDs sem colisão entre primários (#101, parte da #76): conduit.configure_node(índice,
# quantidade) ajusta toda sequência do motor para INCREMENT BY quantidade, com o
# próximo valor ≡ índice (mod quantidade) e acima do maior valor já usado (na sequência
# ou na coluna, que pode ter linhas replicadas de outro nó). A configuração fica numa
# tabela local e é reaplicada pela reinstalação do motor; conduit.diagnose a mostra.
# A comparação com pg_sequences pega qualquer sequência nova do motor sem o ajuste.
# ==============================================================================
source "$(dirname "${BASH_SOURCE[0]}")/lib.sh"
PROJECT_ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
# shellcheck source=../scripts/expand_sql.sh
source "$PROJECT_ROOT/scripts/expand_sql.sh"

DAGS=(ni_dag ni_dag2)
reset_dags "${DAGS[@]}"
sql_script >/dev/null <<'SQL'
DROP SCHEMA IF EXISTS t_ni CASCADE;
CREATE SCHEMA t_ni;
CREATE PROCEDURE t_ni.ok(p DATE) LANGUAGE plpgsql AS $$ BEGIN NULL; END $$;
SQL
ENGINE_SEQS="FROM pg_sequences WHERE schemaname IN ('conduit', 'dag_engine', 'dag_medallion', 'dag_semantic')"
alert() { echo "INSERT INTO dag_engine.alert_log (alert_type, task_name, run_date, payload, dag_name)
                VALUES ('HEALTH_DEGRADED', 'ni_a', '2024-03-01', '{}', 'ni_dag') RETURNING alert_id"; }

deploy "$(spec ni_dag '[{"task_name":"ni_a","call_fn":"t_ni.ok"}]')"
expect_ok "run antes da configuração" "CALL conduit.run('ni_dag', '2024-03-01')"
sql "$(alert)" >/dev/null
MAX_RUN=$(value "SELECT max(run_id) FROM dag_engine.dag_runs")
MAX_VER=$(value "SELECT max(version_id) FROM dag_engine.dag_versions")
MAX_ALERT=$(value "SELECT max(alert_id) FROM dag_engine.alert_log")

# ------------------------------------------------------------------------------
section "parâmetros inválidos são recusados"
expect_error "índice igual à quantidade" 'índice de nó 3 inválido' "SELECT * FROM conduit.configure_node(3, 3)"
expect_error "índice negativo" 'índice de nó -1 inválido' "SELECT * FROM conduit.configure_node(-1, 3)"
expect_error "quantidade menor que 1" 'quantidade de nós 0 inválida' "SELECT * FROM conduit.configure_node(0, 0)"
expect_error "parâmetros nulos" 'quantidade de nós <NULL> inválida' "SELECT * FROM conduit.configure_node(0, NULL)"
expect_error "numa réplica, recusa com a guarda de primário" 'este nó é uma réplica' \
    "SET dag_engine.test_as_replica = on; SELECT * FROM conduit.configure_node(0, 2)"
expect_value "nada foi configurado" "0" "SELECT count(*) FROM dag_engine.node_config"

# ------------------------------------------------------------------------------
section "configure_node(2, 3): toda sequência do motor intercalada"
expect_true "devolve uma linha por sequência do motor, cada próximo valor ≡ 2 (mod 3)" \
    "SELECT count(*) = (SELECT count(*) $ENGINE_SEQS) AND bool_and(next_value % 3 = 2)
     FROM conduit.configure_node(2, 3)"
expect_value "toda sequência do motor (pg_sequences) tem INCREMENT BY 3" "" \
    "SELECT string_agg(schemaname || '.' || sequencename || '=' || increment_by, ', ') $ENGINE_SEQS AND increment_by <> 3"
expect_value "configuração gravada" "2|3" "SELECT node_index || '|' || node_count FROM dag_engine.node_config"

deploy "$(spec ni_dag '[{"task_name":"ni_a","call_fn":"t_ni.ok"},{"task_name":"ni_b","call_fn":"t_ni.ok","dependencies":["ni_a"]}]')"
deploy "$(spec ni_dag2 '[{"task_name":"ni2_a","call_fn":"t_ni.ok"}]')"
expect_ok "run depois da configuração" "CALL conduit.run('ni_dag', '2024-03-02')"
NEW_ALERT=$(value "$(alert)" | head -1)
expect_true "novo run_id ≡ 2 (mod 3) e maior que os existentes" \
    "SELECT run_id % 3 = 2 AND run_id > $MAX_RUN FROM dag_engine.dag_runs WHERE dag_name = 'ni_dag' AND run_date = '2024-03-02'"
expect_true "novos version_id ≡ 2 (mod 3) e maiores que os existentes" \
    "SELECT bool_and(version_id % 3 = 2 AND version_id > $MAX_VER) FROM dag_engine.dag_versions
     WHERE version_id > $MAX_VER"
expect_true "novo alert_id ≡ 2 (mod 3) e maior que os existentes" "SELECT $NEW_ALERT % 3 = 2 AND $NEW_ALERT > $MAX_ALERT"
expect_true "novos task_id ≡ 2 (mod 3)" \
    "SELECT bool_and(task_id % 3 = 2) FROM dag_engine.tasks WHERE dag_name = 'ni_dag2'"

# Uma linha replicada de outro nó (índice 1) com id acima do da sequência local
sql "INSERT INTO dag_engine.alert_log (alert_id, alert_type, payload) VALUES ($NEW_ALERT + 299, 'HEALTH_DEGRADED', '{}')" >/dev/null
expect_true "reconfigurar segue acima do maior valor da coluna, mesmo vindo de outro nó" \
    "SELECT next_value > $NEW_ALERT + 299 AND next_value % 3 = 2 FROM conduit.configure_node(2, 3)
     WHERE sequence_name = 'dag_engine.alert_log_alert_id_seq'"

# ------------------------------------------------------------------------------
section "conduit.diagnose mostra o nó"
expect_value "node traz índice e quantidade, e as sequências alinhadas" "2|3|true" \
    "SELECT (d->'node'->>'node_index') || '|' || (d->'node'->>'node_count') || '|' || (d->'node'->>'ids_interleaved')
     FROM conduit.diagnose('ni_dag') d"
expect_match "markdown cita o nó entre os primários" 'nó 2 de 3' "SELECT conduit.diagnose('ni_dag', 'markdown')"
sql "ALTER SEQUENCE dag_engine.alert_log_alert_id_seq INCREMENT BY 1" >/dev/null
expect_value "uma sequência desalinhada aparece no diagnóstico" "false" \
    "SELECT conduit.diagnose('ni_dag')->'node'->>'ids_interleaved'"

# ------------------------------------------------------------------------------
section "a reinstalação do motor mantém (e reaplica) a configuração"
if [[ "${INSTALL:-script}" == "extension" ]]; then
    # ALTER EXTENSION UPDATE reaplica o mesmo script: coberto por scripts/test_extension.sh
    pass "instalação por extensão: reinstalação testada em scripts/test_extension.sh"
else
    # uma classe da semente removida (ou ausente num nó) volta na reinstalação
    sql "DELETE FROM dag_medallion.dim_error_class WHERE error_class_name = 'DEADLOCK'" >/dev/null
    if out=$(expand_sql "$PROJECT_ROOT/pg_conduit.sql" | $PSQL -X -q -v ON_ERROR_STOP=1 2>&1 >/dev/null); then
        pass "pg_conduit.sql reaplicado"
    else fail "pg_conduit.sql reaplicado" "$out"; fi
    expect_value "configuração mantida" "2|3" "SELECT node_index || '|' || node_count FROM dag_engine.node_config"
    expect_value "toda sequência do motor segue com INCREMENT BY 3 (a desalinhada foi reajustada)" "" \
        "SELECT string_agg(schemaname || '.' || sequencename || '=' || increment_by, ', ') $ENGINE_SEQS AND increment_by <> 3"
    expect_ok "run depois da reinstalação" "CALL conduit.run('ni_dag', '2024-03-03')"
    # #104/#110: a semente de dim_error_class tem chaves fixas, iguais em todos os nós, para
    # que a replicação entre primários não traga a mesma classe com outra chave
    expect_value "a semente de dim_error_class volta com a chave fixa (não a da sequência)" \
        "1:DEADLOCK,2:TIMEOUT,3:FK_VIOLATION,4:RELATION_MISSING,5:NULL_VIOLATION,6:SYNTAX_ERROR,7:UNKNOWN" \
        "SELECT string_agg(error_class_sk || ':' || error_class_name, ',' ORDER BY error_class_sk)
         FROM dag_medallion.dim_error_class WHERE error_class_sk <= 7 OR error_class_name = 'DEADLOCK'"
    expect_true "run_id da reinstalação ≡ 2 (mod 3)" \
        "SELECT run_id % 3 = 2 FROM dag_engine.dag_runs WHERE dag_name = 'ni_dag' AND run_date = '2024-03-03'"
fi

# ------------------------------------------------------------------------------
section "configure_node(0, 1) volta a um nó só"
expect_true "devolve os próximos valores, consecutivos de novo" \
    "SELECT bool_and(next_value >= 1) AND count(*) = (SELECT count(*) $ENGINE_SEQS) FROM conduit.configure_node(0, 1)"
expect_value "toda sequência do motor volta a INCREMENT BY 1" "" \
    "SELECT string_agg(schemaname || '.' || sequencename || '=' || increment_by, ', ') $ENGINE_SEQS AND increment_by <> 1"
expect_value "diagnose: nó 0 de 1" "0|1|true" \
    "SELECT (d->'node'->>'node_index') || '|' || (d->'node'->>'node_count') || '|' || (d->'node'->>'ids_interleaved')
     FROM conduit.diagnose('ni_dag') d"

reset_dags "${DAGS[@]}"
sql "DROP SCHEMA IF EXISTS t_ni CASCADE" >/dev/null
finish
