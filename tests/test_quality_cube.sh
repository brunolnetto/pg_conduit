#!/bin/bash
# ==============================================================================
# Modelagem analítica (#67, #92): o cubo de qualidade de dados (gold_quality_cube) e
# conduit.quality. Grão: run × tabela × check × tentativa, a partir de contract_results;
# camada da tabela (conduit.set_layer); taxa de aprovação acumulada até cada run nas
# duas janelas do cubo de execução (dias e runs); seção no conduit.diagnose.
#
#   qc_main : qc_carga escreve t_qc.fato; contrato com not_null(id) (error) e a
#             expressão valor_positivo (warn). Defeitos injetados por data.
#   qc_orq  : dispara qc_main (família do orquestrador em conduit.quality)
# ==============================================================================
source "$(dirname "${BASH_SOURCE[0]}")/lib.sh"

DAGS=(qc_orq qc_main)
reset_dags "${DAGS[@]}"
run_of() { echo "(SELECT run_id FROM dag_engine.dag_runs WHERE dag_name = '$1' AND run_date = '$2')"; }
set_db_guc()   { sql "DO \$\$ BEGIN EXECUTE format('ALTER DATABASE %I SET $1 = %L', current_database(), '$2'); END \$\$" >/dev/null; }
reset_db_guc() { sql "DO \$\$ BEGIN EXECUTE format('ALTER DATABASE %I RESET $1', current_database()); END \$\$" >/dev/null; }

sql_script >/dev/null <<'SQL'
DROP SCHEMA IF EXISTS t_qc CASCADE;
CREATE SCHEMA t_qc;
CREATE TABLE t_qc.fato (d DATE, id INT, valor NUMERIC);
-- Defeitos injetados por dia: o que a carga escreve de errado em cada data
CREATE TABLE t_qc.defeito (d DATE PRIMARY KEY, tipo TEXT);
CREATE PROCEDURE t_qc.carga(p DATE) LANGUAGE plpgsql AS $$
DECLARE v_def TEXT := (SELECT tipo FROM t_qc.defeito WHERE d = p);
BEGIN
    DELETE FROM t_qc.fato WHERE d = p;
    INSERT INTO t_qc.fato
    SELECT p, CASE WHEN v_def = 'nulo' AND g <= 2 THEN NULL ELSE g END,
              CASE WHEN v_def = 'negativo' AND g = 1 THEN -1 ELSE g END
    FROM generate_series(1, 5) g;
END $$;
INSERT INTO t_qc.defeito VALUES ('2023-03-02', 'nulo'), ('2023-03-03', 'negativo');
SQL

CONTRACT='{"table": "t_qc.fato", "partition": "d", "columns": {"id": {"not_null": true}},
  "expressions": [{"name": "valor_positivo", "sql": "valor > 0", "severity": "warn"}]}'
deploy "$(spec qc_main '[{"task_name":"qc_carga","call_fn":"t_qc.carga"}]' "\"contracts\": [$CONTRACT]")"
expect_ok "a tabela entra na camada Silver" "SELECT conduit.set_layer('Silver', 't_qc.fato')"

for d in 01 02 03; do sql "CALL conduit.run('qc_main', '2023-03-$d', raise_on_failure => false)" >/dev/null; done
set_db_guc dag_engine.analytics_window_days 3
set_db_guc dag_engine.analytics_window_runs 2
expect_ok "janelas por GUC na run do dia 4" "CALL conduit.run('qc_main', '2023-03-04')"
reset_db_guc dag_engine.analytics_window_days
reset_db_guc dag_engine.analytics_window_runs
expect_ok "a tabela passa para a camada Gold" "SELECT conduit.set_layer('Gold', 't_qc.fato')"
expect_ok "run do dia 5" "CALL conduit.run('qc_main', '2023-03-05')"

# ------------------------------------------------------------------------------
section "Gold: gold_quality_cube"
expect_value "uma linha por run × tabela × check × tentativa, como em contract_results" "10|10" \
    "SELECT (SELECT count(*) FROM dag_medallion.gold_quality_cube WHERE dag_name = 'qc_main') || '|' ||
            (SELECT count(*) FROM conduit.contract_results WHERE dag_name = 'qc_main')"
expect_value "uma reprovação entra com as linhas reprovadas" \
    "qc_main|v1.0.0|INCREMENTAL|qc_main__contract_fato|1|t|t_qc.fato|not_null|id|error|FAIL|0|0|1|2" \
    "SELECT concat_ws('|', dag_name, version_tag, run_type, gate_task, attempt, is_final_attempt, table_name,
                      check_name, column_name, severity, status, passed, warned, failed, failing_rows)
     FROM dag_medallion.gold_quality_cube WHERE dag_name = 'qc_main' AND run_date = '2023-03-02' AND check_name = 'not_null'"
expect_value "um aviso conta como aviso, com as linhas reprovadas" "WARN|0|1|0|1" \
    "SELECT concat_ws('|', status, passed, warned, failed, failing_rows)
     FROM dag_medallion.gold_quality_cube WHERE dag_name = 'qc_main' AND run_date = '2023-03-03' AND column_name = 'valor_positivo'"
expect_value "aprovado: nenhuma linha reprovada" "6|6|0" \
    "SELECT count(*) || '|' || sum(passed) || '|' || sum(failing_rows)
     FROM dag_medallion.gold_quality_cube WHERE dag_name = 'qc_main' AND status = 'PASS' AND run_date <= '2023-03-04'"
expect_value "dimensões de data: dia da semana e mês" "4|2023-03-01" \
    "SELECT day_of_week || '|' || month FROM dag_medallion.gold_quality_cube
     WHERE dag_name = 'qc_main' AND run_date = '2023-03-02' AND check_name = 'not_null'"
expect_value "a camada vem de set_layer, a da primeira carga" "2023-03-01:Silver,2023-03-04:Silver,2023-03-05:Gold" \
    "SELECT string_agg(run_date || ':' || layer, ',' ORDER BY run_date) FROM dag_medallion.gold_quality_cube
     WHERE dag_name = 'qc_main' AND check_name = 'not_null' AND run_date IN ('2023-03-01', '2023-03-04', '2023-03-05')"
expect_value "janela por runs: aprovação acumulada até aquela run (padrão 20)" \
    "2023-03-01:1:100.00:20,2023-03-02:2:50.00:20,2023-03-03:3:66.67:20,2023-03-04:2:100.00:2,2023-03-05:5:80.00:20" \
    "SELECT string_agg(run_date || ':' || runs_evaluations || ':' || runs_pass_rate || ':' || window_runs, ',' ORDER BY run_date)
     FROM dag_medallion.gold_quality_cube WHERE dag_name = 'qc_main' AND check_name = 'not_null'"
expect_value "janela por dias: aprovação acumulada até aquela run (padrão 30)" \
    "2023-03-01:1:100.00:30,2023-03-02:2:50.00:30,2023-03-03:3:66.67:30,2023-03-04:3:66.67:3,2023-03-05:5:80.00:30" \
    "SELECT string_agg(run_date || ':' || days_evaluations || ':' || days_pass_rate || ':' || window_days, ',' ORDER BY run_date)
     FROM dag_medallion.gold_quality_cube WHERE dag_name = 'qc_main' AND check_name = 'not_null'"
expect_value "aviso, reprovação e linhas reprovadas na janela" "20.00|0.00|1|20.00|2" \
    "SELECT (SELECT runs_warn_rate || '|' || runs_fail_rate || '|' || runs_failing_rows FROM dag_medallion.gold_quality_cube
             WHERE dag_name = 'qc_main' AND run_date = '2023-03-05' AND column_name = 'valor_positivo') || '|' ||
            (SELECT days_fail_rate || '|' || days_failing_rows FROM dag_medallion.gold_quality_cube
             WHERE dag_name = 'qc_main' AND run_date = '2023-03-05' AND column_name = 'id')"
expect_value "a taxa por check bate com conduit.contract_results" \
    "$(value "SELECT string_agg(check_name || ':' || round(100.0 * count_pass / total, 2), ',' ORDER BY check_name)
              FROM (SELECT check_name, count(*) FILTER (WHERE status = 'PASS') AS count_pass, count(*) AS total
                    FROM conduit.contract_results WHERE dag_name = 'qc_main' GROUP BY check_name) x")" \
    "SELECT string_agg(check_name || ':' || runs_pass_rate, ',' ORDER BY check_name)
     FROM dag_medallion.gold_quality_cube WHERE dag_name = 'qc_main' AND run_date = '2023-03-05'"
expect_value "a linha histórica não muda quando o histórico cresce" "1|100.00" \
    "SELECT runs_evaluations || '|' || runs_pass_rate FROM dag_medallion.gold_quality_cube
     WHERE dag_name = 'qc_main' AND run_date = '2023-03-01' AND check_name = 'not_null'"
expect_ok "proc_upsert_quality_cube reexecutado" "CALL dag_medallion.proc_upsert_quality_cube($(value "SELECT $(run_of qc_main 2023-03-02)"))"
expect_value "é idempotente" "10" "SELECT count(*) FROM dag_medallion.gold_quality_cube WHERE dag_name = 'qc_main'"
expect_ok "catchup" "CALL conduit.catchup('qc_main', '2023-04-01', '2023-04-02')"
expect_value "BACKFILL também carrega o cubo" "4|BACKFILL" \
    "SELECT count(*) || '|' || max(run_type) FROM dag_medallion.gold_quality_cube
     WHERE dag_name = 'qc_main' AND run_date >= '2023-04-01'"

# ------------------------------------------------------------------------------
section "API: conduit.quality"
expect_value "as checagens do DAG" "14" "SELECT count(*) FROM conduit.quality('qc_main')"
expect_value "a mesma linha do cubo" "Gold|PASS|v1.0.0|80.00|80.00" \
    "SELECT concat_ws('|', layer, status, version, runs_pass_rate, days_pass_rate) FROM conduit.quality('qc_main')
     WHERE run_date = '2023-03-05' AND check_name = 'not_null'"
expect_value "aprovação por camada ao longo do tempo (a recarga do dia 2 manteve Silver)" "2023-03-02:Silver:50.00,2023-03-05:Gold:100.00" \
    "SELECT string_agg(run_date || ':' || layer || ':' || rate, ',' ORDER BY run_date)
     FROM (SELECT run_date, layer, round(100.0 * sum(passed) / count(*), 2) AS rate FROM conduit.quality('qc_main')
           WHERE run_date IN ('2023-03-02', '2023-03-05') GROUP BY run_date, layer) x"
deploy "$(spec qc_orq '[{"task_name":"qc_go","trigger":"qc_main"}]')"
expect_ok "run do orquestrador" "CALL conduit.run('qc_orq', '2023-05-01')"
expect_value "com a família do orquestrador, dag_name em cada linha" "qc_main:16" \
    "SELECT string_agg(DISTINCT dag_name, ',') || ':' || count(*) FROM conduit.quality('qc_orq')"
expect_error "DAG inexistente" 'DAG "qc_nada" não encontrado' "SELECT * FROM conduit.quality('qc_nada')"

# ------------------------------------------------------------------------------
section "conduit.diagnose"
expect_value "seção quality: a última checagem de cada check, piores primeiro" \
    "expression:valor_positivo:Gold:2023-05-01:PASS:8:87.50,not_null:id:Gold:2023-05-01:PASS:8:87.50" \
    "SELECT string_agg(concat_ws(':', e->>'check_name', e->>'column_name', e->>'layer', e->>'last_run_date', e->>'last_status',
                                 e->>'runs_evaluations', e->>'runs_pass_rate'), ',' ORDER BY i)
     FROM jsonb_array_elements(conduit.diagnose('qc_main')->'quality') WITH ORDINALITY x(e, i)"
expect_value "num orquestrador, inclui os DAGs que ele dispara" "2" \
    "SELECT jsonb_array_length(conduit.diagnose('qc_orq')->'quality')"
MD=$(value "SELECT conduit.diagnose('qc_main', 'markdown')")
if grep -q '^## Qualidade de dados por check$' <<<"$MD" \
   && grep -q '^| dag_name | layer | table_name | check_name | column_name | severity | last_run_date | last_status |' <<<"$MD" \
   && grep -q '^| qc_main | Gold | t_qc.fato | not_null | id | error | 2023-05-01 | PASS |' <<<"$MD"; then
    pass "markdown: seção de qualidade com as colunas e as linhas"
else fail "markdown: seção de qualidade com as colunas e as linhas" "$MD"; fi

# ------------------------------------------------------------------------------
section "Limpeza"
expect_ok "clear_run" "CALL conduit.clear_run('qc_main', '2023-03-05')"
expect_value "clear_run limpa o cubo da run" "0" \
    "SELECT count(*) FROM dag_medallion.gold_quality_cube WHERE dag_name = 'qc_main' AND run_date = '2023-03-05'"
reset_dags "${DAGS[@]}"
expect_value "reset_dag limpa o cubo do DAG" "0" "SELECT count(*) FROM dag_medallion.gold_quality_cube WHERE dag_name LIKE 'qc\_%'"

sql "SELECT conduit.unset_layer('t_qc.fato')" >/dev/null
sql "DROP SCHEMA t_qc CASCADE" >/dev/null
finish
