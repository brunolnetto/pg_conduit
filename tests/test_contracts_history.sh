#!/bin/bash
# ==============================================================================
# Data contracts relativos ao histórico da própria tabela (#36): "volume" compara as
# linhas da partição da data com a média das partições dos dias anteriores (com
# calibração), e "freshness" confere a idade da última partição em relação à data da
# run — para tabelas que o DAG escreve e, sobretudo, fontes que ele só lê (consumer).
# ==============================================================================
source "$(dirname "${BASH_SOURCE[0]}")/lib.sh"

DAGS=(ch_vol ch_fresh ch_val)
reset_dags "${DAGS[@]}"

sql_script >/dev/null <<'SQL'
DROP SCHEMA IF EXISTS t_ch CASCADE;
CREATE SCHEMA t_ch;
CREATE TABLE t_ch.eventos (d DATE, k INT);
CREATE TABLE t_ch.plano (d DATE PRIMARY KEY, n INT);      -- linhas que a carga escreve por dia (padrão 10)
CREATE TABLE t_ch.fonte (ts TIMESTAMP, v INT);             -- fonte externa, partição TIMESTAMP
CREATE TABLE t_ch.resumo (d DATE, n BIGINT);
CREATE PROCEDURE t_ch.carga(p DATE) LANGUAGE sql AS $$
    DELETE FROM t_ch.eventos WHERE d = p;
    INSERT INTO t_ch.eventos SELECT p, g FROM generate_series(1, COALESCE((SELECT n FROM t_ch.plano WHERE d = p), 10)) g;
$$;
CREATE PROCEDURE t_ch.resume(p DATE) LANGUAGE sql AS $$
    DELETE FROM t_ch.resumo WHERE d = p;
    INSERT INTO t_ch.resumo SELECT p, count(*) FROM t_ch.fonte WHERE ts < p + 1;
$$;
-- fonte com partições de 2024-08-01 a 2024-08-10
INSERT INTO t_ch.fonte SELECT '2024-08-01'::DATE + g + interval '6 hours', g FROM generate_series(0, 9) g;
SQL

VOL='{"table": "t_ch.eventos", "partition": "d", "volume": {"min_pct": 50, "max_pct": 200, "min_history": 3}}'
vol_spec()   { spec ch_vol '[{"task_name":"ch_carga","call_fn":"t_ch.carga"}]' "\"contracts\": [${1:-$VOL}]"; }
FRESH='{"table": "t_ch.fonte", "role": "consumer", "partition": "ts", "freshness": {"max_age_days": 1}}'
fresh_spec() { spec ch_fresh '[{"task_name":"ch_resume","call_fn":"t_ch.resume"}]' "\"contracts\": [${1:-$FRESH}]"; }
bad() { expect_error "$1" "$2" "SELECT conduit.validate_spec('$(vol_spec "$3" | sed "s/'/''/g")')"; }
volume_of() { echo "SELECT status || '|' || failing_rows || '|' || detail FROM conduit.contract_results
                    WHERE dag_name = 'ch_vol' AND run_date = '$1' AND check_name = 'volume' ORDER BY attempt DESC LIMIT 1"; }

section "Validação"
bad "volume sem partition" '"volume" exige "partition"' '{"table":"t_ch.eventos","volume":{"min_pct":50}}'
bad "freshness sem partition" '"freshness" exige "partition"' '{"table":"t_ch.eventos","freshness":{"max_age_days":1}}'
bad "volume sem limite" '"volume" deve ser' '{"table":"t_ch.eventos","partition":"d","volume":{"window_days":7}}'
bad "volume com min > max" '"volume" deve ser' '{"table":"t_ch.eventos","partition":"d","volume":{"min_pct":80,"max_pct":20}}'
bad "min_history maior que a janela" '"volume" deve ser' '{"table":"t_ch.eventos","partition":"d","volume":{"min_pct":50,"window_days":2,"min_history":3}}'
bad "chave desconhecida em volume" '"volume" deve ser' '{"table":"t_ch.eventos","partition":"d","volume":{"min":50}}'
bad "freshness negativo" '"freshness" deve ser \{"max_age_days": n\}' '{"table":"t_ch.eventos","partition":"d","freshness":{"max_age_days":-1}}'
bad "freshness sem max_age_days" '"freshness" deve ser \{"max_age_days": n\}' '{"table":"t_ch.eventos","partition":"d","freshness":{}}'

section "volume: relativo à média dos dias anteriores"
deploy "$(vol_spec)"
for d in 01 02 03; do expect_ok "dia $d (calibrando)" "CALL conduit.run('ch_vol', '2024-08-$d')"; done
expect_value "com 2 dias de histórico ainda calibra (min_history 3)" "PASS|10|10 linha(s); calibrando: 2 dia(s) de histórico na janela" \
    "$(volume_of 2024-08-03)"
expect_ok "dia 04, volume normal" "CALL conduit.run('ch_vol', '2024-08-04')"
expect_match "dia 04: 100% da média de 3 dias" '^PASS\|10\|10 linha\(s\), 100\.0% da média de 3 dia\(s\) \(10\.0\)' "$(volume_of 2024-08-04)"
sql "INSERT INTO t_ch.plano VALUES ('2024-08-05', 4), ('2024-08-06', 15), ('2024-08-07', 30)" >/dev/null
expect_ok "dia 05 com 4 linhas: falha sem erro" "CALL conduit.run('ch_vol', '2024-08-05', raise_on_failure => false)"
expect_match "40% < min_pct 50: FAIL" '^FAIL\|4\|4 linha\(s\), 40\.0% da média de 4 dia\(s\)' "$(volume_of 2024-08-05)"
expect_ok "dia 06 com 15 linhas" "CALL conduit.run('ch_vol', '2024-08-06')"
expect_match "dentro da faixa (a média inclui o dia baixo)" '^PASS\|15\|15 linha\(s\), 170\.5% da média de 5 dia\(s\) \(8\.8\)' "$(volume_of 2024-08-06)"
expect_ok "dia 07 com 30 linhas: falha sem erro" "CALL conduit.run('ch_vol', '2024-08-07', raise_on_failure => false)"
expect_match "acima de max_pct 200: FAIL" '^FAIL\|30\|' "$(volume_of 2024-08-07)"
expect_value "a janela conta só os dias com linhas antes da data" "PASS" \
    "SELECT status FROM dag_engine.fn_eval_contract('$VOL'::JSONB || '{\"volume\": {\"min_pct\": 50, \"window_days\": 2, \"min_history\": 1}}', '2024-08-20')
     WHERE check_name = 'volume'"
expect_match "sem data: a última partição" 'volume\|FAIL\|30' \
    "SELECT check_name || '|' || status || '|' || failing_rows FROM conduit.check_contract('ch_vol', 't_ch.eventos')"

section "freshness: fonte lida pelo DAG (consumer)"
deploy "$(fresh_spec)"
expect_ok "última partição (08-10) a 1 dia de 08-11" "CALL conduit.run('ch_fresh', '2024-08-11')"
expect_match "freshness PASS" '^PASS\|última partição 2024-08-10: 1 dia\(s\) antes de 2024-08-11' \
    "SELECT status || '|' || detail FROM conduit.contract_results WHERE dag_name = 'ch_fresh' AND run_date = '2024-08-11'"
expect_ok "3 dias de atraso em 08-13: falha sem erro" "CALL conduit.run('ch_fresh', '2024-08-13', raise_on_failure => false)"
expect_value "portão FAILED e a leitora não roda" "ch_fresh__contract_fonte:FAILED,ch_resume:UPSTREAM_FAILED" \
    "SELECT string_agg(task_name || ':' || status, ',' ORDER BY task_name) FROM conduit.run_status('ch_fresh', '2024-08-13')"
expect_ok "backfill de 08-05: partições futuras não contam" "CALL conduit.run('ch_fresh', '2024-08-05')"
expect_match "… mede a idade em relação à data da run" 'última partição 2024-08-05: 0 dia' \
    "SELECT detail FROM conduit.contract_results WHERE dag_name = 'ch_fresh' AND run_date = '2024-08-05'"
expect_match "sem data: relativo a hoje" '^FAIL\|última partição 2024-08-10' \
    "SELECT status || '|' || detail FROM conduit.check_contract('ch_fresh', 't_ch.fonte')"
expect_match "tabela sem partição até a data" '^FAIL\|nenhuma partição até 2024-07-01' \
    "SELECT status || '|' || detail FROM conduit.check_contract('ch_fresh', 't_ch.fonte', '2024-07-01')"

reset_dags "${DAGS[@]}"
sql "DROP SCHEMA t_ch CASCADE" >/dev/null
finish
