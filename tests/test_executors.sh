#!/bin/bash
# ==============================================================================
# Executores remotos (#77): tasks com "executor" rodam em outro servidor (aqui, outro
# banco do mesmo servidor faz o papel do executor; o job "executors" do CI usa dois
# containers). O coordenador abre a conexão no executor, chama a rotina lá e grava o
# status pela própria conexão: o executor não tem as tabelas de estado.
# ==============================================================================
source "$(dirname "${BASH_SOURCE[0]}")/lib.sh"

# Bancos auxiliares com o nome do banco de teste: execuções paralelas não colidem
EXDB="$(value "SELECT current_database()")_exec"
PLAINDB="${EXDB}_plain"
EXQ="$PSQL -d $EXDB"          # o último -d vale
PLAINQ="$PSQL -d $PLAINDB"
dsn_for() { echo "replace(dag_engine.fn_worker_dsn(), 'dbname=' || current_database(), 'dbname=$1')"; }

DAGS=(rx_dag rx_chunk rx_retry rx_boom rx_down rx_plain rx_lin)
reset_dags "${DAGS[@]}"
sql "SELECT conduit.unset_executor(name) FROM conduit.executors WHERE name LIKE 'ex\_%'" >/dev/null 2>&1
for db in $EXDB $PLAINDB; do
    sql "DROP DATABASE IF EXISTS $db WITH (FORCE)" >/dev/null
    sql "CREATE DATABASE $db" >/dev/null
done

# Executor: só as rotinas das tasks (sem pg_conduit)
$EXQ -X -q -v ON_ERROR_STOP=1 >/dev/null <<'SQL'
CREATE SCHEMA t_rx;
CREATE TABLE t_rx.out (d DATE, db TEXT, task TEXT);
CREATE TABLE t_rx.src (id INT);
INSERT INTO t_rx.src SELECT generate_series(1, 10);
CREATE TABLE t_rx.chunked (id INT, d DATE);
-- Sequência: nextval sobrevive ao rollback da tentativa que falha
CREATE SEQUENCE t_rx.tries;
CREATE PROCEDURE t_rx.load(p DATE) LANGUAGE plpgsql AS $$
BEGIN
    INSERT INTO t_rx.out VALUES (p, current_database(), 'load');
    PERFORM conduit.report_rows(5);
END $$;
CREATE FUNCTION t_rx.count_fn(p DATE) RETURNS BIGINT LANGUAGE sql AS $$ SELECT 7::BIGINT $$;
CREATE PROCEDURE t_rx.reader(p DATE) LANGUAGE sql AS $$ SELECT count(*) FROM t_rx.out $$;
-- plpgsql: conduit.in_chunk só existe no executor depois de install_executor
CREATE PROCEDURE t_rx.part(p DATE) LANGUAGE plpgsql AS $$
BEGIN
    INSERT INTO t_rx.chunked SELECT id, conduit.run_date() FROM t_rx.src WHERE conduit.in_chunk(id);
END $$;
CREATE PROCEDURE t_rx.flaky(p DATE) LANGUAGE plpgsql AS $$
BEGIN
    IF nextval('t_rx.tries') < 2 THEN RAISE EXCEPTION 'falha transitória no executor'; END IF;
END $$;
CREATE PROCEDURE t_rx.boom(p DATE) LANGUAGE plpgsql AS $$ BEGIN RAISE EXCEPTION 'boom no executor'; END $$;
SQL
# Executor sem o helper (install_executor não rodado): só a rotina
$PLAINQ -X -q -v ON_ERROR_STOP=1 >/dev/null <<'SQL'
CREATE SCHEMA t_rx;
CREATE FUNCTION t_rx.count_fn(p DATE) RETURNS BIGINT LANGUAGE sql AS $$ SELECT 3::BIGINT $$;
SQL

# ------------------------------------------------------------------------------
section "registro de executores"
expect_ok "set_executor" "SELECT conduit.set_executor('ex_b', $(dsn_for $EXDB) || ' password=segredo')"
expect_ok "set_executor substitui o DSN" "SELECT conduit.set_executor('ex_b', $(dsn_for $EXDB))"
expect_ok "executor sem helper" "SELECT conduit.set_executor('ex_plain', $(dsn_for $PLAINDB))"
expect_ok "executor fora do ar" "SELECT conduit.set_executor('ex_down', 'host=/nao/existe port=1 dbname=x connect_timeout=2')"
expect_value "conduit.executors lista os três" "ex_b,ex_down,ex_plain" \
    "SELECT string_agg(name, ',' ORDER BY name) FROM conduit.executors WHERE name LIKE 'ex\_%'"
sql "SELECT conduit.set_executor('ex_pw', 'host=x password=segredo dbname=y')" >/dev/null
expect_value "a senha não aparece em conduit.executors" "host=x password=*** dbname=y" \
    "SELECT dsn FROM conduit.executors WHERE name = 'ex_pw'"
expect_ok "unset_executor" "SELECT conduit.unset_executor('ex_pw')"
expect_error "nome inválido" "nome de executor inválido" "SELECT conduit.set_executor('Ex:B', 'host=x')"
expect_ok "install_executor instala o helper" "SELECT conduit.install_executor('ex_b')"
expect_value "o executor tem o helper e as funções de contexto" "t|t|t" \
    "SELECT * FROM dblink($(dsn_for $EXDB), 'SELECT to_regprocedure(''conduit_executor.run_task(text,text,jsonb)'') IS NOT NULL,
            to_regprocedure(''conduit.run_date()'') IS NOT NULL, to_regprocedure(''conduit.in_chunk(anyelement)'') IS NOT NULL')
     AS r(a BOOLEAN, b BOOLEAN, c BOOLEAN)"
expect_ok "install_executor é idempotente" "SELECT conduit.install_executor('ex_b')"

# ------------------------------------------------------------------------------
section "validação no deploy"
expect_error "executor não registrado" 'executor "ex_nada" .*não está registrado' \
    "$(deploy_sql "$(spec rx_x '[{"task_name":"a","call_fn":"t_rx.load","executor":"ex_nada"}]')")"
expect_error "rotina inexistente no executor" 'call_fn "t_rx.nada" .*não existe no executor "ex_b"' \
    "$(deploy_sql "$(spec rx_x '[{"task_name":"a","call_fn":"t_rx.nada","executor":"ex_b"}]')")"
expect_error "trigger não roda em executor" '"executor" não vale para tasks de disparo' \
    "$(deploy_sql "$(spec rx_x '[{"task_name":"a","trigger":"rx_dag","executor":"ex_b"}]')")"

# ------------------------------------------------------------------------------
section "tasks no executor"
deploy "$(spec rx_dag '[{"task_name":"a","call_fn":"t.ok"},
    {"task_name":"b","call_fn":"t_rx.load","executor":"ex_b","dependencies":["a"]},
    {"task_name":"c","call_fn":"t_rx.count_fn","executor":"ex_b","dependencies":["a"]},
    {"task_name":"d","call_fn":"t.ok","dependencies":["b","c"]}]')"
expect_ok "run" "CALL conduit.run('rx_dag', '2024-08-01')"
expect_value "a rotina rodou no executor, com a data da run" "2024-08-01|$EXDB" \
    "SELECT * FROM dblink($(dsn_for $EXDB), 'SELECT d::TEXT, db FROM t_rx.out WHERE task = ''load''') AS r(d TEXT, db TEXT)"
expect_value "o banco do coordenador não foi tocado pela task remota" "f" "SELECT to_regclass('t_rx.out') IS NOT NULL"
expect_value "volume: report_rows no executor (b) e retorno da função (c)" "b:5,c:7" \
    "SELECT string_agg(task_name || ':' || rows_processed, ',' ORDER BY task_name)
     FROM conduit.run_status('rx_dag', '2024-08-01') WHERE task_name IN ('b', 'c')"
expect_match "o worker é uma conexão do pool no executor" "^dag_pool_[0-9]+_[0-9]+@ex_b$" \
    "SELECT worker FROM conduit.run_status('rx_dag', '2024-08-01') WHERE task_name = 'b'"
expect_value "todas em SUCCESS" "SUCCESS|4" \
    "SELECT status || '|' || tasks_succeeded FROM conduit.runs WHERE dag_name = 'rx_dag'"

# ------------------------------------------------------------------------------
section "chunks no executor: conduit.in_chunk e conduit.run_date pelos GUCs da sessão"
deploy "$(spec rx_chunk '[{"task_name":"p","call_fn":"t_rx.part","executor":"ex_b","chunk_config":{"method":"hash","buckets":3}}]')"
expect_ok "run" "CALL conduit.run('rx_chunk', '2024-08-02')"
expect_value "os 3 chunks cobrem as 10 linhas, sem repetir, com a data da run" "10|10|2024-08-02" \
    "SELECT * FROM dblink($(dsn_for $EXDB), 'SELECT count(*), count(DISTINCT id), max(d)::TEXT FROM t_rx.chunked')
     AS r(n BIGINT, k BIGINT, d TEXT)"

# ------------------------------------------------------------------------------
section "falhas no executor"
deploy "$(spec rx_retry '[{"task_name":"f","call_fn":"t_rx.flaky","executor":"ex_b","max_retries":1,"retry_delay_seconds":0}]')"
expect_ok "falha transitória: retry" "CALL conduit.run('rx_retry', '2024-08-03')"
expect_value "SUCCESS na tentativa 2" "SUCCESS|2" \
    "SELECT status || '|' || attempt FROM conduit.run_status('rx_retry', '2024-08-03')"
deploy "$(spec rx_boom '[{"task_name":"x","call_fn":"t_rx.boom","executor":"ex_b"},
    {"task_name":"y","call_fn":"t.ok","dependencies":["x"]}]')"
expect_error "erro da rotina remota falha a run" "terminou com status FAILED" "CALL conduit.run('rx_boom', '2024-08-03')"
expect_match "a mensagem remota chega ao primeiro erro; a dependente vira UPSTREAM_FAILED" "^x: .*boom no executor\|UPSTREAM_FAILED$" \
    "SELECT r.first_error || '|' || (SELECT status FROM conduit.run_status('rx_boom', '2024-08-03') WHERE task_name = 'y')
     FROM conduit.runs r WHERE dag_name = 'rx_boom'"
expect_ok "a conexão que levou o erro não atrapalha a run seguinte" "CALL conduit.run('rx_dag', '2024-08-04')"

out=$(sql "$(deploy_sql "$(spec rx_down '[{"task_name":"z","call_fn":"t_rx.load","executor":"ex_down","max_retries":1,"retry_delay_seconds":0}]')")")
if grep -q "não foi possível conferir" <<<"$out"; then pass "deploy com executor fora do ar: aviso, não erro"
else fail "deploy com executor fora do ar: aviso, não erro" "$out"; fi
expect_error "executor fora do ar falha a run" "terminou com status FAILED" "CALL conduit.run('rx_down', '2024-08-05')"
expect_match "com erro claro, depois do retry" '^FAILED\|2\|executor "ex_down" indisponível' \
    "SELECT status || '|' || attempt || '|' || error FROM conduit.run_status('rx_down', '2024-08-05')"

# ------------------------------------------------------------------------------
section "executor sem o helper: só a rotina"
deploy "$(spec rx_plain '[{"task_name":"c","call_fn":"t_rx.count_fn","executor":"ex_plain"}]')"
expect_ok "run" "CALL conduit.run('rx_plain', '2024-08-06')"
expect_value "o retorno da função vira o volume" "SUCCESS|3" \
    "SELECT status || '|' || rows_processed FROM conduit.run_status('rx_plain', '2024-08-06')"

# ------------------------------------------------------------------------------
section "linhagem lida no catálogo do executor"
expect_value "fn_task_ref: executor:schema.rotina numa task remota" "ex_b:t_rx.load|t_rx.load"     "SELECT dag_engine.fn_task_ref('t_rx.load', 'ex_b') || '|' || dag_engine.fn_task_ref('t_rx.load', NULL)"
expect_value "fn_lineage_candidates lê o texto sem conferir o catálogo" "READ|s|a,WRITE|public|b"     "SELECT string_agg(direction || '|' || table_schema || '|' || table_name, ',' ORDER BY direction)
     FROM dag_engine.fn_lineage_candidates('INSERT INTO b SELECT * FROM s.a')"
expect_value "fn_table_lineage de uma rotina remota" "WRITE|ex_b:t_rx|out" \
    "SELECT direction || '|' || table_schema || '|' || table_name FROM dag_engine.fn_table_lineage('ex_b:t_rx.load') WHERE direction = 'WRITE'"
out=$(sql "$(deploy_sql "$(spec rx_lin '[{"task_name":"w","call_fn":"t_rx.load","executor":"ex_b"},
    {"task_name":"r","call_fn":"t_rx.reader","executor":"ex_b"}]' '"allow_disconnected": true')")")
expect_match "lineage_check: leitura remota sem dependência da escrita remota" "MISSING_DEPENDENCY\|r\|w\|ex_b:t_rx.out" \
    "SELECT finding || '|' || task_name || '|' || dependency || '|' || table_name FROM conduit.lineage_check('rx_lin')"
expect_match "Mermaid com tabelas mostra a tabela do executor" 'ex_b:t_rx\.out' \
    "SELECT dag_engine.fn_dag_to_mermaid('rx_lin', NULL, false, true, false)"

# ------------------------------------------------------------------------------
section "versionamento e remoção"
deploy "$(spec rx_plain '[{"task_name":"c","call_fn":"t_rx.count_fn","executor":"ex_b"}]')"
expect_match "trocar o executor é MINOR" "^v1\.1\.0$" "SELECT version FROM conduit.dags WHERE dag_name = 'rx_plain'"
expect_match "o diff mostra a mudança" "EXECUTOR_CHANGED" \
    "SELECT change_summary FROM conduit.versions WHERE dag_name = 'rx_plain' AND is_active"
expect_error "unset_executor recusa executor em uso" 'executor "ex_b" está em uso' "SELECT conduit.unset_executor('ex_b')"
expect_error "réplica: set_executor vai para o primário" "execute conduit.set_executor no primário" \
    "SET dag_engine.test_as_replica = on; SELECT conduit.set_executor('ex_r', 'host=x')"

reset_dags "${DAGS[@]}"
sql "SELECT conduit.unset_executor(name) FROM conduit.executors WHERE name LIKE 'ex\_%'" >/dev/null
for db in $EXDB $PLAINDB; do sql "DROP DATABASE IF EXISTS $db WITH (FORCE)" >/dev/null; done
finish
