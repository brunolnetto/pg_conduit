-- ==============================================================================
-- Fixtures dos testes: rotinas de negócio mínimas usadas como call_fn
-- ==============================================================================
-- Tudo no schema t. Cada rotina registra a chamada em t.log para que os testes
-- verifiquem o que foi executado, com quais argumentos e em que ordem.
-- ==============================================================================
DROP SCHEMA IF EXISTS t CASCADE;
CREATE SCHEMA t;

CREATE TABLE t.log (
    id       BIGSERIAL PRIMARY KEY,
    task     TEXT,
    run_date DATE,
    a        TEXT,
    b        TEXT,
    at       TIMESTAMPTZ DEFAULT clock_timestamp()
);

-- Contador de tentativas por (rotina, data) para simular falhas transitórias
CREATE TABLE t.attempts (task TEXT, run_date DATE, n INT, PRIMARY KEY (task, run_date));

-- Tabelas para lineage (fn_table_lineage lê o corpo das rotinas)
CREATE TABLE t.src (id INT, v TEXT);
CREATE TABLE t.dst (id INT, v TEXT);

CREATE PROCEDURE t.ok(p DATE)
LANGUAGE sql AS $$ INSERT INTO t.log (task, run_date) VALUES ('ok', p) $$;

CREATE PROCEDURE t.echo(p DATE, a TEXT DEFAULT NULL, b TEXT DEFAULT NULL)
LANGUAGE sql AS $$ INSERT INTO t.log (task, run_date, a, b) VALUES ('echo', p, a, b) $$;

CREATE PROCEDURE t.fail_on(p DATE, bad DATE DEFAULT '2024-01-02')
LANGUAGE plpgsql AS $$
BEGIN
    IF p = bad THEN RAISE EXCEPTION 'falha proposital em %', p; END IF;
    INSERT INTO t.log (task, run_date) VALUES ('fail_on', p);
END $$;

CREATE PROCEDURE t.always_fail(p DATE)
LANGUAGE plpgsql AS $$ BEGIN RAISE EXCEPTION 'sempre falha (%)', p; END $$;

-- Falha nas primeiras `failures` tentativas de cada data; depois sucede.
-- O contador é gravado via dblink (autônomo) para sobreviver ao rollback da tentativa.
CREATE PROCEDURE t.flaky(p DATE, failures INT DEFAULT 1)
LANGUAGE plpgsql AS $$
DECLARE v_n INT;
BEGIN
    PERFORM dblink_exec(
        format('dbname=%s user=%s port=%s host=%s', current_database(), current_user,
               current_setting('port'), split_part(current_setting('unix_socket_directories'), ',', 1)),
        format('INSERT INTO t.attempts VALUES (''flaky'', %L, 1)
                ON CONFLICT (task, run_date) DO UPDATE SET n = t.attempts.n + 1', p));
    SELECT n INTO v_n FROM t.attempts WHERE task = 'flaky' AND run_date = p;
    IF v_n <= failures THEN RAISE EXCEPTION 'falha transitória % de %', v_n, failures; END IF;
    INSERT INTO t.log (task, run_date, a) VALUES ('flaky', p, v_n::TEXT);
END $$;

CREATE PROCEDURE t.sleep(p DATE, secs NUMERIC DEFAULT 0.5)
LANGUAGE plpgsql AS $$
BEGIN
    INSERT INTO t.log (task, run_date, a) VALUES ('sleep_start', p, secs::TEXT);
    PERFORM pg_sleep(secs);
    INSERT INTO t.log (task, run_date, a) VALUES ('sleep_end', p, secs::TEXT);
END $$;

CREATE PROCEDURE t.with_filter(p DATE, f TEXT)
LANGUAGE sql AS $$ INSERT INTO t.log (task, run_date, a) VALUES ('with_filter', p, f) $$;

CREATE PROCEDURE t.window(p DATE, s TEXT, e TEXT)
LANGUAGE sql AS $$ INSERT INTO t.log (task, run_date, a, b) VALUES ('window', p, s, e) $$;

CREATE FUNCTION t.fn_ok(p DATE) RETURNS INT
LANGUAGE plpgsql AS $$
BEGIN
    INSERT INTO t.log (task, run_date) VALUES ('fn_ok', p);
    RETURN 1;
END $$;

-- Lê t.src e escreve t.dst (insumo para os testes de lineage)
CREATE PROCEDURE t.copy_src(p DATE)
LANGUAGE plpgsql AS $$
BEGIN
    INSERT INTO t.dst (id, v) SELECT id, v FROM t.src;
    INSERT INTO t.log (task, run_date) VALUES ('copy_src', p);
END $$;

-- Parâmetros tipados (inteiro e booleano) para testar argumentos JSON escalares
CREATE PROCEDURE t.typed(p DATE, n INT, flag BOOLEAN)
LANGUAGE sql AS $$ INSERT INTO t.log (task, run_date, a, b) VALUES ('typed', p, n::TEXT, flag::TEXT) $$;
