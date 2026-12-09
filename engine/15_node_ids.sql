-- ==============================================================================
-- pg_conduit engine — 15_node_ids
-- ==============================================================================
-- Multi-primário (#101, parte da #76): com dois nós aceitando escrita, as sequências
-- SERIAL dariam os mesmos valores nos dois e a replicação lógica falharia (ou
-- sobrescreveria) ao aplicar a linha do outro nó. conduit.configure_node(índice,
-- quantidade) intercala as sequências do motor: INCREMENT BY quantidade e o próximo
-- valor ≡ índice (mod quantidade), acima do maior valor já usado. As chaves continuam
-- INT/BIGINT (UUIDv7 exigiria migrar as FKs e as APIs que devolvem run_id).
--
-- As sequências vêm do catálogo (toda sequência dos schemas do motor, com a coluna
-- dona quando há), não de uma lista: uma tabela nova com SERIAL entra sozinha. As das
-- tabelas UNLOGGED também (a replicação lógica não as envia; ajustá-las é inofensivo).
--
-- A configuração fica em dag_engine.node_config, local de cada nó: não a inclua na
-- publicação da replicação lógica. A reinstalação do motor (pg_conduit.sql reaplicado,
-- ALTER EXTENSION UPDATE) a reaplica no fim, em engine/99_finalize.sql, alcançando
-- sequências criadas por módulos novos.
-- ==============================================================================

CREATE TABLE IF NOT EXISTS dag_engine.node_config (
    singleton     BOOLEAN PRIMARY KEY DEFAULT TRUE CHECK (singleton),
    node_index    INT NOT NULL,
    node_count    INT NOT NULL,
    configured_at TIMESTAMP NOT NULL DEFAULT clock_timestamp(),
    CONSTRAINT node_config_range CHECK (node_count >= 1 AND node_index >= 0 AND node_index < node_count)
);
COMMENT ON TABLE dag_engine.node_config IS
    'Índice deste nó e quantidade de primários (conduit.configure_node). Local: fora da publicação da replicação lógica.';

-- fn_engine_sequences: toda sequência dos schemas do motor, com a coluna dona
-- (SERIAL ou IDENTITY) quando há, o incremento e o valor corrente
CREATE OR REPLACE FUNCTION dag_engine.fn_engine_sequences()
RETURNS TABLE (seq REGCLASS, owner_table REGCLASS, owner_column NAME, increment_by BIGINT,
               last_value BIGINT, is_called BOOLEAN)
LANGUAGE plpgsql STABLE AS $$
DECLARE
    r RECORD;
BEGIN
    FOR r IN
        SELECT c.oid::regclass AS seq, d.refobjid::regclass AS owner_table, a.attname AS owner_column,
               s.seqincrement AS increment_by
        FROM pg_class c
        JOIN pg_namespace n ON n.oid = c.relnamespace
        JOIN pg_sequence s ON s.seqrelid = c.oid
        LEFT JOIN pg_depend d ON d.classid = 'pg_class'::regclass AND d.objid = c.oid
                             AND d.refclassid = 'pg_class'::regclass AND d.refobjsubid > 0
                             AND d.deptype IN ('a', 'i')
        LEFT JOIN pg_attribute a ON a.attrelid = d.refobjid AND a.attnum = d.refobjsubid
        WHERE c.relkind = 'S' AND n.nspname IN ('conduit', 'dag_engine', 'dag_medallion', 'dag_semantic')
        ORDER BY c.oid::regclass::TEXT
    LOOP
        seq := r.seq; owner_table := r.owner_table; owner_column := r.owner_column;
        increment_by := r.increment_by;
        -- Numa réplica, a sequência de uma tabela UNLOGGED não pode ser lida (e é reiniciada
        -- na promoção): last_value e is_called ficam NULL
        IF pg_is_in_recovery() AND (SELECT c.relpersistence FROM pg_class c WHERE c.oid = r.seq) = 'u' THEN
            last_value := NULL; is_called := NULL;
        ELSE
            EXECUTE format('SELECT last_value, is_called FROM %s', r.seq) INTO last_value, is_called;
        END IF;
        RETURN NEXT;
    END LOOP;
END;
$$;

-- fn_apply_node_config: ajusta cada sequência do motor para INCREMENT BY p_count e
-- próximo valor ≡ p_index (mod p_count), acima do maior valor usado na sequência e na
-- coluna dona (que pode ter linhas replicadas de outro nó). Devolve o próximo valor
-- de cada uma. Uma inserção concorrente pode escapar do ajuste: configure sem runs.
CREATE OR REPLACE FUNCTION dag_engine.fn_apply_node_config(p_index INT, p_count INT)
RETURNS TABLE (sequence_name TEXT, next_value BIGINT)
LANGUAGE plpgsql AS $$
DECLARE
    r      RECORD;
    v_used BIGINT;
    v_col  BIGINT;
BEGIN
    FOR r IN SELECT * FROM dag_engine.fn_engine_sequences() LOOP
        v_used := CASE WHEN r.is_called THEN r.last_value ELSE r.last_value - 1 END;
        IF r.owner_column IS NOT NULL THEN
            EXECUTE format('SELECT max(%I)::BIGINT FROM %s', r.owner_column, r.owner_table) INTO v_col;
            v_used := greatest(v_used, v_col);
        END IF;
        v_used := greatest(v_used, 0);
        next_value := v_used + 1 + ((p_index - (v_used + 1)) % p_count + p_count) % p_count;
        EXECUTE format('ALTER SEQUENCE %s INCREMENT BY %s RESTART WITH %s', r.seq, p_count, next_value);
        sequence_name := r.seq::TEXT;
        RETURN NEXT;
    END LOOP;
END;
$$;

-- fn_node_ids_status: configuração do nó (0 de 1 quando não configurado) e se toda
-- sequência do motor está intercalada conforme ela (incremento e resíduo do valor)
CREATE OR REPLACE FUNCTION dag_engine.fn_node_ids_status(
    OUT node_index INT, OUT node_count INT, OUT ids_interleaved BOOLEAN)
LANGUAGE plpgsql STABLE AS $$
BEGIN
    SELECT c.node_index, c.node_count INTO node_index, node_count FROM dag_engine.node_config c;
    node_index := COALESCE(node_index, 0);
    node_count := COALESCE(node_count, 1);
    SELECT COALESCE(bool_and(s.increment_by = node_count AND s.last_value % node_count = node_index), TRUE)
    INTO ids_interleaved
    FROM dag_engine.fn_engine_sequences() s;
END;
$$;

-- conduit.configure_node: grava a configuração deste nó e intercala as sequências
CREATE OR REPLACE FUNCTION conduit.configure_node(node_index INT, node_count INT)
RETURNS TABLE (sequence_name TEXT, next_value BIGINT)
LANGUAGE plpgsql AS $$
#variable_conflict use_variable
BEGIN
    PERFORM dag_engine.fn_assert_primary('conduit.configure_node');
    IF node_count IS NULL OR node_count < 1 THEN
        RAISE EXCEPTION 'quantidade de nós % inválida', node_count
            USING HINT = 'Use a quantidade de primários (1 desfaz o intercalamento).';
    END IF;
    IF node_index IS NULL OR node_index < 0 OR node_index >= node_count THEN
        RAISE EXCEPTION 'índice de nó % inválido para % nó(s)', node_index, node_count
            USING HINT = 'O índice vai de 0 a quantidade - 1, um diferente em cada primário.';
    END IF;
    INSERT INTO dag_engine.node_config AS c (node_index, node_count) VALUES (node_index, node_count)
    ON CONFLICT ON CONSTRAINT node_config_pkey
    DO UPDATE SET node_index = EXCLUDED.node_index, node_count = EXCLUDED.node_count,
                  configured_at = clock_timestamp();
    RETURN QUERY SELECT * FROM dag_engine.fn_apply_node_config(node_index, node_count);
END;
$$;
COMMENT ON FUNCTION conduit.configure_node(INT, INT) IS
    'Multi-primário: intercala as sequências do motor (INCREMENT BY node_count, próximo valor ≡ node_index mod node_count, acima do maior usado). Configuração local, reaplicada pela reinstalação; configure_node(0, 1) volta a um nó só.';
