-- ==============================================================================
-- pg_conduit engine — 14_data_contracts
-- ==============================================================================
-- Data contracts: a chave "contracts" do manifest declara, por tabela escrita pelo
-- DAG, colunas (tipo, not_null, unique, accepted_values, min/max, matches,
-- references) e regras de tabela (unique composto, rows, expressions,
-- strict_columns). O deploy confere o contrato contra o catálogo
-- (fn_validate_contracts); cada run o confere contra os dados numa task-portão
-- gerada pelo motor (fn_tasks_with_contracts, em 03). Desenho: issues #31 e #35.
--   - "role": "producer" (padrão): contrato de uma tabela que o DAG escreve. A portão
--     depende dos escritores e bloqueia os consumidores deles.
--   - "role": "consumer": contrato de uma tabela que o DAG só lê (fonte, ou tabela de
--     outro DAG). A portão roda no início da run e bloqueia as tasks que leem a tabela.
-- Checagens relativas ao histórico da própria tabela (#36), ambas exigem "partition":
--   - "volume": linhas da partição da data × média das partições dos dias anteriores;
--   - "freshness": idade da última partição em relação à data da run.
-- ==============================================================================

-- Resultado de cada checagem de cada tentativa de uma task-portão
CREATE TABLE IF NOT EXISTS dag_engine.contract_results (
    result_id    BIGSERIAL PRIMARY KEY,
    run_id       INT NOT NULL REFERENCES dag_engine.dag_runs (run_id) ON DELETE CASCADE,
    task_name    VARCHAR(100) NOT NULL,
    attempt      INT,
    table_name   TEXT NOT NULL,
    check_name   TEXT NOT NULL,
    column_name  TEXT,
    severity     TEXT NOT NULL,
    status       TEXT NOT NULL CHECK (status IN ('PASS', 'WARN', 'FAIL')),
    failing_rows BIGINT,
    detail       TEXT,
    checked_at   TIMESTAMP NOT NULL DEFAULT clock_timestamp()
);
CREATE INDEX IF NOT EXISTS idx_contract_results_run ON dag_engine.contract_results (run_id, task_name);

-- Contrato sobre uma tabela de executor remoto (#88): "table": "<executor>:schema.tabela",
-- a mesma notação da linhagem. O deploy confere o catálogo do executor e a task-portão
-- (que roda no coordenador, onde ficam contract_results) faz as checagens lá, por uma
-- conexão ao executor aberta com o DSN registrado e usada por todas as checagens do
-- contrato. As funções abaixo escondem de fn_validate_contracts e fn_eval_contract onde
-- a tabela está: p_conn NULL é este banco.
--
-- fn_contract_executor: o executor de "executor:schema.tabela"; NULL numa tabela local
CREATE OR REPLACE FUNCTION dag_engine.fn_contract_executor(p_table TEXT)
RETURNS TEXT LANGUAGE plpgsql IMMUTABLE AS $$
BEGIN
    IF p_table ~ '^[a-z_][a-z0-9_]*:' THEN
        RETURN split_part(p_table, ':', 1);
    END IF;
    RETURN NULL;
END;
$$;

-- fn_contract_key: identidade da tabela de um contrato, para comparar dois nomes dela
-- (oid numa tabela local; "executor:schema.tabela" numa remota). NULL se não resolve.
CREATE OR REPLACE FUNCTION dag_engine.fn_contract_key(p_table TEXT)
RETURNS TEXT LANGUAGE plpgsql STABLE AS $$
DECLARE
    v_exec TEXT := dag_engine.fn_contract_executor(p_table);
    v_name TEXT;
BEGIN
    IF v_exec IS NOT NULL THEN
        v_name := lower(substr(p_table, length(v_exec) + 2));
        RETURN v_exec || ':' || CASE WHEN v_name LIKE '%.%' THEN v_name ELSE 'public.' || v_name END;
    END IF;
    RETURN to_regclass(p_table)::OID::TEXT;
EXCEPTION WHEN OTHERS THEN
    RETURN NULL;
END;
$$;

-- fn_contract_conn: abre (ou reabre) a conexão desta sessão ao executor; NULL sem executor
CREATE OR REPLACE FUNCTION dag_engine.fn_contract_conn(p_executor TEXT)
RETURNS TEXT LANGUAGE plpgsql AS $$
DECLARE
    v_conn TEXT := 'conduit_contract_' || p_executor;
BEGIN
    IF p_executor IS NULL THEN
        RETURN NULL;
    END IF;
    IF v_conn = ANY (COALESCE(dblink_get_connections(), '{}')) THEN
        PERFORM dblink_disconnect(v_conn);
    END IF;
    BEGIN
        PERFORM dblink_connect(v_conn, dag_engine.fn_executor_dsn(p_executor));
    EXCEPTION WHEN OTHERS THEN
        RAISE EXCEPTION 'executor "%" indisponível: %', p_executor, SQLERRM;
    END;
    RETURN v_conn;
END;
$$;

-- fn_contract_disconnect: fecha a conexão de fn_contract_conn (NULL: nada a fazer)
CREATE OR REPLACE FUNCTION dag_engine.fn_contract_disconnect(p_conn TEXT)
RETURNS VOID LANGUAGE plpgsql AS $$
BEGIN
    IF p_conn = ANY (COALESCE(dblink_get_connections(), '{}')) THEN
        PERFORM dblink_disconnect(p_conn);
    END IF;
END;
$$;

-- fn_contract_relation: a tabela no catálogo de onde ela está, como JSON:
--   {"rel": nome qualificado para o SQL, "key": identidade,
--    "columns": {coluna: {"type": tipo com modificador, "base": tipo sem modificador,
--                         "typ": oid do tipo neste banco (0 se não existe aqui),
--                         "typmod": n, "attnum": n}}}
-- NULL se a tabela não existe (ou o nome não é válido).
CREATE OR REPLACE FUNCTION dag_engine.fn_contract_relation(p_table TEXT, p_conn TEXT DEFAULT NULL)
RETURNS JSONB LANGUAGE plpgsql STABLE AS $$
DECLARE
    c_query CONSTANT TEXT := $q$
        SELECT json_build_object(
            'rel', quote_ident(n.nspname) || '.' || quote_ident(c.relname),
            'key', n.nspname || '.' || c.relname,
            'oid', c.oid::INT8,
            'columns', COALESCE((
                SELECT json_object_agg(a.attname, json_build_object(
                    'type', format_type(a.atttypid, a.atttypmod), 'base', format_type(a.atttypid, NULL),
                    'typ', a.atttypid::INT8, 'typmod', a.atttypmod, 'attnum', a.attnum))
                FROM pg_catalog.pg_attribute a
                WHERE a.attrelid = c.oid AND a.attnum > 0 AND NOT a.attisdropped), '{}'))::TEXT
        FROM pg_catalog.pg_class c JOIN pg_catalog.pg_namespace n ON n.oid = c.relnamespace
        WHERE c.oid = to_regclass(%L)$q$;
    v_out  JSONB;
    v_cols JSONB := '{}';
    v_col  TEXT;
    v_def  JSONB;
    v_typ  OID;
BEGIN
    BEGIN
        IF p_conn IS NULL THEN
            EXECUTE format(c_query, p_table) INTO v_out;
            -- local: "rel" como o motor sempre usou (regclass), "key" é o oid
            RETURN v_out || jsonb_build_object('rel', (v_out->>'oid')::OID::REGCLASS::TEXT, 'key', v_out->>'oid');
        END IF;
        SELECT r.j::JSONB INTO v_out FROM dblink(p_conn, format(c_query, p_table)) AS r(j TEXT);
    EXCEPTION WHEN OTHERS THEN
        RETURN NULL;
    END;
    IF v_out IS NULL THEN
        RETURN NULL;
    END IF;
    -- Remota: o oid do tipo de lá não vale aqui; o tipo é resolvido pelo nome
    FOR v_col, v_def IN SELECT * FROM jsonb_each(v_out->'columns') LOOP
        BEGIN
            v_typ := COALESCE(to_regtype(v_def->>'base')::OID, 0);
        EXCEPTION WHEN OTHERS THEN
            v_typ := 0;
        END;
        v_cols := v_cols || jsonb_build_object(v_col, v_def || jsonb_build_object('typ', v_typ));
    END LOOP;
    RETURN v_out || jsonb_build_object('columns', v_cols);
END;
$$;

-- fn_contract_scalar: o valor (texto) da 1ª coluna da 1ª linha de uma consulta, rodada
-- neste banco ou no executor (p_conn)
CREATE OR REPLACE FUNCTION dag_engine.fn_contract_scalar(p_conn TEXT, p_sql TEXT)
RETURNS TEXT LANGUAGE plpgsql AS $$
DECLARE
    v_sql TEXT := format('SELECT (q.v)::TEXT FROM (%s) AS q(v) LIMIT 1', p_sql);
    v_out TEXT;
BEGIN
    IF p_conn IS NULL THEN
        EXECUTE v_sql INTO v_out;
    ELSE
        SELECT r.v INTO v_out FROM dblink(p_conn, v_sql) AS r(v TEXT);
    END IF;
    RETURN v_out;
END;
$$;

-- fn_contract_explain: compila uma consulta com EXPLAIN, sem executar, onde a tabela está
CREATE OR REPLACE FUNCTION dag_engine.fn_contract_explain(p_conn TEXT, p_sql TEXT)
RETURNS VOID LANGUAGE plpgsql AS $$
BEGIN
    IF p_conn IS NULL THEN
        EXECUTE 'EXPLAIN ' || p_sql;
    ELSE
        PERFORM * FROM dblink(p_conn, 'EXPLAIN ' || p_sql) AS r(plan TEXT);
    END IF;
END;
$$;

-- fn_contract_tasks: tasks do spec ligadas à tabela pela linhagem (fn_task_lineage):
-- as que a escrevem (role "producer") ou as que a leem (role "consumer"; FK_READ não
-- conta). Usada pela normalização quando o contrato não declara "tasks". Tolerante:
-- tabela inexistente ou tasks malformadas dão lista vazia (a validação explica o erro).
-- Tabela de executor (#88): as tasks daquele executor, pela linhagem lida no catálogo de lá.
DROP FUNCTION IF EXISTS dag_engine.fn_contract_writers(JSONB, TEXT);
CREATE OR REPLACE FUNCTION dag_engine.fn_contract_tasks(p_tasks JSONB, p_table TEXT, p_role TEXT DEFAULT 'producer')
RETURNS JSONB LANGUAGE plpgsql STABLE AS $$
DECLARE
    v_rel  REGCLASS;
    v_dir  TEXT := CASE WHEN p_role = 'consumer' THEN 'READ' ELSE 'WRITE' END;
    v_exec TEXT := dag_engine.fn_contract_executor(p_table);
BEGIN
    IF v_exec IS NOT NULL THEN
        IF jsonb_typeof(p_tasks) IS DISTINCT FROM 'array' THEN
            RETURN '[]';
        END IF;
        RETURN COALESCE((
            SELECT jsonb_agg(t->>'task_name' ORDER BY o)
            FROM jsonb_array_elements(p_tasks) WITH ORDINALITY AS x(t, o)
            WHERE jsonb_typeof(t) = 'object' AND jsonb_typeof(t->'call_fn') = 'string'
              AND t->>'executor' = v_exec
              AND EXISTS (SELECT 1 FROM dag_engine.fn_task_lineage(dag_engine.fn_task_ref(t->>'call_fn', v_exec)) l
                          WHERE l.direction = v_dir
                            AND lower(l.table_schema || '.' || l.table_name) = dag_engine.fn_contract_key(p_table))
        ), '[]');
    END IF;
    BEGIN
        v_rel := to_regclass(p_table);
    EXCEPTION WHEN OTHERS THEN
        RETURN '[]';
    END;
    IF v_rel IS NULL OR jsonb_typeof(p_tasks) IS DISTINCT FROM 'array' THEN
        RETURN '[]';
    END IF;
    RETURN COALESCE((
        SELECT jsonb_agg(t->>'task_name' ORDER BY o)
        FROM jsonb_array_elements(p_tasks) WITH ORDINALITY AS x(t, o)
        WHERE jsonb_typeof(t) = 'object' AND jsonb_typeof(t->'call_fn') = 'string'
          AND EXISTS (SELECT 1 FROM dag_engine.fn_task_lineage(t->>'call_fn') l
                      WHERE l.direction = v_dir
                        AND to_regclass(format('%I.%I', l.table_schema, l.table_name)) = v_rel)
    ), '[]');
END;
$$;

-- fn_validate_contracts: confere "contracts" de um spec normalizado contra o catálogo,
-- sem executar nada (expressions passam por EXPLAIN). Chamada por fn_validate_spec.
-- Tabela de executor (#88): o catálogo de lá (fn_contract_relation); executor fora do
-- ar: o contrato só tem a forma conferida (WARNING com p_warn), a portão falha na run.
DROP FUNCTION IF EXISTS dag_engine.fn_validate_contracts(JSONB);
CREATE OR REPLACE FUNCTION dag_engine.fn_validate_contracts(p_spec JSONB, p_warn BOOLEAN DEFAULT TRUE)
RETURNS VOID LANGUAGE plpgsql AS $$   -- volátil: EXPLAIN não roda em função STABLE
DECLARE
    c_keys     CONSTANT TEXT[] := ARRAY['table', 'name', 'role', 'partition', 'columns', 'unique', 'rows',
                                        'volume', 'freshness', 'expressions', 'strict_columns', 'severity', 'tasks'];
    c_col_keys CONSTANT TEXT[] := ARRAY['type', 'not_null', 'unique', 'accepted_values', 'min', 'max',
                                        'matches', 'references'];
    v_contracts JSONB := p_spec->'contracts';
    v_tasks     TEXT[];
    v_c         JSONB;
    v_label     TEXT;
    v_exec      TEXT;
    v_conn      TEXT;
    v_relj      JSONB;
    v_cols      JSONB;
    v_key       TEXT;
    v_unreach   TEXT;
    v_seen      TEXT[] := '{}';
    v_bad       TEXT;
    v_col       TEXT;
    v_def       JSONB;
    v_typ       OID;
    v_typmod    INT;
    v_coltype   TEXT;
    v_decl      TEXT;
    v_ref       JSONB;
    v_reftable  TEXT;
    v_e         JSONB;
    v_names     TEXT[] := '{}';
BEGIN
    IF v_contracts IS NULL THEN
        RETURN;
    END IF;
    IF jsonb_typeof(v_contracts) <> 'array' THEN
        RAISE EXCEPTION 'DAG Spec Error: "contracts" deve ser uma lista de contratos.';
    END IF;
    SELECT array_agg(t->>'task_name') INTO v_tasks FROM jsonb_array_elements(p_spec->'tasks') t;

    FOR v_c IN SELECT * FROM jsonb_array_elements(v_contracts) LOOP
        IF jsonb_typeof(v_c) <> 'object' OR jsonb_typeof(v_c->'table') IS DISTINCT FROM 'string' THEN
            RAISE EXCEPTION 'DAG Spec Error: cada contrato deve ser um objeto com "table" (texto): %.', v_c;
        END IF;
        v_label := v_c->>'table';
        SELECT string_agg(k, ', ') INTO v_bad FROM jsonb_object_keys(v_c) k WHERE k <> ALL (c_keys);
        IF v_bad IS NOT NULL THEN
            RAISE EXCEPTION 'DAG Spec Error: chave(s) desconhecida(s) no contrato de %: %.', v_label, v_bad
                USING HINT = 'Chaves aceitas: ' || array_to_string(c_keys, ', ') || '.';
        END IF;
        -- Onde a tabela está: aqui ou num executor ("executor:schema.tabela", #88)
        v_exec    := dag_engine.fn_contract_executor(v_label);
        v_conn    := NULL;
        v_unreach := NULL;
        IF v_exec IS NOT NULL THEN
            IF NOT EXISTS (SELECT 1 FROM dag_engine.executors e WHERE e.name = v_exec) THEN
                RAISE EXCEPTION 'DAG Spec Error: contrato de %: executor "%" não está registrado.', v_label, v_exec
                    USING HINT = 'Registre-o com conduit.set_executor(name, dsn); veja conduit.executors.';
            END IF;
            BEGIN
                v_conn := dag_engine.fn_contract_conn(v_exec);
            EXCEPTION WHEN OTHERS THEN
                v_unreach := SQLERRM;
            END;
        END IF;
        IF v_unreach IS NULL THEN
            v_relj := dag_engine.fn_contract_relation(
                CASE WHEN v_exec IS NULL THEN v_label ELSE substr(v_label, length(v_exec) + 2) END, v_conn);
            IF v_relj IS NULL THEN
                RAISE EXCEPTION 'DAG Spec Error: contrato de %: tabela inexistente%.', v_label,
                    COALESCE(format(' no executor "%s"', v_exec), '')
                    USING HINT = 'Qualifique com o schema (ex.: "vendas.fato", ou "executor:vendas.fato" para uma '
                              || 'tabela de executor remoto) e crie a tabela antes do deploy.';
            END IF;
            v_key  := COALESCE(v_exec || ':', '') || (v_relj->>'key');
            v_cols := v_relj->'columns';
        ELSE
            v_key := dag_engine.fn_contract_key(v_label);
            IF p_warn THEN
                RAISE WARNING 'DAG Spec: não foi possível conferir o contrato de % no executor "%": %', v_label, v_exec, v_unreach
                    USING HINT = 'O deploy segue; a task-portão falha enquanto o executor não responder.';
            END IF;
        END IF;
        IF v_key = ANY (v_seen) THEN
            RAISE EXCEPTION 'DAG Spec Error: mais de um contrato para %.', v_label
                USING HINT = 'Junte as checagens num contrato só.';
        END IF;
        v_seen := v_seen || v_key;

        -- name (já resolvido pela normalização) e severity
        IF jsonb_typeof(v_c->'name') IS DISTINCT FROM 'string' OR length(v_c->>'name') > 100 THEN
            RAISE EXCEPTION 'DAG Spec Error: contrato de %: "name" deve ser texto de até 100 caracteres.', v_label;
        END IF;
        IF v_c->>'name' = ANY (v_tasks) OR v_c->>'name' = ANY (v_names) THEN
            RAISE EXCEPTION 'DAG Spec Error: contrato de %: o nome "%" já é de uma task ou de outro contrato.',
                v_label, v_c->>'name'
                USING HINT = 'O contrato vira uma task com esse nome: declare outro "name".';
        END IF;
        v_names := v_names || (v_c->>'name');
        IF v_c->>'severity' NOT IN ('error', 'warn') OR jsonb_typeof(v_c->'severity') <> 'string' THEN
            RAISE EXCEPTION 'DAG Spec Error: contrato de %: "severity" deve ser "error" ou "warn".', v_label;
        END IF;
        IF jsonb_typeof(v_c->'role') IS DISTINCT FROM 'string' OR v_c->>'role' NOT IN ('producer', 'consumer') THEN
            RAISE EXCEPTION 'DAG Spec Error: contrato de %: "role" deve ser "producer" ou "consumer".', v_label;
        END IF;
        IF v_c ? 'strict_columns' AND jsonb_typeof(v_c->'strict_columns') <> 'boolean' THEN
            RAISE EXCEPTION 'DAG Spec Error: contrato de %: "strict_columns" deve ser true ou false.', v_label;
        END IF;

        -- tasks: explícitas e do spec, ou encontradas pela linhagem (escritores ou leitores)
        IF jsonb_typeof(v_c->'tasks') IS DISTINCT FROM 'array'
           OR EXISTS (SELECT 1 FROM jsonb_array_elements(v_c->'tasks') t WHERE jsonb_typeof(t) <> 'string') THEN
            RAISE EXCEPTION 'DAG Spec Error: contrato de %: "tasks" deve ser uma lista de nomes de task.', v_label;
        END IF;
        IF jsonb_array_length(v_c->'tasks') = 0 AND v_c->>'role' = 'producer' THEN
            RAISE EXCEPTION 'DAG Spec Error: contrato de %: nenhuma task do DAG escreve a tabela.', v_label
                USING HINT = 'A linhagem não viu INSERT/UPDATE/DELETE/TRUNCATE na tabela (SQL dinâmico?): '
                          || 'declare as tasks que a escrevem em "tasks". Para uma tabela que o DAG só lê, '
                          || 'use "role": "consumer".';
        ELSIF jsonb_array_length(v_c->'tasks') = 0 THEN
            RAISE EXCEPTION 'DAG Spec Error: contrato de %: nenhuma task do DAG lê a tabela.', v_label
                USING HINT = 'A linhagem não viu leitura da tabela (SQL dinâmico?): declare em "tasks" as tasks '
                          || 'que a leem.';
        END IF;
        IF v_c->>'role' = 'consumer' THEN
            SELECT string_agg(t, ', ') INTO v_bad
            FROM jsonb_array_elements_text(dag_engine.fn_contract_tasks(p_spec->'tasks', v_label, 'producer')) t;
            IF v_bad IS NOT NULL THEN
                RAISE EXCEPTION 'DAG Spec Error: contrato de %: "role": "consumer", mas a tabela é escrita pelo DAG (%).',
                    v_label, v_bad
                    USING HINT = 'O consumidor confere uma tabela que o DAG só lê. Para conferir o que o DAG escreve, '
                              || 'use "role": "producer".';
            END IF;
        END IF;
        SELECT string_agg(t, ', ') INTO v_bad
        FROM jsonb_array_elements_text(v_c->'tasks') t WHERE t <> ALL (v_tasks);
        IF v_bad IS NOT NULL THEN
            RAISE EXCEPTION 'DAG Spec Error: contrato de %: "tasks" cita task(s) fora do spec: %.', v_label, v_bad;
        END IF;
        -- Executor fora do ar: o resto confere o catálogo da tabela
        CONTINUE WHEN v_unreach IS NOT NULL;

        -- partition
        IF v_c ? 'partition' THEN
            v_coltype := v_cols->(v_c->>'partition')->>'base';
            IF v_coltype IS NULL THEN
                RAISE EXCEPTION 'DAG Spec Error: contrato de %: coluna de "partition" inexistente: %.',
                    v_label, v_c->'partition';
            ELSIF v_coltype NOT IN ('date', 'timestamp without time zone', 'timestamp with time zone') THEN
                RAISE EXCEPTION 'DAG Spec Error: contrato de %: "partition" (%) deve ser DATE ou TIMESTAMP, não %.',
                    v_label, v_c->>'partition', v_coltype;
            END IF;
        END IF;

        -- columns
        IF v_c ? 'columns' AND jsonb_typeof(v_c->'columns') <> 'object' THEN
            RAISE EXCEPTION 'DAG Spec Error: contrato de %: "columns" deve ser um objeto {coluna: regras}.', v_label;
        END IF;
        FOR v_col, v_def IN SELECT * FROM jsonb_each(COALESCE(v_c->'columns', '{}')) LOOP
            IF NOT v_cols ? v_col THEN
                RAISE EXCEPTION 'DAG Spec Error: contrato de %: coluna inexistente: %.', v_label, v_col;
            END IF;
            v_typ    := (v_cols->v_col->>'typ')::OID;
            v_typmod := (v_cols->v_col->>'typmod')::INT;
            IF jsonb_typeof(v_def) <> 'object' THEN
                RAISE EXCEPTION 'DAG Spec Error: contrato de %, coluna %: as regras devem ser um objeto.', v_label, v_col;
            END IF;
            SELECT string_agg(k, ', ') INTO v_bad FROM jsonb_object_keys(v_def) k WHERE k <> ALL (c_col_keys);
            IF v_bad IS NOT NULL THEN
                RAISE EXCEPTION 'DAG Spec Error: contrato de %, coluna %: regra(s) desconhecida(s): %.', v_label, v_col, v_bad
                    USING HINT = 'Regras aceitas: ' || array_to_string(c_col_keys, ', ') || '.';
            END IF;
            IF v_def ? 'type' THEN
                v_decl := dag_engine.fn_contract_type_mismatch(v_def->>'type', v_typ, v_typmod);
                IF v_decl IS NOT NULL THEN
                    RAISE EXCEPTION 'DAG Spec Error: contrato de %, coluna %: %.', v_label, v_col, v_decl;
                END IF;
            END IF;
            FOR v_decl IN SELECT k FROM unnest(ARRAY['not_null', 'unique']) k WHERE v_def ? k LOOP
                IF jsonb_typeof(v_def->v_decl) <> 'boolean' THEN
                    RAISE EXCEPTION 'DAG Spec Error: contrato de %, coluna %: "%" deve ser true ou false.', v_label, v_col, v_decl;
                END IF;
            END LOOP;
            IF v_def ? 'accepted_values' AND (jsonb_typeof(v_def->'accepted_values') <> 'array'
                                              OR jsonb_array_length(v_def->'accepted_values') = 0) THEN
                RAISE EXCEPTION 'DAG Spec Error: contrato de %, coluna %: "accepted_values" deve ser uma lista não vazia.', v_label, v_col;
            END IF;
            FOR v_decl IN SELECT k FROM unnest(ARRAY['min', 'max']) k WHERE v_def ? k LOOP
                BEGIN
                    PERFORM dag_engine.fn_contract_scalar(v_conn, format('SELECT %L::%s', v_def->>v_decl, v_cols->v_col->>'type'));
                EXCEPTION WHEN OTHERS THEN
                    RAISE EXCEPTION 'DAG Spec Error: contrato de %, coluna %: "%" (%) não converte para %: %',
                        v_label, v_col, v_decl, v_def->v_decl, v_cols->v_col->>'type', SQLERRM;
                END;
            END LOOP;
            IF v_def ? 'matches' THEN
                BEGIN
                    PERFORM '' ~ (v_def->>'matches');
                EXCEPTION WHEN OTHERS THEN
                    RAISE EXCEPTION 'DAG Spec Error: contrato de %, coluna %: "matches" não é uma regex válida: %',
                        v_label, v_col, SQLERRM;
                END;
            END IF;
            IF v_def ? 'references' THEN
                IF jsonb_typeof(v_def->'references') <> 'object'
                   OR jsonb_typeof(v_def->'references'->'table') IS DISTINCT FROM 'string'
                   OR jsonb_typeof(v_def->'references'->'column') IS DISTINCT FROM 'string' THEN
                    RAISE EXCEPTION 'DAG Spec Error: contrato de %, coluna %: "references" deve ser {"table": ..., "column": ...}.', v_label, v_col;
                END IF;
                -- Tabela de executor: a referenciada é do mesmo executor
                v_reftable := v_def->'references'->>'table';
                IF v_exec IS NOT NULL AND starts_with(v_reftable, v_exec || ':') THEN
                    v_reftable := substr(v_reftable, length(v_exec) + 2);
                END IF;
                v_ref := dag_engine.fn_contract_relation(v_reftable, v_conn);
                IF v_ref IS NULL OR NOT (v_ref->'columns') ? (v_def->'references'->>'column') THEN
                    RAISE EXCEPTION 'DAG Spec Error: contrato de %, coluna %: "references" aponta para %.% inexistente.',
                        v_label, v_col, v_def->'references'->>'table', v_def->'references'->>'column';
                END IF;
            END IF;
        END LOOP;

        -- unique composto
        IF v_c ? 'unique' THEN
            IF jsonb_typeof(v_c->'unique') <> 'array' OR jsonb_array_length(v_c->'unique') = 0 THEN
                RAISE EXCEPTION 'DAG Spec Error: contrato de %: "unique" deve ser uma lista de colunas.', v_label;
            END IF;
            SELECT string_agg(u, ', ') INTO v_bad FROM jsonb_array_elements_text(v_c->'unique') u
            WHERE NOT v_cols ? u;
            IF v_bad IS NOT NULL THEN
                RAISE EXCEPTION 'DAG Spec Error: contrato de %: "unique" cita coluna(s) inexistente(s): %.', v_label, v_bad;
            END IF;
        END IF;

        -- rows
        IF v_c ? 'rows' THEN
            IF jsonb_typeof(v_c->'rows') <> 'object'
               OR EXISTS (SELECT 1 FROM jsonb_object_keys(v_c->'rows') k WHERE k NOT IN ('min', 'max'))
               OR EXISTS (SELECT 1 FROM jsonb_each(v_c->'rows') e
                          WHERE jsonb_typeof(e.value) <> 'number' OR (e.value)::NUMERIC < 0
                             OR (e.value)::NUMERIC <> trunc((e.value)::NUMERIC))
               OR (v_c->'rows'->>'min')::BIGINT > (v_c->'rows'->>'max')::BIGINT THEN
                RAISE EXCEPTION 'DAG Spec Error: contrato de %: "rows" deve ser {"min": n, "max": n}, inteiros >= 0 e min <= max.', v_label;
            END IF;
        END IF;

        -- volume e freshness: relativos às partições da própria tabela
        IF (v_c ? 'volume' OR v_c ? 'freshness') AND NOT v_c ? 'partition' THEN
            RAISE EXCEPTION 'DAG Spec Error: contrato de %: "%" exige "partition" (a coluna de data das partições).',
                v_label, CASE WHEN v_c ? 'volume' THEN 'volume' ELSE 'freshness' END;
        END IF;
        IF v_c ? 'volume' THEN
            IF jsonb_typeof(v_c->'volume') <> 'object'
               OR EXISTS (SELECT 1 FROM jsonb_object_keys(v_c->'volume') k
                          WHERE k NOT IN ('min_pct', 'max_pct', 'window_days', 'min_history'))
               OR NOT (v_c->'volume' ? 'min_pct' OR v_c->'volume' ? 'max_pct')
               OR EXISTS (SELECT 1 FROM jsonb_each(v_c->'volume') e
                          WHERE jsonb_typeof(e.value) <> 'number' OR (e.value)::NUMERIC < 0)
               OR EXISTS (SELECT 1 FROM jsonb_each(v_c->'volume') e
                          WHERE e.key IN ('window_days', 'min_history')
                            AND ((e.value)::NUMERIC <> trunc((e.value)::NUMERIC) OR (e.value)::NUMERIC < 1))
               OR (v_c->'volume'->>'min_pct')::NUMERIC > (v_c->'volume'->>'max_pct')::NUMERIC
               OR COALESCE((v_c->'volume'->>'min_history')::INT, 3) > COALESCE((v_c->'volume'->>'window_days')::INT, 7)
               OR COALESCE((v_c->'volume'->>'window_days')::INT, 7) > 366 THEN
                RAISE EXCEPTION 'DAG Spec Error: contrato de %: "volume" deve ser {"min_pct"?, "max_pct"?, "window_days"?, "min_history"?}: '
                                'percentuais >= 0 (min <= max, ao menos um), window_days de 1 a 366 (padrão 7) e '
                                'min_history de 1 a window_days (padrão 3).', v_label;
            END IF;
        END IF;
        IF v_c ? 'freshness' THEN
            IF jsonb_typeof(v_c->'freshness') <> 'object'
               OR EXISTS (SELECT 1 FROM jsonb_object_keys(v_c->'freshness') k WHERE k <> 'max_age_days')
               OR jsonb_typeof(v_c->'freshness'->'max_age_days') IS DISTINCT FROM 'number'
               OR (v_c->'freshness'->>'max_age_days')::NUMERIC < 0
               OR (v_c->'freshness'->>'max_age_days')::NUMERIC <> trunc((v_c->'freshness'->>'max_age_days')::NUMERIC) THEN
                RAISE EXCEPTION 'DAG Spec Error: contrato de %: "freshness" deve ser {"max_age_days": n}, inteiro >= 0.', v_label;
            END IF;
        END IF;

        -- expressions: compiladas com EXPLAIN, sem executar
        IF v_c ? 'expressions' AND jsonb_typeof(v_c->'expressions') <> 'array' THEN
            RAISE EXCEPTION 'DAG Spec Error: contrato de %: "expressions" deve ser uma lista de {"name", "sql"}.', v_label;
        END IF;
        FOR v_e IN SELECT * FROM jsonb_array_elements(COALESCE(v_c->'expressions', '[]')) LOOP
            IF jsonb_typeof(v_e) <> 'object' OR jsonb_typeof(v_e->'name') IS DISTINCT FROM 'string'
               OR jsonb_typeof(v_e->'sql') IS DISTINCT FROM 'string'
               OR EXISTS (SELECT 1 FROM jsonb_object_keys(v_e) k WHERE k NOT IN ('name', 'sql', 'severity'))
               OR (v_e ? 'severity' AND v_e->>'severity' NOT IN ('error', 'warn')) THEN
                RAISE EXCEPTION 'DAG Spec Error: contrato de %: expressão inválida: % (use {"name", "sql", "severity"?}).', v_label, v_e;
            END IF;
            BEGIN
                PERFORM dag_engine.fn_contract_explain(v_conn,
                    format('SELECT 1 FROM %s WHERE (%s) IS NOT TRUE', v_relj->>'rel', v_e->>'sql'));
            EXCEPTION WHEN OTHERS THEN
                RAISE EXCEPTION 'DAG Spec Error: contrato de %: a expressão "%" não compila: %', v_label, v_e->>'name', SQLERRM;
            END;
        END LOOP;
        PERFORM dag_engine.fn_contract_disconnect(v_conn);
    END LOOP;
END;
$$;

-- fn_contract_type_mismatch: NULL se a coluna (oid, typmod) tem o tipo declarado; senão a
-- mensagem. Sem modificador, compara o tipo base ("numeric" aceita numeric(10,2)); com
-- modificador, compara o tipo completo ("numeric(10,2)", "varchar(20)").
CREATE OR REPLACE FUNCTION dag_engine.fn_contract_type_mismatch(p_declared TEXT, p_typ OID, p_typmod INT)
RETURNS TEXT LANGUAGE plpgsql STABLE AS $$
DECLARE
    v_base REGTYPE;
    v_mod  TEXT := substring(p_declared FROM '\(.*\)$');
BEGIN
    BEGIN
        v_base := to_regtype(btrim(regexp_replace(p_declared, '\(.*\)$', '')));
    EXCEPTION WHEN OTHERS THEN
        v_base := NULL;
    END;
    IF v_base IS NULL THEN
        RETURN format('tipo desconhecido em "type": %s', p_declared);
    END IF;
    IF v_base::OID <> p_typ
       OR (v_mod IS NOT NULL AND replace(format_type(v_base, NULL) || v_mod, ' ', '')
                                 <> replace(format_type(p_typ, p_typmod), ' ', '')) THEN
        RETURN format('o contrato declara %s, a coluna é %s', p_declared, format_type(p_typ, p_typmod));
    END IF;
    RETURN NULL;
END;
$$;

-- fn_eval_contract: avalia um contrato (normalizado) contra os dados. Com "partition",
-- as checagens de conteúdo olham só as linhas da data (p_date); p_date NULL ou sem
-- "partition": a tabela inteira. Uma linha por checagem.
CREATE OR REPLACE FUNCTION dag_engine.fn_eval_contract(p_contract JSONB, p_date DATE)
RETURNS TABLE (check_name TEXT, column_name TEXT, severity TEXT, status TEXT, failing_rows BIGINT, detail TEXT)
LANGUAGE plpgsql STABLE AS $$
DECLARE
    v_exec   TEXT     := dag_engine.fn_contract_executor(p_contract->>'table');
    v_conn   TEXT;
    v_relj   JSONB;
    v_rel    TEXT;
    v_cols   JSONB;
    v_txt    TEXT;
    v_sev    TEXT     := COALESCE(p_contract->>'severity', 'error');
    v_scope  TEXT     := 'TRUE';
    v_col    TEXT;
    v_def    JSONB;
    v_typ    OID;
    v_typmod INT;
    v_type   TEXT;
    v_n      BIGINT;
    v_e      JSONB;
    v_ucols  TEXT;
    v_msg    TEXT;
    v_ref    DATE;
    v_hist   INT;
    v_avg    NUMERIC;
    v_pct    NUMERIC;
    v_last   DATE;
BEGIN
    -- Onde a tabela está (#88): aqui ou num executor, por uma conexão só
    v_conn := dag_engine.fn_contract_conn(v_exec);
    v_relj := dag_engine.fn_contract_relation(
        CASE WHEN v_exec IS NULL THEN p_contract->>'table'
             ELSE substr(p_contract->>'table', length(v_exec) + 2) END, v_conn);
    IF v_relj IS NULL THEN
        RAISE EXCEPTION 'contrato de %: tabela inexistente', p_contract->>'table';
    END IF;
    v_rel  := v_relj->>'rel';
    v_cols := v_relj->'columns';

    IF p_contract ? 'partition' AND p_date IS NOT NULL THEN
        v_scope := format('%1$I >= %2$L::DATE AND %1$I < %2$L::DATE + 1', p_contract->>'partition', p_date);
    END IF;

    FOR v_col, v_def IN SELECT * FROM jsonb_each(COALESCE(p_contract->'columns', '{}')) ORDER BY 1 LOOP
        IF NOT v_cols ? v_col THEN
            RETURN QUERY SELECT 'column'::TEXT, v_col, v_sev, dag_engine.fn_contract_status(v_sev, 1), NULL::BIGINT,
                                'coluna removida da tabela'::TEXT;
            CONTINUE;
        END IF;
        v_typ    := (v_cols->v_col->>'typ')::OID;
        v_typmod := (v_cols->v_col->>'typmod')::INT;
        v_type   := v_cols->v_col->>'type';
        IF v_def ? 'type' THEN
            v_msg := dag_engine.fn_contract_type_mismatch(v_def->>'type', v_typ, v_typmod);
            RETURN QUERY SELECT 'type'::TEXT, v_col, v_sev, dag_engine.fn_contract_status(v_sev, (v_msg IS NOT NULL)::INT),
                                NULL::BIGINT, COALESCE(v_msg, v_type);
        END IF;
        IF (v_def->>'not_null')::BOOLEAN THEN
            v_n := dag_engine.fn_contract_scalar(v_conn, format('SELECT count(*) FROM %s WHERE %s AND %I IS NULL', v_rel, v_scope, v_col))::BIGINT;
            RETURN QUERY SELECT 'not_null'::TEXT, v_col, v_sev, dag_engine.fn_contract_status(v_sev, v_n), v_n,
                                format('%s linha(s) nula(s)', v_n);
        END IF;
        IF (v_def->>'unique')::BOOLEAN THEN
            v_n := dag_engine.fn_contract_scalar(v_conn, format('SELECT count(*) FROM (SELECT 1 FROM %s WHERE %s AND %I IS NOT NULL GROUP BY %I HAVING count(*) > 1) d',
                           v_rel, v_scope, v_col, v_col))::BIGINT;
            RETURN QUERY SELECT 'unique'::TEXT, v_col, v_sev, dag_engine.fn_contract_status(v_sev, v_n), v_n,
                                format('%s valor(es) repetido(s)', v_n);
        END IF;
        IF v_def ? 'accepted_values' THEN
            v_n := dag_engine.fn_contract_scalar(v_conn, format('SELECT count(*) FROM %s WHERE %s AND %I IS NOT NULL AND %I::TEXT <> ALL (%L::TEXT[])',
                           v_rel, v_scope, v_col, v_col,
                           ARRAY(SELECT jsonb_array_elements_text(v_def->'accepted_values'))))::BIGINT;
            RETURN QUERY SELECT 'accepted_values'::TEXT, v_col, v_sev, dag_engine.fn_contract_status(v_sev, v_n), v_n,
                                format('%s linha(s) fora de %s', v_n, v_def->'accepted_values');
        END IF;
        IF v_def ? 'min' THEN
            v_n := dag_engine.fn_contract_scalar(v_conn, format('SELECT count(*) FROM %s WHERE %s AND %I < %L::%s', v_rel, v_scope, v_col, v_def->>'min', v_type))::BIGINT;
            RETURN QUERY SELECT 'min'::TEXT, v_col, v_sev, dag_engine.fn_contract_status(v_sev, v_n), v_n,
                                format('%s linha(s) abaixo de %s', v_n, v_def->>'min');
        END IF;
        IF v_def ? 'max' THEN
            v_n := dag_engine.fn_contract_scalar(v_conn, format('SELECT count(*) FROM %s WHERE %s AND %I > %L::%s', v_rel, v_scope, v_col, v_def->>'max', v_type))::BIGINT;
            RETURN QUERY SELECT 'max'::TEXT, v_col, v_sev, dag_engine.fn_contract_status(v_sev, v_n), v_n,
                                format('%s linha(s) acima de %s', v_n, v_def->>'max');
        END IF;
        IF v_def ? 'matches' THEN
            v_n := dag_engine.fn_contract_scalar(v_conn, format('SELECT count(*) FROM %s WHERE %s AND %I IS NOT NULL AND %I::TEXT !~ %L',
                           v_rel, v_scope, v_col, v_col, v_def->>'matches'))::BIGINT;
            RETURN QUERY SELECT 'matches'::TEXT, v_col, v_sev, dag_engine.fn_contract_status(v_sev, v_n), v_n,
                                format('%s linha(s) sem casar com %s', v_n, v_def->>'matches');
        END IF;
        IF v_def ? 'references' THEN
            v_txt := v_def->'references'->>'table';
            IF v_exec IS NOT NULL AND starts_with(v_txt, v_exec || ':') THEN
                v_txt := substr(v_txt, length(v_exec) + 2);
            END IF;
            v_n := dag_engine.fn_contract_scalar(v_conn, format(
                'SELECT count(*) FROM %s t WHERE %s AND t.%I IS NOT NULL AND NOT EXISTS (SELECT 1 FROM %s r WHERE r.%I = t.%I)',
                v_rel, v_scope, v_col, dag_engine.fn_contract_relation(v_txt, v_conn)->>'rel',
                v_def->'references'->>'column', v_col))::BIGINT;
            RETURN QUERY SELECT 'references'::TEXT, v_col, v_sev, dag_engine.fn_contract_status(v_sev, v_n), v_n,
                                format('%s linha(s) sem correspondente em %s.%s', v_n,
                                       v_def->'references'->>'table', v_def->'references'->>'column');
        END IF;
    END LOOP;

    IF p_contract ? 'unique' THEN
        SELECT string_agg(format('%I', u), ', ') INTO v_ucols FROM jsonb_array_elements_text(p_contract->'unique') u;
        v_n := dag_engine.fn_contract_scalar(v_conn, format('SELECT count(*) FROM (SELECT 1 FROM %s WHERE %s GROUP BY %s HAVING count(*) > 1) d',
                       v_rel, v_scope, v_ucols))::BIGINT;
        RETURN QUERY SELECT 'unique'::TEXT, v_ucols, v_sev, dag_engine.fn_contract_status(v_sev, v_n), v_n,
                            format('%s chave(s) repetida(s)', v_n);
    END IF;

    IF p_contract ? 'rows' THEN
        v_n := dag_engine.fn_contract_scalar(v_conn, format('SELECT count(*) FROM %s WHERE %s', v_rel, v_scope))::BIGINT;
        RETURN QUERY SELECT 'rows'::TEXT, NULL::TEXT, v_sev,
            dag_engine.fn_contract_status(v_sev, (v_n < COALESCE((p_contract->'rows'->>'min')::BIGINT, 0)
                                               OR v_n > COALESCE((p_contract->'rows'->>'max')::BIGINT, v_n))::INT),
            v_n, format('%s linha(s); esperado %s', v_n, p_contract->'rows');
    END IF;

    -- volume: linhas da partição da data (sem data: a última partição) × média dos dias
    -- anteriores com linhas, na janela. Com menos de min_history dias, calibrando (PASS).
    IF p_contract ? 'volume' THEN
        IF p_date IS NULL THEN
            v_ref := dag_engine.fn_contract_scalar(v_conn, format('SELECT max(%I)::DATE FROM %s', p_contract->>'partition', v_rel))::DATE;
        ELSE
            v_ref := p_date;
        END IF;
        v_n := dag_engine.fn_contract_scalar(v_conn, format('SELECT count(*) FROM %1$s WHERE %2$I >= %3$L::DATE AND %2$I < %3$L::DATE + 1',
                       v_rel, p_contract->>'partition', v_ref))::BIGINT;
        v_txt := dag_engine.fn_contract_scalar(v_conn, format(
            'SELECT count(*) || ''|'' || COALESCE(avg(n)::TEXT, '''') FROM (SELECT %2$I::DATE AS dia, count(*) AS n FROM %1$s
             WHERE %2$I >= %3$L::DATE - %4$s AND %2$I < %3$L::DATE GROUP BY 1) h',
            v_rel, p_contract->>'partition', v_ref, COALESCE((p_contract->'volume'->>'window_days')::INT, 7)));
        v_hist := split_part(v_txt, '|', 1)::INT;
        v_avg  := NULLIF(split_part(v_txt, '|', 2), '')::NUMERIC;
        IF v_hist < COALESCE((p_contract->'volume'->>'min_history')::INT, 3) THEN
            RETURN QUERY SELECT 'volume'::TEXT, NULL::TEXT, v_sev, 'PASS'::TEXT, v_n,
                format('%s linha(s); calibrando: %s dia(s) de histórico na janela', v_n, v_hist);
        ELSE
            v_pct := round(100.0 * v_n / v_avg, 1);
            RETURN QUERY SELECT 'volume'::TEXT, NULL::TEXT, v_sev,
                dag_engine.fn_contract_status(v_sev, (v_pct < COALESCE((p_contract->'volume'->>'min_pct')::NUMERIC, v_pct)
                                                   OR v_pct > COALESCE((p_contract->'volume'->>'max_pct')::NUMERIC, v_pct))::INT),
                v_n, format('%s linha(s), %s%% da média de %s dia(s) (%s); esperado %s', v_n, v_pct, v_hist,
                            round(v_avg, 1), p_contract->'volume');
        END IF;
    END IF;

    -- freshness: a última partição tem no máximo max_age_days em relação à data da run
    -- (sem data: hoje). A tabela inteira, não só a partição da data.
    IF p_contract ? 'freshness' THEN
        v_ref := COALESCE(p_date, current_date);
        v_last := dag_engine.fn_contract_scalar(v_conn, format('SELECT max(%I)::DATE FROM %s WHERE %I < %L::DATE + 1',
                       p_contract->>'partition', v_rel, p_contract->>'partition', v_ref))::DATE;
        RETURN QUERY SELECT 'freshness'::TEXT, NULL::TEXT, v_sev,
            dag_engine.fn_contract_status(v_sev, (v_last IS NULL
                OR v_ref - v_last > (p_contract->'freshness'->>'max_age_days')::INT)::INT),
            NULL::BIGINT,
            CASE WHEN v_last IS NULL THEN format('nenhuma partição até %s', v_ref)
                 ELSE format('última partição %s: %s dia(s) antes de %s; máximo %s',
                             v_last, v_ref - v_last, v_ref, p_contract->'freshness'->>'max_age_days') END;
    END IF;

    FOR v_e IN SELECT * FROM jsonb_array_elements(COALESCE(p_contract->'expressions', '[]')) LOOP
        v_n := dag_engine.fn_contract_scalar(v_conn, format('SELECT count(*) FROM %s WHERE %s AND (%s) IS NOT TRUE', v_rel, v_scope, v_e->>'sql'))::BIGINT;
        RETURN QUERY SELECT 'expression'::TEXT, v_e->>'name', COALESCE(v_e->>'severity', v_sev),
                            dag_engine.fn_contract_status(COALESCE(v_e->>'severity', v_sev), v_n), v_n,
                            format('%s linha(s) em que (%s) não é verdadeira', v_n, v_e->>'sql');
    END LOOP;

    IF (p_contract->>'strict_columns')::BOOLEAN THEN
        SELECT string_agg(c.key, ', ' ORDER BY (c.value->>'attnum')::INT) INTO v_ucols FROM jsonb_each(v_cols) c
        WHERE NOT COALESCE(p_contract->'columns', '{}') ? c.key;
        RETURN QUERY SELECT 'strict_columns'::TEXT, NULL::TEXT, v_sev,
                            dag_engine.fn_contract_status(v_sev, (v_ucols IS NOT NULL)::INT), NULL::BIGINT,
                            COALESCE('colunas não declaradas: ' || v_ucols, 'só colunas declaradas');
    END IF;
    PERFORM dag_engine.fn_contract_disconnect(v_conn);
END;
$$;

-- ------------------------------------------------------------------------------
-- Semver pela compatibilidade do contrato (#37)
-- ------------------------------------------------------------------------------
-- fn_contract_rules: um contrato normalizado como garantias atômicas (path, kind, val).
-- kind diz como comparar duas versões da mesma garantia:
--   flag      presente = garantia (not_null, unique, strict_columns, coluna declarada)
--   min/max   número: subir o mínimo / baixar o máximo aperta
--   set       conjunto: menor aperta (accepted_values; colunas de unique composto)
--   severity  error é mais restrito que warn
--   exact     só igual ou diferente (type, references, matches, sql, role, janela)
--   scope     partition: presente restringe as checagens à data (afrouxa)
--   meta      name, tasks: não mudam a garantia
CREATE OR REPLACE FUNCTION dag_engine.fn_contract_rules(p_c JSONB)
RETURNS TABLE (path TEXT, kind TEXT, val JSONB) LANGUAGE sql IMMUTABLE STRICT AS $$   -- STRICT: não é inlined (cobertura)
    SELECT 'severity', 'severity', p_c->'severity' WHERE p_c ? 'severity'
    UNION ALL SELECT 'role', 'exact', p_c->'role' WHERE p_c ? 'role'
    UNION ALL SELECT 'partition', 'scope', p_c->'partition' WHERE p_c ? 'partition'
    UNION ALL SELECT k, 'meta', p_c->k FROM unnest(ARRAY['name', 'tasks']) k WHERE p_c ? k
    UNION ALL SELECT 'strict_columns', 'flag', 'true' WHERE (p_c->>'strict_columns')::BOOLEAN
    UNION ALL SELECT 'unique', 'set', p_c->'unique' WHERE p_c ? 'unique'
    UNION ALL SELECT 'rows.' || e.key, e.key, e.value FROM jsonb_each(COALESCE(p_c->'rows', '{}')) e
    UNION ALL SELECT 'volume.' || e.key,
                     CASE e.key WHEN 'min_pct' THEN 'min' WHEN 'window_days' THEN 'exact' ELSE 'max' END, e.value
              FROM jsonb_each(COALESCE(p_c->'volume', '{}')) e
    UNION ALL SELECT 'freshness.max_age_days', 'max', p_c->'freshness'->'max_age_days' WHERE p_c ? 'freshness'
    UNION ALL SELECT 'columns.' || c.key, 'flag', 'true' FROM jsonb_each(COALESCE(p_c->'columns', '{}')) c
    UNION ALL SELECT 'columns.' || c.key || '.' || r.key,
                     CASE WHEN r.key IN ('not_null', 'unique') THEN 'flag'
                          WHEN r.key IN ('min', 'max') THEN r.key
                          WHEN r.key = 'accepted_values' THEN 'set'
                          ELSE 'exact' END,
                     r.value
              FROM jsonb_each(COALESCE(p_c->'columns', '{}')) c, jsonb_each(c.value) r
              WHERE NOT (r.key IN ('not_null', 'unique') AND r.value = 'false')
    UNION ALL SELECT 'expressions.' || (e->>'name'), 'exact', e->'sql'
              FROM jsonb_array_elements(COALESCE(p_c->'expressions', '[]')) e
    UNION ALL SELECT 'expressions.' || (e->>'name') || '.severity', 'severity',
                     COALESCE(e->'severity', p_c->'severity')
              FROM jsonb_array_elements(COALESCE(p_c->'expressions', '[]')) e;
$$;

-- fn_contract_changes: o que muda entre duas versões de um contrato (normalizadas;
-- NULL = não existe) e o bump de cada mudança, pela compatibilidade com quem lê a tabela:
--   afrouxar (garantia removida ou mais fraca)  MAJOR: quem confiava nela quebra
--   apertar (garantia nova ou mais forte)       MINOR: runs que passavam podem falhar
--   mudar sem comparação possível               MAJOR (outra regex, tipo, SQL, janela...)
--   name, tasks                                 PATCH
CREATE OR REPLACE FUNCTION dag_engine.fn_contract_changes(p_old JSONB, p_new JSONB)
RETURNS TABLE (bump TEXT, change TEXT, detail TEXT) LANGUAGE plpgsql IMMUTABLE AS $$
DECLARE
    v_rec  RECORD;
    v_dir  TEXT;
BEGIN
    IF p_old IS NULL AND p_new IS NULL THEN
        RETURN;
    ELSIF p_old IS NULL THEN
        RETURN QUERY SELECT 'MINOR'::TEXT, 'aperta'::TEXT, 'contrato adicionado'::TEXT; RETURN;
    ELSIF p_new IS NULL THEN
        RETURN QUERY SELECT 'MAJOR'::TEXT, 'afrouxa'::TEXT, 'contrato removido'::TEXT; RETURN;
    END IF;
    FOR v_rec IN
        SELECT COALESCE(o.path, n.path) AS path, COALESCE(o.kind, n.kind) AS kind, o.val AS old, n.val AS new
        FROM dag_engine.fn_contract_rules(p_old) o
        FULL JOIN dag_engine.fn_contract_rules(p_new) n ON n.path = o.path
        WHERE o.val IS DISTINCT FROM n.val
        ORDER BY 1
    LOOP
        v_dir := CASE
            WHEN v_rec.kind = 'meta' THEN 'meta'
            WHEN v_rec.old IS NULL THEN CASE WHEN v_rec.kind = 'scope' THEN 'afrouxa' ELSE 'aperta' END
            WHEN v_rec.new IS NULL THEN CASE WHEN v_rec.kind = 'scope' THEN 'aperta' ELSE 'afrouxa' END
            WHEN v_rec.kind = 'severity' THEN CASE WHEN v_rec.new = '"error"' THEN 'aperta' ELSE 'afrouxa' END
            WHEN v_rec.kind IN ('min', 'max') AND jsonb_typeof(v_rec.old) = 'number' AND jsonb_typeof(v_rec.new) = 'number' THEN
                CASE WHEN ((v_rec.new)::NUMERIC > (v_rec.old)::NUMERIC) = (v_rec.kind = 'min') THEN 'aperta' ELSE 'afrouxa' END
            WHEN v_rec.kind = 'set' AND jsonb_typeof(v_rec.old) = 'array' AND jsonb_typeof(v_rec.new) = 'array' THEN
                CASE WHEN v_rec.old @> v_rec.new THEN 'aperta' WHEN v_rec.new @> v_rec.old THEN 'afrouxa' ELSE 'muda' END
            ELSE 'muda' END;
        RETURN QUERY SELECT CASE v_dir WHEN 'meta' THEN 'PATCH' WHEN 'aperta' THEN 'MINOR' ELSE 'MAJOR' END,
                            CASE v_dir WHEN 'meta' THEN 'muda' ELSE v_dir END,
                            format('%s: %s → %s', v_rec.path, COALESCE(v_rec.old::TEXT, '—'), COALESCE(v_rec.new::TEXT, '—'));
    END LOOP;
END;
$$;

CREATE OR REPLACE FUNCTION dag_engine.fn_contract_status(p_severity TEXT, p_failing BIGINT)
RETURNS TEXT LANGUAGE sql IMMUTABLE AS $$
    SELECT CASE WHEN COALESCE(p_failing, 0) = 0 THEN 'PASS'
                WHEN p_severity = 'warn' THEN 'WARN' ELSE 'FAIL' END;
$$;

-- fn_run_contract: o contrato de uma tabela na versão de uma run (o spec que a run fixou)
CREATE OR REPLACE FUNCTION dag_engine.fn_run_contract(p_run_id INT, p_table TEXT)
RETURNS JSONB LANGUAGE sql STABLE AS $$
    SELECT c
    FROM dag_engine.dag_runs r
    JOIN dag_engine.dag_versions v ON v.version_id = r.version_id
    CROSS JOIN LATERAL jsonb_array_elements(COALESCE(dag_engine.fn_normalize_spec(v.spec)->'contracts', '[]')) c
    WHERE r.run_id = p_run_id AND dag_engine.fn_contract_key(c->>'table') = dag_engine.fn_contract_key(p_table)
    LIMIT 1;
$$;

-- proc_contract_gate: a task-portão de um contrato (gerada por fn_tasks_with_contracts).
-- Avalia o contrato da versão da run na data da run. Sem violação "error": grava os
-- resultados. Com violação: falha com SQLSTATE PFC01 e {table, results} no DETAIL, que
-- fn_bgw_task grava depois de desfazer a tentativa.
CREATE OR REPLACE PROCEDURE dag_engine.proc_contract_gate(p_table TEXT, p_date DATE)
LANGUAGE plpgsql AS $$
DECLARE
    v_run      INT  := conduit.run_id();
    v_task     TEXT := NULLIF(current_setting('conduit.current_task', true), '');
    v_contract JSONB;
    v_results  JSONB;
    v_failed   TEXT;
    v_warned   TEXT;
BEGIN
    IF v_run IS NULL THEN
        RAISE EXCEPTION 'proc_contract_gate roda dentro de uma run'
            USING HINT = 'Para avaliar um contrato à mão: SELECT * FROM conduit.check_contract(dag, tabela, data).';
    END IF;
    v_contract := dag_engine.fn_run_contract(v_run, p_table);
    IF v_contract IS NULL THEN
        RAISE EXCEPTION 'Contrato de % não encontrado na versão da run %', p_table, v_run;
    END IF;

    SELECT jsonb_agg(to_jsonb(e)), string_agg(e.check_name || COALESCE('(' || e.column_name || ')', '') || ': ' || e.detail, '; ')
                                   FILTER (WHERE e.status = 'FAIL'),
           string_agg(e.check_name || COALESCE('(' || e.column_name || ')', '') || ': ' || e.detail, '; ')
                                   FILTER (WHERE e.status = 'WARN')
    INTO v_results, v_failed, v_warned
    FROM dag_engine.fn_eval_contract(v_contract, p_date) e;

    IF v_failed IS NOT NULL THEN
        RAISE EXCEPTION 'Contrato de % violado em %: %', v_contract->>'table', p_date, v_failed
            USING ERRCODE = 'PFC01',
                  DETAIL = jsonb_build_object('table', v_contract->>'table', 'results', COALESCE(v_results, '[]'))::TEXT;
    END IF;
    PERFORM dag_engine.fn_record_contract_results(v_run, v_task, v_contract->>'table', v_results);
    IF v_warned IS NOT NULL THEN
        RAISE WARNING 'Contrato de % com avisos em %: %', v_contract->>'table', p_date, v_warned;
    END IF;
END;
$$;

-- fn_record_contract_results: grava os resultados (JSON de fn_eval_contract) de uma tentativa
CREATE OR REPLACE FUNCTION dag_engine.fn_record_contract_results(
    p_run_id INT, p_task_name TEXT, p_table TEXT, p_results JSONB
) RETURNS VOID LANGUAGE sql AS $$
    INSERT INTO dag_engine.contract_results
        (run_id, task_name, attempt, table_name, check_name, column_name, severity, status, failing_rows, detail)
    SELECT p_run_id, COALESCE(p_task_name, '?'),
           (SELECT ti.attempt FROM dag_engine.task_instances ti WHERE ti.run_id = p_run_id AND ti.task_name = p_task_name),
           p_table, r.check_name, r.column_name, r.severity, r.status, r.failing_rows, r.detail
    FROM jsonb_to_recordset(COALESCE(p_results, '[]')) AS r(check_name TEXT, column_name TEXT, severity TEXT,
                                                         status TEXT, failing_rows BIGINT, detail TEXT);
$$;

-- ------------------------------------------------------------------------------
-- API pública
-- ------------------------------------------------------------------------------
-- Contratos da versão ativa de cada DAG
CREATE OR REPLACE VIEW conduit.contracts AS
SELECT v.dag_name,
       c->>'table'                                       AS table_name,
       c->>'name'                                        AS gate_task,
       CASE WHEN c->>'role' = 'producer'
            THEN ARRAY(SELECT jsonb_array_elements_text(c->'tasks')) ELSE '{}' END AS writer_tasks,
       c->>'partition'                                   AS partition_column,
       c->>'severity'                                    AS severity,
       c                                                 AS contract,
       c->>'role'                                        AS role,
       CASE WHEN c->>'role' = 'consumer'
            THEN ARRAY(SELECT jsonb_array_elements_text(c->'tasks')) ELSE '{}' END AS reader_tasks
FROM dag_engine.dag_versions v
CROSS JOIN LATERAL jsonb_array_elements(COALESCE(dag_engine.fn_normalize_spec(v.spec)->'contracts', '[]')) c
WHERE v.is_active;

-- Resultado de cada checagem de cada run
CREATE OR REPLACE VIEW conduit.contract_results AS
SELECT r.dag_name, r.run_date, c.run_id, c.task_name AS gate_task, c.attempt, c.table_name,
       c.check_name, c.column_name, c.severity, c.status, c.failing_rows, c.detail, c.checked_at
FROM dag_engine.contract_results c
JOIN dag_engine.dag_runs r ON r.run_id = c.run_id;

-- Avalia agora o contrato da versão ativa, sem registrar (diagnóstico)
CREATE OR REPLACE FUNCTION conduit.check_contract(dag_name TEXT, table_name TEXT, run_date DATE DEFAULT NULL)
RETURNS TABLE (check_name TEXT, column_name TEXT, severity TEXT, status TEXT, failing_rows BIGINT, detail TEXT)
LANGUAGE plpgsql STABLE AS $$
DECLARE
    v_contract JSONB;
BEGIN
    IF NOT EXISTS (SELECT 1 FROM dag_engine.dag_versions v WHERE v.dag_name = check_contract.dag_name AND v.is_active) THEN
        RAISE EXCEPTION 'DAG "%" não encontrado', check_contract.dag_name USING HINT = 'Consulte conduit.dags.';
    END IF;
    SELECT c.contract INTO v_contract FROM conduit.contracts c
    WHERE c.dag_name = check_contract.dag_name
      AND dag_engine.fn_contract_key(c.table_name) = dag_engine.fn_contract_key(check_contract.table_name);
    IF v_contract IS NULL THEN
        RAISE EXCEPTION 'O DAG "%" não tem contrato para %', check_contract.dag_name, check_contract.table_name
            USING HINT = 'Consulte conduit.contracts.';
    END IF;
    RETURN QUERY SELECT * FROM dag_engine.fn_eval_contract(v_contract, check_contract.run_date);
END;
$$;

COMMENT ON VIEW conduit.contracts IS
    'Data contracts da versão ativa de cada DAG: tabela (executor:schema.tabela numa tabela de executor remoto), '
    'task-portão, tasks que escrevem a tabela '
    '(role producer) ou que a leem (role consumer), coluna de partição, severidade e o contrato normalizado.';
COMMENT ON VIEW conduit.contract_results IS
    'Resultado de cada checagem de contrato em cada run (PASS, WARN, FAIL), com as linhas violadoras. '
    'Inclui as violações que falharam a task-portão.';
COMMENT ON FUNCTION conduit.check_contract(TEXT, TEXT, DATE) IS
    'Avalia agora o contrato de uma tabela (versão ativa do DAG) para uma data (NULL: a tabela inteira), '
    'sem registrar nada.';

-- ------------------------------------------------------------------------------
-- Cubo de qualidade de dados (#67, #92)
-- ------------------------------------------------------------------------------
-- dag_medallion.gold_quality_cube: uma linha por run × tabela × check × tentativa, de
-- contract_results, com as dimensões desnormalizadas (DAG, versão, data e calendário,
-- tipo de run, task-portão, tabela, camada, check, coluna, severidade) e as medidas
-- daquela checagem (aprovado, aviso, reprovado: 0/1, somáveis; linhas reprovadas, 0 no
-- PASS). Carregado por run em proc_run_medallion, também em BACKFILL, como o cubo de
-- execução. A camada é a da tabela (conduit.set_layer) na primeira carga da linha: uma
-- linha histórica não muda quando a tabela é reclassificada, nem quando a run é recarregada.
--
-- Taxas acumuladas *até aquela run* (point-in-time), por série (DAG, tabela, check,
-- coluna), sobre todas as checagens (cada tentativa da portão conta):
--   days_*: as dos últimos N dias até a run_date (dag_engine.analytics_window_days, 30);
--   runs_*: as das últimas N runs em que a série foi checada, inclusive
--           (dag_engine.analytics_window_runs, 20).
-- Checagens, taxa de aprovação, de aviso e de reprovação, e linhas reprovadas somadas.
CREATE TABLE IF NOT EXISTS dag_medallion.gold_quality_cube (
    result_id           BIGINT       PRIMARY KEY,   -- dag_engine.contract_results
    run_id              INT          NOT NULL,
    dag_name            VARCHAR(100),
    version_id          INT,
    version_tag         VARCHAR(50),
    run_date            DATE         NOT NULL,
    run_type            VARCHAR(20),
    day_of_week         INT,           -- 0 = domingo
    month               DATE,
    gate_task           VARCHAR(100),
    attempt             INT,
    is_final_attempt    BOOLEAN,
    table_name          TEXT         NOT NULL,
    layer               TEXT,          -- Bronze, Silver, Gold, Semantic; NULL = sem registro
    check_name          TEXT         NOT NULL,
    column_name         TEXT,
    severity            TEXT,
    status              TEXT,          -- PASS, WARN, FAIL
    passed              INT,
    warned              INT,
    failed              INT,
    failing_rows        BIGINT,
    detail              TEXT,
    checked_at          TIMESTAMP,
    window_days         INT,
    days_evaluations    INT,
    days_pass_rate      NUMERIC,
    days_warn_rate      NUMERIC,
    days_fail_rate      NUMERIC,
    days_failing_rows   BIGINT,
    window_runs         INT,
    runs_evaluations    INT,
    runs_pass_rate      NUMERIC,
    runs_warn_rate      NUMERIC,
    runs_fail_rate      NUMERIC,
    runs_failing_rows   BIGINT,
    loaded_at           TIMESTAMP DEFAULT clock_timestamp()
);
CREATE INDEX IF NOT EXISTS idx_gold_quality_cube_run      ON dag_medallion.gold_quality_cube (run_id);
CREATE INDEX IF NOT EXISTS idx_gold_quality_cube_dag_date ON dag_medallion.gold_quality_cube (dag_name, run_date);

CREATE OR REPLACE PROCEDURE dag_medallion.proc_upsert_quality_cube(p_run_id INT)
LANGUAGE plpgsql AS $$
DECLARE
    v_days INT := GREATEST(COALESCE(NULLIF(current_setting('dag_engine.analytics_window_days', true), '')::INT, 30), 1);
    v_runs INT := GREATEST(COALESCE(NULLIF(current_setting('dag_engine.analytics_window_runs', true), '')::INT, 20), 1);
BEGIN
    -- Recarga: regrava as linhas da run, mas a camada de uma linha já carregada fica a da
    -- primeira carga (point-in-time)
    DELETE FROM dag_medallion.gold_quality_cube q
    WHERE q.run_id = p_run_id
      AND NOT EXISTS (SELECT 1 FROM dag_engine.contract_results c WHERE c.result_id = q.result_id);

    INSERT INTO dag_medallion.gold_quality_cube (
        result_id, run_id, dag_name, version_id, version_tag, run_date, run_type, day_of_week, month,
        gate_task, attempt, is_final_attempt, table_name, layer, check_name, column_name, severity,
        status, passed, warned, failed, failing_rows, detail, checked_at,
        window_days, days_evaluations, days_pass_rate, days_warn_rate, days_fail_rate, days_failing_rows,
        window_runs, runs_evaluations, runs_pass_rate, runs_warn_rate, runs_fail_rate, runs_failing_rows
    )
    WITH cur AS (
        SELECT c.result_id, c.run_id, c.task_name, c.attempt, c.table_name, c.check_name, c.column_name,
               c.severity, c.status, c.detail, c.checked_at,
               r.dag_name, r.run_date, r.run_type, r.version_id,
               CASE WHEN c.status = 'PASS' THEN 0 ELSE COALESCE(c.failing_rows, 0) END AS bad_rows
        FROM dag_engine.contract_results c
        JOIN dag_engine.dag_runs r ON r.run_id = c.run_id
        WHERE c.run_id = p_run_id
    ),
    series AS (
        SELECT DISTINCT dag_name, run_date, table_name, check_name, column_name FROM cur
    ),
    hist AS (
        -- checagens da série até esta run; rn = 1 é esta run, 2 a anterior em que a série foi checada
        SELECT s.table_name, s.check_name, s.column_name, h.status,
               CASE WHEN h.status = 'PASS' THEN 0 ELSE COALESCE(h.failing_rows, 0) END AS bad_rows,
               hr.run_date > s.run_date - v_days                                          AS in_days,
               dense_rank() OVER (PARTITION BY s.table_name, s.check_name, s.column_name
                                  ORDER BY hr.run_date DESC, hr.run_id DESC)             AS rn
        FROM series s
        JOIN dag_engine.dag_runs hr
          ON hr.dag_name = s.dag_name
         AND (hr.run_date < s.run_date OR (hr.run_date = s.run_date AND hr.run_id <= p_run_id))
        JOIN dag_engine.contract_results h
          ON h.run_id = hr.run_id AND h.table_name = s.table_name AND h.check_name = s.check_name
         AND h.column_name IS NOT DISTINCT FROM s.column_name
    ),
    win AS (
        SELECT table_name, check_name, column_name,
               count(*) FILTER (WHERE in_days)                                                     AS d_n,
               round(100.0 * count(*) FILTER (WHERE in_days AND status = 'PASS')
                     / NULLIF(count(*) FILTER (WHERE in_days), 0), 2)                             AS d_pass,
               round(100.0 * count(*) FILTER (WHERE in_days AND status = 'WARN')
                     / NULLIF(count(*) FILTER (WHERE in_days), 0), 2)                             AS d_warn,
               round(100.0 * count(*) FILTER (WHERE in_days AND status = 'FAIL')
                     / NULLIF(count(*) FILTER (WHERE in_days), 0), 2)                             AS d_fail,
               COALESCE(sum(bad_rows) FILTER (WHERE in_days), 0)                                  AS d_rows,
               count(*) FILTER (WHERE rn <= v_runs)                                                AS r_n,
               round(100.0 * count(*) FILTER (WHERE rn <= v_runs AND status = 'PASS')
                     / NULLIF(count(*) FILTER (WHERE rn <= v_runs), 0), 2)                        AS r_pass,
               round(100.0 * count(*) FILTER (WHERE rn <= v_runs AND status = 'WARN')
                     / NULLIF(count(*) FILTER (WHERE rn <= v_runs), 0), 2)                        AS r_warn,
               round(100.0 * count(*) FILTER (WHERE rn <= v_runs AND status = 'FAIL')
                     / NULLIF(count(*) FILTER (WHERE rn <= v_runs), 0), 2)                        AS r_fail,
               COALESCE(sum(bad_rows) FILTER (WHERE rn <= v_runs), 0)                             AS r_rows
        FROM hist
        GROUP BY table_name, check_name, column_name
    )
    SELECT c.result_id, c.run_id, c.dag_name, c.version_id, dv.version_tag, c.run_date, c.run_type,
           EXTRACT(DOW FROM c.run_date)::INT, date_trunc('month', c.run_date)::DATE,
           c.task_name, c.attempt,
           c.attempt IS NOT DISTINCT FROM max(c.attempt) OVER (PARTITION BY c.task_name, c.table_name),
           c.table_name, lay.layer, c.check_name, c.column_name, c.severity,
           c.status, (c.status = 'PASS')::INT, (c.status = 'WARN')::INT, (c.status = 'FAIL')::INT,
           c.bad_rows, c.detail, c.checked_at,
           v_days, w.d_n, w.d_pass, w.d_warn, w.d_fail, w.d_rows,
           v_runs, w.r_n, w.r_pass, w.r_warn, w.r_fail, w.r_rows
    FROM cur c
    LEFT JOIN dag_engine.dag_versions dv ON dv.version_id = c.version_id
    LEFT JOIN win w ON w.table_name = c.table_name AND w.check_name = c.check_name
                   AND w.column_name IS NOT DISTINCT FROM c.column_name
    -- camada da tabela agora (conduit.set_layer); tabela que não existe mais: sem camada
    LEFT JOIN LATERAL (
        SELECT reg.layer
        FROM pg_class pc
        JOIN pg_namespace pn ON pn.oid = pc.relnamespace
        JOIN dag_engine.table_layer_registry reg ON reg.table_schema = pn.nspname AND reg.table_name = pc.relname
        WHERE pc.oid = to_regclass(c.table_name)
    ) lay ON true
    ON CONFLICT (result_id) DO UPDATE SET
        run_id = EXCLUDED.run_id, dag_name = EXCLUDED.dag_name, version_id = EXCLUDED.version_id,
        version_tag = EXCLUDED.version_tag, run_date = EXCLUDED.run_date, run_type = EXCLUDED.run_type,
        day_of_week = EXCLUDED.day_of_week, month = EXCLUDED.month, gate_task = EXCLUDED.gate_task,
        attempt = EXCLUDED.attempt, is_final_attempt = EXCLUDED.is_final_attempt,
        table_name = EXCLUDED.table_name, check_name = EXCLUDED.check_name,
        column_name = EXCLUDED.column_name, severity = EXCLUDED.severity, status = EXCLUDED.status,
        passed = EXCLUDED.passed, warned = EXCLUDED.warned, failed = EXCLUDED.failed,
        failing_rows = EXCLUDED.failing_rows, detail = EXCLUDED.detail, checked_at = EXCLUDED.checked_at,
        window_days = EXCLUDED.window_days, days_evaluations = EXCLUDED.days_evaluations,
        days_pass_rate = EXCLUDED.days_pass_rate, days_warn_rate = EXCLUDED.days_warn_rate,
        days_fail_rate = EXCLUDED.days_fail_rate, days_failing_rows = EXCLUDED.days_failing_rows,
        window_runs = EXCLUDED.window_runs, runs_evaluations = EXCLUDED.runs_evaluations,
        runs_pass_rate = EXCLUDED.runs_pass_rate, runs_warn_rate = EXCLUDED.runs_warn_rate,
        runs_fail_rate = EXCLUDED.runs_fail_rate, runs_failing_rows = EXCLUDED.runs_failing_rows, loaded_at = clock_timestamp();
END;
$$;

-- Cubo de qualidade (#92): uma linha por run × tabela × check × tentativa do DAG e dos
-- DAGs que ele dispara (dag_medallion.gold_quality_cube), com as taxas acumuladas até
-- cada run.
CREATE OR REPLACE FUNCTION conduit.quality(dag_name TEXT)
RETURNS TABLE (dag_name TEXT, run_id INT, run_date DATE, version TEXT, run_type TEXT,
               day_of_week INT, month DATE, gate_task TEXT, attempt INT, is_final_attempt BOOLEAN,
               table_name TEXT, layer TEXT, check_name TEXT, column_name TEXT, severity TEXT,
               status TEXT, passed INT, warned INT, failed INT, failing_rows BIGINT, detail TEXT,
               checked_at TIMESTAMP,
               window_days INT, days_evaluations INT, days_pass_rate NUMERIC, days_warn_rate NUMERIC,
               days_fail_rate NUMERIC, days_failing_rows BIGINT,
               window_runs INT, runs_evaluations INT, runs_pass_rate NUMERIC, runs_warn_rate NUMERIC,
               runs_fail_rate NUMERIC, runs_failing_rows BIGINT)
LANGUAGE sql STABLE AS $$
    SELECT q.dag_name::TEXT, q.run_id, q.run_date, q.version_tag::TEXT, q.run_type::TEXT,
           q.day_of_week, q.month, q.gate_task::TEXT, q.attempt, q.is_final_attempt,
           q.table_name, q.layer, q.check_name, q.column_name, q.severity,
           q.status, q.passed, q.warned, q.failed, q.failing_rows, q.detail,
           q.checked_at,
           q.window_days, q.days_evaluations, q.days_pass_rate, q.days_warn_rate,
           q.days_fail_rate, q.days_failing_rows,
           q.window_runs, q.runs_evaluations, q.runs_pass_rate, q.runs_warn_rate,
           q.runs_fail_rate, q.runs_failing_rows
    FROM dag_engine.fn_dag_family(quality.dag_name) f
    JOIN dag_medallion.gold_quality_cube q ON q.dag_name = f.dag_name
    ORDER BY q.run_date, f.depth, q.dag_name, q.table_name, q.check_name, q.column_name NULLS FIRST,
             q.attempt, q.result_id;
$$;

COMMENT ON FUNCTION conduit.quality(TEXT) IS
    'Cubo de qualidade de dados do DAG e dos DAGs que ele dispara: uma linha por run × tabela × check × tentativa '
    '(de contract_results), com versão, data, camada da tabela, severidade, aprovado/aviso/reprovado, linhas '
    'reprovadas e as taxas acumuladas até aquela run em duas janelas (dias e runs; GUCs '
    'dag_engine.analytics_window_days e analytics_window_runs).';

-- ============================================================
-- GOLD: cubos de mudança e de incidentes, e métricas DORA (#93, parte 2 do #67)
-- ============================================================
-- Mudança (fato por evento): uma linha por versão publicada (dag_versions), com o diff
-- contra a versão pai. Carregada no deploy (proc_deploy_dag); a carga do motor preenche
-- as versões que ainda não têm linha. Dimensões: DAG, data do deploy, bump, deployed_by e
-- tipos de mudança. Medidas: tasks adicionadas, removidas e alteradas; contratos
-- apertados, afrouxados e mudados.
--   bump: das tags (a da versão contra a da pai): INITIAL (sem pai), MAJOR, MINOR, PATCH;
--         NULL se uma das tags não é semver.
--   change_types (ordenados): ADDED, REMOVED, PROC_CHANGED, DEPS_CHANGED, CONFIG_CHANGED
--         (fn_diff_versions), CONTRACT_TIGHTENED, CONTRACT_LOOSENED, CONTRACT_CHANGED
--         (fn_contract_changes: aperta, afrouxa, muda), SCHEDULE_CHANGED e MANIFEST_CHANGED
--         (description, allow_disconnected, lineage_check). O primeiro deploy é {INITIAL},
--         com todas as tasks como adicionadas e nenhum contrato contado.
--   contracts_*: contratos (tabelas) com ao menos uma regra que aperta / afrouxa / muda.
CREATE TABLE IF NOT EXISTS dag_medallion.gold_change_cube (
    version_id          INT          PRIMARY KEY,
    dag_name            VARCHAR(100) NOT NULL,
    version_tag         VARCHAR(50),
    parent_version_id   INT,
    parent_version_tag  VARCHAR(50),
    deployed_at         TIMESTAMP,
    deploy_date         DATE,
    day_of_week         INT,           -- 0 = domingo
    month               DATE,
    deployed_by         TEXT,
    bump                VARCHAR(10),   -- INITIAL | MAJOR | MINOR | PATCH | NULL
    change_types        TEXT[],
    change_summary      TEXT,
    tasks_total         INT,
    tasks_added         INT,
    tasks_removed       INT,
    tasks_changed       INT,
    contracts_tightened INT,
    contracts_loosened  INT,
    contracts_changed   INT,
    loaded_at           TIMESTAMP DEFAULT clock_timestamp()
);
CREATE INDEX IF NOT EXISTS idx_gold_change_cube_dag ON dag_medallion.gold_change_cube (dag_name, deployed_at);

-- Sem argumento: carrega as versões que ainda não têm linha (a carga do motor faz isso).
-- Com version_id: regrava a linha da versão (idempotente).
CREATE OR REPLACE PROCEDURE dag_medallion.proc_upsert_change_cube(p_version_id INT DEFAULT NULL)
LANGUAGE plpgsql AS $$
DECLARE
    v_id      INT;
    v         RECORD;
    v_ptag    TEXT;
    v_new     JSONB;
    v_old     JSONB;
    v_bump    TEXT;
    v_types   TEXT[] := '{}';
    v_total   INT;
    v_added   INT := 0;
    v_removed INT := 0;
    v_changed INT := 0;
    v_ct      INT := 0;
    v_cl      INT := 0;
    v_cc      INT := 0;
BEGIN
    IF p_version_id IS NULL THEN
        FOR v_id IN
            SELECT dv.version_id FROM dag_engine.dag_versions dv
            WHERE NOT EXISTS (SELECT 1 FROM dag_medallion.gold_change_cube g WHERE g.version_id = dv.version_id)
            ORDER BY dv.version_id
        LOOP
            CALL dag_medallion.proc_upsert_change_cube(v_id);
        END LOOP;
        RETURN;
    END IF;

    DELETE FROM dag_medallion.gold_change_cube WHERE version_id = p_version_id;
    SELECT dv.version_id, dv.dag_name, dv.version_tag, dv.spec, dv.parent_version, dv.deployed_at,
           dv.deployed_by, dv.change_summary
    INTO v FROM dag_engine.dag_versions dv WHERE dv.version_id = p_version_id;
    IF NOT FOUND THEN
        RETURN;
    END IF;

    v_new := dag_engine.fn_normalize_spec(v.spec);
    v_total := jsonb_array_length(COALESCE(v_new->'tasks', v_new));

    IF v.parent_version IS NULL THEN
        -- Primeiro deploy: tudo é novo; nenhum contrato conta como apertado
        v_bump := 'INITIAL'; v_types := ARRAY['INITIAL']; v_added := v_total;
    ELSE
        SELECT pv.version_tag, dag_engine.fn_normalize_spec(pv.spec) INTO v_ptag, v_old
        FROM dag_engine.dag_versions pv WHERE pv.version_id = v.parent_version;
        BEGIN
            SELECT CASE WHEN a.major <> b.major THEN 'MAJOR' WHEN a.minor <> b.minor THEN 'MINOR'
                        WHEN a.patch <> b.patch THEN 'PATCH' END
            INTO v_bump
            FROM dag_engine.fn_parse_semver(v_ptag) a, dag_engine.fn_parse_semver(v.version_tag) b;
        EXCEPTION WHEN OTHERS THEN
            v_bump := NULL;   -- tag fora do semver
        END;

        SELECT count(*) FILTER (WHERE d.change_type = 'ADDED'),
               count(*) FILTER (WHERE d.change_type = 'REMOVED'),
               count(DISTINCT d.task_name) FILTER (WHERE d.change_type NOT IN ('ADDED', 'REMOVED')),
               COALESCE(array_agg(DISTINCT d.change_type), '{}')
        INTO v_added, v_removed, v_changed, v_types
        FROM dag_engine.fn_diff_versions(v.parent_version, p_version_id) d;

        WITH a AS (SELECT c->>'table' AS tbl, c FROM jsonb_array_elements(COALESCE(v_old->'contracts', '[]')) c),
             b AS (SELECT c->>'table' AS tbl, c FROM jsonb_array_elements(COALESCE(v_new->'contracts', '[]')) c)
        SELECT count(DISTINCT COALESCE(a.tbl, b.tbl)) FILTER (WHERE x.change = 'aperta'),
               count(DISTINCT COALESCE(a.tbl, b.tbl)) FILTER (WHERE x.change = 'afrouxa'),
               count(DISTINCT COALESCE(a.tbl, b.tbl)) FILTER (WHERE x.change = 'muda')
        INTO v_ct, v_cl, v_cc
        FROM a FULL JOIN b ON a.tbl = b.tbl
        CROSS JOIN LATERAL dag_engine.fn_contract_changes(a.c, b.c) x
        WHERE a.c IS DISTINCT FROM b.c;

        IF v_ct > 0 THEN v_types := v_types || 'CONTRACT_TIGHTENED'::TEXT; END IF;
        IF v_cl > 0 THEN v_types := v_types || 'CONTRACT_LOOSENED'::TEXT; END IF;
        IF v_cc > 0 THEN v_types := v_types || 'CONTRACT_CHANGED'::TEXT; END IF;
        IF (v_old->>'schedule') IS DISTINCT FROM (v_new->>'schedule') THEN
            v_types := v_types || 'SCHEDULE_CHANGED'::TEXT;
        END IF;
        IF (v_old->>'description') IS DISTINCT FROM (v_new->>'description')
           OR (v_old->>'allow_disconnected')::BOOLEAN IS DISTINCT FROM (v_new->>'allow_disconnected')::BOOLEAN
           OR (v_old->>'lineage_check') IS DISTINCT FROM (v_new->>'lineage_check') THEN
            v_types := v_types || 'MANIFEST_CHANGED'::TEXT;
        END IF;
        SELECT COALESCE(array_agg(DISTINCT t COLLATE "C" ORDER BY t COLLATE "C"), '{}') INTO v_types FROM unnest(v_types) t;
    END IF;

    INSERT INTO dag_medallion.gold_change_cube (
        version_id, dag_name, version_tag, parent_version_id, parent_version_tag, deployed_at, deploy_date,
        day_of_week, month, deployed_by, bump, change_types, change_summary,
        tasks_total, tasks_added, tasks_removed, tasks_changed,
        contracts_tightened, contracts_loosened, contracts_changed
    ) VALUES (
        v.version_id, v.dag_name, v.version_tag, v.parent_version, v_ptag, v.deployed_at, v.deployed_at::DATE,
        EXTRACT(DOW FROM v.deployed_at)::INT, date_trunc('month', v.deployed_at)::DATE, v.deployed_by,
        v_bump, v_types, v.change_summary,
        v_total, v_added, v_removed, v_changed, v_ct, v_cl, v_cc
    );
END;
$$;

-- Incidentes (snapshot acumulativo): uma linha por incidente, de aberto a recuperado.
--   Início: um alerta (alert_log) do DAG quando não há incidente aberto do DAG. O alerta
--           dá o incident_id (alert_id), a task, o tipo e a data; a versão é a publicada
--           até aquele momento (a de deployed_at mais recente <= opened_at).
--   Fim:    a primeira run saudável depois do alerta: run do DAG (qualquer tipo) com status
--           SUCCESS, criada a partir do alerta (created_at >= opened_at), a que termina
--           primeiro (gold_run_cube). Uma run que já rodava quando o alerta disparou não
--           conta: ela pode ser a que o causou.
--   Alertas do DAG disparados com o incidente aberto (fired_at < recovered_at) entram nele
--   (alerts_count, alert_types, last_alert_at); um alerta a partir da recuperação abre outro.
--   Sem run saudável, o incidente fica aberto (is_open, recovered_at NULL).
-- Carga no refresh global (proc_refresh_global_telemetry): por DAG, regrava os incidentes
-- abertos e abre os novos, a partir da última recuperação; os fechados não mudam.
-- clear_run recalcula os incidentes do DAG cuja recuperação pode depender da run limpa.
CREATE TABLE IF NOT EXISTS dag_medallion.gold_incident_cube (
    incident_id         INT          PRIMARY KEY,   -- alert_id do alerta que abriu o incidente
    dag_name            VARCHAR(100) NOT NULL,
    task_name           VARCHAR(100),
    alert_type          VARCHAR(50),
    version_id          INT,
    version_tag         VARCHAR(50),
    opened_at           TIMESTAMP    NOT NULL,
    opened_date         DATE,
    day_of_week         INT,           -- 0 = domingo
    month               DATE,
    last_alert_at       TIMESTAMP,
    alerts_count        INT,
    alert_types         TEXT[],
    recovery_run_id     INT,
    recovered_at        TIMESTAMP,
    time_to_recover_ms  NUMERIC,
    is_open             BOOLEAN      NOT NULL,
    loaded_at           TIMESTAMP DEFAULT clock_timestamp()
);
CREATE INDEX IF NOT EXISTS idx_gold_incident_cube_dag ON dag_medallion.gold_incident_cube (dag_name, opened_at);

-- Sem argumento: todos os DAGs com alertas depois da última recuperação; com dag_name, só ele
CREATE OR REPLACE PROCEDURE dag_medallion.proc_upsert_incident_cube(p_dag_name TEXT DEFAULT NULL)
LANGUAGE plpgsql AS $$
DECLARE
    v_dag      TEXT;
    v_from     TIMESTAMP;
    v_alert_id INT;
    v_type     TEXT;
    v_task     TEXT;
    v_opened   TIMESTAMP;
    v_run_id   INT;
    v_rec_at   TIMESTAMP;
    v_last_at  TIMESTAMP;
    v_last_id  INT;
BEGIN
    -- Duas cargas concorrentes (runs que terminam juntas) regravariam os mesmos incidentes
    PERFORM pg_advisory_xact_lock(hashtext('dag_medallion.proc_upsert_incident_cube'));

    FOR v_dag IN
        SELECT DISTINCT al.dag_name FROM dag_engine.alert_log al
        WHERE al.dag_name IS NOT NULL
          AND (p_dag_name IS NULL OR al.dag_name = p_dag_name)
          AND al.fired_at >= COALESCE((SELECT max(c.recovered_at) FROM dag_medallion.gold_incident_cube c
                                       WHERE c.dag_name = al.dag_name AND NOT c.is_open), '-infinity')
    LOOP
        DELETE FROM dag_medallion.gold_incident_cube WHERE dag_name = v_dag AND is_open;
        SELECT COALESCE(max(c.recovered_at), '-infinity') INTO v_from
        FROM dag_medallion.gold_incident_cube c WHERE c.dag_name = v_dag;
        v_last_at := '-infinity'; v_last_id := NULL;

        LOOP
            SELECT al.alert_id, al.alert_type, al.task_name, al.fired_at
            INTO v_alert_id, v_type, v_task, v_opened
            FROM dag_engine.alert_log al
            WHERE al.dag_name = v_dag AND al.fired_at >= v_from
              -- depois do alerta que abriu o anterior (recuperação no mesmo instante do alerta)
              AND (v_last_id IS NULL OR (al.fired_at, al.alert_id) > (v_last_at, v_last_id))
            ORDER BY al.fired_at, al.alert_id LIMIT 1;
            EXIT WHEN NOT FOUND;

            v_run_id := NULL; v_rec_at := NULL;
            SELECT rc.run_id, rc.finished_at INTO v_run_id, v_rec_at
            FROM dag_medallion.gold_run_cube rc
            WHERE rc.dag_name = v_dag AND rc.run_status = 'SUCCESS'
              AND rc.created_at >= v_opened AND rc.finished_at IS NOT NULL
            ORDER BY rc.finished_at, rc.run_id LIMIT 1;

            INSERT INTO dag_medallion.gold_incident_cube (
                incident_id, dag_name, task_name, alert_type, version_id, version_tag,
                opened_at, opened_date, day_of_week, month, last_alert_at, alerts_count, alert_types,
                recovery_run_id, recovered_at, time_to_recover_ms, is_open
            )
            SELECT v_alert_id, v_dag, v_task, v_type, dv.version_id, dv.version_tag,
                   v_opened, v_opened::DATE, EXTRACT(DOW FROM v_opened)::INT, date_trunc('month', v_opened)::DATE,
                   x.last_at, x.n, x.types,
                   v_run_id, v_rec_at, EXTRACT(EPOCH FROM (v_rec_at - v_opened)) * 1000, v_run_id IS NULL
            FROM (SELECT max(al.fired_at) AS last_at, count(*)::INT AS n,
                         array_agg(DISTINCT al.alert_type::TEXT ORDER BY al.alert_type::TEXT) AS types
                  FROM dag_engine.alert_log al
                  WHERE al.dag_name = v_dag AND al.fired_at >= v_opened
                    AND (v_rec_at IS NULL OR al.fired_at < v_rec_at OR al.alert_id = v_alert_id)) x
            LEFT JOIN LATERAL (
                SELECT pv.version_id, pv.version_tag FROM dag_engine.dag_versions pv
                WHERE pv.dag_name = v_dag AND pv.deployed_at <= v_opened
                ORDER BY pv.deployed_at DESC, pv.version_id DESC LIMIT 1
            ) dv ON TRUE;

            EXIT WHEN v_run_id IS NULL;   -- aberto: absorve todos os alertas seguintes
            v_from := v_rec_at; v_last_at := v_opened; v_last_id := v_alert_id;
        END LOOP;
    END LOOP;
END;
$$;

-- Instalações existentes: versões e alertas anteriores aos cubos
CALL dag_medallion.proc_upsert_change_cube();
CALL dag_medallion.proc_upsert_incident_cube();

-- N da taxa de falha por mudança: as N primeiras runs de cada versão (GUC
-- dag_engine.change_failure_runs, padrão 3)
CREATE OR REPLACE FUNCTION dag_engine.fn_change_failure_runs()
RETURNS INT LANGUAGE plpgsql STABLE AS $$
BEGIN
    RETURN GREATEST(COALESCE(NULLIF(current_setting('dag_engine.change_failure_runs', true), '')::INT, 3), 1);
END;
$$;

-- Janela de conduit.dora: [from_ts, to_ts); sem argumentos, os últimos
-- dag_engine.analytics_window_days dias (padrão 30) até agora
CREATE OR REPLACE FUNCTION dag_engine.fn_dora_window(p_from TIMESTAMP, p_to TIMESTAMP)
RETURNS TABLE (from_ts TIMESTAMP, to_ts TIMESTAMP) LANGUAGE plpgsql STABLE AS $$
DECLARE
    v_to   TIMESTAMP := COALESCE(p_to, localtimestamp);
    v_from TIMESTAMP := COALESCE(p_from, v_to - make_interval(days => GREATEST(COALESCE(
                            NULLIF(current_setting('dag_engine.analytics_window_days', true), '')::INT, 30), 1)));
BEGIN
    IF v_to <= v_from THEN
        RAISE EXCEPTION 'Janela inválida: to_ts (%) deve ser posterior a from_ts (%)', v_to, v_from;
    END IF;
    RETURN QUERY SELECT v_from, v_to;
END;
$$;

-- Cubo de mudança do DAG e dos DAGs que ele dispara, com o que depende das runs da versão
-- (gold_run_cube), calculado na leitura:
--   first_success_at / lead_time_ms: fim da primeira run SUCCESS da versão; lead time =
--     esse fim − deployed_at (NULL enquanto a versão não tem run bem-sucedida);
--   first_runs / first_runs_failed: as N primeiras runs da versão (ordem de criação, todo
--     tipo de run; N = dag_engine.change_failure_runs) e quantas terminaram FAILED ou DEADLOCK;
--   change_failed: alguma delas falhou; NULL enquanto nenhuma terminou.
CREATE OR REPLACE FUNCTION conduit.changes(dag_name TEXT)
RETURNS TABLE (dag_name TEXT, version_id INT, version TEXT, parent_version TEXT, deployed_at TIMESTAMP,
               deploy_date DATE, day_of_week INT, month DATE, deployed_by TEXT, bump TEXT, change_types TEXT[],
               change_summary TEXT, tasks_total INT, tasks_added INT, tasks_removed INT, tasks_changed INT,
               contracts_tightened INT, contracts_loosened INT, contracts_changed INT,
               first_success_at TIMESTAMP, lead_time_ms NUMERIC,
               failure_window_runs INT, first_runs INT, first_runs_failed INT, change_failed BOOLEAN)
LANGUAGE sql STABLE AS $$
    SELECT c.dag_name::TEXT, c.version_id, c.version_tag::TEXT, c.parent_version_tag::TEXT, c.deployed_at,
           c.deploy_date, c.day_of_week, c.month, c.deployed_by, c.bump::TEXT, c.change_types,
           c.change_summary, c.tasks_total, c.tasks_added, c.tasks_removed, c.tasks_changed,
           c.contracts_tightened, c.contracts_loosened, c.contracts_changed,
           s.first_success_at, round(EXTRACT(EPOCH FROM (s.first_success_at - c.deployed_at)) * 1000),
           dag_engine.fn_change_failure_runs(), COALESCE(w.runs, 0)::INT, COALESCE(w.failed, 0)::INT,
           CASE WHEN w.finished > 0 THEN w.failed > 0 END
    FROM dag_engine.fn_dag_family(changes.dag_name) f
    JOIN dag_medallion.gold_change_cube c ON c.dag_name = f.dag_name
    LEFT JOIN LATERAL (
        SELECT min(rc.finished_at) AS first_success_at FROM dag_medallion.gold_run_cube rc
        WHERE rc.version_id = c.version_id AND rc.run_status = 'SUCCESS'
    ) s ON TRUE
    LEFT JOIN LATERAL (
        SELECT count(*) AS runs,
               count(*) FILTER (WHERE x.run_status IN ('FAILED', 'DEADLOCK'))            AS failed,
               count(*) FILTER (WHERE x.run_status IN ('SUCCESS', 'FAILED', 'DEADLOCK')) AS finished
        FROM (SELECT rc.run_status FROM dag_medallion.gold_run_cube rc
              WHERE rc.version_id = c.version_id
              ORDER BY rc.created_at, rc.run_id LIMIT dag_engine.fn_change_failure_runs()) x
    ) w ON TRUE
    ORDER BY f.depth, c.dag_name, c.deployed_at, c.version_id;
$$;

-- Cubo de incidentes do DAG e dos DAGs que ele dispara (dag_medallion.gold_incident_cube)
CREATE OR REPLACE FUNCTION conduit.incidents(dag_name TEXT)
RETURNS TABLE (dag_name TEXT, incident_id INT, task_name TEXT, alert_type TEXT, version TEXT,
               opened_at TIMESTAMP, opened_date DATE, day_of_week INT, month DATE, last_alert_at TIMESTAMP,
               alerts_count INT, alert_types TEXT[], recovery_run_id INT, recovered_at TIMESTAMP,
               time_to_recover_ms NUMERIC, is_open BOOLEAN)
LANGUAGE sql STABLE AS $$
    SELECT i.dag_name::TEXT, i.incident_id, i.task_name::TEXT, i.alert_type::TEXT, i.version_tag::TEXT,
           i.opened_at, i.opened_date, i.day_of_week, i.month, i.last_alert_at,
           i.alerts_count, i.alert_types, i.recovery_run_id, i.recovered_at,
           i.time_to_recover_ms, i.is_open
    FROM dag_engine.fn_dag_family(incidents.dag_name) f
    JOIN dag_medallion.gold_incident_cube i ON i.dag_name = f.dag_name
    ORDER BY i.opened_at, f.depth, i.dag_name, i.incident_id;
$$;

-- Métricas DORA do DAG e dos DAGs que ele dispara, uma linha por DAG, na janela
-- [from_ts, to_ts) (fn_dora_window), cruzando mudança × run × incidente:
--   deployments / deploys_per_week: versões publicadas na janela (o primeiro deploy conta);
--   lead time (mediana e média): das versões publicadas na janela que já têm run bem-sucedida;
--   change_failure_rate: % das versões publicadas na janela, com alguma das N primeiras runs
--     terminada (changes_evaluated), em que alguma delas falhou (changes_failed);
--   incidentes abertos na janela; tempo de recuperação (mediana e média) dos já recuperados.
CREATE OR REPLACE FUNCTION conduit.dora(dag_name TEXT, from_ts TIMESTAMP DEFAULT NULL, to_ts TIMESTAMP DEFAULT NULL)
RETURNS TABLE (dag_name TEXT, from_ts TIMESTAMP, to_ts TIMESTAMP, deployments INT, deploys_per_week NUMERIC,
               lead_time_median_ms NUMERIC, lead_time_avg_ms NUMERIC,
               changes_evaluated INT, changes_failed INT, change_failure_rate NUMERIC, failure_window_runs INT,
               incidents INT, incidents_recovered INT, incidents_open INT,
               time_to_restore_median_ms NUMERIC, time_to_restore_avg_ms NUMERIC)
LANGUAGE sql STABLE AS $$
    WITH w AS (SELECT x.from_ts AS f, x.to_ts AS t FROM dag_engine.fn_dora_window(dora.from_ts, dora.to_ts) x),
    fam AS (SELECT f.dag_name, f.depth FROM dag_engine.fn_dag_family(dora.dag_name) f),
    ch AS (
        SELECT c.dag_name, count(*) AS n,
               percentile_cont(0.5) WITHIN GROUP (ORDER BY c.lead_time_ms) AS lt_median,
               avg(c.lead_time_ms) AS lt_avg,
               count(*) FILTER (WHERE c.change_failed IS NOT NULL) AS evaluated,
               count(*) FILTER (WHERE c.change_failed) AS failed
        FROM conduit.changes(dora.dag_name) c, w
        WHERE c.deployed_at >= w.f AND c.deployed_at < w.t
        GROUP BY c.dag_name
    ),
    inc AS (
        SELECT i.dag_name, count(*) AS n,
               count(*) FILTER (WHERE NOT i.is_open) AS recovered,
               count(*) FILTER (WHERE i.is_open) AS open,
               percentile_cont(0.5) WITHIN GROUP (ORDER BY i.time_to_recover_ms) AS ttr_median,
               avg(i.time_to_recover_ms) AS ttr_avg
        FROM conduit.incidents(dora.dag_name) i, w
        WHERE i.opened_at >= w.f AND i.opened_at < w.t
        GROUP BY i.dag_name
    )
    SELECT fam.dag_name::TEXT, w.f, w.t,
           COALESCE(ch.n, 0)::INT,
           round(COALESCE(ch.n, 0) * 7 * 86400 / EXTRACT(EPOCH FROM (w.t - w.f)), 2),
           round(ch.lt_median::NUMERIC), round(ch.lt_avg),
           COALESCE(ch.evaluated, 0)::INT, COALESCE(ch.failed, 0)::INT,
           round(100.0 * ch.failed / NULLIF(ch.evaluated, 0), 2),
           dag_engine.fn_change_failure_runs(),
           COALESCE(inc.n, 0)::INT, COALESCE(inc.recovered, 0)::INT, COALESCE(inc.open, 0)::INT,
           round(inc.ttr_median::NUMERIC), round(inc.ttr_avg)
    FROM fam CROSS JOIN w
    LEFT JOIN ch  ON ch.dag_name = fam.dag_name
    LEFT JOIN inc ON inc.dag_name = fam.dag_name
    ORDER BY fam.depth, fam.dag_name;
$$;

COMMENT ON TABLE dag_medallion.gold_change_cube IS
    'Cubo de mudança (#93): uma linha por versão publicada, carregada no deploy, com o diff contra a versão pai: '
    'bump (das tags), deployed_by, tipos de mudança, tasks adicionadas/removidas/alteradas e contratos '
    'apertados/afrouxados/mudados.';
COMMENT ON TABLE dag_medallion.gold_incident_cube IS
    'Cubo de incidentes (#93), snapshot acumulativo: do primeiro alerta do DAG (alert_log) à primeira run SUCCESS '
    'criada depois dele; alertas com o incidente aberto entram nele. Carregado no refresh global.';
COMMENT ON FUNCTION conduit.changes(TEXT) IS
    'Cubo de mudança do DAG e dos DAGs que ele dispara (#93): uma linha por versão publicada, com bump, deployed_by, '
    'tipos de mudança, tasks e contratos alterados, e o que vem das runs da versão: lead time (deploy → fim da '
    'primeira run bem-sucedida) e falha nas N primeiras runs (GUC dag_engine.change_failure_runs, padrão 3).';
COMMENT ON FUNCTION conduit.incidents(TEXT) IS
    'Cubo de incidentes do DAG e dos DAGs que ele dispara (#93): uma linha por incidente, do primeiro alerta '
    '(alert_log) à primeira run SUCCESS criada depois dele, com task, tipo de alerta, versão, alertas absorvidos e '
    'tempo até a recuperação; sem run saudável, is_open.';
COMMENT ON FUNCTION conduit.dora(TEXT, TIMESTAMP, TIMESTAMP) IS
    'Métricas DORA do DAG e dos DAGs que ele dispara (#93), uma linha por DAG na janela [from_ts, to_ts) (padrão: '
    'os últimos dag_engine.analytics_window_days dias): deploys e deploys por semana, lead time (mediana e média), '
    'taxa de falha por mudança (alguma das N primeiras runs da versão falhou; GUC dag_engine.change_failure_runs) '
    'e tempo de recuperação dos incidentes (mediana e média).';
