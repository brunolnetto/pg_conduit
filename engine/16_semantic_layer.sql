-- ==============================================================================
-- pg_conduit engine — 16_semantic_layer
-- ==============================================================================
-- Camada semântica declarativa (#95 e #96, partes da #71), nos moldes do MetricFlow:
--   modelo semântico  liga uma tabela/view a entidades (primary/foreign/unique),
--                     dimensões (categorical/time, com grão mínimo) e medidas
--                     (sum, count, count_distinct, avg, min, max, percentile, stddev,
--                     stddev_pop, sum_boolean),
--                     cada medida com a sua dimensão de tempo de agregação;
--   métrica           simple (uma medida, filtro opcional), ratio (numerador ÷ denominador,
--                     de um modelo ou de dois), derived (expressão sobre outras métricas,
--                     com offset_window) ou cumulative (window, grain_to_date ou desde o início);
--   time spine        dag_semantic.time_spine, um dia por linha, com semana e mês;
--   joins             pelas entidades: o modelo da medida junta (LEFT JOIN) os modelos em que a
--                     entidade é primary/unique, até 2 saltos; caminho ambíguo é recusado no
--                     deploy e um join que multiplicaria as linhas da medida (fanout) dá erro;
--   consulta          conduit.metrics (JSONB), conduit.metrics_rows (linhas) e
--                     conduit.explain_metrics (o SQL gerado).
--
-- Deploy próprio, independente do deploy de DAG (uma tabela serve a vários DAGs):
-- conduit.deploy_semantic versiona cada modelo e cada métrica em
-- dag_semantic.semantic_versions, com bump semver inferido do diff (como dag_versions,
-- engine/07), histórico e conduit.diff_semantic. A definição gravada é a normalizada
-- (formas curtas expandidas, defaults explícitos): escrever o mesmo modelo de outro
-- jeito não cria versão.
--
-- SQL gerado seguro:
--   - nomes de modelos, entidades, dimensões, medidas e métricas seguem ^[a-z][a-z0-9_]*$
--     e entram no SQL com %I; a tabela entra como regclass;
--   - "expr" de entidades, dimensões e medidas é escrito por quem publica (como call_fn
--     num DAG): uma palavra só é coluna (citada com %I); o resto é uma expressão SQL
--     escalar por linha, entre parênteses, sem ; comentários, $ ou \, com parênteses e
--     aspas balanceados, compilada contra a tabela no deploy (agregações recusadas);
--   - "expr" de métrica derived não é SQL: nomes das entradas, números, + - * /, parênteses
--     e uma lista curta de funções, reescrita token a token (fn_derived_expr);
--   - "where" da consulta e "filter" da métrica vêm de quem consulta e NÃO são SQL: um
--     formato restrito (fn_where_sql) só com nomes do modelo, operadores de uma lista e
--     literais, regerado com %L. Nada do texto do usuário chega ao SQL sem passar por ele.
--
-- Fases seguintes (#97–#98): consultas salvas materializadas (kind saved_query em
-- semantic_versions, engine/17) e a telemetria do motor declarada aqui.
-- ==============================================================================

CREATE TABLE IF NOT EXISTS dag_semantic.semantic_versions (
    version_id     SERIAL PRIMARY KEY,
    kind           TEXT NOT NULL CONSTRAINT semantic_versions_kind CHECK (kind IN ('semantic_model', 'metric')),
    name           TEXT NOT NULL,
    version_tag    TEXT NOT NULL,
    spec           JSONB NOT NULL,
    spec_hash      TEXT NOT NULL,
    is_active      BOOLEAN NOT NULL DEFAULT TRUE,
    deployed_at    TIMESTAMP NOT NULL DEFAULT clock_timestamp(),
    deployed_by    TEXT NOT NULL DEFAULT current_user,
    change_summary TEXT,
    parent_version INT REFERENCES dag_semantic.semantic_versions(version_id)
);
CREATE UNIQUE INDEX IF NOT EXISTS semantic_versions_active
    ON dag_semantic.semantic_versions (kind, name) WHERE is_active;
COMMENT ON TABLE dag_semantic.semantic_versions IS
    'Versões dos modelos semânticos e das métricas (conduit.deploy_semantic): definição normalizada, semver, uma ativa por (kind, name).';

-- Time spine: um dia por linha, com o início da semana (segunda, ISO) e do mês.
-- Populado na instalação (2000–2099), para que a consulta só leia (funciona em réplica).
CREATE TABLE IF NOT EXISTS dag_semantic.time_spine (
    date_day   DATE PRIMARY KEY,
    date_week  DATE NOT NULL,
    date_month DATE NOT NULL
);
INSERT INTO dag_semantic.time_spine (date_day, date_week, date_month)
SELECT d::DATE, date_trunc('week', d)::DATE, date_trunc('month', d)::DATE
FROM generate_series(TIMESTAMP '2000-01-01', TIMESTAMP '2099-12-31', INTERVAL '1 day') d
ON CONFLICT (date_day) DO NOTHING;
COMMENT ON TABLE dag_semantic.time_spine IS
    'Time spine da camada semântica: um dia por linha (2000–2099), com o início da semana e do mês. Preenche os períodos vazios (fill_gaps).';

-- ------------------------------------------------------------------------------
-- Nomes e expressões
-- ------------------------------------------------------------------------------
-- Nome de modelo, entidade, dimensão, medida ou métrica: vira nome de coluna da
-- consulta e chave do JSON. Palavras do formato de where e metric_time são reservadas.
CREATE OR REPLACE FUNCTION dag_semantic.fn_sem_check_name(p_label TEXT, p_name TEXT)
RETURNS VOID LANGUAGE plpgsql IMMUTABLE AS $$
BEGIN
    IF p_name IS NULL OR p_name !~ '^[a-z][a-z0-9_]*$' OR length(p_name) > 63 THEN
        RAISE EXCEPTION '%: nome "%" inválido', p_label, COALESCE(p_name, 'null')
            USING HINT = 'Use letras minúsculas, dígitos e _, começando por letra (até 63 caracteres).';
    END IF;
    IF p_name IN ('metric_time', 'and', 'or', 'not', 'in', 'is', 'null', 'between', 'like', 'ilike', 'true', 'false') THEN
        RAISE EXCEPTION '%: nome "%" é reservado', p_label, p_name;
    END IF;
END;
$$;

-- Guarda léxica de uma expressão de quem publica: sem ; comentários, $ (dollar quoting,
-- parâmetros) nem \ (escapes de E''), e com aspas e parênteses balanceados. Assim ela
-- não sai dos parênteses em que o gerador a coloca.
CREATE OR REPLACE FUNCTION dag_semantic.fn_sem_check_expr(p_label TEXT, p_name TEXT, p_expr TEXT)
RETURNS VOID LANGUAGE plpgsql IMMUTABLE AS $$
DECLARE
    v_c     TEXT;
    v_state TEXT := 'code';   -- code | str | ident
    v_depth INT  := 0;
    v_i     INT  := 1;
    v_n     INT  := length(p_expr);
    v_neg   BOOLEAN := FALSE;
BEGIN
    WHILE v_i <= v_n LOOP
        v_c := substr(p_expr, v_i, 1);
        IF v_c = '\' THEN
            RAISE EXCEPTION '%: expressão de "%" não pode conter \', p_label, p_name;
        ELSIF v_state = 'str' THEN
            IF v_c = '''' THEN
                IF substr(p_expr, v_i + 1, 1) = '''' THEN v_i := v_i + 1; ELSE v_state := 'code'; END IF;
            END IF;
        ELSIF v_state = 'ident' THEN
            IF v_c = '"' THEN
                IF substr(p_expr, v_i + 1, 1) = '"' THEN v_i := v_i + 1; ELSE v_state := 'code'; END IF;
            END IF;
        ELSIF v_c = '''' THEN v_state := 'str';
        ELSIF v_c = '"' THEN v_state := 'ident';
        ELSIF v_c IN (';', '$') OR substr(p_expr, v_i, 2) IN ('--', '/*') THEN
            RAISE EXCEPTION '%: expressão de "%" não pode conter %', p_label, p_name,
                CASE WHEN v_c IN (';', '$') THEN v_c ELSE 'comentário' END
                USING HINT = 'expr é uma expressão escalar sobre as colunas de uma linha da tabela.';
        ELSIF v_c = '(' THEN v_depth := v_depth + 1;
        ELSIF v_c = ')' THEN
            v_depth := v_depth - 1;
            v_neg := v_neg OR v_depth < 0;   -- fecha o parêntese do gerador
        END IF;
        v_i := v_i + 1;
    END LOOP;
    IF v_state <> 'code' OR v_depth <> 0 OR v_neg THEN
        RAISE EXCEPTION '%: expressão de "%" com aspas ou parênteses desbalanceados', p_label, p_name;
    END IF;
END;
$$;

-- SQL de uma expressão: uma palavra só é coluna (citada, com a caixa exata); o resto é
-- expressão, entre parênteses
CREATE OR REPLACE FUNCTION dag_semantic.fn_sem_sql(p_expr TEXT)
RETURNS TEXT LANGUAGE plpgsql IMMUTABLE AS $$
BEGIN
    RETURN CASE WHEN p_expr IS NULL THEN NULL
                WHEN p_expr ~ '^[A-Za-z_][A-Za-z0-9_]*$' THEN quote_ident(p_expr)
                ELSE '(' || p_expr || ')' END;
END;
$$;

-- Tabela ou view do modelo
CREATE OR REPLACE FUNCTION dag_semantic.fn_sem_relation(p_model JSONB)
RETURNS REGCLASS LANGUAGE plpgsql STABLE AS $$
DECLARE
    v_rel REGCLASS;
BEGIN
    BEGIN
        v_rel := to_regclass(p_model->>'source');
    EXCEPTION WHEN OTHERS THEN
        v_rel := NULL;   -- nome mal formado
    END;
    IF v_rel IS NULL THEN
        RAISE EXCEPTION 'modelo "%": source "%" não existe', p_model->>'name', p_model->>'source'
            USING HINT = 'source é uma tabela ou view, schema.nome.';
    END IF;
    RETURN v_rel;
END;
$$;

-- Tipo de uma expressão sobre a tabela, compilando-a sem ler linhas. O WHERE recusa
-- agregações, funções de janela e funções que devolvem conjuntos: a expressão é por linha.
CREATE OR REPLACE FUNCTION dag_semantic.fn_sem_expr_type(p_rel REGCLASS, p_sql TEXT, p_label TEXT)
RETURNS REGTYPE LANGUAGE plpgsql AS $$
DECLARE
    v_type REGTYPE;
BEGIN
    EXECUTE format('SELECT 1 FROM %s WHERE (%s) IS NULL LIMIT 0', p_rel, p_sql);
    EXECUTE format('SELECT pg_typeof((SELECT %s FROM %s LIMIT 0))', p_sql, p_rel) INTO v_type;
    RETURN v_type;
EXCEPTION WHEN OTHERS THEN
    RAISE EXCEPTION '%: expressão inválida (%): %', p_label, p_sql, SQLERRM;
END;
$$;

-- Prefixo engine_ (#98): reservado aos modelos, métricas e medidas que o próprio motor
-- publica (telemetria, engine/18). O deploy do usuário não pode criar nem redefinir um
-- deles, nem declarar uma entidade engine_* como primary/unique (o motor é o dono delas);
-- como foreign, ela liga um modelo do usuário à telemetria do motor.
CREATE OR REPLACE FUNCTION dag_semantic.fn_is_engine_name(p_name TEXT)
RETURNS BOOLEAN LANGUAGE plpgsql IMMUTABLE AS $$
BEGIN
    RETURN COALESCE(p_name LIKE 'engine\_%', FALSE);
END;
$$;

CREATE OR REPLACE FUNCTION dag_semantic.fn_assert_user_semantic(p_spec JSONB)
RETURNS VOID LANGUAGE plpgsql IMMUTABLE AS $$
DECLARE
    v_item JSONB;
    v_bad  TEXT;
BEGIN
    FOR v_item IN SELECT e FROM jsonb_array_elements(CASE WHEN jsonb_typeof(p_spec) = 'array' THEN p_spec
                                                          ELSE jsonb_build_array(p_spec) END) e LOOP
        CONTINUE WHEN jsonb_typeof(v_item) IS DISTINCT FROM 'object';
        IF dag_semantic.fn_is_engine_name(v_item->>'name') THEN
            v_bad := format('"%s"', v_item->>'name');
        END IF;
        IF v_bad IS NULL AND jsonb_typeof(v_item->'measures') = 'object' THEN
            SELECT format('medida "%s"', min(k)) INTO v_bad FROM jsonb_object_keys(v_item->'measures') k
            WHERE dag_semantic.fn_is_engine_name(k) HAVING count(*) > 0;
        END IF;
        IF v_bad IS NULL AND jsonb_typeof(v_item->'entities') = 'object' THEN
            SELECT format('entidade "%s" (%s)', min(e.key), min(COALESCE(e.value->>'type', e.value #>> '{}'))) INTO v_bad
            FROM jsonb_each(v_item->'entities') e
            WHERE dag_semantic.fn_is_engine_name(e.key)
              AND COALESCE(e.value->>'type', e.value #>> '{}') IN ('primary', 'unique')
            HAVING count(*) > 0;
        END IF;
        IF v_bad IS NOT NULL THEN
            RAISE EXCEPTION 'Semantic Error: % usa o prefixo engine_, reservado à telemetria do motor', v_bad
                USING HINT = 'Os modelos, métricas e medidas engine_* são instalados pelo motor (pg_conduit.sql, ALTER EXTENSION UPDATE) '
                             'e não são redefinidos pelo usuário; use outro nome. Uma entidade engine_* só entra como foreign.';
        END IF;
    END LOOP;
END;
$$;

COMMENT ON FUNCTION dag_semantic.fn_is_engine_name(TEXT) IS
    'O nome tem o prefixo engine_, reservado à telemetria do motor (#98).';
COMMENT ON FUNCTION dag_semantic.fn_assert_user_semantic(JSONB) IS
    'Recusa, no deploy do usuário, nomes, medidas e entidades primary/unique engine_* (#98).';

-- ------------------------------------------------------------------------------
-- Normalização: formas curtas expandidas e defaults explícitos (o que se versiona)
-- ------------------------------------------------------------------------------
CREATE OR REPLACE FUNCTION dag_semantic.fn_normalize_model(p_spec JSONB, p_label TEXT)
RETURNS JSONB LANGUAGE plpgsql IMMUTABLE AS $$
DECLARE
    v_k       TEXT;
    v_v       JSONB;
    v_bad     TEXT;
    v_type    TEXT;
    v_ents    JSONB  := '{}';
    v_dims    JSONB  := '{}';
    v_meas    JSONB  := '{}';
    v_names   TEXT[] := '{}';
    v_times   TEXT[];
    v_default TEXT   := p_spec->>'agg_time_dimension';
    v_time    TEXT;
    v_agg     TEXT;
    v_sect    TEXT;
BEGIN
    SELECT string_agg(k, ', ') INTO v_bad FROM jsonb_object_keys(p_spec) k
    WHERE k NOT IN ('kind', 'name', 'source', 'description', 'entities', 'dimensions', 'measures', 'agg_time_dimension');
    IF v_bad IS NOT NULL THEN
        RAISE EXCEPTION '%: chave(s) desconhecida(s): %', p_label, v_bad;
    END IF;
    IF jsonb_typeof(p_spec->'source') IS DISTINCT FROM 'string' THEN
        RAISE EXCEPTION '%: source (tabela ou view) é obrigatório', p_label;
    END IF;
    FOREACH v_sect IN ARRAY ARRAY['entities', 'dimensions', 'measures'] LOOP
        IF p_spec ? v_sect AND jsonb_typeof(p_spec->v_sect) NOT IN ('object', 'null') THEN
            RAISE EXCEPTION '%: % deve ser um objeto {nome: definição}', p_label, v_sect;
        END IF;
    END LOOP;

    FOR v_k, v_v IN SELECT key, value FROM jsonb_each(CASE WHEN jsonb_typeof(p_spec->'entities') = 'object' THEN p_spec->'entities' END) LOOP
        PERFORM dag_semantic.fn_sem_check_name(p_label, v_k);
        v_names := v_names || v_k;
        IF jsonb_typeof(v_v) = 'string' THEN v_v := jsonb_build_object('type', v_v #>> '{}'); END IF;
        IF jsonb_typeof(v_v) <> 'object' THEN
            RAISE EXCEPTION '%: entidade "%": use "primary", "foreign", "unique" ou {"type", "expr"}', p_label, v_k;
        END IF;
        SELECT string_agg(k, ', ') INTO v_bad FROM jsonb_object_keys(v_v) k WHERE k NOT IN ('type', 'expr', 'description');
        IF v_bad IS NOT NULL THEN
            RAISE EXCEPTION '%: entidade "%": chave(s) desconhecida(s): %', p_label, v_k, v_bad;
        END IF;
        IF (v_v->>'type') IS NULL OR (v_v->>'type') NOT IN ('primary', 'foreign', 'unique') THEN
            RAISE EXCEPTION '%: entidade "%": type "%" inválido', p_label, v_k, COALESCE(v_v->>'type', 'null')
                USING HINT = 'Use primary (uma linha por valor; no máximo uma por modelo), unique ou foreign.';
        END IF;
        v_ents := v_ents || jsonb_build_object(v_k, jsonb_strip_nulls(jsonb_build_object(
            'type', v_v->>'type', 'expr', COALESCE(v_v->>'expr', v_k), 'description', v_v->>'description')));
    END LOOP;
    SELECT string_agg(key, ', ' ORDER BY key) INTO v_bad FROM jsonb_each(v_ents) WHERE value->>'type' = 'primary';
    IF v_bad LIKE '%,%' THEN
        RAISE EXCEPTION '%: mais de uma entidade primary (%)', p_label, v_bad
            USING HINT = 'A entidade primary identifica a linha do modelo; as demais são unique ou foreign.';
    END IF;

    FOR v_k, v_v IN SELECT key, value FROM jsonb_each(CASE WHEN jsonb_typeof(p_spec->'dimensions') = 'object' THEN p_spec->'dimensions' END) LOOP
        PERFORM dag_semantic.fn_sem_check_name(p_label, v_k);
        v_names := v_names || v_k;
        IF jsonb_typeof(v_v) <> 'object' THEN
            RAISE EXCEPTION '%: dimensão "%": use {} ou {"type", "grain", "expr"}', p_label, v_k;
        END IF;
        SELECT string_agg(k, ', ') INTO v_bad FROM jsonb_object_keys(v_v) k WHERE k NOT IN ('type', 'grain', 'expr', 'description');
        IF v_bad IS NOT NULL THEN
            RAISE EXCEPTION '%: dimensão "%": chave(s) desconhecida(s): %', p_label, v_k, v_bad;
        END IF;
        v_type := COALESCE(v_v->>'type', 'categorical');
        IF v_type NOT IN ('categorical', 'time') THEN
            RAISE EXCEPTION '%: dimensão "%": type "%" inválido', p_label, v_k, v_type USING HINT = 'Use categorical ou time.';
        END IF;
        IF v_type = 'time' AND COALESCE(v_v->>'grain', 'day') NOT IN ('day', 'week', 'month') THEN
            RAISE EXCEPTION '%: dimensão "%": grain "%" inválido', p_label, v_k, v_v->>'grain' USING HINT = 'Use day, week ou month.';
        END IF;
        IF v_type = 'categorical' AND v_v ? 'grain' THEN
            RAISE EXCEPTION '%: dimensão "%": grain só vale para dimensões de tempo', p_label, v_k;
        END IF;
        v_dims := v_dims || jsonb_build_object(v_k, jsonb_strip_nulls(jsonb_build_object(
            'type', v_type, 'grain', CASE WHEN v_type = 'time' THEN COALESCE(v_v->>'grain', 'day') END,
            'expr', COALESCE(v_v->>'expr', v_k), 'description', v_v->>'description')));
    END LOOP;
    v_times := ARRAY(SELECT key FROM jsonb_each(v_dims) WHERE value->>'type' = 'time' ORDER BY key);
    IF v_default IS NOT NULL AND NOT v_default = ANY (v_times) THEN
        RAISE EXCEPTION '%: agg_time_dimension "%" não é dimensão de tempo do modelo', p_label, v_default;
    END IF;

    FOR v_k, v_v IN SELECT key, value FROM jsonb_each(CASE WHEN jsonb_typeof(p_spec->'measures') = 'object' THEN p_spec->'measures' END) LOOP
        PERFORM dag_semantic.fn_sem_check_name(p_label, v_k);
        v_names := v_names || v_k;
        IF jsonb_typeof(v_v) <> 'object' THEN
            RAISE EXCEPTION '%: medida "%": use {"agg", "expr", ...}', p_label, v_k;
        END IF;
        SELECT string_agg(k, ', ') INTO v_bad FROM jsonb_object_keys(v_v) k
        WHERE k NOT IN ('agg', 'expr', 'p', 'agg_time_dimension', 'description');
        IF v_bad IS NOT NULL THEN
            RAISE EXCEPTION '%: medida "%": chave(s) desconhecida(s): %', p_label, v_k, v_bad;
        END IF;
        v_agg := v_v->>'agg';
        IF v_agg IS NULL OR v_agg NOT IN ('sum', 'count', 'count_distinct', 'avg', 'min', 'max', 'percentile',
                                             'stddev', 'stddev_pop', 'sum_boolean') THEN
            RAISE EXCEPTION '%: medida "%": agg "%" inválido', p_label, v_k, COALESCE(v_agg, 'null')
                USING HINT = 'Use sum, count, count_distinct, avg, min, max, percentile, stddev, stddev_pop ou sum_boolean.';
        END IF;
        IF v_agg = 'percentile' AND (jsonb_typeof(v_v->'p') IS DISTINCT FROM 'number'
                                     OR (v_v->>'p')::NUMERIC <= 0 OR (v_v->>'p')::NUMERIC >= 1) THEN
            RAISE EXCEPTION '%: medida "%": percentile exige "p" entre 0 e 1 (ex.: 0.95)', p_label, v_k;
        END IF;
        IF v_agg <> 'percentile' AND v_v ? 'p' THEN
            RAISE EXCEPTION '%: medida "%": "p" só vale para percentile', p_label, v_k;
        END IF;
        v_time := COALESCE(v_v->>'agg_time_dimension', v_default,
                           CASE WHEN cardinality(v_times) = 1 THEN v_times[1] END);
        IF v_time IS NULL AND cardinality(v_times) > 1 THEN
            RAISE EXCEPTION '%: medida "%": defina agg_time_dimension (o modelo tem mais de uma dimensão de tempo: %)',
                p_label, v_k, array_to_string(v_times, ', ');
        END IF;
        IF v_time IS NOT NULL AND NOT v_time = ANY (v_times) THEN
            RAISE EXCEPTION '%: medida "%": agg_time_dimension "%" não é dimensão de tempo do modelo', p_label, v_k, v_time;
        END IF;
        v_meas := v_meas || jsonb_build_object(v_k, jsonb_strip_nulls(jsonb_build_object(
            'agg', v_agg,
            -- count sem expr conta linhas; nas demais, expr padrão = coluna de mesmo nome
            'expr', COALESCE(v_v->>'expr', CASE WHEN v_agg <> 'count' THEN v_k END),
            'p', v_v->'p', 'agg_time_dimension', v_time, 'description', v_v->>'description')));
    END LOOP;

    SELECT string_agg(n, ', ' ORDER BY n) INTO v_bad
    FROM (SELECT n FROM unnest(v_names) n GROUP BY n HAVING count(*) > 1) d;
    IF v_bad IS NOT NULL THEN
        RAISE EXCEPTION '%: "%" é declarado mais de uma vez', p_label, v_bad
            USING HINT = 'Entidades, dimensões e medidas de um modelo compartilham os nomes.';
    END IF;

    RETURN jsonb_strip_nulls(jsonb_build_object(
        'kind', 'semantic_model', 'name', p_spec->>'name', 'source', p_spec->>'source',
        'description', p_spec->>'description', 'entities', v_ents, 'dimensions', v_dims, 'measures', v_meas));
END;
$$;

-- Janela de tempo de cumulative (window) e de derived (offset_window): "<n> day|week|month",
-- plural aceito, na forma canônica ("1 week", "7 days")
CREATE OR REPLACE FUNCTION dag_semantic.fn_sem_window(p_text TEXT, p_label TEXT, p_key TEXT)
RETURNS TEXT LANGUAGE plpgsql IMMUTABLE AS $$
DECLARE
    m TEXT[] := regexp_match(lower(COALESCE(p_text, '')), '^\s*([0-9]{1,4})\s*(day|week|month)s?\s*$');
BEGIN
    IF m IS NULL OR m[1]::INT = 0 THEN
        RAISE EXCEPTION '%: % "%" inválido', p_label, p_key, COALESCE(p_text, 'null')
            USING HINT = 'Use <n> day(s), week(s) ou month(s), ex.: ''7 days'', ''1 month''.';
    END IF;
    RETURN m[1]::INT || ' ' || m[2] || CASE WHEN m[1]::INT > 1 THEN 's' ELSE '' END;
END;
$$;

-- Expressão de uma métrica derived. Não é SQL livre: só nomes das métricas de entrada (o
-- alias ou o nome), números, + - * /, parênteses, vírgulas e as funções abs, ceil, coalesce,
-- floor, greatest, least, nullif e round, reescrita token a token (operadores sempre
-- separados por espaço: nada de -- ou /*). p_refs: entrada → SQL; com valor null, o próprio
-- nome (a forma canônica, que se versiona).
CREATE OR REPLACE FUNCTION dag_semantic.fn_derived_expr(p_expr TEXT, p_refs JSONB, p_label TEXT)
RETURNS TEXT LANGUAGE plpgsql IMMUTABLE AS $$
DECLARE
    v_rest  TEXT   := COALESCE(p_expr, '');
    v_toks  TEXT[] := '{}';
    m       TEXT[];
    v_out   TEXT   := '';
    v_tok   TEXT;
    v_piece TEXT;
    v_prev  TEXT;
    v_fn    BOOLEAN := FALSE;
    v_depth INT := 0;
    i       INT;
BEGIN
    LOOP
        v_rest := regexp_replace(v_rest, '^\s+', '');
        EXIT WHEN v_rest = '';
        m := regexp_match(v_rest, '^([A-Za-z_][A-Za-z0-9_]*|[0-9]+(?:\.[0-9]+)?|[-+*/(),])');
        IF m IS NULL THEN
            RAISE EXCEPTION '%: caractere inesperado "%" em: %', p_label, left(v_rest, 1), p_expr
                USING HINT = 'Use os nomes das métricas de entrada (ou os alias), números, + - * /, parênteses e '
                             'abs, ceil, coalesce, floor, greatest, least, nullif, round.';
        END IF;
        v_toks := v_toks || lower(m[1]);
        v_rest := substr(v_rest, length(m[1]) + 1);
    END LOOP;
    IF cardinality(v_toks) = 0 THEN
        RAISE EXCEPTION '%: vazia', p_label;
    END IF;
    FOR i IN 1 .. cardinality(v_toks) LOOP
        v_tok := v_toks[i];
        v_piece := v_tok;
        IF v_tok ~ '^[a-z_]' THEN
            IF v_toks[i + 1] IS NOT DISTINCT FROM '(' THEN
                IF v_tok NOT IN ('abs', 'ceil', 'coalesce', 'floor', 'greatest', 'least', 'nullif', 'round') THEN
                    RAISE EXCEPTION '%: função "%" não permitida', p_label, v_tok
                        USING HINT = 'Funções aceitas: abs, ceil, coalesce, floor, greatest, least, nullif, round.';
                END IF;
            ELSIF NOT p_refs ? v_tok THEN
                RAISE EXCEPTION '%: "%" não é uma das métricas de entrada (%)', p_label, v_tok,
                    (SELECT string_agg(k, ', ' ORDER BY k) FROM jsonb_object_keys(p_refs) k)
                    USING HINT = 'A expressão usa o alias de cada entrada, ou o nome da métrica quando ela não tem alias.';
            ELSE
                v_piece := COALESCE(p_refs->>v_tok, v_tok);
            END IF;
        ELSIF v_tok = '(' THEN
            v_depth := v_depth + 1;
        ELSIF v_tok = ')' THEN
            v_depth := v_depth - 1;
            IF v_depth < 0 THEN
                RAISE EXCEPTION '%: parênteses desbalanceados em: %', p_label, p_expr;
            END IF;
        END IF;
        v_out := v_out || CASE WHEN v_prev IS NULL OR v_prev = '(' OR v_tok IN (')', ',') OR (v_tok = '(' AND v_fn)
                               THEN '' ELSE ' ' END || v_piece;
        v_fn := v_tok ~ '^[a-z_]' AND v_toks[i + 1] IS NOT DISTINCT FROM '(';
        v_prev := v_tok;
    END LOOP;
    IF v_depth <> 0 THEN
        RAISE EXCEPTION '%: parênteses desbalanceados em: %', p_label, p_expr;
    END IF;
    RETURN v_out;
END;
$$;

CREATE OR REPLACE FUNCTION dag_semantic.fn_normalize_metric(p_spec JSONB, p_label TEXT)
RETURNS JSONB LANGUAGE plpgsql IMMUTABLE AS $$
DECLARE
    v_bad    TEXT;
    v_type   TEXT := COALESCE(p_spec->>'type', 'simple');
    v_keys   TEXT[];
    v_inputs JSONB := '[]';
    v_in     JSONB;
    v_refs   JSONB := '{}';
    v_ref    TEXT;
    v_gtd    TEXT;
    v_win    TEXT;
    v_expr   TEXT;
BEGIN
    SELECT string_agg(k, ', ') INTO v_bad FROM jsonb_object_keys(p_spec) k
    WHERE k NOT IN ('kind', 'name', 'type', 'measure', 'numerator', 'denominator', 'filter', 'description', 'label',
                    'expr', 'metrics', 'window', 'grain_to_date');
    IF v_bad IS NOT NULL THEN
        RAISE EXCEPTION '%: chave(s) desconhecida(s): %', p_label, v_bad;
    END IF;
    IF v_type = 'conversion' THEN
        RAISE EXCEPTION '%: type "%" ainda não suportado', p_label, v_type
            USING HINT = 'Use simple, ratio, derived ou cumulative.';
    ELSIF v_type NOT IN ('simple', 'ratio', 'derived', 'cumulative') THEN
        RAISE EXCEPTION '%: type "%" inválido', p_label, v_type USING HINT = 'Use simple, ratio, derived ou cumulative.';
    END IF;
    IF v_type = 'simple' AND p_spec->>'measure' IS NULL THEN
        RAISE EXCEPTION '%: simple exige measure (numerator e denominator são de ratio)', p_label;
    ELSIF v_type = 'ratio' AND (p_spec->>'numerator' IS NULL OR p_spec->>'denominator' IS NULL) THEN
        RAISE EXCEPTION '%: ratio exige numerator e denominator (e não measure)', p_label;
    ELSIF v_type = 'cumulative' AND p_spec->>'measure' IS NULL THEN
        RAISE EXCEPTION '%: cumulative exige measure', p_label;
    ELSIF v_type = 'derived' AND (NULLIF(btrim(p_spec->>'expr'), '') IS NULL
                                 OR jsonb_typeof(p_spec->'metrics') IS DISTINCT FROM 'array'
                                 OR jsonb_array_length(p_spec->'metrics') = 0) THEN
        RAISE EXCEPTION '%: derived exige expr e metrics (as métricas de entrada)', p_label
            USING HINT = 'Ex.: expr => ''revenue - prev'', metrics => ''["revenue", {"name": "revenue", "alias": "prev", "offset_window": "1 week"}]''';
    END IF;
    -- Chaves que só valem para outros tipos
    v_keys := CASE v_type WHEN 'simple'     THEN ARRAY['measure', 'filter']
                          WHEN 'ratio'      THEN ARRAY['numerator', 'denominator', 'filter']
                          WHEN 'cumulative' THEN ARRAY['measure', 'filter', 'window', 'grain_to_date']
                          ELSE ARRAY['expr', 'metrics'] END;
    SELECT string_agg(k, ', ' ORDER BY k) INTO v_bad FROM jsonb_object_keys(p_spec) k
    WHERE k IN ('measure', 'numerator', 'denominator', 'filter', 'expr', 'metrics', 'window', 'grain_to_date')
      AND NOT k = ANY (v_keys) AND jsonb_typeof(p_spec->k) <> 'null';
    IF v_bad IS NOT NULL THEN
        RAISE EXCEPTION '%: % não vale para métricas %', p_label, v_bad, v_type;
    END IF;

    IF v_type = 'derived' THEN
        FOR v_in IN SELECT e FROM jsonb_array_elements(p_spec->'metrics') e LOOP
            IF jsonb_typeof(v_in) = 'string' THEN v_in := jsonb_build_object('name', v_in #>> '{}'); END IF;
            IF jsonb_typeof(v_in) <> 'object' THEN
                RAISE EXCEPTION '%: cada entrada de metrics é um nome ou {"name", "alias", "offset_window"}', p_label;
            END IF;
            SELECT string_agg(k, ', ') INTO v_bad FROM jsonb_object_keys(v_in) k WHERE k NOT IN ('name', 'alias', 'offset_window');
            IF v_bad IS NOT NULL THEN
                RAISE EXCEPTION '%: entrada de metrics com chave(s) desconhecida(s): %', p_label, v_bad;
            END IF;
            PERFORM dag_semantic.fn_sem_check_name(p_label, v_in->>'name');
            IF v_in ? 'alias' THEN PERFORM dag_semantic.fn_sem_check_name(p_label, v_in->>'alias'); END IF;
            v_ref := COALESCE(v_in->>'alias', v_in->>'name');
            IF v_refs ? v_ref THEN
                RAISE EXCEPTION '%: entrada "%" repetida', p_label, v_ref
                    USING HINT = 'Dê um alias a cada uso da mesma métrica (ex.: a do período anterior).';
            END IF;
            v_refs := v_refs || jsonb_build_object(v_ref, NULL);
            v_inputs := v_inputs || jsonb_build_array(jsonb_strip_nulls(jsonb_build_object(
                'name', v_in->>'name', 'alias', v_in->>'alias',
                'offset_window', CASE WHEN v_in ? 'offset_window'
                                      THEN dag_semantic.fn_sem_window(v_in->>'offset_window', p_label, 'offset_window') END)));
        END LOOP;
        v_expr := dag_semantic.fn_derived_expr(p_spec->>'expr', v_refs, p_label || ': expr');
    END IF;
    IF v_type = 'cumulative' THEN
        IF p_spec->>'window' IS NOT NULL AND p_spec->>'grain_to_date' IS NOT NULL THEN
            RAISE EXCEPTION '%: cumulative aceita window ou grain_to_date, não os dois', p_label
                USING HINT = 'window: janela móvel (ex.: 7 days); grain_to_date: acumulado no período (week, month); nenhum: desde o início.';
        END IF;
        IF p_spec->>'window' IS NOT NULL THEN
            v_win := dag_semantic.fn_sem_window(p_spec->>'window', p_label, 'window');
        END IF;
        v_gtd := lower(p_spec->>'grain_to_date');
        IF v_gtd IS NOT NULL AND v_gtd NOT IN ('day', 'week', 'month') THEN
            RAISE EXCEPTION '%: grain_to_date "%" inválido', p_label, p_spec->>'grain_to_date' USING HINT = 'Use day, week ou month.';
        END IF;
    END IF;
    RETURN jsonb_strip_nulls(jsonb_build_object(
        'kind', 'metric', 'name', p_spec->>'name', 'type', v_type,
        'measure', p_spec->>'measure', 'numerator', p_spec->>'numerator', 'denominator', p_spec->>'denominator',
        'filter', NULLIF(btrim(p_spec->>'filter'), ''),
        'expr', v_expr, 'metrics', CASE WHEN v_type = 'derived' THEN v_inputs END,
        'window', v_win, 'grain_to_date', v_gtd,
        'description', p_spec->>'description', 'label', p_spec->>'label'));
END;
$$;

CREATE OR REPLACE FUNCTION dag_semantic.fn_normalize_semantic(p_spec JSONB)
RETURNS JSONB LANGUAGE plpgsql IMMUTABLE AS $$
DECLARE
    v_kind TEXT := p_spec->>'kind';
BEGIN
    IF jsonb_typeof(p_spec) IS DISTINCT FROM 'object' OR v_kind IS NULL OR v_kind NOT IN ('semantic_model', 'metric', 'saved_query') THEN
        RAISE EXCEPTION 'Semantic Error: definição sem kind válido (semantic_model, metric ou saved_query)'
            USING HINT = 'Monte a definição com conduit.semantic_model(...), conduit.metric(...) ou conduit.saved_query(...).';
    END IF;
    PERFORM dag_semantic.fn_sem_check_name('Semantic Error', p_spec->>'name');
    IF v_kind = 'semantic_model' THEN
        RETURN dag_semantic.fn_normalize_model(p_spec, format('modelo "%s"', p_spec->>'name'));
    END IF;
    IF v_kind = 'saved_query' THEN   -- engine/17
        RETURN dag_semantic.fn_normalize_saved_query(p_spec, format('consulta salva "%s"', p_spec->>'name'));
    END IF;
    RETURN dag_semantic.fn_normalize_metric(p_spec, format('métrica "%s"', p_spec->>'name'));
END;
$$;

-- ------------------------------------------------------------------------------
-- where restrito (consulta) e filter (métrica)
-- ------------------------------------------------------------------------------
-- Formato aceito, e só ele:
--   condição  := termo { OR termo }        termo := fator { AND fator }
--   fator     := NOT fator | ( condição ) | predicado
--   predicado := nome op valor | nome IS [NOT] NULL | nome [NOT] IN (valor, ...)
--              | nome [NOT] BETWEEN valor AND valor | nome [NOT] LIKE|ILIKE 'texto'
--   nome      := dimensão, entidade ou metric_time do modelo  op := = <> != < <= > >=
--   valor     := 'texto' (aspas dobradas dentro) | número | TRUE | FALSE
-- Por quê: o texto vem de quem consulta; aceitar SQL livre abriria subconsultas,
-- funções e outras tabelas com os privilégios de quem chama. O SQL é regerado do zero:
-- o nome vira a expressão do modelo, o texto vira literal com quote_literal.
CREATE OR REPLACE FUNCTION dag_semantic.fn_where_tokens(p_text TEXT, p_label TEXT)
RETURNS JSONB LANGUAGE plpgsql IMMUTABLE AS $$
DECLARE
    v_rest TEXT  := p_text;
    v_out  JSONB := '[]';
    m      TEXT[];
BEGIN
    LOOP
        v_rest := regexp_replace(v_rest, '^\s+', '');
        EXIT WHEN v_rest = '';
        m := regexp_match(v_rest, $re$^'((?:[^']|'')*)'$re$);
        IF m IS NOT NULL THEN
            v_out := v_out || jsonb_build_array(jsonb_build_array('str', replace(m[1], '''''', '''')));
            v_rest := substr(v_rest, length(m[1]) + 3);
            CONTINUE;
        END IF;
        m := regexp_match(v_rest, '^(-?[0-9]+(\.[0-9]+)?)');
        IF m IS NOT NULL THEN
            v_out := v_out || jsonb_build_array(jsonb_build_array('num', m[1]));
            v_rest := substr(v_rest, length(m[1]) + 1);
            CONTINUE;
        END IF;
        m := regexp_match(v_rest, '^([A-Za-z_][A-Za-z0-9_]*)');
        IF m IS NOT NULL THEN
            v_out := v_out || jsonb_build_array(jsonb_build_array('id', lower(m[1])));
            v_rest := substr(v_rest, length(m[1]) + 1);
            CONTINUE;
        END IF;
        m := regexp_match(v_rest, '^(<=|>=|<>|!=|=|<|>|\(|\)|,)');
        IF m IS NOT NULL THEN
            v_out := v_out || jsonb_build_array(jsonb_build_array('op', CASE WHEN m[1] = '!=' THEN '<>' ELSE m[1] END));
            v_rest := substr(v_rest, length(m[1]) + 1);
            CONTINUE;
        END IF;
        RAISE EXCEPTION '%: caractere inesperado "%" em: %', p_label, left(v_rest, 1), p_text
            USING HINT = 'Formato: <dimensão> <op> <valor>, com AND, OR, NOT e parênteses; op: = <> != < <= > >=, [NOT] IN (...), '
                         '[NOT] BETWEEN .. AND .., [NOT] LIKE/ILIKE, IS [NOT] NULL; valores: ''texto'', números, TRUE, FALSE.';
    END LOOP;
    RETURN v_out;
END;
$$;

-- Um valor literal na posição p_pos, como SQL seguro
CREATE OR REPLACE FUNCTION dag_semantic.fn_where_value(p_tok JSONB, p_label TEXT, INOUT p_pos INT, OUT p_sql TEXT)
LANGUAGE plpgsql IMMUTABLE AS $$
DECLARE
    v_kind TEXT := p_tok->p_pos->>0;
    v_val  TEXT := p_tok->p_pos->>1;
BEGIN
    IF v_kind IS NULL THEN
        RAISE EXCEPTION '%: fim inesperado (esperava um valor)', p_label;
    ELSIF v_kind = 'str' THEN p_sql := quote_literal(v_val);
    ELSIF v_kind = 'num' THEN p_sql := v_val;
    ELSIF v_kind = 'id' AND v_val IN ('true', 'false') THEN p_sql := upper(v_val);
    ELSE
        RAISE EXCEPTION '%: esperava um valor (''texto'', número, TRUE ou FALSE) e veio "%"', p_label, v_val;
    END IF;
    p_pos := p_pos + 1;
END;
$$;

-- Descida recursiva: p_level 0 = OR, 1 = AND, 2 = NOT / parênteses / predicado
CREATE OR REPLACE FUNCTION dag_semantic.fn_where_expr(
    p_tok JSONB, p_names JSONB, p_label TEXT, p_model TEXT, p_level INT, INOUT p_pos INT, OUT p_sql TEXT)
LANGUAGE plpgsql IMMUTABLE AS $$
DECLARE
    v_kw   TEXT;
    v_rhs  TEXT;
    v_kind TEXT;
    v_val  TEXT;
    v_name TEXT;
    v_not  TEXT := '';
    v_list TEXT[] := '{}';
BEGIN
    IF p_level < 2 THEN
        v_kw := CASE p_level WHEN 0 THEN 'or' ELSE 'and' END;
        SELECT r.p_pos, r.p_sql INTO p_pos, p_sql
        FROM dag_semantic.fn_where_expr(p_tok, p_names, p_label, p_model, p_level + 1, p_pos) r;
        WHILE p_tok->p_pos->>0 = 'id' AND p_tok->p_pos->>1 = v_kw LOOP
            SELECT r.p_pos, r.p_sql INTO p_pos, v_rhs
            FROM dag_semantic.fn_where_expr(p_tok, p_names, p_label, p_model, p_level + 1, p_pos + 1) r;
            p_sql := format('(%s %s %s)', p_sql, upper(v_kw), v_rhs);
        END LOOP;
        RETURN;
    END IF;

    v_kind := p_tok->p_pos->>0;
    v_val  := p_tok->p_pos->>1;
    IF v_kind IS NULL THEN
        RAISE EXCEPTION '%: fim inesperado', p_label;
    END IF;
    IF v_kind = 'id' AND v_val = 'not' THEN
        SELECT r.p_pos, r.p_sql INTO p_pos, p_sql
        FROM dag_semantic.fn_where_expr(p_tok, p_names, p_label, p_model, 2, p_pos + 1) r;
        p_sql := format('(NOT %s)', p_sql);
        RETURN;
    END IF;
    IF v_kind = 'op' AND v_val = '(' THEN
        SELECT r.p_pos, r.p_sql INTO p_pos, p_sql
        FROM dag_semantic.fn_where_expr(p_tok, p_names, p_label, p_model, 0, p_pos + 1) r;
        IF p_tok->p_pos->>0 IS DISTINCT FROM 'op' OR p_tok->p_pos->>1 IS DISTINCT FROM ')' THEN
            RAISE EXCEPTION '%: esperava ) e veio "%"', p_label, COALESCE(p_tok->p_pos->>1, 'o fim');
        END IF;
        p_pos := p_pos + 1;
        p_sql := format('(%s)', p_sql);
        RETURN;
    END IF;

    -- predicado: nome do modelo, operador, valor(es)
    IF v_kind <> 'id' OR NOT p_names ? v_val THEN
        RAISE EXCEPTION '%: "%" não é dimensão nem entidade do modelo "%"', p_label, v_val, p_model
            USING HINT = format('Nomes aceitos: %s.', (SELECT string_agg(k, ', ' ORDER BY k) FROM jsonb_object_keys(p_names) k));
    END IF;
    v_name := p_names->>v_val;
    p_pos  := p_pos + 1;
    v_kind := p_tok->p_pos->>0;
    v_val  := p_tok->p_pos->>1;
    IF v_kind IS NULL THEN
        RAISE EXCEPTION '%: fim inesperado (esperava um operador)', p_label;
    END IF;
    IF v_kind = 'op' AND v_val IN ('=', '<>', '<', '<=', '>', '>=') THEN
        SELECT r.p_pos, r.p_sql INTO p_pos, v_rhs FROM dag_semantic.fn_where_value(p_tok, p_label, p_pos + 1) r;
        p_sql := format('%s %s %s', v_name, v_val, v_rhs);
        RETURN;
    END IF;
    IF v_kind = 'id' AND v_val = 'is' THEN
        p_pos := p_pos + 1;
        IF p_tok->p_pos->>1 = 'not' AND p_tok->p_pos->>0 = 'id' THEN v_not := 'NOT '; p_pos := p_pos + 1; END IF;
        IF p_tok->p_pos->>0 IS DISTINCT FROM 'id' OR p_tok->p_pos->>1 IS DISTINCT FROM 'null' THEN
            RAISE EXCEPTION '%: esperava NULL depois de IS', p_label;
        END IF;
        p_pos := p_pos + 1;
        p_sql := format('%s IS %sNULL', v_name, v_not);
        RETURN;
    END IF;
    IF v_kind = 'id' AND v_val = 'not' THEN
        v_not := 'NOT ';
        p_pos := p_pos + 1;
        v_kind := p_tok->p_pos->>0;
        v_val  := p_tok->p_pos->>1;
    END IF;
    IF v_kind = 'id' AND v_val = 'in' THEN
        IF p_tok->(p_pos + 1)->>1 IS DISTINCT FROM '(' THEN
            RAISE EXCEPTION '%: esperava ( depois de IN', p_label;
        END IF;
        p_pos := p_pos + 2;
        LOOP
            SELECT r.p_pos, r.p_sql INTO p_pos, v_rhs FROM dag_semantic.fn_where_value(p_tok, p_label, p_pos) r;
            v_list := v_list || v_rhs;
            EXIT WHEN p_tok->p_pos->>1 IS DISTINCT FROM ',';
            p_pos := p_pos + 1;
        END LOOP;
        IF p_tok->p_pos->>0 IS DISTINCT FROM 'op' OR p_tok->p_pos->>1 IS DISTINCT FROM ')' THEN
            RAISE EXCEPTION '%: esperava ) e veio "%"', p_label, COALESCE(p_tok->p_pos->>1, 'o fim');
        END IF;
        p_pos := p_pos + 1;
        p_sql := format('%s %sIN (%s)', v_name, v_not, array_to_string(v_list, ', '));
        RETURN;
    END IF;
    IF v_kind = 'id' AND v_val = 'between' THEN
        SELECT r.p_pos, r.p_sql INTO p_pos, v_rhs FROM dag_semantic.fn_where_value(p_tok, p_label, p_pos + 1) r;
        IF p_tok->p_pos->>0 IS DISTINCT FROM 'id' OR p_tok->p_pos->>1 IS DISTINCT FROM 'and' THEN
            RAISE EXCEPTION '%: esperava AND em BETWEEN', p_label;
        END IF;
        p_sql := v_rhs;
        SELECT r.p_pos, r.p_sql INTO p_pos, v_rhs FROM dag_semantic.fn_where_value(p_tok, p_label, p_pos + 1) r;
        p_sql := format('%s %sBETWEEN %s AND %s', v_name, v_not, p_sql, v_rhs);
        RETURN;
    END IF;
    IF v_kind = 'id' AND v_val IN ('like', 'ilike') THEN
        IF p_tok->(p_pos + 1)->>0 IS DISTINCT FROM 'str' THEN
            RAISE EXCEPTION '%: % exige um texto entre aspas', p_label, upper(v_val);
        END IF;
        SELECT r.p_pos, r.p_sql INTO p_pos, v_rhs FROM dag_semantic.fn_where_value(p_tok, p_label, p_pos + 1) r;
        p_sql := format('%s %s%s %s', v_name, v_not, upper(v_val), v_rhs);
        RETURN;
    END IF;
    RAISE EXCEPTION '%: operador inválido "%"', p_label, COALESCE(v_val, 'o fim')
        USING HINT = 'Use = <> != < <= > >=, [NOT] IN, [NOT] BETWEEN, [NOT] LIKE, [NOT] ILIKE ou IS [NOT] NULL.';
END;
$$;

-- where/filter → SQL. p_names: nome → expressão SQL (do scope do ramo). NULL se vazio.
CREATE OR REPLACE FUNCTION dag_semantic.fn_where_sql(p_text TEXT, p_names JSONB, p_label TEXT, p_model TEXT)
RETURNS TEXT LANGUAGE plpgsql IMMUTABLE AS $$
DECLARE
    v_tok JSONB := dag_semantic.fn_where_tokens(p_text, p_label);
    v_pos INT;
    v_sql TEXT;
BEGIN
    IF v_tok IS NULL OR jsonb_array_length(v_tok) = 0 THEN
        RETURN NULL;
    END IF;
    SELECT r.p_pos, r.p_sql INTO v_pos, v_sql FROM dag_semantic.fn_where_expr(v_tok, p_names, p_label, p_model, 0, 0) r;
    IF v_pos < jsonb_array_length(v_tok) THEN
        RAISE EXCEPTION '%: trecho inesperado a partir de "%"', p_label, v_tok->v_pos->>1;
    END IF;
    RETURN v_sql;
END;
$$;

-- ------------------------------------------------------------------------------
-- Validação contra o catálogo, os dados e as demais definições ativas
-- ------------------------------------------------------------------------------
-- Modelo ativo que tem a medida (nomes de medida são únicos entre modelos)
CREATE OR REPLACE FUNCTION dag_semantic.fn_measure_model(p_measure TEXT)
RETURNS TEXT LANGUAGE plpgsql STABLE AS $$
BEGIN
    RETURN (SELECT v.name FROM dag_semantic.semantic_versions v
            WHERE v.kind = 'semantic_model' AND v.is_active AND v.spec->'measures' ? p_measure
            ORDER BY v.name LIMIT 1);
END;
$$;

-- Catálogo: modelos e métricas ativos ({"models": {nome: spec}, "metrics": {nome: spec}}),
-- com p_override (uma definição normalizada em deploy) no lugar da ativa de mesmo nome.
-- Validação e consulta trabalham sobre ele: o deploy enxerga o estado que vai criar.
CREATE OR REPLACE FUNCTION dag_semantic.fn_sem_catalog(p_override JSONB DEFAULT NULL)
RETURNS JSONB LANGUAGE plpgsql STABLE AS $$
DECLARE
    v JSONB;
BEGIN
    WITH d AS (
        SELECT sv.kind, sv.name, sv.spec FROM dag_semantic.semantic_versions sv
        WHERE sv.is_active AND sv.kind IN ('semantic_model', 'metric')
          AND (sv.kind, sv.name) IS DISTINCT FROM (p_override->>'kind', p_override->>'name')
        UNION ALL
        SELECT p_override->>'kind', p_override->>'name', p_override WHERE p_override IS NOT NULL
    )
    SELECT jsonb_build_object(
        'models',  COALESCE(jsonb_object_agg(d.name, d.spec) FILTER (WHERE d.kind = 'semantic_model'), '{}'),
        'metrics', COALESCE(jsonb_object_agg(d.name, d.spec) FILTER (WHERE d.kind = 'metric'), '{}'))
    INTO v FROM d;
    RETURN v;
END;
$$;

-- Modelo do catálogo que tem a medida
CREATE OR REPLACE FUNCTION dag_semantic.fn_cat_measure_model(p_cat JSONB, p_measure TEXT)
RETURNS TEXT LANGUAGE plpgsql IMMUTABLE AS $$
BEGIN
    RETURN (SELECT m.key FROM jsonb_each(p_cat->'models') m WHERE m.value->'measures' ? p_measure ORDER BY m.key LIMIT 1);
END;
$$;

-- ------------------------------------------------------------------------------
-- Joins por entidades
-- ------------------------------------------------------------------------------
-- Modelos alcançáveis a partir de p_model, até 2 joins (busca em largura). Um modelo A
-- chega a B pela entidade e quando os dois têm e; o join é seguro quando e é primary ou
-- unique em B (no máximo uma linha de B por linha de A); senão ele multiplica as linhas
-- de A (fanout) e o nó só serve para explicar o erro. De um nó não se segue pela mesma
-- entidade por que se chegou a ele (seria o mesmo join, já feito pelo pai).
-- Nó: alias (_jN; o 0 é o próprio modelo), model, entity (a do join), parent (índice),
-- safe (todo o caminho é seguro), path e fanout (o primeiro join que multiplica).
CREATE OR REPLACE FUNCTION dag_semantic.fn_sem_join_nodes(p_cat JSONB, p_model TEXT)
RETURNS JSONB LANGUAGE plpgsql IMMUTABLE AS $$
DECLARE
    v_nodes JSONB := jsonb_build_array(jsonb_build_object(
        'model', p_model, 'safe', TRUE, 'path', p_model, 'chain', jsonb_build_array(p_model)));
    v_n     JSONB;
    v_from  INT := 0;
    v_to    INT;
    v_hop   INT;
    v_safe  BOOLEAN;
    i       INT;
    r       RECORD;
BEGIN
    FOR v_hop IN 1 .. 2 LOOP
        v_to := jsonb_array_length(v_nodes) - 1;
        FOR i IN v_from .. v_to LOOP
            v_n := v_nodes->i;
            FOR r IN
                SELECT e.key AS entity, m.key AS model, m.value->'entities'->e.key->>'type' AS other_type
                FROM jsonb_each(p_cat->'models'->(v_n->>'model')->'entities') e
                JOIN jsonb_each(p_cat->'models') m ON m.value->'entities' ? e.key
                WHERE NOT (v_n->'chain') ? m.key AND e.key IS DISTINCT FROM v_n->>'entity'
                ORDER BY e.key, m.key
            LOOP
                v_safe := r.other_type IN ('primary', 'unique');
                v_nodes := v_nodes || jsonb_build_array(jsonb_strip_nulls(jsonb_build_object(
                    'alias', '_j' || jsonb_array_length(v_nodes), 'model', r.model, 'entity', r.entity, 'parent', i,
                    'safe', (v_n->>'safe')::BOOLEAN AND v_safe,
                    'path', format('%s -[%s]-> %s', v_n->>'path', r.entity, r.model),
                    'fanout', COALESCE(v_n->>'fanout', CASE WHEN NOT v_safe THEN
                        format('%s tem várias linhas por "%s"', r.model, r.entity) END),
                    'chain', (v_n->'chain') || to_jsonb(r.model))));
            END LOOP;
        END LOOP;
        v_from := v_to + 1;
    END LOOP;
    RETURN v_nodes;
END;
$$;

-- Nomes que uma consulta pode usar a partir de p_model: os do próprio modelo (entidades e
-- dimensões; têm precedência) e os dos modelos alcançáveis. Cada nome: status (ok,
-- ambiguous: vem de mais de um modelo por caminhos seguros; fanout: só por um join que
-- multiplica), sql, type (entity, categorical, time), grain, node e, nos de outro modelo,
-- col/expr (a coluna _jN_<nome> que a subconsulta do join projeta).
CREATE OR REPLACE FUNCTION dag_semantic.fn_sem_scope(p_cat JSONB, p_model TEXT)
RETURNS JSONB LANGUAGE plpgsql IMMUTABLE AS $$
DECLARE
    v_nodes JSONB := dag_semantic.fn_sem_join_nodes(p_cat, p_model);
    v_names JSONB := '{}';
    v_safe  JSONB;
    c       JSONB;
    r       RECORD;
BEGIN
    FOR r IN
        SELECT it.name, jsonb_agg(jsonb_build_object('idx', n.idx, 'node', n.node, 'def', it.def, 'kind', it.kind)
                                  ORDER BY n.idx) AS cands
        FROM (SELECT (o - 1)::INT AS idx, x AS node FROM jsonb_array_elements(v_nodes) WITH ORDINALITY t(x, o)) n
        CROSS JOIN LATERAL (
            SELECT e.key AS name, e.value AS def, 'entity' AS kind
            FROM jsonb_each(p_cat->'models'->(n.node->>'model')->'entities') e
            WHERE e.key IS DISTINCT FROM n.node->>'entity'
            UNION ALL
            SELECT d.key, d.value, 'dimension' FROM jsonb_each(p_cat->'models'->(n.node->>'model')->'dimensions') d) it
        GROUP BY it.name
    LOOP
        c := r.cands->0;
        IF (c->>'idx')::INT = 0 THEN
            v_names := v_names || jsonb_build_object(r.name, jsonb_strip_nulls(jsonb_build_object(
                'status', 'ok', 'node', 0, 'model', p_model, 'sql', dag_semantic.fn_sem_sql(c->'def'->>'expr'),
                'type', CASE WHEN c->>'kind' = 'entity' THEN 'entity' ELSE c->'def'->>'type' END,
                'grain', c->'def'->>'grain')));
            CONTINUE;
        END IF;
        SELECT COALESCE(jsonb_agg(x ORDER BY (x->>'idx')::INT), '[]') INTO v_safe
        FROM jsonb_array_elements(r.cands) x WHERE (x->'node'->>'safe')::BOOLEAN;
        IF jsonb_array_length(v_safe) = 1 THEN
            c := v_safe->0;
            v_names := v_names || jsonb_build_object(r.name, jsonb_strip_nulls(jsonb_build_object(
                'status', 'ok', 'node', (c->>'idx')::INT, 'model', c->'node'->>'model',
                'col', (c->'node'->>'alias') || '_' || r.name,
                'sql', format('%I.%I', c->'node'->>'alias', (c->'node'->>'alias') || '_' || r.name),
                'expr', dag_semantic.fn_sem_sql(c->'def'->>'expr'),
                'type', CASE WHEN c->>'kind' = 'entity' THEN 'entity' ELSE c->'def'->>'type' END,
                'grain', c->'def'->>'grain')));
        ELSIF jsonb_array_length(v_safe) > 1 THEN
            v_names := v_names || jsonb_build_object(r.name, jsonb_build_object('status', 'ambiguous',
                'detail', (SELECT string_agg(DISTINCT x->'node'->>'model', ', ' ORDER BY x->'node'->>'model')
                           FROM jsonb_array_elements(v_safe) x)));
        ELSE
            v_names := v_names || jsonb_build_object(r.name, jsonb_build_object('status', 'fanout',
                'model', c->'node'->>'model', 'detail', c->'node'->>'fanout'));
        END IF;
    END LOOP;
    RETURN jsonb_build_object('names', v_names, 'nodes', v_nodes);
END;
$$;

-- Um nome do scope pronto para uso; erro claro se não existe, é ambíguo ou só chega por
-- um join que multiplica as linhas da medida
CREATE OR REPLACE FUNCTION dag_semantic.fn_sem_name(p_scope JSONB, p_name TEXT, p_label TEXT, p_model TEXT)
RETURNS JSONB LANGUAGE plpgsql IMMUTABLE AS $$
DECLARE
    v JSONB := p_scope->'names'->p_name;
BEGIN
    IF v IS NULL THEN
        RAISE EXCEPTION '%: "%" não é dimensão nem entidade do modelo "%" nem dos modelos ligados a ele', p_label, p_name, p_model
            USING HINT = format('Nomes aceitos: metric_time, %s.',
                                (SELECT string_agg(n.key, ', ' ORDER BY n.key) FROM jsonb_each(p_scope->'names') n
                                 WHERE n.value->>'status' = 'ok'));
    ELSIF v->>'status' = 'ambiguous' THEN
        RAISE EXCEPTION '%: "%" é ambíguo: %', p_label, p_name, v->>'detail'
            USING HINT = format('O nome existe em mais de um modelo ligado a "%s"; dê nomes distintos às dimensões.', p_model);
    ELSIF v->>'status' = 'fanout' THEN
        RAISE EXCEPTION '%: fanout: "%" (modelo "%") só é alcançável a partir de "%" por um join que multiplica as linhas (%)',
            p_label, p_name, v->>'model', p_model, v->>'detail'
            USING HINT = 'Uma medida não é agregada através de um join para uma entidade foreign (várias linhas por valor): '
                         'use uma medida do modelo mais detalhado ou dimensões alcançáveis por entidades primary/unique.';
    END IF;
    RETURN v;
END;
$$;

-- Nomes do scope que um where/filter usa (checados por fn_sem_name). Os desconhecidos
-- ficam para fn_where_sql, que dá o erro do formato.
CREATE OR REPLACE FUNCTION dag_semantic.fn_sem_where_names(p_scope JSONB, p_text TEXT, p_label TEXT, p_model TEXT)
RETURNS TEXT[] LANGUAGE plpgsql IMMUTABLE AS $$
DECLARE
    v_out TEXT[] := '{}';
    t     JSONB;
BEGIN
    FOR t IN SELECT x FROM jsonb_array_elements(dag_semantic.fn_where_tokens(p_text, p_label)) x WHERE x->>0 = 'id' LOOP
        CONTINUE WHEN NOT p_scope->'names' ? (t->>1);
        PERFORM dag_semantic.fn_sem_name(p_scope, t->>1, p_label, p_model);
        v_out := v_out || (t->>1);
    END LOOP;
    RETURN v_out;
END;
$$;

-- LEFT JOINs que os nomes usados pedem (e os nós no caminho até eles). Cada modelo entra
-- como subconsulta que projeta só as expressões usadas, com nomes _jN_<nome>: as
-- expressões do modelo da medida, sem qualificar, não colidem com elas.
CREATE OR REPLACE FUNCTION dag_semantic.fn_sem_joins(p_cat JSONB, p_model TEXT, p_scope JSONB, p_used TEXT[])
RETURNS TEXT LANGUAGE plpgsql STABLE AS $$
DECLARE
    v_nodes JSONB := p_scope->'nodes';
    v_cols  JSONB := '{}';    -- índice do nó → {coluna: expressão}
    v_name  TEXT;
    v_def   JSONB;
    v_n     JSONB;
    v_pn    JSONB;
    v_p     INT;
    v_key   TEXT;
    v_on    TEXT;
    v_out   TEXT := '';
    i       INT;
BEGIN
    FOREACH v_name IN ARRAY COALESCE(p_used, '{}') LOOP
        v_def := p_scope->'names'->v_name;
        CONTINUE WHEN v_def IS NULL OR (v_def->>'node')::INT = 0;
        v_cols := v_cols || jsonb_build_object(v_def->>'node',
            COALESCE(v_cols->(v_def->>'node'), '{}') || jsonb_build_object(v_def->>'col', v_def->>'expr'));
    END LOOP;
    -- Dos filhos para os pais (o filho tem índice maior): o pai projeta a entidade do join
    FOR i IN REVERSE jsonb_array_length(v_nodes) - 1 .. 1 LOOP
        CONTINUE WHEN NOT v_cols ? i::TEXT;
        v_n := v_nodes->i;
        v_p := (v_n->>'parent')::INT;
        CONTINUE WHEN v_p = 0;
        v_pn := v_nodes->v_p;
        v_cols := v_cols || jsonb_build_object(v_p::TEXT, COALESCE(v_cols->v_p::TEXT, '{}') || jsonb_build_object(
            (v_pn->>'alias') || '_' || (v_n->>'entity'),
            dag_semantic.fn_sem_sql(p_cat#>>ARRAY['models', v_pn->>'model', 'entities', v_n->>'entity', 'expr'])));
    END LOOP;
    FOR i IN 1 .. jsonb_array_length(v_nodes) - 1 LOOP
        CONTINUE WHEN NOT v_cols ? i::TEXT;
        v_n := v_nodes->i;
        v_p := (v_n->>'parent')::INT;
        v_key := (v_n->>'alias') || '_' || (v_n->>'entity');
        IF v_p = 0 THEN
            v_on := dag_semantic.fn_sem_sql(p_cat#>>ARRAY['models', p_model, 'entities', v_n->>'entity', 'expr']);
        ELSE
            v_pn := v_nodes->v_p;
            v_on := format('%I.%I', v_pn->>'alias', (v_pn->>'alias') || '_' || (v_n->>'entity'));
        END IF;
        v_out := v_out || format(E'\nLEFT JOIN (SELECT %s AS %I%s FROM %s) %I ON %I.%I = %s',
            dag_semantic.fn_sem_sql(p_cat#>>ARRAY['models', v_n->>'model', 'entities', v_n->>'entity', 'expr']), v_key,
            (SELECT string_agg(format(', %s AS %I', c.value #>> '{}', c.key), '' ORDER BY c.key)
             FROM jsonb_each(v_cols->i::TEXT) c WHERE c.key <> v_key),
            dag_semantic.fn_sem_relation(p_cat->'models'->(v_n->>'model')),
            v_n->>'alias', v_n->>'alias', v_key, v_on);
    END LOOP;
    RETURN v_out;
END;
$$;

-- Caminho de join ambíguo: um modelo que alcança outro por dois caminhos seguros (ex.:
-- pedidos → clientes → regiões e pedidos → lojas → regiões). O deploy o recusa: a
-- consulta não teria como escolher.
CREATE OR REPLACE FUNCTION dag_semantic.fn_sem_check_paths(p_cat JSONB, p_label TEXT)
RETURNS VOID LANGUAGE plpgsql IMMUTABLE AS $$
DECLARE
    r RECORD;
BEGIN
    FOR r IN
        SELECT m.key AS base, n->>'model' AS target, string_agg(n->>'path', '; ' ORDER BY n->>'path') AS paths
        FROM jsonb_each(p_cat->'models') m
        CROSS JOIN LATERAL jsonb_array_elements(dag_semantic.fn_sem_join_nodes(p_cat, m.key)) n
        WHERE n ? 'parent' AND (n->>'safe')::BOOLEAN
        GROUP BY 1, 2 HAVING count(*) > 1
        ORDER BY 1, 2 LIMIT 1
    LOOP
        RAISE EXCEPTION '%: caminho de join ambíguo de "%" até "%": %', p_label, r.base, r.target, r.paths
            USING HINT = 'Cada modelo deve alcançar outro por um só caminho de entidades primary/unique (até 2 joins); '
                         'separe os caminhos com entidades de nomes diferentes.';
    END LOOP;
END;
$$;

-- ------------------------------------------------------------------------------
-- Dependências: o que um deploy revalida (#128)
-- ------------------------------------------------------------------------------
-- Um deploy revalida (EXPLAIN, compilação) só o que depende dos itens que mudaram: os
-- próprios itens, as métricas que os usam, as consultas salvas e as consultas do motor
-- sobre eles (dag_semantic.engine_queries), e não todo o catálogo (são ~48 métricas
-- engine_*). O grafo vem das definições: as métricas de uma consulta (com as entradas
-- das derived, em cadeia), as medidas delas e o modelo de cada medida (as bases), e os
-- nomes que a consulta usa (group_by, where e o filter de cada métrica da cadeia).
--
-- Do que uma consulta (p_metrics, p_names, p_where) depende no catálogo p_cat. Todo
-- identificador do where e dos filter conta como nome usado, inclusive palavras como
-- AND, IN ou TRUE: o texto é livre, e um modelo pode ter uma dimensão com esse nome
-- (conservador). unknown: algo não se resolve (métrica ou medida inexistente, texto que
-- não se lê); quem depende de algo assim é sempre revalidado.
CREATE OR REPLACE FUNCTION dag_semantic.fn_sem_deps(p_cat JSONB, p_metrics TEXT[], p_names TEXT[], p_where TEXT)
RETURNS JSONB LANGUAGE plpgsql IMMUTABLE AS $$
DECLARE
    v_todo    TEXT[]  := COALESCE(p_metrics, '{}');
    v_metrics TEXT[]  := '{}';
    v_meas    TEXT[]  := '{}';
    v_models  TEXT[]  := '{}';
    v_names   TEXT[]  := COALESCE(p_names, '{}');
    v_texts   TEXT[]  := ARRAY[p_where];
    v_unknown BOOLEAN := FALSE;
    v_spec    JSONB;
    v_model   TEXT;
    v_m       TEXT;
    v_x       TEXT;
BEGIN
    WHILE cardinality(v_todo) > 0 LOOP
        v_m := v_todo[1];
        v_todo := v_todo[2:];
        CONTINUE WHEN v_m = ANY (v_metrics);
        v_metrics := v_metrics || v_m;
        v_spec := p_cat->'metrics'->v_m;
        IF v_spec IS NULL THEN
            v_unknown := TRUE;
            CONTINUE;
        END IF;
        IF v_spec->>'type' = 'derived' THEN
            v_todo := v_todo || ARRAY(SELECT e->>'name' FROM jsonb_array_elements(v_spec->'metrics') e);
        END IF;
        v_texts := v_texts || (v_spec->>'filter');
        FOREACH v_x IN ARRAY ARRAY(SELECT x FROM unnest(ARRAY[v_spec->>'measure', v_spec->>'numerator', v_spec->>'denominator']) x
                                   WHERE x IS NOT NULL) LOOP
            v_meas := v_meas || v_x;
            v_model := dag_semantic.fn_cat_measure_model(p_cat, v_x);
            IF v_model IS NULL THEN
                v_unknown := TRUE;
            ELSE
                v_models := v_models || v_model;
            END IF;
        END LOOP;
    END LOOP;
    FOREACH v_x IN ARRAY v_texts LOOP
        CONTINUE WHEN NULLIF(btrim(v_x), '') IS NULL;
        BEGIN
            v_names := v_names || ARRAY(SELECT t->>1 FROM jsonb_array_elements(dag_semantic.fn_where_tokens(v_x, 'dependências')) t
                                        WHERE t->>0 = 'id');
        EXCEPTION WHEN OTHERS THEN
            v_unknown := TRUE;
        END;
    END LOOP;
    RETURN jsonb_build_object(
        'metrics',  to_jsonb(v_metrics),
        'measures', to_jsonb(ARRAY(SELECT DISTINCT x FROM unnest(v_meas) x ORDER BY 1)),
        'models',   to_jsonb(ARRAY(SELECT DISTINCT x FROM unnest(v_models) x ORDER BY 1)),
        'names',    to_jsonb(ARRAY(SELECT DISTINCT x FROM unnest(v_names) x WHERE x IS NOT NULL ORDER BY 1)),
        'unknown',  v_unknown);
END;
$$;

-- Se uma consulta com as dependências p_deps (fn_sem_deps sobre p_cat, o catálogo depois
-- das mudanças) é afetada por alguma das mudanças p_changes ([{kind, name, old, new}];
-- old/new: a definição normalizada antes e depois, NULL quando não havia ou saiu):
--   métrica       a mudada está na cadeia de métricas da consulta;
--   modelo M      (1) M é a base de uma métrica da cadeia, ou tinha ou passa a ter uma
--                 das medidas usadas (medida removida, movida ou com outra agregação);
--                 (2) um nome usado que não é da própria base (chega por join) é
--                 entidade ou dimensão de M, antes ou depois (removido, mudado, novo
--                 candidato que o torna ambíguo, join que passa a multiplicar);
--                 (3) um nome usado que chega por join de um modelo qualquer, e M tem,
--                 antes ou depois, uma entidade da base: M pode ser o modelo do meio do
--                 caminho (até 2 joins), ou passar a ser um caminho novo.
--                 Os nomes da própria base têm precedência e não dependem de outros modelos.
--   consulta salva não afeta outras definições.
-- Na dúvida (p_deps.unknown), afetada.
CREATE OR REPLACE FUNCTION dag_semantic.fn_sem_affected(p_cat JSONB, p_deps JSONB, p_changes JSONB)
RETURNS BOOLEAN LANGUAGE plpgsql IMMUTABLE AS $$
DECLARE
    c       JSONB;
    v_names TEXT[];
    v_ents  TEXT[];
    v_used  TEXT[] := ARRAY(SELECT jsonb_array_elements_text(p_deps->'names'));
    v_join  TEXT[];
    b       TEXT;
BEGIN
    IF COALESCE((p_deps->>'unknown')::BOOLEAN, TRUE) THEN
        RETURN TRUE;
    END IF;
    FOR c IN SELECT x FROM jsonb_array_elements(COALESCE(p_changes, '[]')) x LOOP
        IF c->>'kind' = 'metric' THEN
            IF p_deps->'metrics' ? (c->>'name') THEN
                RETURN TRUE;
            END IF;
        ELSIF c->>'kind' = 'semantic_model' THEN
            IF p_deps->'models' ? (c->>'name')
               OR EXISTS (SELECT 1 FROM jsonb_array_elements_text(p_deps->'measures') m
                          WHERE COALESCE(c->'old'->'measures' ? m, FALSE) OR COALESCE(c->'new'->'measures' ? m, FALSE)) THEN
                RETURN TRUE;
            END IF;
            v_ents := ARRAY(SELECT jsonb_object_keys(COALESCE(c->'old'->'entities', '{}'))
                            UNION SELECT jsonb_object_keys(COALESCE(c->'new'->'entities', '{}')));
            v_names := v_ents || ARRAY(SELECT jsonb_object_keys(COALESCE(c->'old'->'dimensions', '{}'))
                                       UNION SELECT jsonb_object_keys(COALESCE(c->'new'->'dimensions', '{}')));
            FOR b IN SELECT jsonb_array_elements_text(p_deps->'models') LOOP
                v_join := ARRAY(SELECT n FROM unnest(v_used) n
                                WHERE NOT COALESCE(p_cat->'models'->b->'entities' ? n, FALSE)
                                  AND NOT COALESCE(p_cat->'models'->b->'dimensions' ? n, FALSE));
                CONTINUE WHEN cardinality(v_join) = 0;
                IF v_join && v_names THEN
                    RETURN TRUE;
                END IF;
                IF EXISTS (SELECT 1 FROM jsonb_object_keys(COALESCE(p_cat->'models'->b->'entities', '{}')) e WHERE e = ANY (v_ents))
                   AND EXISTS (SELECT 1 FROM jsonb_each(p_cat->'models') m
                               WHERE m.key <> b AND (COALESCE(m.value->'entities', '{}') ?| v_join
                                                     OR COALESCE(m.value->'dimensions', '{}') ?| v_join)) THEN
                    RETURN TRUE;
                END IF;
            END LOOP;
        END IF;
    END LOOP;
    RETURN FALSE;
END;
$$;

-- Métricas ativas que dependem das métricas redefinidas em p_changes (derived em cadeia,
-- em qualquer modelo), revalidadas contra o catálogo de hoje, no fim do deploy: a derived
-- mudada junto com a entrada, no mesmo array, já vale. As próprias mudadas foram
-- validadas no deploy delas. (Mudança de modelo: fn_validate_semantic_model.)
CREATE OR REPLACE FUNCTION dag_semantic.fn_validate_dependents(p_changes JSONB)
RETURNS INT LANGUAGE plpgsql AS $$
DECLARE
    v_metrics JSONB := (SELECT COALESCE(jsonb_agg(c), '[]') FROM jsonb_array_elements(p_changes) c WHERE c->>'kind' = 'metric');
    v_cat     JSONB;
    v_n       INT := 0;
    r         RECORD;
BEGIN
    IF jsonb_array_length(v_metrics) = 0 THEN
        RETURN 0;
    END IF;
    v_cat := dag_semantic.fn_sem_catalog();
    FOR r IN SELECT m.key, m.value AS spec FROM jsonb_each(v_cat->'metrics') m
             WHERE NOT EXISTS (SELECT 1 FROM jsonb_array_elements(v_metrics) c WHERE c->>'name' = m.key)
               AND dag_semantic.fn_sem_affected(v_cat, dag_semantic.fn_sem_deps(v_cat, ARRAY[m.key], NULL, NULL), v_metrics)
             ORDER BY (m.value->>'type' = 'derived'), m.key
    LOOP
        PERFORM dag_semantic.fn_validate_metric(r.spec, v_cat);
        v_n := v_n + 1;
    END LOOP;
    RETURN v_n;
END;
$$;

-- Métrica válida sobre o catálogo p_cat: medidas existentes (ratio do mesmo modelo com o
-- mesmo tempo de agregação), cumulative com tempo de agregação, derived sem ciclo e com
-- expr que compila; por fim o SQL de uma consulta só com ela é gerado e passa por
-- EXPLAIN (filter com nomes de modelos ligados, fanout, grãos). p_redeploy: o modelo em
-- redeploy, quando a validação vem dele. Devolve o modelo da (primeira) medida.
DROP FUNCTION IF EXISTS dag_semantic.fn_validate_metric(JSONB, JSONB);
CREATE OR REPLACE FUNCTION dag_semantic.fn_validate_metric(p_metric JSONB, p_cat JSONB, p_redeploy TEXT DEFAULT NULL)
RETURNS TEXT LANGUAGE plpgsql AS $$
DECLARE
    v_lbl    TEXT  := format('métrica "%s"', p_metric->>'name');
    v_cat    JSONB := jsonb_set(p_cat, ARRAY['metrics', p_metric->>'name'], p_metric);
    v_m      TEXT;
    v_model  TEXT;
    v_first  TEXT;
    v_models TEXT[] := '{}';
    v_times  TEXT[] := '{}';
    v_leaves JSONB;
    v_sql    TEXT;
    v_cols   TEXT;
    v_time   BOOLEAN;
    v_grains TEXT[];
    v_grain  TEXT;
BEGIN
    FOREACH v_m IN ARRAY ARRAY(SELECT x FROM unnest(ARRAY[p_metric->>'measure', p_metric->>'numerator', p_metric->>'denominator']) x
                               WHERE x IS NOT NULL) LOOP
        v_model := dag_semantic.fn_cat_measure_model(v_cat, v_m);
        IF v_model IS NULL AND p_redeploy IS NOT NULL THEN
            RAISE EXCEPTION 'modelo "%": medida "%" é usada pela métrica "%"', p_redeploy, v_m, p_metric->>'name'
                USING HINT = 'Altere a métrica antes de remover a medida.';
        ELSIF v_model IS NULL THEN
            RAISE EXCEPTION '%: medida "%" não existe', v_lbl, v_m
                USING HINT = 'Publique antes o modelo semântico com a medida (conduit.deploy_semantic).';
        END IF;
        v_first  := COALESCE(v_first, v_model);
        v_models := v_models || v_model;
        v_times  := v_times || COALESCE(v_cat#>>ARRAY['models', v_model, 'measures', v_m, 'agg_time_dimension'], '-');
    END LOOP;
    IF p_metric->>'type' = 'ratio' AND v_models[1] = v_models[2] AND v_times[1] <> v_times[2] THEN
        RAISE EXCEPTION '%: numerator e denominator com tempos de agregação diferentes (%, %)', v_lbl, v_times[1], v_times[2];
    END IF;
    IF p_metric->>'type' = 'cumulative' AND v_times[1] = '-' THEN
        RAISE EXCEPTION '%: medida "%" não tem dimensão de tempo de agregação (cumulative acumula sobre metric_time)',
            v_lbl, p_metric->>'measure';
    END IF;

    -- Entradas (existem, sem ciclo) e a expressão das derived compilada sobre as folhas
    SELECT x.p_leaves, x.p_sql INTO v_leaves, v_sql
    FROM dag_semantic.fn_metric_expand(v_cat, p_metric->>'name', NULL, '{}', '[]') x;
    IF p_metric->>'type' = 'derived' THEN
        SELECT string_agg(format('NULL::%s AS %I', dag_semantic.fn_sem_leaf_type(v_cat, l), l->>'col'), ', ') INTO v_cols
        FROM jsonb_array_elements(v_leaves) l;
        BEGIN
            EXECUTE format('SELECT %s FROM (SELECT %s) l', v_sql, v_cols);
        EXCEPTION WHEN OTHERS THEN
            RAISE EXCEPTION '%: expr inválida (%): %', v_lbl, p_metric->>'expr', SQLERRM;
        END;
    END IF;

    -- Uma consulta só com a métrica (com metric_time se ela o exige: o grão mais fino que
    -- os tempos de agregação e grain_to_date aceitam)
    SELECT bool_or(l ? 'offset' OR l ? 'cum') INTO v_time FROM jsonb_array_elements(v_leaves) l;
    v_grains := CASE WHEN v_time THEN ARRAY['day', 'week', 'month'] ELSE ARRAY['day'] END;
    FOREACH v_grain IN ARRAY v_grains LOOP
        BEGIN
            v_sql := dag_semantic.fn_metrics_sql_cat(v_cat, ARRAY[p_metric->>'name'],
                                                     CASE WHEN v_time THEN ARRAY['metric_time'] END, NULL, v_grain, FALSE);
            EXECUTE 'EXPLAIN ' || v_sql;
            RETURN v_first;
        EXCEPTION WHEN OTHERS THEN
            IF v_grain = v_grains[cardinality(v_grains)] THEN
                RAISE;
            END IF;
        END;
    END LOOP;
    RETURN v_first;
END;
$$;

-- Modelo: tabela, expressões e tipos; entidades primary/unique unívocas nos dados e
-- primary em um modelo só; medidas com nome único entre modelos; nenhum caminho de join
-- ambíguo; as métricas ativas que dependem do modelo continuam válidas com a definição nova.
CREATE OR REPLACE FUNCTION dag_semantic.fn_validate_semantic_model(p_spec JSONB)
RETURNS VOID LANGUAGE plpgsql AS $$
DECLARE
    v_lbl    TEXT := format('modelo "%s"', p_spec->>'name');
    v_rel    REGCLASS := dag_semantic.fn_sem_relation(p_spec);
    r        RECORD;
    v_sql    TEXT;
    v_type   REGTYPE;
    v_cat    TEXT;
    v_dup    BOOLEAN;
    v_other  TEXT;
    v_catalog JSONB;
    v_change JSONB;
BEGIN
    FOR r IN
        SELECT 'entidade' AS what, e.key, e.value FROM jsonb_each(p_spec->'entities') e
        UNION ALL SELECT 'dimensão', d.key, d.value FROM jsonb_each(p_spec->'dimensions') d
        UNION ALL SELECT 'medida', m.key, m.value FROM jsonb_each(p_spec->'measures') m
    LOOP
        IF r.what = 'medida' THEN
            SELECT v.name INTO v_other FROM dag_semantic.semantic_versions v
            WHERE v.kind = 'semantic_model' AND v.is_active AND v.name <> p_spec->>'name' AND v.spec->'measures' ? r.key
            ORDER BY v.name LIMIT 1;
            IF v_other IS NOT NULL THEN
                RAISE EXCEPTION '%: medida "%" já existe no modelo "%"', v_lbl, r.key, v_other
                    USING HINT = 'As métricas acham a medida pelo nome: ele é único entre os modelos.';
            END IF;
        END IF;
        CONTINUE WHEN r.value->>'expr' IS NULL;   -- count de linhas
        PERFORM dag_semantic.fn_sem_check_expr(v_lbl, r.key, r.value->>'expr');
        v_sql  := dag_semantic.fn_sem_sql(r.value->>'expr');
        v_type := dag_semantic.fn_sem_expr_type(v_rel, v_sql, format('%s: %s "%s"', v_lbl, r.what, r.key));
        SELECT t.typcategory INTO v_cat FROM pg_type t WHERE t.oid = v_type;
        IF r.what = 'dimensão' AND r.value->>'type' = 'time'
           AND v_type NOT IN ('date'::REGTYPE, 'timestamp'::REGTYPE, 'timestamptz'::REGTYPE) THEN
            RAISE EXCEPTION '%: dimensão "%": tipo time exige date ou timestamp (é %)', v_lbl, r.key, v_type;
        END IF;
        IF r.what = 'medida' AND r.value->>'agg' IN ('sum', 'avg', 'percentile', 'stddev', 'stddev_pop') AND v_cat <> 'N' THEN
            RAISE EXCEPTION '%: medida "%": % exige uma expressão numérica (é %)', v_lbl, r.key, r.value->>'agg', v_type;
        END IF;
        IF r.what = 'medida' AND r.value->>'agg' = 'sum_boolean' AND v_type <> 'boolean'::REGTYPE THEN
            RAISE EXCEPTION '%: medida "%": sum_boolean exige uma expressão booleana (é %)', v_lbl, r.key, v_type;
        END IF;
        IF r.what = 'entidade' AND r.value->>'type' IN ('primary', 'unique') THEN
            -- Coluna com índice único (sem predicado) dispensa ler os dados
            IF NOT EXISTS (
                SELECT 1 FROM pg_index i JOIN pg_attribute a ON a.attrelid = i.indrelid AND a.attnum = i.indkey[0]
                WHERE i.indrelid = v_rel AND i.indisunique AND i.indnkeyatts = 1 AND i.indpred IS NULL
                  AND i.indexprs IS NULL AND quote_ident(a.attname) = v_sql) THEN
                EXECUTE format('SELECT EXISTS (SELECT %s FROM %s WHERE %s IS NOT NULL GROUP BY 1 HAVING count(*) > 1)',
                               v_sql, v_rel, v_sql) INTO v_dup;
                IF v_dup THEN
                    RAISE EXCEPTION '%: entidade "%" (%) não é unívoca em %: há valores repetidos', v_lbl, r.key, r.value->>'type', v_rel
                        USING HINT = 'primary e unique identificam uma linha; uma chave que se repete é foreign.';
                END IF;
            END IF;
            IF r.value->>'type' = 'primary' THEN
                SELECT v.name INTO v_other
                FROM dag_semantic.semantic_versions v, jsonb_each(v.spec->'entities') e
                WHERE v.kind = 'semantic_model' AND v.is_active AND v.name <> p_spec->>'name'
                  AND e.key = r.key AND e.value->>'type' = 'primary'
                ORDER BY v.name LIMIT 1;
                IF v_other IS NOT NULL THEN
                    RAISE EXCEPTION '%: entidade "%" já é primary no modelo "%"', v_lbl, r.key, v_other
                        USING HINT = 'Cada entidade tem um modelo dono (primary); nos demais ela é foreign.';
                END IF;
            END IF;
        END IF;
    END LOOP;

    -- O grafo de joins com a definição nova (sem caminho ambíguo) e as métricas ativas
    -- que dependem do modelo (#128): as das medidas dele, as derived sobre elas e as que
    -- usam nomes que chegam por join dele (um filter pode usar dimensões de modelos ligados)
    v_catalog := dag_semantic.fn_sem_catalog(p_spec);
    PERFORM dag_semantic.fn_sem_check_paths(v_catalog, v_lbl);
    v_change := jsonb_build_array(jsonb_build_object('kind', 'semantic_model', 'name', p_spec->>'name', 'new', p_spec,
        'old', (SELECT v.spec FROM dag_semantic.semantic_versions v
                WHERE v.kind = 'semantic_model' AND v.name = p_spec->>'name' AND v.is_active)));
    FOR r IN SELECT m.value AS spec FROM jsonb_each(v_catalog->'metrics') m
             WHERE dag_semantic.fn_sem_affected(v_catalog, dag_semantic.fn_sem_deps(v_catalog, ARRAY[m.key], NULL, NULL), v_change)
             ORDER BY (m.value->>'type' = 'derived'), m.key
    LOOP
        PERFORM dag_semantic.fn_validate_metric(r.spec, v_catalog, p_spec->>'name');
    END LOOP;
END;
$$;

-- ------------------------------------------------------------------------------
-- Versionamento: diff entre definições normalizadas e o bump que ele pede
-- ------------------------------------------------------------------------------
--   MAJOR  item removido; type de entidade/dimensão/métrica; source; grão mais grosso;
--          grain_to_date mais fino (ou novo, exceto month: restringe os grãos consultáveis);
--          entrada de derived com offset_window onde não havia (passa a exigir metric_time)
--   MINOR  item novo; expr, agg, p, agg_time_dimension, grão mais fino; medida/filtro da
--          métrica; expr e entradas da derived; window; grain_to_date mais grosso
--   PATCH  description, label
-- Em resumo: MAJOR quando uma consulta que funcionava pode deixar de funcionar; MINOR
-- quando os valores mudam; PATCH quando só a documentação muda.
CREATE OR REPLACE FUNCTION dag_semantic.fn_semantic_changes(p_old JSONB, p_new JSONB)
RETURNS TABLE (bump TEXT, change TEXT, item TEXT, detail TEXT)
LANGUAGE plpgsql IMMUTABLE AS $$
#variable_conflict use_column
BEGIN
    RETURN QUERY
    WITH sect (s, label) AS (VALUES ('entities', 'entidade'), ('dimensions', 'dimensão'), ('measures', 'medida')),
    items AS (
        SELECT s.label, x.nm, x.ov, x.nv
        FROM sect s
        CROSS JOIN LATERAL (
            SELECT COALESCE(o.key, n.key) AS nm, o.value AS ov, n.value AS nv
            FROM jsonb_each(COALESCE(p_old->s.s, '{}')) o
            FULL JOIN jsonb_each(COALESCE(p_new->s.s, '{}')) n ON n.key = o.key) x
    ),
    top AS (SELECT k FROM jsonb_object_keys(p_old) k UNION SELECT k FROM jsonb_object_keys(p_new) k),
    all_changes AS (
        SELECT CASE WHEN t.k IN ('description', 'label', 'materialize') THEN 'PATCH'
                    WHEN t.k IN ('type', 'source') THEN 'MAJOR'
                    -- consulta salva (engine/17): métricas, chaves e grão mudam o formato do resultado
                    WHEN p_new->>'kind' = 'saved_query' AND t.k IN ('metrics', 'group_by', 'grain') THEN 'MAJOR'
                    WHEN p_new->>'kind' = 'saved_query' THEN 'MINOR'
                    WHEN t.k = 'grain_to_date' AND p_new ? 'grain_to_date'
                         AND array_position(ARRAY['day', 'week', 'month'], p_new->>'grain_to_date')
                           < COALESCE(array_position(ARRAY['day', 'week', 'month'], p_old->>'grain_to_date'), 3) THEN 'MAJOR'
                    WHEN t.k = 'metrics' AND jsonb_path_exists(p_new->'metrics', '$[*].offset_window')
                         AND NOT COALESCE(jsonb_path_exists(p_old->'metrics', '$[*].offset_window'), FALSE) THEN 'MAJOR'
                    ELSE 'MINOR' END AS b,
               'CHANGED' AS c, t.k AS i,
               format('%s → %s', COALESCE(p_old->>t.k, 'null'), COALESCE(p_new->>t.k, 'null')) AS d
        FROM top t
        WHERE t.k NOT IN ('kind', 'name', 'entities', 'dimensions', 'measures')
          AND p_old->t.k IS DISTINCT FROM p_new->t.k
        UNION ALL
        SELECT 'MAJOR', 'REMOVED', i.label || ' ' || i.nm, NULL FROM items i WHERE i.nv IS NULL
        UNION ALL
        SELECT 'MINOR', 'ADDED', i.label || ' ' || i.nm, NULL FROM items i WHERE i.ov IS NULL
        UNION ALL
        SELECT CASE WHEN a.k = 'description' THEN 'PATCH'
                    WHEN a.k = 'type' THEN 'MAJOR'
                    WHEN a.k = 'grain' AND array_position(ARRAY['day', 'week', 'month'], i.nv->>'grain')
                                         > array_position(ARRAY['day', 'week', 'month'], i.ov->>'grain') THEN 'MAJOR'
                    ELSE 'MINOR' END,
               'CHANGED', i.label || ' ' || i.nm,
               format('%s: %s → %s', a.k, COALESCE(i.ov->>a.k, 'null'), COALESCE(i.nv->>a.k, 'null'))
        FROM items i
        CROSS JOIN LATERAL (SELECT jsonb_object_keys(i.ov) AS k UNION SELECT jsonb_object_keys(i.nv)) a
        WHERE i.ov IS NOT NULL AND i.nv IS NOT NULL AND i.ov->a.k IS DISTINCT FROM i.nv->a.k
    )
    SELECT b, c, i, d FROM all_changes ORDER BY i, d;
END;
$$;

-- Ordem do deploy de um array: modelos (a métrica valida contra os modelos já ativos),
-- métricas que não são derived e as derived, cada uma depois das derived do mesmo array
-- de que depende (num ciclo, na ordem dada: a validação o recusa)
CREATE OR REPLACE FUNCTION dag_semantic.fn_semantic_deploy_order(p_spec JSONB)
RETURNS JSONB[] LANGUAGE plpgsql IMMUTABLE AS $$
DECLARE
    v_out   JSONB[];
    v_rest  JSONB[];
    v_next  JSONB[];
    v_pend  TEXT[];
    v_moved BOOLEAN;
    e       JSONB;
BEGIN
    IF jsonb_typeof(p_spec) IS DISTINCT FROM 'array' THEN
        RETURN ARRAY[p_spec];
    END IF;
    v_out := ARRAY(SELECT x.e FROM jsonb_array_elements(p_spec) WITH ORDINALITY x(e, i)
                   WHERE (x.e->>'kind', x.e->>'type') IS DISTINCT FROM ('metric', 'derived')
                     AND x.e->>'kind' IS DISTINCT FROM 'saved_query'
                   ORDER BY (x.e->>'kind' = 'metric'), x.i);
    v_rest := ARRAY(SELECT x.e FROM jsonb_array_elements(p_spec) WITH ORDINALITY x(e, i)
                    WHERE x.e->>'kind' = 'metric' AND x.e->>'type' = 'derived' ORDER BY x.i);
    WHILE cardinality(v_rest) > 0 LOOP
        v_pend := ARRAY(SELECT x->>'name' FROM unnest(v_rest) x);
        v_next := '{}';
        v_moved := FALSE;
        FOREACH e IN ARRAY v_rest LOOP
            IF EXISTS (SELECT 1 FROM jsonb_array_elements(CASE WHEN jsonb_typeof(e->'metrics') = 'array' THEN e->'metrics' ELSE '[]' END) m
                       WHERE COALESCE(m->>'name', m #>> '{}') = ANY (v_pend) AND COALESCE(m->>'name', m #>> '{}') <> e->>'name') THEN
                v_next := v_next || e;
            ELSE
                v_out := v_out || e;
                v_pend := array_remove(v_pend, e->>'name');
                v_moved := TRUE;
            END IF;
        END LOOP;
        IF NOT v_moved THEN
            v_out := v_out || v_next;
            EXIT;
        END IF;
        v_rest := v_next;
    END LOOP;
    -- Consultas salvas (engine/17) por último: usam as métricas já publicadas
    RETURN v_out || ARRAY(SELECT x.e FROM jsonb_array_elements(p_spec) WITH ORDINALITY x(e, i)
                          WHERE x.e->>'kind' = 'saved_query' ORDER BY x.i);
END;
$$;

-- Publica cada definição (uma ou um array, na ordem de fn_semantic_deploy_order). Devolve o que
-- fez com cada uma. Chamada por conduit.deploy_semantic e, desfeita, por validate_semantic.
CREATE OR REPLACE FUNCTION dag_semantic.fn_deploy_semantic(p_spec JSONB, p_summary TEXT, p_notify BOOLEAN)
RETURNS TABLE (kind TEXT, name TEXT, bump TEXT, current_version TEXT, suggested_version TEXT,
               diff_summary TEXT, version_id INT)
LANGUAGE plpgsql AS $$
#variable_conflict use_column
DECLARE
    v_items    JSONB[];
    v_spec     JSONB;
    v_kind     TEXT;
    v_name     TEXT;
    v_hash     TEXT;
    v_cur_id   INT;
    v_cur_tag  TEXT;
    v_cur_spec JSONB;
    v_cur_hash TEXT;
    v_bump     TEXT;
    v_diff     TEXT;
    v_tag      TEXT;
    v_id       INT;
    v_line     TEXT;
    v_state    TEXT := dag_semantic.fn_semantic_state();   -- engine/18
    v_changes  JSONB := '[]';
    r          RECORD;
BEGIN
    -- Modelos, métricas (derived depois das que usam) e, por último, consultas salvas
    -- (engine/17): cada item valida contra os já ativos
    v_items := dag_semantic.fn_semantic_deploy_order(p_spec);
    IF p_spec IS NULL OR cardinality(v_items) = 0 THEN
        RAISE EXCEPTION 'Semantic Error: nada a publicar' USING HINT = 'Passe conduit.semantic_model(...), conduit.metric(...) ou um array deles.';
    END IF;

    FOREACH v_spec IN ARRAY v_items LOOP
        v_spec := dag_semantic.fn_normalize_semantic(v_spec);
        v_kind := v_spec->>'kind';
        v_name := v_spec->>'name';
        IF v_kind = 'semantic_model' THEN
            PERFORM dag_semantic.fn_validate_semantic_model(v_spec);
        ELSIF v_kind = 'saved_query' THEN
            PERFORM dag_semantic.fn_validate_saved_query(v_spec);   -- engine/17
        ELSE
            PERFORM dag_semantic.fn_validate_metric(v_spec, dag_semantic.fn_sem_catalog(v_spec));
        END IF;
        v_hash := md5(v_spec::TEXT);
        v_cur_id := NULL; v_cur_tag := NULL; v_cur_spec := NULL; v_cur_hash := NULL;
        SELECT sv.version_id, sv.version_tag, sv.spec, sv.spec_hash INTO v_cur_id, v_cur_tag, v_cur_spec, v_cur_hash
        FROM dag_semantic.semantic_versions sv
        WHERE sv.kind = v_kind AND sv.name = v_name AND sv.is_active;

        kind := v_kind; name := v_name; current_version := v_cur_tag;
        IF v_cur_hash = v_hash THEN
            IF p_notify THEN
                RAISE WARNING '⚠️  % "%": definição idêntica à ativa (%). Nenhuma versão criada.',
                    CASE v_kind WHEN 'metric' THEN 'métrica' WHEN 'saved_query' THEN 'consulta salva' ELSE 'modelo' END, v_name, v_cur_tag;
            END IF;
            bump := 'NONE'; suggested_version := v_cur_tag; version_id := v_cur_id;
            diff_summary := 'Definição idêntica à ativa.';
            RETURN NEXT;
            CONTINUE;
        END IF;

        IF v_cur_id IS NULL THEN
            v_bump := 'INITIAL'; v_tag := 'v1.0.0'; v_diff := 'Primeira versão.';
        ELSE
            v_bump := 'NONE';
            v_diff := NULL;
            FOR r IN SELECT * FROM dag_semantic.fn_semantic_changes(v_cur_spec, v_spec) LOOP
                v_bump := dag_engine.fn_higher_bump(v_bump, r.bump);
                v_diff := concat_ws(E'\n', v_diff, format('  [%s] [%s] %s%s', r.bump, r.change, r.item, ': ' || r.detail));
            END LOOP;
            v_tag := dag_engine.fn_next_semver(v_cur_tag, CASE WHEN v_bump = 'NONE' THEN 'PATCH' ELSE v_bump END);
            UPDATE dag_semantic.semantic_versions sv SET is_active = FALSE WHERE sv.version_id = v_cur_id;
        END IF;

        -- Definições do motor (engine_*, engine/18) ficam com ids negativos: o pg_dump da
        -- extensão leva só as do usuário (version_id > 0) e o restore recria as do motor,
        -- sem colidir com os ids restaurados
        INSERT INTO dag_semantic.semantic_versions
            (version_id, kind, name, version_tag, spec, spec_hash, change_summary, parent_version)
        VALUES (CASE WHEN dag_semantic.fn_is_engine_name(v_name)
                     THEN (SELECT LEAST(COALESCE(min(sv.version_id), 0), 0) - 1 FROM dag_semantic.semantic_versions sv)
                     ELSE nextval(pg_get_serial_sequence('dag_semantic.semantic_versions', 'version_id')) END,
                v_kind, v_name, v_tag, v_spec, v_hash, COALESCE(p_summary, v_diff), v_cur_id)
        RETURNING semantic_versions.version_id INTO v_id;
        v_changes := v_changes || jsonb_build_object('kind', v_kind, 'name', v_name, 'old', v_cur_spec, 'new', v_spec);

        IF p_notify THEN
            RAISE NOTICE '✅ % "%" publicado como % (bump: %) — version_id %',
                CASE v_kind WHEN 'metric' THEN 'métrica' WHEN 'saved_query' THEN 'consulta salva' ELSE 'modelo' END, v_name, v_tag, v_bump, v_id;
            FOREACH v_line IN ARRAY string_to_array(v_diff, E'\n') LOOP
                RAISE NOTICE '%', v_line;
            END LOOP;
        END IF;
        bump := v_bump; suggested_version := v_tag; diff_summary := v_diff; version_id := v_id;
        RETURN NEXT;
    END LOOP;
    -- Só o que depende do que mudou (#128): as derived sobre as métricas redefinidas, as
    -- consultas salvas (as materializadas acompanham, engine/17) e as consultas das
    -- funções por DAG sobre as métricas do motor (engine/18)
    PERFORM dag_semantic.fn_validate_dependents(v_changes);
    PERFORM dag_semantic.fn_saved_queries_after_deploy(p_notify, v_changes);
    PERFORM dag_semantic.fn_engine_queries_after_deploy(v_changes, v_state);
END;
$$;

-- ------------------------------------------------------------------------------
-- Geração do SQL da consulta
-- ------------------------------------------------------------------------------
-- Agregação de uma medida, com o filtro da métrica. Numérica (::NUMERIC), exceto
-- min/max, que mantêm o tipo da expressão (ex.: a data do primeiro pedido).
-- Desvio padrão (#125): stddev é o amostral (stddev_samp, o STDDEV do PostgreSQL e o de
-- gold_pipeline_health/conduit.health), stddev_pop o populacional. Como no PostgreSQL:
-- sem linhas, NULL nos dois; com uma linha, stddev NULL e stddev_pop 0. Num cumulative,
-- o desvio é o das linhas da janela (recalculado, não acumulado).
CREATE OR REPLACE FUNCTION dag_semantic.fn_measure_sql(p_model JSONB, p_measure TEXT, p_filter TEXT, p_numeric BOOLEAN)
RETURNS TEXT LANGUAGE plpgsql IMMUTABLE AS $$
DECLARE
    v_def  JSONB := p_model->'measures'->p_measure;
    v_agg  TEXT  := v_def->>'agg';
    v_e    TEXT  := dag_semantic.fn_sem_sql(v_def->>'expr');
    v_f    TEXT  := p_filter;
    v_call TEXT;
BEGIN
    IF v_def IS NULL THEN
        RAISE EXCEPTION 'modelo "%": medida "%" não existe', p_model->>'name', p_measure;
    END IF;
    v_call := CASE v_agg
        WHEN 'count'          THEN format('count(%s)', COALESCE(v_e, '*'))
        WHEN 'count_distinct' THEN format('count(DISTINCT %s)', v_e)
        WHEN 'percentile'     THEN format('percentile_cont(%s) WITHIN GROUP (ORDER BY %s)', (v_def->>'p')::NUMERIC, v_e)
        WHEN 'stddev'         THEN format('stddev_samp(%s)', v_e)
        WHEN 'sum_boolean'    THEN 'count(*)'
        ELSE format('%s(%s)', v_agg, v_e) END;
    IF v_agg = 'sum_boolean' THEN
        v_f := v_e || COALESCE(' AND (' || v_f || ')', '');
    END IF;
    IF v_f IS NOT NULL THEN
        v_call := format('%s FILTER (WHERE %s)', v_call, v_f);
    END IF;
    IF v_agg NOT IN ('min', 'max') OR p_numeric THEN
        v_call := format('(%s)::NUMERIC', v_call);
    END IF;
    RETURN v_call;
END;
$$;

-- Fase 1 → fase 2: a expressão de cada métrica e o group_by passam a ser montados por
-- folhas (fn_metric_expand) e ramos (fn_sem_branch_sql), com joins
DROP FUNCTION IF EXISTS dag_semantic.fn_metric_sql(JSONB, JSONB, JSONB);
DROP FUNCTION IF EXISTS dag_semantic.fn_sem_group_sql(JSONB, TEXT, TEXT, TEXT);
DROP FUNCTION IF EXISTS dag_semantic.fn_sem_names(JSONB, TEXT);

-- Soma de deslocamentos (offset_window de derived dentro de derived); NULL = nenhum
CREATE OR REPLACE FUNCTION dag_semantic.fn_sem_add_offset(p_a TEXT, p_b TEXT)
RETURNS TEXT LANGUAGE plpgsql STABLE AS $$
BEGIN
    IF p_a IS NULL AND p_b IS NULL THEN
        RETURN NULL;
    END IF;
    RETURN (COALESCE(p_a::INTERVAL, INTERVAL '0') + COALESCE(p_b::INTERVAL, INTERVAL '0'))::TEXT;
END;
$$;

-- Folha: uma medida agregada (com o filtro da métrica, numérica ou não, deslocada por
-- offset_window, acumulada por cumulative), que vira uma coluna _<medida>[_n] da consulta
-- interna. Folhas iguais de métricas diferentes são a mesma coluna.
CREATE OR REPLACE FUNCTION dag_semantic.fn_metric_leaf(
    p_cat JSONB, INOUT p_leaves JSONB, p_spec JSONB, p_measure TEXT, p_numeric BOOLEAN, p_offset TEXT, p_top TEXT,
    OUT p_col TEXT)
LANGUAGE plpgsql IMMUTABLE AS $$
DECLARE
    v_model TEXT := dag_semantic.fn_cat_measure_model(p_cat, p_measure);
    v_leaf  JSONB;
    v_n     INT;
BEGIN
    IF v_model IS NULL THEN
        RAISE EXCEPTION 'métrica "%": medida "%" não existe', p_spec->>'name', p_measure
            USING HINT = 'Publique antes o modelo semântico com a medida (conduit.deploy_semantic).';
    END IF;
    v_leaf := jsonb_strip_nulls(jsonb_build_object(
        'measure', p_measure, 'model', v_model, 'filter', p_spec->>'filter', 'numeric', p_numeric, 'offset', p_offset,
        'cum', CASE WHEN p_spec->>'type' = 'cumulative' THEN jsonb_strip_nulls(jsonb_build_object(
                   'window', p_spec->>'window', 'grain_to_date', p_spec->>'grain_to_date')) END));
    SELECT l->>'col' INTO p_col FROM jsonb_array_elements(p_leaves) l WHERE (l - 'col' - 'metric' - 'top') = v_leaf LIMIT 1;
    IF p_col IS NULL THEN
        SELECT count(*) INTO v_n FROM jsonb_array_elements(p_leaves) l WHERE l->>'measure' = p_measure;
        p_col := '_' || p_measure || CASE WHEN v_n > 0 THEN '_' || (v_n + 1) ELSE '' END;
        p_leaves := p_leaves || jsonb_build_array(v_leaf || jsonb_build_object('col', p_col, 'metric', p_spec->>'name', 'top', p_top));
    END IF;
END;
$$;

-- Expressão SQL de uma métrica sobre as colunas das folhas, acumulando as folhas em
-- p_leaves. simple/cumulative: uma folha; ratio: duas; derived: a expr com cada entrada
-- expandida (offset_window somado ao deslocamento de quem a usa). p_stack: as derived em
-- expansão, para recusar ciclo.
CREATE OR REPLACE FUNCTION dag_semantic.fn_metric_expand(
    p_cat JSONB, p_metric TEXT, p_offset TEXT, p_stack TEXT[], INOUT p_leaves JSONB, OUT p_sql TEXT)
LANGUAGE plpgsql STABLE AS $$
DECLARE
    v_spec JSONB := p_cat->'metrics'->p_metric;
    v_top  TEXT  := COALESCE(p_stack[1], p_metric);
    v_in   JSONB;
    v_refs JSONB := '{}';
    v_sub  TEXT;
    v_num  TEXT;
BEGIN
    IF p_metric = ANY (p_stack) THEN
        RAISE EXCEPTION 'ciclo entre métricas: %', array_to_string(p_stack || p_metric, ' → ')
            USING HINT = 'Uma métrica derived não pode depender, direta ou indiretamente, de si mesma.';
    END IF;
    IF v_spec IS NULL THEN
        IF cardinality(p_stack) = 0 THEN
            RAISE EXCEPTION 'métrica "%" não existe', p_metric USING HINT = 'Veja conduit.semantic_metrics.';
        END IF;
        RAISE EXCEPTION 'métrica "%": métrica de entrada "%" não existe', p_stack[cardinality(p_stack)], p_metric
            USING HINT = 'Publique antes as métricas de entrada (antes, ou no mesmo array).';
    END IF;
    IF v_spec->>'type' = 'derived' THEN
        FOR v_in IN SELECT e FROM jsonb_array_elements(v_spec->'metrics') e LOOP
            SELECT x.p_leaves, x.p_sql INTO p_leaves, v_sub
            FROM dag_semantic.fn_metric_expand(p_cat, v_in->>'name', dag_semantic.fn_sem_add_offset(p_offset, v_in->>'offset_window'),
                                               p_stack || p_metric, p_leaves) x;
            v_refs := v_refs || jsonb_build_object(COALESCE(v_in->>'alias', v_in->>'name'), '(' || v_sub || ')');
        END LOOP;
        p_sql := dag_semantic.fn_derived_expr(v_spec->>'expr', v_refs, format('métrica "%s": expr', p_metric));
    ELSIF v_spec->>'type' = 'ratio' THEN
        SELECT x.p_leaves, x.p_col INTO p_leaves, v_num
        FROM dag_semantic.fn_metric_leaf(p_cat, p_leaves, v_spec, v_spec->>'numerator', TRUE, p_offset, v_top) x;
        SELECT x.p_leaves, x.p_col INTO p_leaves, v_sub
        FROM dag_semantic.fn_metric_leaf(p_cat, p_leaves, v_spec, v_spec->>'denominator', TRUE, p_offset, v_top) x;
        p_sql := format('%I / NULLIF(%I, 0)', v_num, v_sub);
    ELSE
        SELECT x.p_leaves, x.p_col INTO p_leaves, v_sub
        FROM dag_semantic.fn_metric_leaf(p_cat, p_leaves, v_spec, v_spec->>'measure', FALSE, p_offset, v_top) x;
        p_sql := format('%I', v_sub);
    END IF;
END;
$$;

-- Tipo da coluna de uma folha (para o NULL das folhas de outros ramos): numeric, ou o da
-- expressão em min/max
CREATE OR REPLACE FUNCTION dag_semantic.fn_sem_leaf_type(p_cat JSONB, p_leaf JSONB)
RETURNS TEXT LANGUAGE plpgsql STABLE AS $$
DECLARE
    v_model JSONB := p_cat->'models'->(p_leaf->>'model');
    v_def   JSONB := v_model->'measures'->(p_leaf->>'measure');
BEGIN
    IF (p_leaf->>'numeric')::BOOLEAN OR v_def->>'agg' NOT IN ('min', 'max') THEN
        RETURN 'NUMERIC';
    END IF;
    RETURN format_type(dag_semantic.fn_sem_expr_type(dag_semantic.fn_sem_relation(v_model), dag_semantic.fn_sem_sql(v_def->>'expr'),
                                                     format('medida "%s"', p_leaf->>'measure')), NULL);
END;
$$;

-- Um ramo da consulta: as folhas de um modelo com o mesmo tempo de agregação, deslocamento
-- e acumulado (p_branch), agrupadas pelo group_by. Colunas: o group_by e todas as folhas
-- (as de outros ramos como NULL tipado, para o UNION ALL). Joins só os que os nomes usados
-- pedem. metric_time: a dimensão de tempo de agregação, deslocada pela offset_window
-- (o período t mostra o valor de t - offset); no cumulative, o período do time spine,
-- e cada período junta as linhas da janela que termina no fim dele.
CREATE OR REPLACE FUNCTION dag_semantic.fn_sem_branch_sql(
    p_cat JSONB, p_branch JSONB, p_leaves JSONB, p_bkeys JSONB, p_group TEXT[], p_where TEXT, p_grain TEXT)
RETURNS TEXT LANGUAGE plpgsql STABLE AS $$
DECLARE
    v_model  TEXT     := p_branch->>'model';
    v_mspec  JSONB    := p_cat->'models'->(p_branch->>'model');
    v_rel    REGCLASS := dag_semantic.fn_sem_relation(p_cat->'models'->(p_branch->>'model'));
    v_tdim   TEXT     := NULLIF(p_branch->>'time', '');
    v_cum    JSONB    := p_branch->'cum';
    v_scope  JSONB    := dag_semantic.fn_sem_scope(p_cat, p_branch->>'model');
    v_ranks  TEXT[]   := ARRAY['day', 'week', 'month'];
    v_names  JSONB;
    v_used   TEXT[]   := '{}';
    v_time   TEXT;
    v_ftime  TEXT;
    v_cols   TEXT[]   := '{}';
    v_where  TEXT;
    v_from   TEXT;
    v_next   TEXT;
    v_def    JSONB;
    v_g      TEXT;
    v_leaf   JSONB;
    v_lbl    TEXT;
    v_filter TEXT;
    i        INT;
BEGIN
    IF v_tdim IS NOT NULL THEN
        v_time := dag_semantic.fn_sem_sql(v_mspec#>>ARRAY['dimensions', v_tdim, 'expr']);
        IF p_branch ? 'offset' THEN
            v_time := format('(%s + INTERVAL %L)', v_time, p_branch->>'offset');
        END IF;
    END IF;
    SELECT COALESCE(jsonb_object_agg(n.key, n.value->>'sql'), '{}') INTO v_names
    FROM jsonb_each(v_scope->'names') n WHERE n.value->>'status' = 'ok';

    FOREACH v_g IN ARRAY p_group LOOP
        IF v_g = 'metric_time' THEN
            v_def := v_mspec->'dimensions'->v_tdim;
        ELSE
            v_def := dag_semantic.fn_sem_name(v_scope, v_g, 'group_by', v_model);
            v_used := v_used || v_g;
        END IF;
        IF v_def->>'type' = 'time' AND array_position(v_ranks, v_def->>'grain') > array_position(v_ranks, p_grain) THEN
            RAISE EXCEPTION 'dimensão "%" tem grão %; a consulta pede %',
                CASE WHEN v_g = 'metric_time' THEN v_tdim ELSE v_g END, v_def->>'grain', p_grain
                USING HINT = format('Use grain => %L ou mais grosso.', v_def->>'grain');
        END IF;
        v_cols := v_cols || format('%s AS %I',
            CASE WHEN v_g = 'metric_time' AND v_cum IS NOT NULL THEN '_p._period'
                 WHEN v_g = 'metric_time' THEN format('date_trunc(%L, %s)::DATE', p_grain, v_time)
                 WHEN v_def->>'type' = 'time' THEN format('date_trunc(%L, %s)::DATE', p_grain, v_def->>'sql')
                 ELSE v_def->>'sql' END, v_g);
    END LOOP;

    IF NULLIF(btrim(p_where), '') IS NOT NULL THEN
        v_used := v_used || dag_semantic.fn_sem_where_names(v_scope, p_where, 'where', v_model);
        v_where := dag_semantic.fn_where_sql(p_where,
            v_names || CASE WHEN v_tdim IS NOT NULL
                            THEN jsonb_build_object('metric_time', CASE WHEN v_cum IS NOT NULL THEN '_p._period' ELSE v_time END)
                            ELSE '{}' END,
            'where', v_model);
    END IF;

    FOR i IN 0 .. jsonb_array_length(p_leaves) - 1 LOOP
        v_leaf := p_leaves->i;
        IF p_bkeys->i = p_branch THEN
            v_filter := NULL;
            IF v_leaf ? 'filter' THEN
                v_lbl := format('métrica "%s": filter', v_leaf->>'metric');
                -- metric_time num filter é o tempo da linha (da medida), deslocado se for o caso
                v_ftime := COALESCE(v_time, dag_semantic.fn_sem_sql(v_mspec#>>ARRAY['dimensions',
                               v_mspec#>>ARRAY['measures', v_leaf->>'measure', 'agg_time_dimension'], 'expr']));
                v_used := v_used || dag_semantic.fn_sem_where_names(v_scope, v_leaf->>'filter', v_lbl, v_model);
                v_filter := dag_semantic.fn_where_sql(v_leaf->>'filter',
                    v_names || CASE WHEN v_ftime IS NOT NULL THEN jsonb_build_object('metric_time', v_ftime) ELSE '{}' END,
                    v_lbl, v_model);
            END IF;
            v_cols := v_cols || format('%s AS %I',
                dag_semantic.fn_measure_sql(v_mspec, v_leaf->>'measure', v_filter, (v_leaf->>'numeric')::BOOLEAN), v_leaf->>'col');
        ELSE
            v_cols := v_cols || format('NULL::%s AS %I', dag_semantic.fn_sem_leaf_type(p_cat, v_leaf), v_leaf->>'col');
        END IF;
    END LOOP;

    IF v_cum IS NULL THEN
        v_from := v_rel::TEXT;
    ELSE
        -- Períodos do time spine entre a primeira e a última linha; cada um junta as linhas
        -- da janela que termina no início do período seguinte
        v_next := format('_p._period + INTERVAL %L', '1 ' || p_grain);
        v_from := format(E'(SELECT DISTINCT _s.%I AS _period FROM dag_semantic.time_spine _s\n'
                         || E'      WHERE _s.date_day BETWEEN (SELECT min(%s)::DATE FROM %s) AND (SELECT max(%s)::DATE FROM %s)) _p\n'
                         || 'JOIN %s ON %s < %s%s',
            'date_' || p_grain, v_time, v_rel, v_time, v_rel, v_rel, v_time, v_next,
            CASE WHEN v_cum ? 'window' THEN format(' AND %s >= %s - INTERVAL %L', v_time, v_next, v_cum->>'window')
                 WHEN v_cum ? 'grain_to_date' THEN format(' AND %s >= date_trunc(%L, %s - INTERVAL ''1 day'')',
                                                          v_time, v_cum->>'grain_to_date', v_next)
                 ELSE '' END);
    END IF;
    v_from := v_from || dag_semantic.fn_sem_joins(p_cat, v_model, v_scope, v_used);

    RETURN format(E'SELECT %s\nFROM %s%s%s', array_to_string(v_cols, E',\n       '), v_from,
                  COALESCE(E'\nWHERE ' || v_where, ''),
                  COALESCE(E'\nGROUP BY ' || (SELECT string_agg(g::TEXT, ', ') FROM generate_series(1, cardinality(p_group)) g), ''));
END;
$$;

-- O SQL de uma consulta de métricas sobre o catálogo p_cat. Colunas: os itens do group_by,
-- na ordem, e depois as métricas. Cada métrica vira uma expressão sobre folhas (medidas
-- agregadas); as folhas se agrupam em ramos (modelo, tempo de agregação com metric_time em
-- uso, deslocamento, acumulado); com mais de um ramo, eles são unidos (UNION ALL) e
-- reagrupados pelas chaves.
CREATE OR REPLACE FUNCTION dag_semantic.fn_metrics_sql_cat(
    p_cat JSONB, p_metrics TEXT[], p_group_by TEXT[], p_where TEXT, p_grain TEXT, p_fill_gaps BOOLEAN)
RETURNS TEXT LANGUAGE plpgsql STABLE AS $$
DECLARE
    v_grain    TEXT   := lower(COALESCE(p_grain, 'day'));
    v_group    TEXT[] := COALESCE(p_group_by, '{}');
    v_ranks    TEXT[] := ARRAY['day', 'week', 'month'];
    v_k        INT;
    v_leaves   JSONB  := '[]';
    v_leaf     JSONB;
    v_msql     TEXT[] := '{}';
    v_sub      TEXT;
    v_t        TEXT;
    v_use_time BOOLEAN;
    v_bkeys    JSONB  := '[]';
    v_branch   JSONB;
    v_branches TEXT[] := '{}';
    v_groupby  TEXT;
    v_sql      TEXT;
    i          INT;
BEGIN
    IF p_metrics IS NULL OR cardinality(p_metrics) = 0 THEN
        RAISE EXCEPTION 'informe ao menos uma métrica' USING HINT = 'Veja conduit.semantic_metrics.';
    END IF;
    IF v_grain NOT IN ('day', 'week', 'month') THEN
        RAISE EXCEPTION 'grain "%" inválido', p_grain USING HINT = 'Use day, week ou month.';
    END IF;
    IF (SELECT count(DISTINCT x) FROM unnest(p_metrics || v_group) x) < cardinality(p_metrics) + cardinality(v_group)
       OR array_position(p_metrics || v_group, NULL) IS NOT NULL THEN
        RAISE EXCEPTION 'nomes nulos ou repetidos em metrics e group_by (cada um vira uma coluna)';
    END IF;
    IF p_fill_gaps AND NOT 'metric_time' = ANY (v_group) THEN
        RAISE EXCEPTION 'fill_gaps exige metric_time em group_by';
    END IF;
    v_k := cardinality(v_group);
    v_use_time := 'metric_time' = ANY (v_group) OR COALESCE(p_where ~* '\mmetric_time\M', FALSE);

    FOR i IN 1 .. cardinality(p_metrics) LOOP
        SELECT x.p_leaves, x.p_sql INTO v_leaves, v_sub
        FROM dag_semantic.fn_metric_expand(p_cat, p_metrics[i], NULL, '{}', v_leaves) x;
        v_msql := v_msql || v_sub;
    END LOOP;

    -- O ramo de cada folha
    FOR i IN 0 .. jsonb_array_length(v_leaves) - 1 LOOP
        v_leaf := v_leaves->i;
        IF (v_leaf ? 'offset' OR v_leaf ? 'cum') AND NOT 'metric_time' = ANY (v_group) THEN
            RAISE EXCEPTION 'métrica "%": % exige metric_time em group_by', v_leaf->>'top',
                CASE WHEN v_leaf ? 'cum' THEN 'cumulative' ELSE 'offset_window' END;
        END IF;
        IF v_leaf->'cum' ? 'grain_to_date'
           AND array_position(v_ranks, v_leaf->'cum'->>'grain_to_date') < array_position(v_ranks, v_grain) THEN
            RAISE EXCEPTION 'métrica "%": grain_to_date % é mais fino que o grão da consulta (%)',
                v_leaf->>'top', v_leaf->'cum'->>'grain_to_date', v_grain;
        END IF;
        v_t := '';
        IF v_use_time THEN
            v_t := p_cat#>>ARRAY['models', v_leaf->>'model', 'measures', v_leaf->>'measure', 'agg_time_dimension'];
            IF v_t IS NULL THEN
                RAISE EXCEPTION 'medida "%" não tem dimensão de tempo de agregação: metric_time indisponível para a métrica "%"',
                    v_leaf->>'measure', v_leaf->>'top';
            END IF;
        END IF;
        v_bkeys := v_bkeys || jsonb_build_array(jsonb_strip_nulls(jsonb_build_object(
            'model', v_leaf->>'model', 'time', v_t, 'offset', v_leaf->'offset', 'cum', v_leaf->'cum')));
    END LOOP;

    FOR v_branch IN SELECT DISTINCT b FROM jsonb_array_elements(v_bkeys) b ORDER BY 1 LOOP
        v_branches := v_branches || dag_semantic.fn_sem_branch_sql(p_cat, v_branch, v_leaves, v_bkeys, v_group, p_where, v_grain);
    END LOOP;

    v_groupby := (SELECT string_agg(g::TEXT, ', ') FROM generate_series(1, v_k) g);
    IF cardinality(v_branches) = 1 THEN
        v_sql := v_branches[1];
    ELSE
        v_sql := format(E'SELECT %s\nFROM (\n%s\n) u%s',
            (SELECT string_agg(c, ', ' ORDER BY o) FROM (
                 SELECT format('%I', g) AS c, n AS o FROM unnest(v_group) WITH ORDINALITY x(g, n)
                 UNION ALL
                 SELECT format('max(%1$I) AS %1$I', l->>'col'), v_k + n FROM jsonb_array_elements(v_leaves) WITH ORDINALITY y(l, n)) z),
            array_to_string(v_branches, E'\nUNION ALL\n'), COALESCE(E'\nGROUP BY ' || v_groupby, ''));
    END IF;
    v_sql := format(E'SELECT %s\nFROM (\n%s\n) q',
        (SELECT string_agg(c, ', ' ORDER BY o) FROM (
             SELECT format('%I', g) AS c, n AS o FROM unnest(v_group) WITH ORDINALITY x(g, n)
             UNION ALL
             SELECT format('%s AS %I', s, p_metrics[n]), v_k + n FROM unnest(v_msql) WITH ORDINALITY y(s, n)) z),
        v_sql);

    IF p_fill_gaps THEN
        -- Períodos do time spine entre o primeiro e o último com dados (mais os com dados
        -- fora do spine), cruzados com as combinações das demais chaves que aparecem
        v_sql := format(E'WITH q AS (\n%s\n),\nperiods AS (\n'
                        || E'    SELECT sp.%I AS metric_time FROM dag_semantic.time_spine sp\n'
                        || E'    WHERE sp.date_day BETWEEN (SELECT min(metric_time) FROM q) AND (SELECT max(metric_time) FROM q)\n'
                        || E'    UNION\n    SELECT metric_time FROM q\n)%s\nSELECT %s\nFROM periods p%s\nLEFT JOIN q ON %s',
            v_sql, 'date_' || v_grain,
            CASE WHEN v_k > 1 THEN format(E',\ncombos AS (SELECT DISTINCT %s FROM q)',
                (SELECT string_agg(format('%I', g), ', ') FROM unnest(v_group) g WHERE g <> 'metric_time')) ELSE '' END,
            (SELECT string_agg(c, ', ' ORDER BY o) FROM (
                 SELECT CASE WHEN g = 'metric_time' THEN 'p.metric_time' ELSE format('c.%I', g) END AS c, n AS o
                 FROM unnest(v_group) WITH ORDINALITY x(g, n)
                 UNION ALL
                 SELECT format('q.%I', m), v_k + n FROM unnest(p_metrics) WITH ORDINALITY y(m, n)) z),
            CASE WHEN v_k > 1 THEN E'\nCROSS JOIN combos c' ELSE '' END,
            (SELECT string_agg(CASE WHEN g = 'metric_time' THEN 'q.metric_time IS NOT DISTINCT FROM p.metric_time'
                                    ELSE format('q.%1$I IS NOT DISTINCT FROM c.%1$I', g) END, ' AND ')
             FROM unnest(v_group) g));
    END IF;
    RETURN v_sql || COALESCE(E'\nORDER BY ' || v_groupby, '');
END;
$$;

-- O SQL de uma consulta de métricas sobre os modelos e métricas ativos
CREATE OR REPLACE FUNCTION dag_semantic.fn_metrics_sql(
    p_metrics TEXT[], p_group_by TEXT[], p_where TEXT, p_grain TEXT, p_fill_gaps BOOLEAN)
RETURNS TEXT LANGUAGE plpgsql STABLE AS $$
BEGIN
    RETURN dag_semantic.fn_metrics_sql_cat(dag_semantic.fn_sem_catalog(), p_metrics, p_group_by, p_where, p_grain, p_fill_gaps);
END;
$$;

-- ------------------------------------------------------------------------------
-- API pública
-- ------------------------------------------------------------------------------
CREATE OR REPLACE FUNCTION conduit.semantic_model(
    name               TEXT,
    source             TEXT,
    entities           JSONB DEFAULT NULL,
    dimensions         JSONB DEFAULT NULL,
    measures           JSONB DEFAULT NULL,
    agg_time_dimension TEXT  DEFAULT NULL,
    description        TEXT  DEFAULT NULL
) RETURNS JSONB LANGUAGE sql IMMUTABLE AS $$
    SELECT dag_engine.fn_manifest_object(ARRAY[
        jsonb_build_array('kind', 'semantic_model'),
        jsonb_build_array('name', semantic_model.name),
        jsonb_build_array('source', semantic_model.source),
        jsonb_build_array('description', semantic_model.description),
        jsonb_build_array('entities', semantic_model.entities),
        jsonb_build_array('dimensions', semantic_model.dimensions),
        jsonb_build_array('measures', semantic_model.measures),
        jsonb_build_array('agg_time_dimension', semantic_model.agg_time_dimension)]);
$$;

-- expr, metrics, window e grain_to_date (#96) entraram no fim: a assinatura antiga sai
DROP FUNCTION IF EXISTS conduit.metric(TEXT, TEXT, TEXT, TEXT, TEXT, TEXT, TEXT, TEXT);
CREATE OR REPLACE FUNCTION conduit.metric(
    name          TEXT,
    type          TEXT  DEFAULT 'simple',
    measure       TEXT  DEFAULT NULL,
    numerator     TEXT  DEFAULT NULL,
    denominator   TEXT  DEFAULT NULL,
    filter        TEXT  DEFAULT NULL,
    description   TEXT  DEFAULT NULL,
    label         TEXT  DEFAULT NULL,
    expr          TEXT  DEFAULT NULL,
    metrics       JSONB DEFAULT NULL,
    "window"      TEXT  DEFAULT NULL,
    grain_to_date TEXT  DEFAULT NULL
) RETURNS JSONB LANGUAGE sql IMMUTABLE AS $$
    SELECT dag_engine.fn_manifest_object(ARRAY[
        jsonb_build_array('kind', 'metric'),
        jsonb_build_array('name', metric.name),
        jsonb_build_array('type', metric.type),
        jsonb_build_array('measure', metric.measure),
        jsonb_build_array('numerator', metric.numerator),
        jsonb_build_array('denominator', metric.denominator),
        jsonb_build_array('filter', metric.filter),
        jsonb_build_array('description', metric.description),
        jsonb_build_array('label', metric.label),
        jsonb_build_array('expr', metric.expr),
        jsonb_build_array('metrics', metric.metrics),
        jsonb_build_array('window', metric."window"),
        jsonb_build_array('grain_to_date', metric.grain_to_date)]);
$$;

CREATE OR REPLACE PROCEDURE conduit.deploy_semantic(spec JSONB, summary TEXT DEFAULT NULL)
LANGUAGE plpgsql AS $$
BEGIN
    PERFORM dag_engine.fn_assert_primary('conduit.deploy_semantic');
    PERFORM dag_engine.fn_assert_control_node('conduit.deploy_semantic');
    PERFORM dag_semantic.fn_assert_user_semantic(spec);
    PERFORM dag_semantic.fn_deploy_semantic(spec, summary, TRUE);
END;
$$;

-- Dry-run: faz o deploy numa subtransação e a desfaz; devolve o que o deploy faria
CREATE OR REPLACE FUNCTION conduit.validate_semantic(spec JSONB)
RETURNS TABLE (kind TEXT, name TEXT, bump TEXT, current_version TEXT, suggested_version TEXT, diff_summary TEXT)
LANGUAGE plpgsql AS $$
DECLARE
    v_rows JSONB;
BEGIN
    PERFORM dag_engine.fn_assert_primary('conduit.validate_semantic');
    PERFORM dag_semantic.fn_assert_user_semantic(spec);
    BEGIN
        SELECT jsonb_agg(to_jsonb(d)) INTO v_rows FROM dag_semantic.fn_deploy_semantic(spec, NULL, FALSE) d;
        RAISE EXCEPTION USING ERRCODE = 'SMDRY';
    EXCEPTION WHEN SQLSTATE 'SMDRY' THEN
        NULL;   -- desfeito; v_rows fica
    END;
    RETURN QUERY
    SELECT r->>'kind', r->>'name', r->>'bump', r->>'current_version', r->>'suggested_version', r->>'diff_summary'
    FROM jsonb_array_elements(v_rows) r;
END;
$$;

CREATE OR REPLACE FUNCTION conduit.diff_semantic(from_version_id INT, to_version_id INT)
RETURNS TABLE (bump TEXT, change TEXT, item TEXT, detail TEXT)
LANGUAGE plpgsql STABLE AS $$
DECLARE
    v_a dag_semantic.semantic_versions;
    v_b dag_semantic.semantic_versions;
BEGIN
    SELECT * INTO v_a FROM dag_semantic.semantic_versions v WHERE v.version_id = from_version_id;
    SELECT * INTO v_b FROM dag_semantic.semantic_versions v WHERE v.version_id = to_version_id;
    IF v_a.version_id IS NULL OR v_b.version_id IS NULL THEN
        RAISE EXCEPTION 'versão semântica % não encontrada', CASE WHEN v_a.version_id IS NULL THEN from_version_id ELSE to_version_id END;
    END IF;
    IF v_a.kind <> v_b.kind THEN
        RAISE EXCEPTION 'as versões % e % são de tipos diferentes (% e %)', from_version_id, to_version_id, v_a.kind, v_b.kind;
    END IF;
    RETURN QUERY SELECT * FROM dag_semantic.fn_semantic_changes(v_a.spec, v_b.spec);
END;
$$;

CREATE OR REPLACE FUNCTION conduit.explain_metrics(
    metrics TEXT[], group_by TEXT[] DEFAULT NULL, "where" TEXT DEFAULT NULL,
    grain TEXT DEFAULT 'day', fill_gaps BOOLEAN DEFAULT FALSE)
RETURNS TEXT LANGUAGE plpgsql STABLE AS $$
BEGIN
    -- Consulta salva materializada que coincide (engine/17): o SQL que a lê, com o motivo
    RETURN COALESCE(dag_semantic.fn_materialized_sql($1, $2, $3, $4, $5, TRUE),
                    dag_semantic.fn_metrics_sql($1, $2, $3, $4, $5));
END;
$$;

CREATE OR REPLACE FUNCTION conduit.metrics(
    metrics TEXT[], group_by TEXT[] DEFAULT NULL, "where" TEXT DEFAULT NULL,
    grain TEXT DEFAULT 'day', fill_gaps BOOLEAN DEFAULT FALSE)
RETURNS JSONB LANGUAGE plpgsql STABLE AS $$
DECLARE
    v_out JSONB;
BEGIN
    EXECUTE format('SELECT COALESCE(jsonb_agg(to_jsonb(q)%s), ''[]'') FROM (%s) q',
                   COALESCE(' ORDER BY ' || (SELECT string_agg(format('q.%I', g), ', ' ORDER BY n)
                                             FROM unnest($2) WITH ORDINALITY x(g, n)), ''),
                   COALESCE(dag_semantic.fn_materialized_sql($1, $2, $3, $4, $5, FALSE),   -- engine/17
                            dag_semantic.fn_metrics_sql($1, $2, $3, $4, $5)))
    INTO v_out;
    RETURN v_out;
END;
$$;

CREATE OR REPLACE FUNCTION conduit.metrics_rows(
    metrics TEXT[], group_by TEXT[] DEFAULT NULL, "where" TEXT DEFAULT NULL,
    grain TEXT DEFAULT 'day', fill_gaps BOOLEAN DEFAULT FALSE)
RETURNS SETOF RECORD LANGUAGE plpgsql STABLE AS $$
BEGIN
    RETURN QUERY EXECUTE COALESCE(dag_semantic.fn_materialized_sql($1, $2, $3, $4, $5, FALSE),   -- engine/17
                                  dag_semantic.fn_metrics_sql($1, $2, $3, $4, $5));
END;
$$;

CREATE OR REPLACE VIEW conduit.semantic_versions AS
SELECT v.kind, v.name, v.version_id, v.version_tag AS version, v.is_active, v.deployed_at, v.deployed_by,
       v.change_summary, v.parent_version AS parent_version_id,
       (SELECT p.version_tag FROM dag_semantic.semantic_versions p WHERE p.version_id = v.parent_version) AS parent_version,
       v.spec
FROM dag_semantic.semantic_versions v;

CREATE OR REPLACE VIEW conduit.semantic_models AS
SELECT v.name, v.version_tag AS version, v.spec->>'source' AS source, v.spec->>'description' AS description,
       v.spec->'entities' AS entities, v.spec->'dimensions' AS dimensions, v.spec->'measures' AS measures,
       v.deployed_at, v.version_id
FROM dag_semantic.semantic_versions v
WHERE v.kind = 'semantic_model' AND v.is_active;

CREATE OR REPLACE VIEW conduit.semantic_metrics AS
SELECT v.name, v.spec->>'type' AS type,
       dag_semantic.fn_measure_model(COALESCE(v.spec->>'measure', v.spec->>'numerator')) AS model,
       v.version_tag AS version, v.spec->>'measure' AS measure, v.spec->>'numerator' AS numerator,
       v.spec->>'denominator' AS denominator, v.spec->>'filter' AS filter,
       v.spec->>'description' AS description, v.spec->>'label' AS label, v.deployed_at, v.version_id,
       v.spec
FROM dag_semantic.semantic_versions v
WHERE v.kind = 'metric' AND v.is_active;

COMMENT ON FUNCTION conduit.semantic_model(TEXT, TEXT, JSONB, JSONB, JSONB, TEXT, TEXT) IS
    'Camada semântica: monta a definição de um modelo semântico (tabela/view, entidades, dimensões, medidas) para conduit.deploy_semantic.';
COMMENT ON FUNCTION conduit.metric(TEXT, TEXT, TEXT, TEXT, TEXT, TEXT, TEXT, TEXT, TEXT, JSONB, TEXT, TEXT) IS
    'Camada semântica: monta a definição de uma métrica simple (measure, filter), ratio (numerator ÷ denominator), derived (expr sobre metrics, com offset_window) ou cumulative (measure com window, grain_to_date ou desde o início) para conduit.deploy_semantic.';
COMMENT ON PROCEDURE conduit.deploy_semantic(JSONB, TEXT) IS
    'Camada semântica: valida e publica modelos e métricas (um ou um array), cada um com semver próprio inferido do diff; independente do deploy de DAG.';
COMMENT ON FUNCTION conduit.validate_semantic(JSONB) IS
    'Camada semântica: simula conduit.deploy_semantic sem gravar; devolve o bump e a versão de cada definição.';
COMMENT ON FUNCTION conduit.diff_semantic(INT, INT) IS
    'Camada semântica: diferenças entre duas versões de um modelo ou de uma métrica, com o bump de cada uma.';
COMMENT ON FUNCTION conduit.explain_metrics(TEXT[], TEXT[], TEXT, TEXT, BOOLEAN) IS
    'Camada semântica: o SQL que conduit.metrics e conduit.metrics_rows executam para a consulta.';
COMMENT ON FUNCTION conduit.metrics(TEXT[], TEXT[], TEXT, TEXT, BOOLEAN) IS
    'Camada semântica: métricas × group_by (dimensões e entidades do modelo ou de modelos ligados por entidades, metric_time) × where restrito × grão (day/week/month), como JSONB (array de objetos).';
COMMENT ON FUNCTION conduit.metrics_rows(TEXT[], TEXT[], TEXT, TEXT, BOOLEAN) IS
    'Camada semântica: conduit.metrics em linhas (SETOF record: declare as colunas, group_by e depois métricas).';
COMMENT ON VIEW conduit.semantic_versions IS
    'Camada semântica: histórico de versões de modelos e métricas, com a definição normalizada e o resumo da mudança.';
COMMENT ON VIEW conduit.semantic_models IS
    'Camada semântica: modelos semânticos ativos.';
COMMENT ON VIEW conduit.semantic_metrics IS
    'Camada semântica: métricas ativas, com o modelo de cada uma (NULL nas derived) e a definição normalizada.';
