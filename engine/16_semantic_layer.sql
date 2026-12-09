-- ==============================================================================
-- pg_conduit engine — 16_semantic_layer
-- ==============================================================================
-- Camada semântica declarativa, fase 1 (#95, parte da #71), nos moldes do MetricFlow:
--   modelo semântico  liga uma tabela/view a entidades (primary/foreign/unique),
--                     dimensões (categorical/time, com grão mínimo) e medidas
--                     (sum, count, count_distinct, avg, min, max, percentile, sum_boolean),
--                     cada medida com a sua dimensão de tempo de agregação;
--   métrica           simple (uma medida, filtro opcional) ou ratio (numerador ÷ denominador);
--   time spine        dag_semantic.time_spine, um dia por linha, com semana e mês;
--   consulta          conduit.metrics (JSONB), conduit.metrics_rows (linhas) e
--                     conduit.explain_metrics (o SQL gerado), sobre um único modelo.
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
--   - "where" da consulta e "filter" da métrica vêm de quem consulta e NÃO são SQL: um
--     formato restrito (fn_where_sql) só com nomes do modelo, operadores de uma lista e
--     literais, regerado com %L. Nada do texto do usuário chega ao SQL sem passar por ele.
--
-- Fases seguintes (#96–#98): derived/cumulative, joins por entidades (as entidades
-- primary já são únicas no motor e nos dados), consultas salvas materializadas (kind
-- saved_query em semantic_versions, engine/17) e a telemetria do motor declarada aqui.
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
        IF v_agg IS NULL OR v_agg NOT IN ('sum', 'count', 'count_distinct', 'avg', 'min', 'max', 'percentile', 'sum_boolean') THEN
            RAISE EXCEPTION '%: medida "%": agg "%" inválido', p_label, v_k, COALESCE(v_agg, 'null')
                USING HINT = 'Use sum, count, count_distinct, avg, min, max, percentile ou sum_boolean.';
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

CREATE OR REPLACE FUNCTION dag_semantic.fn_normalize_metric(p_spec JSONB, p_label TEXT)
RETURNS JSONB LANGUAGE plpgsql IMMUTABLE AS $$
DECLARE
    v_bad  TEXT;
    v_type TEXT := COALESCE(p_spec->>'type', 'simple');
BEGIN
    SELECT string_agg(k, ', ') INTO v_bad FROM jsonb_object_keys(p_spec) k
    WHERE k NOT IN ('kind', 'name', 'type', 'measure', 'numerator', 'denominator', 'filter', 'description', 'label');
    IF v_bad IS NOT NULL THEN
        RAISE EXCEPTION '%: chave(s) desconhecida(s): %', p_label, v_bad;
    END IF;
    IF v_type IN ('derived', 'cumulative', 'conversion') THEN
        RAISE EXCEPTION '%: type "%" ainda não suportado', p_label, v_type
            USING HINT = 'Nesta fase: simple e ratio (derived e cumulative vêm na #96).';
    ELSIF v_type NOT IN ('simple', 'ratio') THEN
        RAISE EXCEPTION '%: type "%" inválido', p_label, v_type USING HINT = 'Use simple ou ratio.';
    END IF;
    IF v_type = 'simple' AND (p_spec->>'measure' IS NULL OR p_spec ? 'numerator' OR p_spec ? 'denominator') THEN
        RAISE EXCEPTION '%: simple exige measure (numerator e denominator são de ratio)', p_label;
    END IF;
    IF v_type = 'ratio' AND (p_spec->>'numerator' IS NULL OR p_spec->>'denominator' IS NULL OR p_spec ? 'measure') THEN
        RAISE EXCEPTION '%: ratio exige numerator e denominator (e não measure)', p_label;
    END IF;
    RETURN jsonb_strip_nulls(jsonb_build_object(
        'kind', 'metric', 'name', p_spec->>'name', 'type', v_type,
        'measure', p_spec->>'measure', 'numerator', p_spec->>'numerator', 'denominator', p_spec->>'denominator',
        'filter', NULLIF(btrim(p_spec->>'filter'), ''),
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

-- where/filter → SQL. p_names: nome → expressão SQL (fn_sem_names). NULL se vazio.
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

-- Nomes do modelo aceitos em where/filter: entidades, dimensões e, com uma dimensão de
-- tempo de agregação, metric_time (o valor da dimensão, sem truncar)
CREATE OR REPLACE FUNCTION dag_semantic.fn_sem_names(p_model JSONB, p_time_dim TEXT)
RETURNS JSONB LANGUAGE plpgsql IMMUTABLE AS $$
DECLARE
    v JSONB;
BEGIN
    SELECT COALESCE(jsonb_object_agg(e.key, dag_semantic.fn_sem_sql(e.value->>'expr')), '{}') INTO v
    FROM (SELECT * FROM jsonb_each(p_model->'entities') UNION ALL SELECT * FROM jsonb_each(p_model->'dimensions')) e;
    IF p_time_dim IS NOT NULL THEN
        v := v || jsonb_build_object('metric_time', dag_semantic.fn_sem_sql(p_model#>>ARRAY['dimensions', p_time_dim, 'expr']));
    END IF;
    RETURN v;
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

-- Métrica: as medidas existem, num modelo só, com o mesmo tempo de agregação (ratio),
-- e o filter usa nomes do modelo. p_model: o modelo a usar (redeploy dele); NULL = o
-- ativo que tem a medida. Devolve o nome do modelo.
CREATE OR REPLACE FUNCTION dag_semantic.fn_validate_metric(p_metric JSONB, p_model JSONB DEFAULT NULL)
RETURNS TEXT LANGUAGE plpgsql STABLE AS $$
DECLARE
    v_lbl    TEXT := format('métrica "%s"', p_metric->>'name');
    v_m      TEXT;
    v_model  TEXT;
    v_first  TEXT;
    v_spec   JSONB := p_model;
    v_times  TEXT[];
BEGIN
    FOREACH v_m IN ARRAY ARRAY(SELECT x FROM unnest(ARRAY[p_metric->>'measure', p_metric->>'numerator', p_metric->>'denominator']) x
                               WHERE x IS NOT NULL) LOOP
        IF p_model IS NOT NULL THEN
            IF NOT p_model->'measures' ? v_m THEN
                RAISE EXCEPTION 'modelo "%": medida "%" é usada pela métrica "%"', p_model->>'name', v_m, p_metric->>'name'
                    USING HINT = 'Altere a métrica antes de remover a medida.';
            END IF;
            v_model := p_model->>'name';
        ELSE
            v_model := dag_semantic.fn_measure_model(v_m);
            IF v_model IS NULL THEN
                RAISE EXCEPTION '%: medida "%" não existe', v_lbl, v_m
                    USING HINT = 'Publique antes o modelo semântico com a medida (conduit.deploy_semantic).';
            END IF;
        END IF;
        IF v_first IS NULL THEN
            v_first := v_model;
        ELSIF v_model <> v_first THEN
            RAISE EXCEPTION '%: numerator e denominator devem ser do mesmo modelo (% e %)', v_lbl, v_first, v_model
                USING HINT = 'Nesta fase cada métrica usa um modelo; joins entre modelos vêm na #96.';
        END IF;
    END LOOP;
    IF v_spec IS NULL THEN
        SELECT v.spec INTO v_spec FROM dag_semantic.semantic_versions v
        WHERE v.kind = 'semantic_model' AND v.name = v_first AND v.is_active;
    END IF;
    v_times := ARRAY(SELECT DISTINCT COALESCE(v_spec#>>ARRAY['measures', x, 'agg_time_dimension'], '-')
                     FROM unnest(ARRAY[p_metric->>'numerator', p_metric->>'denominator']) x WHERE x IS NOT NULL);
    IF cardinality(v_times) > 1 THEN
        RAISE EXCEPTION '%: numerator e denominator com tempos de agregação diferentes (%)', v_lbl, array_to_string(v_times, ', ');
    END IF;
    IF p_metric->>'filter' IS NOT NULL THEN
        PERFORM dag_semantic.fn_where_sql(
            p_metric->>'filter',
            dag_semantic.fn_sem_names(v_spec, v_spec#>>ARRAY['measures', COALESCE(p_metric->>'measure', p_metric->>'numerator'), 'agg_time_dimension']),
            v_lbl || ': filter', v_first);
    END IF;
    RETURN v_first;
END;
$$;

-- Modelo: tabela, expressões e tipos; entidades primary/unique unívocas nos dados e
-- primary em um modelo só; medidas com nome único entre modelos; métricas ativas que
-- usam o modelo continuam válidas com a definição nova.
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
    v_old    JSONB;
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
        IF r.what = 'medida' AND r.value->>'agg' IN ('sum', 'avg', 'percentile') AND v_cat <> 'N' THEN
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

    -- Métricas ativas sobre a versão ativa deste modelo
    SELECT v.spec INTO v_old FROM dag_semantic.semantic_versions v
    WHERE v.kind = 'semantic_model' AND v.name = p_spec->>'name' AND v.is_active;
    FOR r IN
        SELECT v.spec FROM dag_semantic.semantic_versions v
        WHERE v.kind = 'metric' AND v.is_active
          AND EXISTS (SELECT 1 FROM unnest(ARRAY[v.spec->>'measure', v.spec->>'numerator', v.spec->>'denominator']) x
                      WHERE v_old->'measures' ? x)
        ORDER BY v.name
    LOOP
        PERFORM dag_semantic.fn_validate_metric(r.spec, p_spec);
    END LOOP;
END;
$$;

-- ------------------------------------------------------------------------------
-- Versionamento: diff entre definições normalizadas e o bump que ele pede
-- ------------------------------------------------------------------------------
--   MAJOR  item removido; type de entidade/dimensão/métrica; source; grão mais grosso
--   MINOR  item novo; expr, agg, p, agg_time_dimension, grão mais fino; medida/filtro da métrica
--   PATCH  description, label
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
                    -- consulta salva (engine/17): métricas, chaves e grão mudam o formato do resultado
                    WHEN t.k IN ('type', 'source', 'metrics', 'group_by', 'grain') THEN 'MAJOR' ELSE 'MINOR' END AS b,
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

-- Publica cada definição (uma ou um array; modelos antes das métricas). Devolve o que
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
    r          RECORD;
BEGIN
    IF jsonb_typeof(p_spec) = 'array' THEN
        -- Modelos, depois métricas, depois consultas salvas: cada uma valida contra as já ativas
        v_items := ARRAY(SELECT e FROM jsonb_array_elements(p_spec) WITH ORDINALITY x(e, i)
                         ORDER BY CASE e->>'kind' WHEN 'semantic_model' THEN 0 WHEN 'metric' THEN 1 ELSE 2 END, i);
    ELSE
        v_items := ARRAY[p_spec];
    END IF;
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
            PERFORM dag_semantic.fn_validate_metric(v_spec);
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

        INSERT INTO dag_semantic.semantic_versions
            (kind, name, version_tag, spec, spec_hash, change_summary, parent_version)
        VALUES (v_kind, v_name, v_tag, v_spec, v_hash, COALESCE(p_summary, v_diff), v_cur_id)
        RETURNING semantic_versions.version_id INTO v_id;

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
    -- Consultas salvas ativas continuam válidas; as materializadas acompanham (engine/17)
    PERFORM dag_semantic.fn_saved_queries_after_deploy(p_notify);
END;
$$;

-- ------------------------------------------------------------------------------
-- Geração do SQL da consulta
-- ------------------------------------------------------------------------------
-- Agregação de uma medida, com o filtro da métrica. Numérica (::NUMERIC), exceto
-- min/max, que mantêm o tipo da expressão (ex.: a data do primeiro pedido).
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

-- Expressão de uma métrica (simple ou ratio)
CREATE OR REPLACE FUNCTION dag_semantic.fn_metric_sql(p_metric JSONB, p_model JSONB, p_names JSONB)
RETURNS TEXT LANGUAGE plpgsql IMMUTABLE AS $$
DECLARE
    v_filter TEXT;
BEGIN
    IF p_metric->>'filter' IS NOT NULL THEN
        v_filter := dag_semantic.fn_where_sql(p_metric->>'filter', p_names,
                                              format('métrica "%s": filter', p_metric->>'name'), p_model->>'name');
    END IF;
    IF p_metric->>'type' = 'ratio' THEN
        RETURN format('%s / NULLIF(%s, 0)',
                      dag_semantic.fn_measure_sql(p_model, p_metric->>'numerator', v_filter, TRUE),
                      dag_semantic.fn_measure_sql(p_model, p_metric->>'denominator', v_filter, TRUE));
    END IF;
    RETURN dag_semantic.fn_measure_sql(p_model, p_metric->>'measure', v_filter, FALSE);
END;
$$;

-- Expressão de um item do group_by: metric_time (a dimensão de tempo de agregação no
-- grão da consulta), dimensão de tempo (idem), dimensão categórica ou entidade
CREATE OR REPLACE FUNCTION dag_semantic.fn_sem_group_sql(p_model JSONB, p_name TEXT, p_time_dim TEXT, p_grain TEXT)
RETURNS TEXT LANGUAGE plpgsql IMMUTABLE AS $$
DECLARE
    v_def   JSONB;
    v_ranks TEXT[] := ARRAY['day', 'week', 'month'];
BEGIN
    IF p_name = 'metric_time' THEN
        v_def := p_model->'dimensions'->p_time_dim;
    ELSIF p_model->'entities' ? p_name THEN
        RETURN dag_semantic.fn_sem_sql(p_model->'entities'->p_name->>'expr');
    ELSIF p_model->'dimensions' ? p_name THEN
        v_def := p_model->'dimensions'->p_name;
        IF v_def->>'type' = 'categorical' THEN
            RETURN dag_semantic.fn_sem_sql(v_def->>'expr');
        END IF;
    ELSE
        RAISE EXCEPTION 'group_by: "%" não é dimensão nem entidade do modelo "%"', p_name, p_model->>'name'
            USING HINT = format('Nomes aceitos: metric_time, %s.',
                                (SELECT string_agg(k, ', ' ORDER BY k)
                                 FROM (SELECT jsonb_object_keys(p_model->'entities') k
                                       UNION ALL SELECT jsonb_object_keys(p_model->'dimensions')) x));
    END IF;
    IF array_position(v_ranks, v_def->>'grain') > array_position(v_ranks, p_grain) THEN
        RAISE EXCEPTION 'dimensão "%" tem grão %; a consulta pede %',
            CASE WHEN p_name = 'metric_time' THEN p_time_dim ELSE p_name END, v_def->>'grain', p_grain
            USING HINT = format('Use grain => %L ou mais grosso.', v_def->>'grain');
    END IF;
    RETURN format('date_trunc(%L, %s)::DATE', p_grain, dag_semantic.fn_sem_sql(v_def->>'expr'));
END;
$$;

-- O SQL de uma consulta de métricas. Colunas: os itens do group_by, na ordem, e depois as
-- métricas. Medidas com tempos de agregação diferentes e metric_time em uso viram um
-- SELECT por tempo, unidos (UNION ALL) e reagrupados pelas chaves.
CREATE OR REPLACE FUNCTION dag_semantic.fn_metrics_sql(
    p_metrics TEXT[], p_group_by TEXT[], p_where TEXT, p_grain TEXT, p_fill_gaps BOOLEAN)
RETURNS TEXT LANGUAGE plpgsql STABLE AS $$
DECLARE
    v_grain    TEXT   := lower(COALESCE(p_grain, 'day'));
    v_group    TEXT[] := COALESCE(p_group_by, '{}');
    v_k        INT;
    v_specs    JSONB[] := '{}';
    v_models   TEXT[]  := '{}';
    v_times    TEXT[]  := '{}';   -- tempo de agregação de cada métrica ('' = sem partição)
    v_spec     JSONB;
    v_mspec    JSONB;
    v_model    TEXT;
    v_rel      REGCLASS;
    v_use_time BOOLEAN;
    v_m        TEXT;
    v_t        TEXT;
    v_mt       TEXT[];
    v_part     TEXT;
    v_names    JSONB;
    v_cols     TEXT[];
    v_where    TEXT;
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
    v_k := cardinality(v_group);

    FOREACH v_m IN ARRAY p_metrics LOOP
        v_spec := NULL;
        SELECT v.spec INTO v_spec FROM dag_semantic.semantic_versions v
        WHERE v.kind = 'metric' AND v.name = v_m AND v.is_active;
        IF v_spec IS NULL THEN
            RAISE EXCEPTION 'métrica "%" não existe', v_m USING HINT = 'Veja conduit.semantic_metrics.';
        END IF;
        v_model := dag_semantic.fn_measure_model(COALESCE(v_spec->>'measure', v_spec->>'numerator'));
        IF v_model IS NULL THEN
            RAISE EXCEPTION 'métrica "%": nenhum modelo ativo tem a medida %', v_m, COALESCE(v_spec->>'measure', v_spec->>'numerator');
        END IF;
        v_specs := v_specs || v_spec;
        IF NOT v_model = ANY (v_models) THEN v_models := v_models || v_model; END IF;
    END LOOP;
    IF cardinality(v_models) > 1 THEN
        RAISE EXCEPTION 'métricas de mais de um modelo (%): nesta fase cada consulta usa um único modelo',
            array_to_string(v_models, ', ')
            USING HINT = 'Consulte cada modelo separadamente; joins entre modelos vêm na #96.';
    END IF;
    v_model := v_models[1];
    SELECT v.spec INTO v_mspec FROM dag_semantic.semantic_versions v
    WHERE v.kind = 'semantic_model' AND v.name = v_model AND v.is_active;
    v_rel := dag_semantic.fn_sem_relation(v_mspec);

    IF p_fill_gaps AND NOT 'metric_time' = ANY (v_group) THEN
        RAISE EXCEPTION 'fill_gaps exige metric_time em group_by';
    END IF;
    v_use_time := 'metric_time' = ANY (v_group) OR COALESCE(p_where ~* '\mmetric_time\M', FALSE);

    -- Tempo de agregação de cada métrica (com metric_time em uso)
    FOR i IN 1 .. cardinality(p_metrics) LOOP
        v_spec := v_specs[i];
        v_mt := ARRAY(SELECT x FROM unnest(ARRAY[v_spec->>'measure', v_spec->>'numerator', v_spec->>'denominator']) x
                      WHERE x IS NOT NULL);
        v_t := '';
        IF v_use_time THEN
            FOREACH v_m IN ARRAY v_mt LOOP
                IF v_mspec#>>ARRAY['measures', v_m, 'agg_time_dimension'] IS NULL THEN
                    RAISE EXCEPTION 'medida "%" não tem dimensão de tempo de agregação: metric_time indisponível para a métrica "%"',
                        v_m, p_metrics[i];
                END IF;
            END LOOP;
            v_t := v_mspec#>>ARRAY['measures', v_mt[1], 'agg_time_dimension'];
            IF cardinality(v_mt) = 2 AND v_t IS DISTINCT FROM v_mspec#>>ARRAY['measures', v_mt[2], 'agg_time_dimension'] THEN
                RAISE EXCEPTION 'métrica "%": numerator e denominator com tempos de agregação diferentes', p_metrics[i];
            END IF;
        END IF;
        v_times := v_times || v_t;
    END LOOP;

    v_groupby := (SELECT string_agg(g::TEXT, ', ') FROM generate_series(1, v_k) g);
    FOR v_part IN SELECT DISTINCT t FROM unnest(v_times) t ORDER BY t LOOP
        v_names := dag_semantic.fn_sem_names(v_mspec, NULLIF(v_part, ''));
        v_cols := '{}';
        FOR i IN 1 .. v_k LOOP
            v_cols := v_cols || format('%s AS %I', dag_semantic.fn_sem_group_sql(v_mspec, v_group[i], NULLIF(v_part, ''), v_grain), v_group[i]);
        END LOOP;
        FOR i IN 1 .. cardinality(p_metrics) LOOP
            v_cols := v_cols || format('%s AS %I',
                CASE WHEN v_times[i] = v_part THEN dag_semantic.fn_metric_sql(v_specs[i], v_mspec, v_names) ELSE 'NULL' END,
                p_metrics[i]);
        END LOOP;
        v_where := NULL;
        IF NULLIF(btrim(p_where), '') IS NOT NULL THEN
            v_where := dag_semantic.fn_where_sql(p_where, v_names, 'where', v_model);
        END IF;
        v_branches := v_branches || format(E'SELECT %s\nFROM %s%s%s',
            array_to_string(v_cols, E',\n       '), v_rel,
            COALESCE(E'\nWHERE ' || v_where, ''), COALESCE(E'\nGROUP BY ' || v_groupby, ''));
    END LOOP;

    IF cardinality(v_branches) = 1 THEN
        v_sql := v_branches[1];
    ELSE
        v_sql := format(E'SELECT %s\nFROM (\n%s\n) u%s',
            (SELECT string_agg(c, ', ' ORDER BY o) FROM (
                 SELECT format('%I', g) AS c, n AS o FROM unnest(v_group) WITH ORDINALITY x(g, n)
                 UNION ALL
                 SELECT format('max(%I) AS %I', m, m), v_k + n FROM unnest(p_metrics) WITH ORDINALITY y(m, n)) z),
            array_to_string(v_branches, E'\nUNION ALL\n'), COALESCE(E'\nGROUP BY ' || v_groupby, ''));
    END IF;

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

CREATE OR REPLACE FUNCTION conduit.metric(
    name        TEXT,
    type        TEXT DEFAULT 'simple',
    measure     TEXT DEFAULT NULL,
    numerator   TEXT DEFAULT NULL,
    denominator TEXT DEFAULT NULL,
    filter      TEXT DEFAULT NULL,
    description TEXT DEFAULT NULL,
    label       TEXT DEFAULT NULL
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
        jsonb_build_array('label', metric.label)]);
$$;

CREATE OR REPLACE PROCEDURE conduit.deploy_semantic(spec JSONB, summary TEXT DEFAULT NULL)
LANGUAGE plpgsql AS $$
BEGIN
    PERFORM dag_engine.fn_assert_primary('conduit.deploy_semantic');
    PERFORM dag_engine.fn_assert_control_node('conduit.deploy_semantic');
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
       v.spec->>'description' AS description, v.spec->>'label' AS label, v.deployed_at, v.version_id
FROM dag_semantic.semantic_versions v
WHERE v.kind = 'metric' AND v.is_active;

COMMENT ON FUNCTION conduit.semantic_model(TEXT, TEXT, JSONB, JSONB, JSONB, TEXT, TEXT) IS
    'Camada semântica: monta a definição de um modelo semântico (tabela/view, entidades, dimensões, medidas) para conduit.deploy_semantic.';
COMMENT ON FUNCTION conduit.metric(TEXT, TEXT, TEXT, TEXT, TEXT, TEXT, TEXT, TEXT) IS
    'Camada semântica: monta a definição de uma métrica simple (measure, filter) ou ratio (numerator ÷ denominator) para conduit.deploy_semantic.';
COMMENT ON PROCEDURE conduit.deploy_semantic(JSONB, TEXT) IS
    'Camada semântica: valida e publica modelos e métricas (um ou um array), cada um com semver próprio inferido do diff; independente do deploy de DAG.';
COMMENT ON FUNCTION conduit.validate_semantic(JSONB) IS
    'Camada semântica: simula conduit.deploy_semantic sem gravar; devolve o bump e a versão de cada definição.';
COMMENT ON FUNCTION conduit.diff_semantic(INT, INT) IS
    'Camada semântica: diferenças entre duas versões de um modelo ou de uma métrica, com o bump de cada uma.';
COMMENT ON FUNCTION conduit.explain_metrics(TEXT[], TEXT[], TEXT, TEXT, BOOLEAN) IS
    'Camada semântica: o SQL que conduit.metrics e conduit.metrics_rows executam para a consulta.';
COMMENT ON FUNCTION conduit.metrics(TEXT[], TEXT[], TEXT, TEXT, BOOLEAN) IS
    'Camada semântica: métricas × group_by (dimensões, entidades, metric_time) × where restrito × grão (day/week/month), como JSONB (array de objetos).';
COMMENT ON FUNCTION conduit.metrics_rows(TEXT[], TEXT[], TEXT, TEXT, BOOLEAN) IS
    'Camada semântica: conduit.metrics em linhas (SETOF record: declare as colunas, group_by e depois métricas).';
COMMENT ON VIEW conduit.semantic_versions IS
    'Camada semântica: histórico de versões de modelos e métricas, com a definição normalizada e o resumo da mudança.';
COMMENT ON VIEW conduit.semantic_models IS
    'Camada semântica: modelos semânticos ativos.';
COMMENT ON VIEW conduit.semantic_metrics IS
    'Camada semântica: métricas ativas, com o modelo de cada uma.';
