-- ==============================================================================
-- pg_conduit engine — 17_semantic_saved_queries
-- ==============================================================================
-- Camada semântica, fase 3 (#97, parte da #71): consultas salvas e materialização.
--
--   consulta salva   conduit.saved_query(name, metrics, group_by, grain, where, fill_gaps,
--                    materialize): os parâmetros de conduit.metrics com nome, publicados
--                    por conduit.deploy_semantic como kind saved_query em
--                    dag_semantic.semantic_versions (mesmo deploy, semver e histórico dos
--                    modelos e métricas). O where gravado é o canônico (fn_where_canonical).
--   materialização   opt-in (materialize => true): o resultado vira a tabela Gold
--                    dag_medallion.gold_sq_<nome>, registrada em
--                    dag_semantic.saved_query_materializations, com a versão da consulta
--                    e o hash do SQL que a gerou.
--   refresh          proc_refresh_global_telemetry (engine/05) chama
--                    proc_refresh_materializations: depois de cada run não-BACKFILL e uma
--                    vez no fim do catchup. A tabela é recalculada inteira (o resultado de
--                    uma métrica não se decompõe por run em geral: count_distinct,
--                    percentile, ratio), por isso não há carga incremental por run. Uma
--                    falha não derruba a telemetria: fica em last_error, com WARNING.
--                    À mão: conduit.refresh_saved_query(name).
--   deploy           ao fim de todo deploy semântico (fn_saved_queries_after_deploy): as
--                    consultas salvas ativas precisam continuar compilando (um modelo não
--                    remove uma dimensão usada por uma delas; só as que dependem do que
--                    mudou são recompiladas, #128), e cada materialização cujo
--                    SQL ou versão mudou é refeita na mesma transação. Desligar materialize
--                    ou conduit.drop_saved_query apagam a tabela.
--   consulta         conduit.metrics / metrics_rows / explain_metrics desviam para a
--                    materialização (fn_materialized_sql) quando a consulta coincide com uma
--                    salva materializada: mesmas métricas e mesmo group_by (em qualquer
--                    ordem: as colunas e a ordenação seguem o pedido), mesmo grão, mesmo
--                    fill_gaps e mesmo where canônico. Nesta fase não há subconjunto nem
--                    reagregação (ex.: grão mais grosso a partir do diário). A materialização
--                    só é usada se o SQL que o compilador gera hoje para a consulta salva é o
--                    mesmo que a gerou (hash) e a versão é a ativa: o resultado é o calculado
--                    na hora no instante do último refresh. explain_metrics diz qual foi usada
--                    (comentário na primeira linha) ou por que não.
--
-- Segurança: o nome da consulta segue ^[a-z][a-z0-9_]*$ (fn_sem_check_name, até 55
-- caracteres, para caber em gold_sq_<nome>), e tabela e colunas entram no SQL com %I. O
-- conteúdo da tabela vem do SQL do compilador (engine/16), com where restrito.
-- ==============================================================================

-- Nova kind em semantic_versions
DO $$
BEGIN
    IF NOT EXISTS (SELECT 1 FROM pg_constraint
                   WHERE conrelid = 'dag_semantic.semantic_versions'::REGCLASS AND conname = 'semantic_versions_kind'
                     AND pg_get_constraintdef(oid) LIKE '%saved_query%') THEN
        ALTER TABLE dag_semantic.semantic_versions DROP CONSTRAINT IF EXISTS semantic_versions_kind;
        ALTER TABLE dag_semantic.semantic_versions ADD CONSTRAINT semantic_versions_kind
            CHECK (kind IN ('semantic_model', 'metric', 'saved_query'));
    END IF;
END $$;

-- Registro das materializações: uma linha por consulta salva com materialize => true
CREATE TABLE IF NOT EXISTS dag_semantic.saved_query_materializations (
    name          TEXT PRIMARY KEY,
    table_name    TEXT NOT NULL,          -- em dag_medallion: gold_sq_<name>
    version_id    INT,                    -- versão da consulta salva materializada (NULL: nunca)
    sql_hash      TEXT,                   -- md5 do SQL que gerou a tabela
    row_count     BIGINT,
    refreshed_at  TIMESTAMP,
    refresh_ms    NUMERIC,
    last_error    TEXT,                   -- erro do último refresh (NULL se passou)
    last_error_at TIMESTAMP,
    created_at    TIMESTAMP NOT NULL DEFAULT clock_timestamp()
);
COMMENT ON TABLE dag_semantic.saved_query_materializations IS
    'Consultas salvas materializadas (#97): a tabela Gold de cada uma, a versão e o hash do SQL que a geraram e o último refresh.';

-- ------------------------------------------------------------------------------
-- Normalização e validação
-- ------------------------------------------------------------------------------
-- where na forma canônica: os tokens do formato restrito (fn_where_tokens) separados por
-- um espaço, nomes e palavras em minúsculas, textos entre aspas. Escrever o mesmo filtro
-- de outro jeito dá o mesmo texto (versão e coincidência com a consulta salva).
CREATE OR REPLACE FUNCTION dag_semantic.fn_where_canonical(p_where TEXT, p_label TEXT)
RETURNS TEXT LANGUAGE plpgsql IMMUTABLE AS $$
BEGIN
    IF NULLIF(btrim(p_where), '') IS NULL THEN
        RETURN NULL;
    END IF;
    RETURN (SELECT string_agg(CASE WHEN t->>0 = 'str' THEN '''' || replace(t->>1, '''', '''''') || '''' ELSE t->>1 END,
                              ' ' ORDER BY n)
            FROM jsonb_array_elements(dag_semantic.fn_where_tokens(p_where, p_label)) WITH ORDINALITY x(t, n));
END;
$$;

-- Array JSON de nomes (metrics, group_by) → TEXT[], na ordem
CREATE OR REPLACE FUNCTION dag_semantic.fn_sq_names(p_arr JSONB)
RETURNS TEXT[] LANGUAGE plpgsql IMMUTABLE AS $$
BEGIN
    RETURN ARRAY(SELECT e FROM jsonb_array_elements_text(COALESCE(p_arr, '[]')) WITH ORDINALITY x(e, n) ORDER BY n);
END;
$$;

CREATE OR REPLACE FUNCTION dag_semantic.fn_normalize_saved_query(p_spec JSONB, p_label TEXT)
RETURNS JSONB LANGUAGE plpgsql IMMUTABLE AS $$
DECLARE
    v_bad  TEXT;
    v_sect TEXT;
BEGIN
    SELECT string_agg(k, ', ') INTO v_bad FROM jsonb_object_keys(p_spec) k
    WHERE k NOT IN ('kind', 'name', 'metrics', 'group_by', 'grain', 'where', 'fill_gaps', 'materialize', 'description');
    IF v_bad IS NOT NULL THEN
        RAISE EXCEPTION '%: chave(s) desconhecida(s): %', p_label, v_bad;
    END IF;
    IF length(p_spec->>'name') > 55 THEN
        RAISE EXCEPTION '%: nome com mais de 55 caracteres', p_label
            USING HINT = 'O nome vira a tabela dag_medallion.gold_sq_<nome> (até 63 caracteres).';
    END IF;
    IF jsonb_typeof(p_spec->'metrics') IS DISTINCT FROM 'array' OR jsonb_array_length(p_spec->'metrics') = 0 THEN
        RAISE EXCEPTION '%: metrics deve ser um array não vazio de nomes de métricas', p_label;
    END IF;
    FOREACH v_sect IN ARRAY ARRAY['metrics', 'group_by'] LOOP
        IF p_spec ? v_sect AND (jsonb_typeof(p_spec->v_sect) <> 'array'
                                OR EXISTS (SELECT 1 FROM jsonb_array_elements(p_spec->v_sect) e WHERE jsonb_typeof(e) <> 'string')) THEN
            RAISE EXCEPTION '%: % deve ser um array de nomes', p_label, v_sect;
        END IF;
    END LOOP;
    FOREACH v_sect IN ARRAY ARRAY['fill_gaps', 'materialize'] LOOP
        IF p_spec ? v_sect AND jsonb_typeof(p_spec->v_sect) <> 'boolean' THEN
            RAISE EXCEPTION '%: % deve ser true ou false', p_label, v_sect;
        END IF;
    END LOOP;
    RETURN jsonb_strip_nulls(jsonb_build_object(
        'kind', 'saved_query', 'name', p_spec->>'name',
        'metrics', p_spec->'metrics', 'group_by', COALESCE(p_spec->'group_by', '[]'),
        'grain', lower(COALESCE(p_spec->>'grain', 'day')),
        'where', dag_semantic.fn_where_canonical(p_spec->>'where', p_label || ': where'),
        'fill_gaps', COALESCE((p_spec->>'fill_gaps')::BOOLEAN, FALSE),
        'materialize', COALESCE((p_spec->>'materialize')::BOOLEAN, FALSE),
        'description', p_spec->>'description'));
END;
$$;

-- O SQL que o compilador (engine/16) gera para a consulta salva, nos parâmetros gravados
CREATE OR REPLACE FUNCTION dag_semantic.fn_saved_query_sql(p_spec JSONB)
RETURNS TEXT LANGUAGE plpgsql STABLE AS $$
BEGIN
    RETURN dag_semantic.fn_metrics_sql(
        dag_semantic.fn_sq_names(p_spec->'metrics'), dag_semantic.fn_sq_names(p_spec->'group_by'),
        p_spec->>'where', p_spec->>'grain', (p_spec->>'fill_gaps')::BOOLEAN);
END;
$$;

-- A consulta compila contra as métricas e modelos ativos (sem ler dados)
CREATE OR REPLACE FUNCTION dag_semantic.fn_validate_saved_query(p_spec JSONB)
RETURNS VOID LANGUAGE plpgsql STABLE AS $$
DECLARE
    v_hint TEXT;
BEGIN
    PERFORM dag_semantic.fn_saved_query_sql(p_spec);
EXCEPTION WHEN OTHERS THEN
    GET STACKED DIAGNOSTICS v_hint = PG_EXCEPTION_HINT;
    RAISE EXCEPTION 'consulta salva "%": %', p_spec->>'name', SQLERRM USING HINT = COALESCE(v_hint, '');
END;
$$;

-- ------------------------------------------------------------------------------
-- Materialização
-- ------------------------------------------------------------------------------
-- Recalcula a tabela Gold de uma consulta salva materializada. SQL igual ao da última
-- carga: apaga e reinsere; SQL novo (versão ou definição mudou) ou tabela ausente:
-- recria. A linha do registro, travada, serializa refreshes concorrentes. Devolve as linhas.
CREATE OR REPLACE FUNCTION dag_semantic.fn_refresh_materialization(p_name TEXT)
RETURNS BIGINT LANGUAGE plpgsql AS $$
DECLARE
    v_reg   dag_semantic.saved_query_materializations;
    v_ver   dag_semantic.semantic_versions;
    v_sql   TEXT;
    v_hash  TEXT;
    v_tbl   TEXT;
    v_rows  BIGINT;
    v_t0    TIMESTAMP := clock_timestamp();
BEGIN
    SELECT * INTO v_reg FROM dag_semantic.saved_query_materializations m WHERE m.name = p_name FOR UPDATE;
    SELECT * INTO v_ver FROM dag_semantic.semantic_versions v
    WHERE v.kind = 'saved_query' AND v.name = p_name AND v.is_active;
    IF v_reg.name IS NULL OR v_ver.version_id IS NULL OR NOT (v_ver.spec->>'materialize')::BOOLEAN THEN
        RAISE EXCEPTION 'consulta salva "%" não está materializada', p_name
            USING HINT = 'Publique-a com conduit.saved_query(..., materialize => true); veja conduit.semantic_saved_queries.';
    END IF;
    v_sql  := dag_semantic.fn_saved_query_sql(v_ver.spec);
    v_hash := md5(v_sql);
    v_tbl  := format('dag_medallion.%I', v_reg.table_name);
    IF to_regclass(v_tbl) IS NULL OR v_reg.sql_hash IS DISTINCT FROM v_hash THEN
        EXECUTE format('DROP TABLE IF EXISTS %s', v_tbl);
        EXECUTE format('CREATE TABLE %s AS %s', v_tbl, v_sql);
        EXECUTE format('COMMENT ON TABLE %s IS %L', v_tbl,
                       format('Consulta salva "%s" materializada (camada semântica, #97). Mantida pelo motor: não altere.', p_name));
    ELSE
        EXECUTE format('DELETE FROM %s', v_tbl);
        EXECUTE format('INSERT INTO %s %s', v_tbl, v_sql);
    END IF;
    EXECUTE format('SELECT count(*) FROM %s', v_tbl) INTO v_rows;
    UPDATE dag_semantic.saved_query_materializations m
    SET version_id = v_ver.version_id, sql_hash = v_hash, row_count = v_rows, refreshed_at = clock_timestamp(),
        refresh_ms = round(EXTRACT(EPOCH FROM clock_timestamp() - v_t0)::NUMERIC * 1000, 1),
        last_error = NULL, last_error_at = NULL
    WHERE m.name = p_name;
    RETURN v_rows;
END;
$$;

-- Refresh de todas as materializações, cada uma na sua subtransação: uma falha (origem
-- removida, erro nos dados) fica em last_error, com WARNING, e não derruba a telemetria.
-- Chamada por proc_refresh_global_telemetry (engine/05) e conduit.refresh_saved_query().
CREATE OR REPLACE PROCEDURE dag_semantic.proc_refresh_materializations()
LANGUAGE plpgsql AS $$
DECLARE
    v_name TEXT;
BEGIN
    FOR v_name IN SELECT m.name FROM dag_semantic.saved_query_materializations m ORDER BY m.name LOOP
        BEGIN
            PERFORM dag_semantic.fn_refresh_materialization(v_name);
        EXCEPTION WHEN OTHERS THEN
            UPDATE dag_semantic.saved_query_materializations m
            SET last_error = SQLERRM, last_error_at = clock_timestamp()
            WHERE m.name = v_name;
            RAISE WARNING '⚠️  consulta salva "%": refresh da materialização falhou: %', v_name, SQLERRM;
        END;
    END LOOP;
END;
$$;

-- Apaga a tabela e o registro de uma materialização
CREATE OR REPLACE FUNCTION dag_semantic.fn_drop_materialization(p_name TEXT)
RETURNS VOID LANGUAGE plpgsql AS $$
DECLARE
    v_table TEXT;
BEGIN
    DELETE FROM dag_semantic.saved_query_materializations m WHERE m.name = p_name RETURNING m.table_name INTO v_table;
    IF v_table IS NOT NULL THEN
        EXECUTE format('DROP TABLE IF EXISTS dag_medallion.%I', v_table);
    END IF;
END;
$$;

-- Fim de todo deploy semântico (fn_deploy_semantic, engine/16): as consultas salvas ativas
-- afetadas pelas mudanças p_changes (as publicadas agora e as que dependem de um item
-- mudado, fn_sem_affected; NULL: todas) continuam compilando; no deploy de verdade (não em
-- validate_semantic), o registro segue materialize e as materializações desatualizadas
-- (versão ou SQL) são refeitas.
DROP FUNCTION IF EXISTS dag_semantic.fn_saved_queries_after_deploy(BOOLEAN);
CREATE OR REPLACE FUNCTION dag_semantic.fn_saved_queries_after_deploy(p_apply BOOLEAN, p_changes JSONB DEFAULT NULL)
RETURNS VOID LANGUAGE plpgsql AS $$
DECLARE
    v_cat JSONB := dag_semantic.fn_sem_catalog();
    r     RECORD;
BEGIN
    FOR r IN SELECT v.name, v.spec FROM dag_semantic.semantic_versions v
             WHERE v.kind = 'saved_query' AND v.is_active ORDER BY v.name LOOP
        CONTINUE WHEN p_changes IS NOT NULL
            AND NOT EXISTS (SELECT 1 FROM jsonb_array_elements(p_changes) c
                            WHERE c->>'kind' = 'saved_query' AND c->>'name' = r.name)
            AND NOT dag_semantic.fn_sem_affected(v_cat, dag_semantic.fn_sem_deps(v_cat,
                    dag_semantic.fn_sq_names(r.spec->'metrics'), dag_semantic.fn_sq_names(r.spec->'group_by'), r.spec->>'where'),
                p_changes);
        PERFORM dag_semantic.fn_validate_saved_query(r.spec);
    END LOOP;
    IF NOT p_apply THEN
        RETURN;
    END IF;

    FOR r IN SELECT m.name FROM dag_semantic.saved_query_materializations m
             WHERE NOT EXISTS (SELECT 1 FROM dag_semantic.semantic_versions v
                               WHERE v.kind = 'saved_query' AND v.name = m.name AND v.is_active
                                 AND (v.spec->>'materialize')::BOOLEAN) LOOP
        PERFORM dag_semantic.fn_drop_materialization(r.name);
    END LOOP;
    INSERT INTO dag_semantic.saved_query_materializations (name, table_name)
    SELECT v.name, 'gold_sq_' || v.name FROM dag_semantic.semantic_versions v
    WHERE v.kind = 'saved_query' AND v.is_active AND (v.spec->>'materialize')::BOOLEAN
    ON CONFLICT (name) DO NOTHING;

    FOR r IN SELECT m.name, m.version_id, m.sql_hash, m.table_name, v.version_id AS active_id, v.spec
             FROM dag_semantic.saved_query_materializations m
             JOIN dag_semantic.semantic_versions v ON v.kind = 'saved_query' AND v.name = m.name AND v.is_active
             ORDER BY m.name LOOP
        IF r.version_id IS DISTINCT FROM r.active_id
           OR r.sql_hash IS DISTINCT FROM md5(dag_semantic.fn_saved_query_sql(r.spec))
           OR to_regclass(format('dag_medallion.%I', r.table_name)) IS NULL THEN
            PERFORM dag_semantic.fn_refresh_materialization(r.name);
        END IF;
    END LOOP;
END;
$$;

-- Estado da materialização: not_materialized, never_refreshed, error (o último refresh
-- falhou), stale (versão ou SQL diferentes dos de hoje: a consulta é calculada na hora)
-- ou fresh (conduit.metrics usa a tabela).
CREATE OR REPLACE FUNCTION dag_semantic.fn_saved_query_status(p_name TEXT)
RETURNS TEXT LANGUAGE plpgsql STABLE AS $$
DECLARE
    v_reg  dag_semantic.saved_query_materializations;
    v_ver  dag_semantic.semantic_versions;
    v_hash TEXT;
BEGIN
    SELECT * INTO v_reg FROM dag_semantic.saved_query_materializations m WHERE m.name = p_name;
    SELECT * INTO v_ver FROM dag_semantic.semantic_versions v WHERE v.kind = 'saved_query' AND v.name = p_name AND v.is_active;
    IF v_reg.name IS NULL OR v_ver.version_id IS NULL THEN
        RETURN 'not_materialized';
    ELSIF v_reg.version_id IS NULL OR to_regclass(format('dag_medallion.%I', v_reg.table_name)) IS NULL THEN
        RETURN 'never_refreshed';
    ELSIF v_reg.last_error IS NOT NULL THEN
        RETURN 'error';
    END IF;
    BEGIN
        v_hash := md5(dag_semantic.fn_saved_query_sql(v_ver.spec));
    EXCEPTION WHEN OTHERS THEN
        RETURN 'stale';
    END;
    RETURN CASE WHEN v_reg.version_id = v_ver.version_id AND v_reg.sql_hash = v_hash THEN 'fresh' ELSE 'stale' END;
END;
$$;

-- Desvio de conduit.metrics / metrics_rows / explain_metrics: o SQL que lê a
-- materialização de uma consulta salva que coincide com a pedida (ver o cabeçalho), com
-- um comentário na primeira linha dizendo qual. NULL: calcule na hora. Com p_explain, uma
-- consulta salva coincidente mas desatualizada devolve o SQL calculado na hora com o motivo.
CREATE OR REPLACE FUNCTION dag_semantic.fn_materialized_sql(
    p_metrics TEXT[], p_group_by TEXT[], p_where TEXT, p_grain TEXT, p_fill_gaps BOOLEAN, p_explain BOOLEAN)
RETURNS TEXT LANGUAGE plpgsql STABLE AS $$
DECLARE
    v_where TEXT;
    v_group TEXT[] := COALESCE(p_group_by, '{}');
    r       RECORD;
BEGIN
    IF NOT EXISTS (SELECT 1 FROM dag_semantic.saved_query_materializations) OR p_metrics IS NULL THEN
        RETURN NULL;
    END IF;
    BEGIN
        v_where := dag_semantic.fn_where_canonical(p_where, 'where');
    EXCEPTION WHEN OTHERS THEN
        RETURN NULL;   -- where inválido: o compilador dá o erro
    END;
    FOR r IN
        SELECT v.name, v.version_id, v.version_tag, v.spec, m.table_name, m.version_id AS mat_version,
               m.sql_hash, m.refreshed_at
        FROM dag_semantic.saved_query_materializations m
        JOIN dag_semantic.semantic_versions v ON v.kind = 'saved_query' AND v.name = m.name AND v.is_active
        WHERE v.spec->>'grain' = lower(COALESCE(p_grain, 'day'))
          AND (v.spec->>'fill_gaps')::BOOLEAN = COALESCE(p_fill_gaps, FALSE)
          AND v.spec->>'where' IS NOT DISTINCT FROM v_where
          AND jsonb_array_length(v.spec->'metrics') = cardinality(p_metrics)
          AND jsonb_array_length(v.spec->'group_by') = cardinality(v_group)
          AND (v.spec->'metrics') @> to_jsonb(p_metrics) AND to_jsonb(p_metrics) @> (v.spec->'metrics')
          AND (v.spec->'group_by') @> to_jsonb(v_group) AND to_jsonb(v_group) @> (v.spec->'group_by')
        ORDER BY v.name
    LOOP
        IF r.mat_version = r.version_id AND to_regclass(format('dag_medallion.%I', r.table_name)) IS NOT NULL
           AND r.sql_hash = md5(dag_semantic.fn_saved_query_sql(r.spec)) THEN
            RETURN format(E'-- materialização: consulta salva "%s" %s (dag_medallion.%s), atualizada em %s\nSELECT %s\nFROM dag_medallion.%I%s',
                r.name, r.version_tag, r.table_name, to_char(r.refreshed_at, 'YYYY-MM-DD HH24:MI:SS'),
                (SELECT string_agg(format('%I', c), ', ' ORDER BY n) FROM unnest(v_group || p_metrics) WITH ORDINALITY x(c, n)),
                r.table_name,
                COALESCE(E'\nORDER BY ' || (SELECT string_agg(g::TEXT, ', ') FROM generate_series(1, cardinality(v_group)) g), ''));
        END IF;
        IF p_explain THEN
            RETURN format(E'-- consulta salva "%s": materialização desatualizada; calculada na hora\n%s',
                          r.name, dag_semantic.fn_metrics_sql(p_metrics, p_group_by, p_where, p_grain, p_fill_gaps));
        END IF;
    END LOOP;
    RETURN NULL;
END;
$$;

-- ------------------------------------------------------------------------------
-- API pública
-- ------------------------------------------------------------------------------
CREATE OR REPLACE FUNCTION conduit.saved_query(
    name        TEXT,
    metrics     TEXT[],
    group_by    TEXT[]  DEFAULT NULL,
    grain       TEXT    DEFAULT NULL,
    "where"     TEXT    DEFAULT NULL,
    fill_gaps   BOOLEAN DEFAULT NULL,
    materialize BOOLEAN DEFAULT NULL,
    description TEXT    DEFAULT NULL
) RETURNS JSONB LANGUAGE sql IMMUTABLE AS $$
    SELECT dag_engine.fn_manifest_object(ARRAY[
        jsonb_build_array('kind', 'saved_query'),
        jsonb_build_array('name', saved_query.name),
        jsonb_build_array('metrics', to_jsonb(saved_query.metrics)),
        jsonb_build_array('group_by', to_jsonb(saved_query.group_by)),
        jsonb_build_array('grain', saved_query.grain),
        jsonb_build_array('where', saved_query."where"),
        jsonb_build_array('fill_gaps', saved_query.fill_gaps),
        jsonb_build_array('materialize', saved_query.materialize),
        jsonb_build_array('description', saved_query.description)]);
$$;

-- Executa a consulta salva (pela materialização, se houver)
CREATE OR REPLACE FUNCTION conduit.saved_query_metrics(name TEXT)
RETURNS JSONB LANGUAGE plpgsql STABLE AS $$
DECLARE
    v_spec JSONB;
BEGIN
    SELECT v.spec INTO v_spec FROM dag_semantic.semantic_versions v
    WHERE v.kind = 'saved_query' AND v.name = saved_query_metrics.name AND v.is_active;
    IF v_spec IS NULL THEN
        RAISE EXCEPTION 'consulta salva "%" não existe', saved_query_metrics.name USING HINT = 'Veja conduit.semantic_saved_queries.';
    END IF;
    RETURN conduit.metrics(dag_semantic.fn_sq_names(v_spec->'metrics'), dag_semantic.fn_sq_names(v_spec->'group_by'),
                           v_spec->>'where', v_spec->>'grain', (v_spec->>'fill_gaps')::BOOLEAN);
END;
$$;

-- Refresh à mão: uma consulta (erro se falhar) ou, sem nome, todas (falhas viram WARNING)
CREATE OR REPLACE PROCEDURE conduit.refresh_saved_query(name TEXT DEFAULT NULL)
LANGUAGE plpgsql AS $$
BEGIN
    PERFORM dag_engine.fn_assert_primary('conduit.refresh_saved_query');
    IF name IS NULL THEN
        CALL dag_semantic.proc_refresh_materializations();
    ELSE
        PERFORM dag_semantic.fn_refresh_materialization(name);
    END IF;
END;
$$;

-- Remove a consulta salva: desativa a versão (o histórico fica) e apaga a materialização
CREATE OR REPLACE PROCEDURE conduit.drop_saved_query(name TEXT)
LANGUAGE plpgsql AS $$
BEGIN
    PERFORM dag_engine.fn_assert_primary('conduit.drop_saved_query');
    PERFORM dag_engine.fn_assert_control_node('conduit.drop_saved_query');
    UPDATE dag_semantic.semantic_versions v SET is_active = FALSE
    WHERE v.kind = 'saved_query' AND v.name = drop_saved_query.name AND v.is_active;
    IF NOT FOUND THEN
        RAISE EXCEPTION 'consulta salva "%" não existe', drop_saved_query.name USING HINT = 'Veja conduit.semantic_saved_queries.';
    END IF;
    PERFORM dag_semantic.fn_drop_materialization(drop_saved_query.name);
    RAISE NOTICE '🗑️  consulta salva "%" removida', drop_saved_query.name;
END;
$$;

CREATE OR REPLACE VIEW conduit.semantic_saved_queries AS
SELECT v.name, v.version_tag AS version,
       dag_semantic.fn_sq_names(v.spec->'metrics') AS metrics, dag_semantic.fn_sq_names(v.spec->'group_by') AS group_by,
       v.spec->>'grain' AS grain, v.spec->>'where' AS "where", (v.spec->>'fill_gaps')::BOOLEAN AS fill_gaps,
       (v.spec->>'materialize')::BOOLEAN AS materialize, v.spec->>'description' AS description,
       'dag_medallion.' || m.table_name AS materialized_table,
       (SELECT p.version_tag FROM dag_semantic.semantic_versions p WHERE p.version_id = m.version_id) AS materialized_version,
       m.refreshed_at, m.row_count, m.refresh_ms, dag_semantic.fn_saved_query_status(v.name) AS status,
       m.last_error, m.last_error_at, v.deployed_at, v.version_id
FROM dag_semantic.semantic_versions v
LEFT JOIN dag_semantic.saved_query_materializations m ON m.name = v.name
WHERE v.kind = 'saved_query' AND v.is_active;

COMMENT ON FUNCTION conduit.saved_query(TEXT, TEXT[], TEXT[], TEXT, TEXT, BOOLEAN, BOOLEAN, TEXT) IS
    'Camada semântica: monta uma consulta salva (métricas × group_by × grão × where, materialize opcional) para conduit.deploy_semantic.';
COMMENT ON FUNCTION conduit.saved_query_metrics(TEXT) IS
    'Camada semântica: executa uma consulta salva ativa (conduit.metrics com os parâmetros dela; usa a materialização, se houver).';
COMMENT ON PROCEDURE conduit.refresh_saved_query(TEXT) IS
    'Camada semântica: recalcula a tabela Gold de uma consulta salva materializada (sem nome: todas; falhas viram WARNING).';
COMMENT ON PROCEDURE conduit.drop_saved_query(TEXT) IS
    'Camada semântica: remove uma consulta salva (desativa a versão; o histórico fica) e apaga a materialização.';
COMMENT ON VIEW conduit.semantic_saved_queries IS
    'Camada semântica: consultas salvas ativas, com a materialização (tabela, versão, último refresh, status, erro).';
