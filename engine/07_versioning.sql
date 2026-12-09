-- ==============================================================================
-- pg_conduit engine — 07_versioning
-- ==============================================================================
-- Semver (parse/compare/suggest), saúde cumulativa por versão,
-- proc_deploy_dag, fn_diff_versions, vw_version_lineage.
-- ==============================================================================

-- ==============================================================================
-- 8. BACKLOG: DAG VERSIONING (Rastreabilidade Completa de Topologia)
-- ==============================================================================
-- Resolve os 3 problemas centrais que o Airflow sofre até hoje:
--   • Qual spec gerou qual run? (join histórico por version_id)
--   • Como comparar DAGs de épocas diferentes? (fn_diff_versions)
--   • Como fazer catchup fiel à topologia original? (snapshot replay)
-- ==============================================================================

-- ==============================================================================
-- 8.0 SEMANTIC VERSIONING ENFORCEMENT
-- ==============================================================================
-- Garante que nenhum deploy aceite tags livres como 'hotfix' ou 'final_v3'.
-- Três guardas embutidas em proc_deploy_dag:
--   S1 — Formato    → vMAJOR.MINOR.PATCH obrigatório
--   S2 — Monotonia  → novo tag deve ser estritamente maior que o ativo
--   S3 — Adequação  → under-bump BLOQUEADO | over-bump permitido com aviso
-- ==============================================================================

-- ─────────────────────────────────────────────────────────────────────────────
-- fn_parse_semver: valida e decompõe um tag no formato vMAJOR.MINOR.PATCH
-- Retorna (major, minor, patch) como INTs ou levanta exceção se inválido.
-- ─────────────────────────────────────────────────────────────────────────────
CREATE OR REPLACE FUNCTION dag_engine.fn_parse_semver(
    p_tag TEXT
) RETURNS TABLE (major INT, minor INT, patch INT)
LANGUAGE plpgsql IMMUTABLE AS $$
DECLARE
    v_parts TEXT[];
BEGIN
    -- Aceita tanto 'v1.2.3' quanto '1.2.3'
    v_parts := regexp_match(
        lower(trim(p_tag)),
        '^v?(\d+)\.(\d+)\.(\d+)$'
    );

    IF v_parts IS NULL THEN
        RAISE EXCEPTION
            'Semver Error: tag "%" inválido. Formato esperado: vMAJOR.MINOR.PATCH (ex: v1.2.3)',
            p_tag;
    END IF;

    major := v_parts[1]::INT;
    minor := v_parts[2]::INT;
    patch := v_parts[3]::INT;
    RETURN NEXT;
END;
$$;

-- ─────────────────────────────────────────────────────────────────────────────
-- fn_compare_semver: comparação total entre dois tags semver
-- Retorna -1 (v1 < v2), 0 (iguais), 1 (v1 > v2)
-- ─────────────────────────────────────────────────────────────────────────────
CREATE OR REPLACE FUNCTION dag_engine.fn_compare_semver(
    p_v1 TEXT,
    p_v2 TEXT
) RETURNS INT
LANGUAGE sql IMMUTABLE AS $$
    SELECT CASE
        WHEN ROW(v1.major, v1.minor, v1.patch) < ROW(v2.major, v2.minor, v2.patch) THEN -1
        WHEN ROW(v1.major, v1.minor, v1.patch) > ROW(v2.major, v2.minor, v2.patch) THEN  1
        ELSE 0
    END
    FROM dag_engine.fn_parse_semver(p_v1) v1,
         dag_engine.fn_parse_semver(p_v2) v2;
$$;

-- ─────────────────────────────────────────────────────────────────────────────
-- fn_next_semver: dado o tag atual e o tipo de bump, retorna o próximo tag
-- ─────────────────────────────────────────────────────────────────────────────
CREATE OR REPLACE FUNCTION dag_engine.fn_next_semver(
    p_current_tag TEXT,
    p_bump        TEXT   -- 'MAJOR' | 'MINOR' | 'PATCH'
) RETURNS TEXT
LANGUAGE plpgsql IMMUTABLE AS $$
DECLARE
    v RECORD;
BEGIN
    IF p_bump NOT IN ('MAJOR', 'MINOR', 'PATCH') THEN
        RAISE EXCEPTION 'Bump inválido: %. Use MAJOR, MINOR ou PATCH.', p_bump;
    END IF;
    SELECT * INTO v FROM dag_engine.fn_parse_semver(p_current_tag);
    RETURN 'v' || CASE p_bump
        WHEN 'MAJOR' THEN (v.major + 1)::TEXT || '.0.0'
        WHEN 'MINOR' THEN  v.major::TEXT || '.' || (v.minor + 1)::TEXT || '.0'
        WHEN 'PATCH' THEN  v.major::TEXT || '.' || v.minor::TEXT || '.' || (v.patch + 1)::TEXT
    END;
END;
$$;

-- ─────────────────────────────────────────────────────────────────────────────
-- fn_higher_bump: retorna o bump de maior precedência entre dois valores.
-- Hierarquia: MAJOR > MINOR > PATCH > NONE
-- ─────────────────────────────────────────────────────────────────────────────
CREATE OR REPLACE FUNCTION dag_engine.fn_higher_bump(
    p_current   TEXT,
    p_candidate TEXT
) RETURNS TEXT LANGUAGE sql IMMUTABLE AS $$
    SELECT CASE
        WHEN 'MAJOR' IN (p_current, p_candidate) THEN 'MAJOR'
        WHEN 'MINOR' IN (p_current, p_candidate) THEN 'MINOR'
        WHEN 'PATCH' IN (p_current, p_candidate) THEN 'PATCH'
        ELSE 'NONE'
    END;
$$;

-- ─────────────────────────────────────────────────────────────────────────────
-- fn_suggest_semver_bump: analisa o diff entre o spec ativo e o novo spec
-- e retorna o bump recomendado + o próximo tag sugerido + detalhes do diff.
-- Pode ser chamado como dry-run antes de qualquer deploy (útil em CI/CD).
-- ─────────────────────────────────────────────────────────────────────────────
CREATE OR REPLACE FUNCTION dag_engine.fn_suggest_semver_bump(
    p_dag_name TEXT,
    p_new_spec JSONB
) RETURNS TABLE (
    recommended_bump TEXT,
    suggested_tag    TEXT,
    current_tag      TEXT,
    diff_summary     TEXT
)
LANGUAGE plpgsql AS $$
DECLARE
    v_active_version_id INT;
    v_current_tag       TEXT;
    v_active_spec       JSONB;
    v_bump              TEXT   := 'NONE';
    v_diff_lines        TEXT[] := '{}';
    v_rec               RECORD;
BEGIN
    SELECT version_id, version_tag, dag_engine.fn_normalize_spec(spec)
    INTO v_active_version_id, v_current_tag, v_active_spec
    FROM dag_engine.dag_versions
    WHERE dag_name = p_dag_name AND is_active = TRUE;

    -- Compara specs normalizados (fn_normalize_spec): atalho "trigger" e defaults
    -- explícitos ou omitidos não contam como mudança.
    p_new_spec := dag_engine.fn_normalize_spec(p_new_spec);

    IF NOT FOUND THEN
        recommended_bump := 'INITIAL';
        suggested_tag    := 'v1.0.0';
        current_tag      := NULL;
        diff_summary     := 'Primeiro deploy.';
        RETURN NEXT; RETURN;
    END IF;

    -- ── Campos raiz do manifest ────────────────────────────────────────────

    IF (v_active_spec->>'description') IS DISTINCT FROM (p_new_spec->>'description') THEN
        v_bump       := dag_engine.fn_higher_bump(v_bump, 'PATCH');
        v_diff_lines := array_append(v_diff_lines, format(
            '  [PATCH] description: "%s" → "%s"',
            COALESCE(v_active_spec->>'description', 'null'),
            COALESCE(p_new_spec->>'description',    'null')));
    END IF;

    IF (v_active_spec->>'schedule') IS DISTINCT FROM (p_new_spec->>'schedule') THEN
        v_bump       := dag_engine.fn_higher_bump(v_bump, 'MINOR');
        v_diff_lines := array_append(v_diff_lines, format(
            '  [MINOR] schedule: "%s" → "%s"',
            COALESCE(v_active_spec->>'schedule', 'null'),
            COALESCE(p_new_spec->>'schedule',    'null')));
    END IF;

    IF (v_active_spec->>'allow_disconnected')::BOOLEAN
       IS DISTINCT FROM (p_new_spec->>'allow_disconnected')::BOOLEAN THEN
        v_bump       := dag_engine.fn_higher_bump(v_bump, 'PATCH');
        v_diff_lines := array_append(v_diff_lines, format(
            '  [PATCH] allow_disconnected: %s → %s',
            v_active_spec->>'allow_disconnected',
            p_new_spec->>'allow_disconnected'));
    END IF;

    -- Data contracts, pela compatibilidade com quem lê a tabela (fn_contract_changes, #37):
    -- afrouxar ou mudar sem comparação é MAJOR, apertar é MINOR, name/tasks é PATCH
    FOR v_rec IN
        WITH a AS (SELECT c->>'table' AS tbl, c FROM jsonb_array_elements(COALESCE(v_active_spec->'contracts', '[]')) c),
             b AS (SELECT c->>'table' AS tbl, c FROM jsonb_array_elements(COALESCE(p_new_spec->'contracts', '[]')) c)
        SELECT COALESCE(a.tbl, b.tbl) AS tbl, x.bump, x.change, x.detail
        FROM a FULL JOIN b ON a.tbl = b.tbl
        CROSS JOIN LATERAL dag_engine.fn_contract_changes(a.c, b.c) x
        WHERE a.c IS DISTINCT FROM b.c
        ORDER BY 1, 4
    LOOP
        v_bump       := dag_engine.fn_higher_bump(v_bump, v_rec.bump);
        v_diff_lines := array_append(v_diff_lines, format('  [%s] contrato de %s: %s (%s)',
                                                          v_rec.bump, v_rec.tbl, v_rec.detail, v_rec.change));
    END LOOP;

    IF (v_active_spec->>'lineage_check') IS DISTINCT FROM (p_new_spec->>'lineage_check') THEN
        v_bump       := dag_engine.fn_higher_bump(v_bump, 'PATCH');
        v_diff_lines := array_append(v_diff_lines, format(
            '  [PATCH] lineage_check: %s → %s',
            v_active_spec->>'lineage_check',
            p_new_spec->>'lineage_check'));
    END IF;

    -- ── Diff de tasks ──────────────────────────────────────────────────────
    FOR v_rec IN
        WITH
        v1 AS (
            SELECT
                elem->>'task_name'                                AS task_name,
                elem->>'call_fn'                                  AS call_fn,
                -- A ordem das dependências não importa
                (SELECT COALESCE(jsonb_agg(d ORDER BY d), '[]'::jsonb)
                 FROM jsonb_array_elements_text(elem->'dependencies') d) AS deps,
                elem->'call_args'                                 AS call_args,
                (elem->>'max_retries')::INT                       AS max_retries,
                (elem->>'retry_delay_seconds')::INT               AS retry_delay,
                (elem->>'sla_ms_override')::BIGINT               AS sla_ms,
                elem->>'layer'                                    AS layer,
                elem->'chunk_config'                              AS chunk_cfg,
                elem->>'executor'                                 AS executor
            FROM jsonb_array_elements(
                COALESCE(v_active_spec->'tasks', v_active_spec)
            ) AS elem
        ),
        v2 AS (
            SELECT
                elem->>'task_name'                                AS task_name,
                elem->>'call_fn'                                  AS call_fn,
                -- A ordem das dependências não importa
                (SELECT COALESCE(jsonb_agg(d ORDER BY d), '[]'::jsonb)
                 FROM jsonb_array_elements_text(elem->'dependencies') d) AS deps,
                elem->'call_args'                                 AS call_args,
                (elem->>'max_retries')::INT                       AS max_retries,
                (elem->>'retry_delay_seconds')::INT               AS retry_delay,
                (elem->>'sla_ms_override')::BIGINT               AS sla_ms,
                elem->>'layer'                                    AS layer,
                elem->'chunk_config'                              AS chunk_cfg,
                elem->>'executor'                                 AS executor
            FROM jsonb_array_elements(
                COALESCE(p_new_spec->'tasks', p_new_spec)
            ) AS elem
        )
        SELECT 'MAJOR'::TEXT AS bump, 'REMOVED'::TEXT AS change_type,
               v1.task_name, 'task removida'::TEXT AS detail
        FROM v1 WHERE NOT EXISTS (SELECT 1 FROM v2 WHERE v2.task_name = v1.task_name)
        UNION ALL
        -- Task nova é MINOR: as existentes seguem iguais. Se uma task existente passa a
        -- depender dela (inserção no meio do grafo), essa task gera DEPS_CHANGED (MAJOR).
        SELECT 'MINOR', 'ADDED', v2.task_name, 'task adicionada'
        FROM v2 WHERE NOT EXISTS (SELECT 1 FROM v1 WHERE v1.task_name = v2.task_name)
        UNION ALL
        SELECT 'MAJOR', 'DEPS_CHANGED', v1.task_name,
               'deps: ' || v1.deps::TEXT || ' → ' || v2.deps::TEXT
        FROM v1 JOIN v2 USING (task_name) WHERE v1.deps::TEXT IS DISTINCT FROM v2.deps::TEXT
        UNION ALL
        SELECT 'MAJOR', 'CALL_FN_CHANGED', v1.task_name,
               'call_fn: ' || COALESCE(v1.call_fn,'null') || ' → ' || COALESCE(v2.call_fn,'null')
        FROM v1 JOIN v2 USING (task_name) WHERE v1.call_fn IS DISTINCT FROM v2.call_fn
        UNION ALL
        SELECT 'MINOR', 'CALL_ARGS_CHANGED', v1.task_name,
               'call_args: ' || v1.call_args::TEXT || ' → ' || v2.call_args::TEXT
        FROM v1 JOIN v2 USING (task_name) WHERE v1.call_args IS DISTINCT FROM v2.call_args
        UNION ALL
        SELECT 'MINOR', 'CHUNK_CHANGED', v1.task_name,
               'chunk_config: ' || COALESCE(v1.chunk_cfg::TEXT,'null')
               || ' → ' || COALESCE(v2.chunk_cfg::TEXT,'null')
        FROM v1 JOIN v2 USING (task_name)
        WHERE v1.chunk_cfg::TEXT IS DISTINCT FROM v2.chunk_cfg::TEXT
        UNION ALL
        -- Executor remoto (#77): a task passa a rodar noutro servidor; a rotina e o
        -- contrato com o DAG são os mesmos
        SELECT 'MINOR', 'EXECUTOR_CHANGED', v1.task_name,
               'executor: ' || COALESCE(v1.executor,'local') || ' → ' || COALESCE(v2.executor,'local')
        FROM v1 JOIN v2 USING (task_name) WHERE v1.executor IS DISTINCT FROM v2.executor
        UNION ALL
        SELECT 'PATCH', 'RETRY_CHANGED', v1.task_name,
               'max_retries: ' || v1.max_retries || ' → ' || v2.max_retries
        FROM v1 JOIN v2 USING (task_name) WHERE v1.max_retries != v2.max_retries
        UNION ALL
        SELECT 'PATCH', 'DELAY_CHANGED', v1.task_name,
               'retry_delay_seconds: ' || v1.retry_delay || ' → ' || v2.retry_delay
        FROM v1 JOIN v2 USING (task_name) WHERE v1.retry_delay != v2.retry_delay
        UNION ALL
        SELECT 'PATCH', 'SLA_CHANGED', v1.task_name,
               'sla_ms_override: ' || COALESCE(v1.sla_ms::TEXT,'null')
               || ' → ' || COALESCE(v2.sla_ms::TEXT,'null')
        FROM v1 JOIN v2 USING (task_name) WHERE v1.sla_ms IS DISTINCT FROM v2.sla_ms
        UNION ALL
        SELECT 'PATCH', 'LAYER_CHANGED', v1.task_name,
               'layer: ' || COALESCE(v1.layer,'null') || ' → ' || COALESCE(v2.layer,'null')
        FROM v1 JOIN v2 USING (task_name) WHERE v1.layer IS DISTINCT FROM v2.layer
    LOOP
        v_bump       := dag_engine.fn_higher_bump(v_bump, v_rec.bump);
        v_diff_lines := array_append(v_diff_lines, format(
            '  [%s] [%s] %s: %s',
            v_rec.bump, v_rec.change_type, v_rec.task_name, v_rec.detail));
    END LOOP;

    IF v_bump = 'NONE' THEN
        recommended_bump := 'NONE';
        suggested_tag    := v_current_tag;
        current_tag      := v_current_tag;
        diff_summary     := 'Spec idêntico ao ativo — nenhum bump necessário.';
        RETURN NEXT; RETURN;
    END IF;

    recommended_bump := v_bump;
    suggested_tag    := dag_engine.fn_next_semver(v_current_tag, v_bump);
    current_tag      := v_current_tag;
    diff_summary     := array_to_string(v_diff_lines, E'\n');
    RETURN NEXT;
END;
$$;

-- 8.2.2 Views Gold de Saúde Cumulativa (dependem das tabelas acima)
-- Criadas aqui para garantir que task_health_cumulative já existe.
CREATE OR REPLACE VIEW dag_medallion.gold_health_streak AS
SELECT
    task_name,
    version_id,
    data_snapshot,
    total_dias_saudavel,
    dag_medallion.was_healthy_on_day(health_bitmap_32d, 0)  AS healthy_d0,
    dag_medallion.was_healthy_on_day(health_bitmap_32d, 1)  AS healthy_d1,
    dag_medallion.was_healthy_on_day(health_bitmap_32d, 7)  AS healthy_d7,
    dag_medallion.was_healthy_on_day(health_bitmap_32d, 14) AS healthy_d14,
    dag_medallion.was_healthy_on_day(health_bitmap_32d, 30) AS healthy_d30,
    health_bitmap_32d::BIT(32)                              AS bitmap_visual,
    -- version_id é de um DAG só; dag_name vem dela (#62)
    (SELECT v.dag_name FROM dag_engine.dag_versions v WHERE v.version_id = h.version_id)::TEXT AS dag_name
FROM dag_medallion.task_health_cumulative h
WHERE run_type = 'INCREMENTAL'
ORDER BY task_name, version_id, data_snapshot DESC;

CREATE OR REPLACE VIEW dag_medallion.gold_degradation_streaks AS
WITH daily_health AS (
    SELECT
        task_name,
        version_id,
        data_snapshot,
        CASE WHEN dag_medallion.was_healthy_on_day(health_bitmap_32d, 0)
             THEN 'SAUDAVEL' ELSE 'DEGRADADO'
        END AS health_state
    FROM dag_medallion.task_health_cumulative
    WHERE run_type = 'INCREMENTAL'
),
streak_started AS (
    SELECT
        task_name,
        version_id,
        data_snapshot,
        health_state,
        LAG(health_state) OVER w IS DISTINCT FROM health_state AS did_change
    FROM daily_health
    WINDOW w AS (PARTITION BY task_name, version_id ORDER BY data_snapshot)
),
streak_identified AS (
    SELECT *,
        SUM(CASE WHEN did_change THEN 1 ELSE 0 END)
            OVER (PARTITION BY task_name, version_id ORDER BY data_snapshot) AS streak_id
    FROM streak_started
)
SELECT
    task_name,
    version_id,
    health_state,
    MIN(data_snapshot) AS streak_start,
    MAX(data_snapshot) AS streak_end,
    COUNT(*)           AS streak_days,
    MAX(data_snapshot) = (
        SELECT MAX(data_snapshot)
        FROM dag_medallion.task_health_cumulative t
        WHERE t.task_name  = si.task_name
          AND t.version_id = si.version_id
          AND t.run_type   = 'INCREMENTAL'
    )                  AS is_current,
    -- version_id é de um DAG só: as ilhas já não misturam DAGs; dag_name as identifica (#62)
    (SELECT v.dag_name FROM dag_engine.dag_versions v WHERE v.version_id = si.version_id)::TEXT AS dag_name
FROM streak_identified si
GROUP BY task_name, version_id, health_state, streak_id
ORDER BY task_name, version_id, streak_start DESC;

-- 8.2.3 Procedures de Saúde Cumulativa (dependem de dag_runs.version_id e dag_versions)
-- Movidas para cá (após 8.2) para garantir que dag_runs.version_id já existe quando
-- a procedure tenta ler essa coluna em runtime — seguro mesmo em execução do zero.

-- Etapa 3: Upsert de Saúde Cumulativa (Bitmap)
-- Duas guardas de integridade — não existe GUARDA 3:
--   o reset de versão é emergente: yesterday filtra por version_id,
--   então a primeira run de uma versão nova começa com bitmap zero.
CREATE OR REPLACE PROCEDURE dag_medallion.proc_upsert_health_cumulative(p_run_id INT)
LANGUAGE plpgsql AS $$
DECLARE
    v_run_date   DATE;
    v_run_type   VARCHAR(20);
    v_version_id INT;
    v_schedule   TEXT;
BEGIN
    SELECT dr.run_date, dr.run_type, dr.version_id, dv.schedule
    INTO v_run_date, v_run_type, v_version_id, v_schedule
    FROM dag_engine.dag_runs dr
    LEFT JOIN dag_engine.dag_versions dv ON dv.version_id = dr.version_id
    WHERE dr.run_id = p_run_id;

    -- ── GUARDA 0: version_id NULL = DAG sem versão registrada ───────────────
    -- Ocorre quando dag_versions está vazia (deploy sem proc_deploy_dag prévio).
    -- Não há bitmap a acumular sem rastreabilidade de versão.
    IF v_version_id IS NULL THEN
        RAISE NOTICE '⏭️ [health_cumulative] Ignorado: version_id NULL (run_id=%).', p_run_id;
        RETURN;
    END IF;

    -- ── GUARDA 1: Backfill nunca alimenta o bitmap operacional ──────────────
    -- Runs de backfill representam dados históricos, não o comportamento atual
    -- do pipeline em produção. Misturar os dois regimes corromperia o streak.
    IF v_run_type = 'BACKFILL' THEN
        RAISE NOTICE '⏭️ [health_cumulative] Ignorado: run BACKFILL (%).', v_run_date;
        RETURN;
    END IF;

    -- ── GUARDA 2: Mesmo (version_id, data_snapshot) = sobrescreve sem shift ──
    -- Garante idempotência: reprocessar o mesmo dia não desloca o bitmap.
    -- Apenas corrige o bit 31 (hoje) para refletir o score atual.
    IF EXISTS (
        SELECT 1 FROM dag_medallion.task_health_cumulative
        WHERE version_id    = v_version_id
          AND data_snapshot = v_run_date
    ) THEN
        RAISE NOTICE '⏭️ [health_cumulative] Reprocessamento de % (v%). Sobrescrevendo sem shift.',
            v_run_date, v_version_id;
        UPDATE dag_medallion.task_health_cumulative thc
        SET health_bitmap_32d = CASE
                WHEN g.health_label != '🔵 CALIBRANDO' AND g.health_score >= 95
                THEN (thc.health_bitmap_32d |  (1::BIGINT << 31))
                ELSE (thc.health_bitmap_32d & ~(1::BIGINT << 31))
            END
        FROM dag_medallion.fn_task_health(
                 (SELECT v.dag_name::TEXT FROM dag_engine.dag_versions v WHERE v.version_id = v_version_id)) g
        WHERE thc.task_name     = g.task_name
          AND thc.version_id    = v_version_id
          AND thc.data_snapshot = v_run_date;
        RETURN;
    END IF;

    -- ── Acumulação principal ─────────────────────────────────────────────────
    -- yesterday é scoped por version_id: se esta é a primeira run da versão,
    -- o CTE retorna zero linhas e o FULL OUTER JOIN preenche tudo com zero.
    -- O reset de versão é emergente — não há lógica especial necessária.
    WITH yesterday AS (
        SELECT task_name, health_bitmap_32d, datas_saudavel
        FROM dag_medallion.task_health_cumulative
        WHERE version_id    = v_version_id
          AND data_snapshot = dag_engine.fn_prev_scheduled_date(
                                  COALESCE(v_schedule, '0 0 * * *'),
                                  v_run_date
                              )
    ),
    today AS (
        -- saúde por task do DAG da run (fn_task_health, #142): só as tasks desta run entram
        SELECT g.task_name,
               g.health_score >= 95
               AND g.health_label != '🔵 CALIBRANDO' AS is_healthy
        FROM dag_medallion.fn_task_health(
                 (SELECT r.dag_name::TEXT FROM dag_engine.dag_runs r WHERE r.run_id = p_run_id)) g
        WHERE g.task_name IN (SELECT ti.task_name FROM dag_engine.task_instances ti WHERE ti.run_id = p_run_id)
    ),
    merged AS (
        SELECT
            COALESCE(y.task_name, t.task_name)   AS task_name,
            v_version_id                          AS version_id,
            v_run_date                            AS data_snapshot,
            'INCREMENTAL'::VARCHAR(20)            AS run_type,
            dag_medallion.shift_health_bitmap(
                y.health_bitmap_32d,
                COALESCE(t.is_healthy, FALSE)
            )                                     AS health_bitmap_32d,
            COALESCE(y.datas_saudavel, ARRAY[]::DATE[])
            || CASE WHEN COALESCE(t.is_healthy, FALSE)
                    THEN ARRAY[v_run_date]
                    ELSE ARRAY[]::DATE[]
               END                                AS datas_saudavel
        FROM yesterday y
        FULL OUTER JOIN today t ON y.task_name = t.task_name
    )
    INSERT INTO dag_medallion.task_health_cumulative
        (task_name, version_id, data_snapshot, run_type, health_bitmap_32d, datas_saudavel)
    SELECT task_name, version_id, data_snapshot, run_type, health_bitmap_32d, datas_saudavel
    FROM merged
    ON CONFLICT (task_name, version_id, data_snapshot) DO UPDATE SET
        health_bitmap_32d = EXCLUDED.health_bitmap_32d,
        datas_saudavel    = EXCLUDED.datas_saudavel;
END;
$$;

-- Etapa 5: Upsert de Saúde Mensal (Array)
CREATE OR REPLACE PROCEDURE dag_medallion.proc_upsert_health_array(p_run_id INT)
LANGUAGE plpgsql AS $$
DECLARE
    v_run_date     DATE;
    v_run_type     VARCHAR(20);
    v_version_id   INT;
    v_primeiro_dia DATE;
    v_dia_do_mes   INT;
BEGIN
    SELECT run_date, run_type, version_id
    INTO v_run_date, v_run_type, v_version_id
    FROM dag_engine.dag_runs WHERE run_id = p_run_id;

    -- Espelha GUARDA 0: sem version_id não há rastreabilidade de versão
    IF v_version_id IS NULL THEN
        RAISE NOTICE '⏭️ [health_array] Ignorado: version_id NULL (run_id=%).', p_run_id;
        RETURN;
    END IF;

    -- Espelha GUARDA 1: arrays mensais também ignoram BACKFILL
    IF v_run_type = 'BACKFILL' THEN
        RAISE NOTICE '⏭️ [health_array] Ignorado: run BACKFILL (%).', v_run_date;
        RETURN;
    END IF;

    v_primeiro_dia := DATE_TRUNC('month', v_run_date)::DATE;
    v_dia_do_mes   := EXTRACT(DAY FROM v_run_date)::INT;

    WITH yesterday AS (
        SELECT task_name, scores_diarios
        FROM dag_medallion.task_health_array_mensal
        WHERE version_id     = v_version_id
          AND mes_referencia = v_primeiro_dia
    ),
    today AS (
        -- saúde por task do DAG da run (fn_task_health, #142): só as tasks desta run entram
        SELECT g.task_name, g.health_score
        FROM dag_medallion.fn_task_health(
                 (SELECT r.dag_name::TEXT FROM dag_engine.dag_runs r WHERE r.run_id = p_run_id)) g
        WHERE g.task_name IN (SELECT ti.task_name FROM dag_engine.task_instances ti WHERE ti.run_id = p_run_id)
    ),
    merged AS (
        SELECT
            COALESCE(y.task_name, t.task_name) AS task_name,
            v_version_id                        AS version_id,
            v_primeiro_dia                      AS mes_referencia,
            -- Posição no array = dia do mês. O score de hoje é ESCRITO na posição do
            -- dia (dias anteriores e posteriores preservados, lacunas = NULL): rodar o
            -- mesmo dia de novo substitui o valor em vez de acrescentar outro.
            COALESCE(y.scores_diarios[1:v_dia_do_mes - 1], '{}'::NUMERIC[])
            || CASE
                 WHEN v_dia_do_mes - 1
                      - COALESCE(array_length(y.scores_diarios[1:v_dia_do_mes - 1], 1), 0) > 0
                 THEN array_fill(
                        NULL::NUMERIC,
                        ARRAY[v_dia_do_mes - 1
                              - COALESCE(array_length(y.scores_diarios[1:v_dia_do_mes - 1], 1), 0)]
                      )
                 ELSE '{}'::NUMERIC[]
               END
            || ARRAY[t.health_score]
            || COALESCE(y.scores_diarios[v_dia_do_mes + 1:], '{}'::NUMERIC[]) AS scores_diarios
        FROM yesterday y
        FULL OUTER JOIN today t ON y.task_name = t.task_name
    )
    INSERT INTO dag_medallion.task_health_array_mensal
        (task_name, version_id, mes_referencia, scores_diarios, score_minimo_mes, score_medio_mes)
    SELECT
        task_name,
        version_id,
        mes_referencia,
        scores_diarios,
        (SELECT MIN(v)   FROM unnest(scores_diarios) AS v WHERE v IS NOT NULL),
        ROUND((SELECT AVG(v) FROM unnest(scores_diarios) AS v WHERE v IS NOT NULL)::NUMERIC, 2)
    FROM merged
    ON CONFLICT (task_name, version_id, mes_referencia) DO UPDATE SET
        scores_diarios   = EXCLUDED.scores_diarios,
        score_minimo_mes = EXCLUDED.score_minimo_mes,
        score_medio_mes  = EXCLUDED.score_medio_mes;
END;
$$;

-- 8.3 proc_deploy_dag: ponto de entrada versionado com semver automático
-- Detecta redeploys silenciosos via hash e mantém a cadeia de versões pai → filho.
-- p_spec aceita o manifest envelope: { "name": ..., "description": ..., "schedule": ..., "tasks": [...] }
-- O bump semver é inferido automaticamente por fn_suggest_semver_bump — não é mais necessário
-- informar p_tag manualmente. Guarda S0 garante grafo único antes de qualquer escrita.
DROP PROCEDURE IF EXISTS dag_engine.proc_deploy_dag(JSONB, VARCHAR, TEXT);

CREATE OR REPLACE PROCEDURE dag_engine.proc_deploy_dag(
    p_spec    JSONB,
    p_summary TEXT DEFAULT NULL
)
LANGUAGE plpgsql AS $$
DECLARE
    v_new_version_id INT;
    v_current_hash   TEXT;
    v_parent_id      INT;
    v_dag_name       TEXT   := COALESCE(p_spec->>'name', 'default');
    v_new_hash       TEXT   := md5(p_spec::text);
    v_suggestion     RECORD;
    v_line           TEXT;
    v_min_ms         INT    := COALESCE(NULLIF(current_setting('dag_engine.chunk_min_task_ms', true), '')::INT, 1000);
BEGIN
    IF p_spec->>'name' IS NULL THEN
        RAISE EXCEPTION 'Manifest Error: campo "name" é obrigatório no manifest.';
    END IF;

    -- ── GUARDA S0: spec válido (dependências, chunking, nomes, grafo único) ──
    PERFORM dag_engine.fn_validate_spec(p_spec);

    SELECT spec_hash, version_id
    INTO v_current_hash, v_parent_id
    FROM dag_engine.dag_versions
    WHERE dag_name = v_dag_name AND is_active = TRUE;

    IF v_current_hash = v_new_hash THEN
        RAISE WARNING '⚠️  Spec idêntico ao ativo para "%" (hash: %). Nenhuma versão criada.',
            v_dag_name, v_new_hash;
        RETURN;
    END IF;

    -- ── Inferência automática do bump ──────────────────────────────────────
    SELECT * INTO v_suggestion
    FROM dag_engine.fn_suggest_semver_bump(v_dag_name, p_spec);

    -- Texto diferente mas semanticamente igual (ordem das tasks, defaults explícitos):
    -- todos os campos do manifest são comparados, então não há nova versão.
    IF v_suggestion.recommended_bump = 'NONE' THEN
        RAISE WARNING '⚠️  Spec equivalente ao ativo para "%" (só ordem ou valores padrão mudaram). Nenhuma versão criada.',
            v_dag_name;
        RETURN;
    END IF;

    UPDATE dag_engine.dag_versions SET is_active = FALSE
    WHERE dag_name = v_dag_name AND is_active = TRUE;

    INSERT INTO dag_engine.dag_versions (
        dag_name, description, schedule,
        version_tag, spec, is_active,
        change_summary, parent_version
    ) VALUES (
        v_dag_name,
        p_spec->>'description',
        p_spec->>'schedule',
        v_suggestion.suggested_tag,
        p_spec,
        TRUE,
        COALESCE(p_summary, v_suggestion.diff_summary),
        v_parent_id
    )
    RETURNING version_id INTO v_new_version_id;

    CALL dag_engine.proc_load_dag_spec(p_spec);

    -- Camadas em vigor no deploy (#69): o Mermaid desta versão, depois que ela deixar de
    -- ser a ativa, não muda quando uma tabela for reclassificada (conduit.set_layer)
    UPDATE dag_engine.dag_versions
    SET resolved_layers = dag_engine.fn_spec_layers(p_spec)
    WHERE version_id = v_new_version_id;

    CALL dag_medallion.proc_upsert_change_cube(v_new_version_id);   -- cubo de mudança (#93, engine/14)

    RAISE NOTICE '✅ DAG "%" deployada como "%" (bump: %) — Version ID: % (parent: %)',
        v_dag_name,
        v_suggestion.suggested_tag,
        v_suggestion.recommended_bump,
        v_new_version_id,
        v_parent_id;

    FOREACH v_line IN ARRAY string_to_array(v_suggestion.diff_summary, E'\n') LOOP
        IF trim(v_line) != '' THEN RAISE NOTICE '   %', v_line; END IF;
    END LOOP;

    -- Contrato mais restrito (#37): runs que passavam podem falhar a partir desta versão
    SELECT string_agg(trim(l), '; ') INTO v_line
    FROM unnest(string_to_array(v_suggestion.diff_summary, E'\n')) l
    WHERE l LIKE '%] contrato de %(aperta)';
    IF v_line IS NOT NULL THEN
        RAISE WARNING 'DAG "%": contrato(s) mais restrito(s): %', v_dag_name, v_line
            USING HINT = 'Dados que passavam podem falhar a portão. Confira antes com conduit.check_contract(dag, tabela, data).';
    END IF;

    -- Chunking ligado numa task rápida (#55): cada chunk paga uma conexão de worker e
    -- um despacho, que numa task curta superam o ganho do paralelismo. Só avisa.
    -- Limite: dag_engine.chunk_min_task_ms (padrão 1000 ms); exige 3+ execuções.
    FOR v_line IN
        WITH ligados AS (
            SELECT t->>'task_name' AS task_name
            FROM jsonb_array_elements(p_spec->'tasks') t
            WHERE t ? 'chunk_config'
              AND NOT EXISTS (
                  SELECT 1
                  FROM dag_engine.dag_versions pv, jsonb_array_elements(pv.spec->'tasks') pt
                  WHERE pv.version_id = v_parent_id
                    AND pt->>'task_name' = t->>'task_name' AND pt ? 'chunk_config')
        ), hist AS (
            SELECT l.task_name, count(*) AS execucoes,
                   percentile_cont(0.5) WITHIN GROUP (ORDER BY h.duration_ms) AS p50_ms
            FROM ligados l
            JOIN LATERAL (
                SELECT f.duration_ms FROM dag_medallion.fato_task_exec f
                WHERE f.dag_name = v_dag_name AND f.task_name = l.task_name
                  AND f.final_status = 'SUCCESS' AND f.duration_ms IS NOT NULL
                ORDER BY f.run_date DESC LIMIT 30
            ) h ON TRUE
            GROUP BY l.task_name
        )
        SELECT format('💡 chunking em "%s": a task dura %s ms (mediana de %s execuções). Cada chunk '
                      'abre uma conexão de worker; abaixo de %s ms isso costuma custar mais do que o '
                      'paralelismo ganha. Compare wall e trabalho com conduit.task_performance(%L).',
                      h.task_name, round(h.p50_ms::NUMERIC), h.execucoes, v_min_ms, v_dag_name)
        FROM hist h
        WHERE h.execucoes >= 3 AND h.p50_ms < v_min_ms
        ORDER BY h.task_name
    LOOP
        RAISE NOTICE '%', v_line;
    END LOOP;
END;
$$;

-- 8.4 fn_diff_versions: compara a topologia de duas versões (como git diff para DAGs)
-- Detecta tarefas removidas, adicionadas, procedures alteradas e deps modificadas
CREATE OR REPLACE FUNCTION dag_engine.fn_diff_versions(
    p_v1 INT,
    p_v2 INT
) RETURNS TABLE (
    change_type TEXT,
    task_name   TEXT,
    detail      TEXT
) LANGUAGE sql AS $$
    -- Specs normalizados (fn_normalize_spec): atalho "trigger" e defaults não geram diferença.
    -- proc: "call_fn(call_args)" no formato atual; procedure_call em specs legados.
    -- deps com ordem irrelevante; config = demais chaves da task.
    WITH
    tasks AS (
        SELECT v.version_id,
               elem->>'task_name' AS task_name,
               COALESCE(
                   (elem->>'call_fn') || '(' || (
                       SELECT string_agg(a #>> '{}', ', ' ORDER BY o)
                       FROM jsonb_array_elements(elem->'call_args') WITH ORDINALITY x(a, o)
                   ) || ')',
                   elem->>'call_fn',
                   elem->>'procedure_call')                                    AS proc,
               (SELECT COALESCE(jsonb_agg(d ORDER BY d), '[]'::jsonb)
                FROM jsonb_array_elements_text(elem->'dependencies') d) AS deps,
               elem - 'task_name' - 'call_fn' - 'call_args' - 'dependencies' - 'procedure_call' AS config
        FROM dag_engine.dag_versions v,
             dag_engine.fn_normalize_spec(v.spec) AS n(spec),
             jsonb_array_elements(COALESCE(n.spec->'tasks', n.spec)) AS elem
        WHERE v.version_id IN (p_v1, p_v2)
    ),
    v1_tasks AS (SELECT * FROM tasks WHERE version_id = p_v1),
    v2_tasks AS (SELECT * FROM tasks WHERE version_id = p_v2)
    SELECT 'REMOVED'::TEXT, v1.task_name, v1.proc
    FROM v1_tasks v1 WHERE NOT EXISTS (SELECT 1 FROM v2_tasks v2 WHERE v2.task_name = v1.task_name)
    UNION ALL
    SELECT 'ADDED'::TEXT, v2.task_name, v2.proc
    FROM v2_tasks v2 WHERE NOT EXISTS (SELECT 1 FROM v1_tasks v1 WHERE v1.task_name = v2.task_name)
    UNION ALL
    SELECT 'PROC_CHANGED'::TEXT, v1.task_name,
           'era: ' || v1.proc || ' → agora: ' || v2.proc
    FROM v1_tasks v1 JOIN v2_tasks v2 ON v1.task_name = v2.task_name
    WHERE v1.proc IS DISTINCT FROM v2.proc
    UNION ALL
    SELECT 'DEPS_CHANGED'::TEXT, v1.task_name,
           'era: ' || v1.deps::text || ' → agora: ' || v2.deps::text
    FROM v1_tasks v1 JOIN v2_tasks v2 ON v1.task_name = v2.task_name
    WHERE v1.deps IS DISTINCT FROM v2.deps
    UNION ALL
    -- Só as chaves que mudaram (os defaults explícitos do spec normalizado ficam de fora)
    SELECT 'CONFIG_CHANGED'::TEXT, v1.task_name,
           'era: ' || COALESCE(jsonb_object_agg(k, v1.config->k) FILTER (WHERE v1.config ? k), '{}')::text
           || ' → agora: ' || COALESCE(jsonb_object_agg(k, v2.config->k) FILTER (WHERE v2.config ? k), '{}')::text
    FROM v1_tasks v1 JOIN v2_tasks v2 ON v1.task_name = v2.task_name
    CROSS JOIN LATERAL (SELECT jsonb_object_keys(v1.config) UNION SELECT jsonb_object_keys(v2.config)) ks(k)
    WHERE v1.config->k IS DISTINCT FROM v2.config->k
    GROUP BY v1.task_name;
$$;

-- 8.5 vw_version_lineage: árvore genealógica do pipeline com contagem de runs por versão
-- Fecha o loop de observabilidade: mostra quando cada versão foi deployada, o que mudou,
-- e quantas runs ela acumulou — permitindo correlacionar mudanças de topologia com
-- mudanças de performance nos dashboards gold do Medallion.
-- DROP CASCADE pois CREATE OR REPLACE VIEW não pode renomear colunas (ex: generation → dag_name)
DROP VIEW IF EXISTS dag_engine.vw_version_lineage CASCADE;
CREATE OR REPLACE VIEW dag_engine.vw_version_lineage AS
WITH RECURSIVE lineage AS (
    SELECT version_id, dag_name, version_tag, parent_version, deployed_at,
           change_summary, 0 AS generation
    FROM dag_engine.dag_versions
    WHERE parent_version IS NULL
    UNION ALL
    SELECT v.version_id, v.dag_name, v.version_tag, v.parent_version, v.deployed_at,
           v.change_summary, l.generation + 1
    FROM dag_engine.dag_versions v
    JOIN lineage l ON l.version_id = v.parent_version
)
SELECT
    dag_name,
    generation,
    repeat('  ', generation) || '└─ ' || version_tag  AS version_tree,
    version_id,
    deployed_at,
    change_summary,
    (SELECT COUNT(*) FROM dag_engine.dag_runs WHERE version_id = lineage.version_id) AS total_runs
FROM lineage
ORDER BY dag_name, deployed_at;
