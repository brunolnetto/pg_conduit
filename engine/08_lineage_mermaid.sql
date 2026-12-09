-- ==============================================================================
-- pg_conduit engine — 08_lineage_mermaid
-- ==============================================================================
-- Linhagem de tabelas via catálogo, fn_resolve_task_layer, vw_topological_sort,
-- rpt_historical_incidents e fn_dag_to_mermaid.
-- ==============================================================================

-- 8.5.0 Utilitários de Linhagem para o Mermaid
-- Extrai tabelas referenciadas por uma procedure
CREATE OR REPLACE FUNCTION dag_engine.fn_extract_tables_from_proc(
    p_proc_name TEXT
) RETURNS TABLE (table_schema TEXT, table_name TEXT)
LANGUAGE plpgsql AS $$
BEGIN
    IF to_regproc(p_proc_name) IS NULL THEN
        RAISE WARNING 'Procedure % não encontrada no catálogo.', p_proc_name;
        RETURN;
    END IF;

    -- Tabelas existentes lidas ou escritas pela rotina (mesma análise de fn_table_lineage)
    RETURN QUERY
    SELECT DISTINCT tl.table_schema, tl.table_name
    FROM dag_engine.fn_table_lineage(p_proc_name) tl
    ORDER BY 1, 2;
END;
$$;

-- fn_lineage_candidates: tabelas que o texto de uma rotina lê e escreve, pela leitura
-- do texto (sem conferir se existem). fn_table_lineage confere no catálogo certo: o
-- deste banco ou, numa rotina de executor remoto (#77), o do executor.
CREATE OR REPLACE FUNCTION dag_engine.fn_lineage_candidates(p_body TEXT)
RETURNS TABLE (direction TEXT, table_schema TEXT, table_name TEXT)
LANGUAGE sql IMMUTABLE AS $$
    -- WRITE: INSERT INTO, UPDATE, DELETE FROM, TRUNCATE
    SELECT DISTINCT 'WRITE'::TEXT,
        CASE WHEN m[1] LIKE '%.%' THEN split_part(m[1], '.', 1) ELSE 'public' END,
        CASE WHEN m[1] LIKE '%.%' THEN split_part(m[1], '.', 2) ELSE m[1]     END
    FROM regexp_matches(p_body,
        '(?:INSERT\s+INTO|UPDATE|DELETE\s+FROM|TRUNCATE(?:\s+TABLE)?)\s+([a-z_][a-z0-9_]*(?:\.[a-z_][a-z0-9_]*)?)',
        'gi') AS m
    UNION ALL
    -- READ: FROM, JOIN
    SELECT DISTINCT 'READ'::TEXT,
        CASE WHEN m[1] LIKE '%.%' THEN split_part(m[1], '.', 1) ELSE 'public' END,
        CASE WHEN m[1] LIKE '%.%' THEN split_part(m[1], '.', 2) ELSE m[1]     END
    FROM regexp_matches(p_body,
        '(?:FROM|JOIN)\s+([a-z_][a-z0-9_]*(?:\.[a-z_][a-z0-9_]*)?)',
        'gi') AS m
    WHERE m[1] NOT ILIKE 'pg_%'
      AND lower(m[1]) NOT IN (
          'public', 'information_schema', 'lateral', 'unnest',
          'jsonb_array_elements', 'jsonb_array_elements_text',
          'generate_series', 'regexp_matches', 'unnest'
      );
$$;

-- Mapeia linhagem e classifica direção (READ/WRITE) com validação contra pg_class
-- Rotina de executor remoto (#77), "executor:schema.rotina": o texto e as tabelas vêm
-- do catálogo do executor, e o schema sai como "executor:schema" (as tabelas de lá não
-- se confundem com as daqui). Executor fora do ar: NOTICE e linhagem vazia.
-- conduit.table_layers (engine/13) lê fn_table_lineage: sai antes e é recriada lá
DROP VIEW IF EXISTS conduit.table_layers;
DROP FUNCTION IF EXISTS dag_engine.fn_table_lineage(TEXT);
CREATE OR REPLACE FUNCTION dag_engine.fn_table_lineage(
    p_proc_name TEXT
) RETURNS TABLE (direction TEXT, table_schema TEXT, table_name TEXT)
LANGUAGE plpgsql AS $$
DECLARE
    v_body     TEXT;
    v_executor TEXT;
    v_proc     TEXT;
    v_cands    TEXT[];
    v_found    TEXT[];
BEGIN
    IF p_proc_name ~ '^[a-z_][a-z0-9_]*:' THEN
        v_executor := split_part(p_proc_name, ':', 1);
        v_proc     := substr(p_proc_name, length(v_executor) + 2);
        BEGIN
            SELECT string_agg(r->>'def', E'\n') INTO v_body
            FROM jsonb_array_elements(dag_engine.fn_remote_routine(v_executor, v_proc)) r;
            IF v_body IS NOT NULL THEN
                SELECT array_agg(DISTINCT c.table_schema || '.' || c.table_name) INTO v_cands
                FROM dag_engine.fn_lineage_candidates(v_body) c;
                SELECT string_to_array(r.found, ',') INTO v_found
                FROM dblink(dag_engine.fn_executor_dsn(v_executor), format(
                    $q$SELECT COALESCE(string_agg(n.nspname || '.' || c.relname, ','), '')
                       FROM pg_catalog.pg_class c JOIN pg_catalog.pg_namespace n ON n.oid = c.relnamespace
                       WHERE c.relkind IN ('r', 'p', 'v', 'm')
                         AND n.nspname || '.' || c.relname = ANY (%L::TEXT[])$q$,
                    COALESCE(v_cands, '{}'))) AS r(found TEXT);
            END IF;
        EXCEPTION WHEN OTHERS THEN
            RAISE NOTICE 'fn_table_lineage: não foi possível ler "%" no executor "%": %', v_proc, v_executor, SQLERRM;
            RETURN;
        END;
        IF v_body IS NULL THEN
            RAISE NOTICE 'fn_table_lineage: "%" não encontrada no executor "%".', v_proc, v_executor;
            RETURN;
        END IF;
        RETURN QUERY
        SELECT c.direction, v_executor || ':' || c.table_schema, c.table_name
        FROM dag_engine.fn_lineage_candidates(v_body) c
        WHERE c.table_schema || '.' || c.table_name = ANY (v_found);
        RETURN;
    END IF;

    -- to_regproc: NULL para rotina inexistente ou nome ambíguo (sobrecarga)
    SELECT pg_get_functiondef(oid) INTO v_body
    FROM pg_proc WHERE oid = to_regproc(p_proc_name);

    IF v_body IS NULL THEN
        RAISE NOTICE 'fn_table_lineage: "%" não encontrada no catálogo.', p_proc_name;
        RETURN;
    END IF;

    RETURN QUERY
    SELECT c.direction, c.table_schema, c.table_name
    FROM dag_engine.fn_lineage_candidates(v_body) c
    WHERE EXISTS (
        SELECT 1 FROM pg_class pc
        JOIN pg_namespace pn ON pn.oid = pc.relnamespace
        WHERE pn.nspname = c.table_schema
          AND pc.relname = c.table_name
          AND pc.relkind IN ('r','p','v','m')
    );
END;
$$;

-- ─────────────────────────────────────────────────────────────────────────────
-- fn_resolve_task_layer: infere a camada medallion pelo alvo de escrita (WRITE)
-- Hierarquia: Gold > Silver > Bronze > Semantic
-- ─────────────────────────────────────────────────────────────────────────────
CREATE OR REPLACE FUNCTION dag_engine.fn_resolve_task_layer(
    p_call_fn TEXT
) RETURNS TEXT LANGUAGE sql AS $$
    WITH writes AS (
        SELECT tl.table_schema, tl.table_name
        FROM dag_engine.fn_table_lineage(p_call_fn) tl
        WHERE tl.direction = 'WRITE'
    )
    SELECT CASE
        WHEN 'Gold'   IN (
            SELECT r.layer FROM dag_engine.table_layer_registry r
            JOIN writes w USING (table_schema, table_name)) THEN 'Gold'
        WHEN 'Silver' IN (
            SELECT r.layer FROM dag_engine.table_layer_registry r
            JOIN writes w USING (table_schema, table_name)) THEN 'Silver'
        WHEN 'Bronze' IN (
            SELECT r.layer FROM dag_engine.table_layer_registry r
            JOIN writes w USING (table_schema, table_name)) THEN 'Bronze'
        WHEN 'Semantic' IN (
            SELECT r.layer FROM dag_engine.table_layer_registry r
            JOIN writes w USING (table_schema, table_name)) THEN 'Semantic'
        ELSE NULL
    END;
$$;

-- fn_spec_layers (#69): camada de cada task de um spec, com a precedência da versão
-- ativa (layer do spec → camada da tabela escrita → ORCHESTRATION). O deploy grava o
-- resultado em dag_versions.resolved_layers; o Mermaid de versões antigas lê de lá.
ALTER TABLE dag_engine.dag_versions ADD COLUMN IF NOT EXISTS resolved_layers JSONB;

CREATE OR REPLACE FUNCTION dag_engine.fn_spec_layers(p_spec JSONB)
RETURNS JSONB LANGUAGE plpgsql STABLE AS $$
BEGIN
    RETURN (
        SELECT COALESCE(jsonb_object_agg(elem->>'task_name',
                   COALESCE(elem->>'layer', dag_engine.fn_resolve_task_layer(
                       dag_engine.fn_task_ref(elem->>'call_fn', elem->>'executor')), 'ORCHESTRATION')),
               '{}'::JSONB)
        FROM dag_engine.fn_normalize_spec(p_spec) AS n(spec),
             jsonb_array_elements(COALESCE(n.spec->'tasks', n.spec)) AS elem);
END;
$$;

-- Versões publicadas antes do snapshot: preenchidas com as camadas de agora (a melhor
-- informação disponível); a partir daqui ficam fixas
UPDATE dag_engine.dag_versions
SET resolved_layers = dag_engine.fn_spec_layers(spec)
WHERE resolved_layers IS NULL;

-- 8.5.2 vw_topological_sort: versão final com resolução automática de layer
DROP VIEW IF EXISTS dag_engine.vw_topological_sort CASCADE;
CREATE OR REPLACE VIEW dag_engine.vw_topological_sort AS
WITH RECURSIVE topo_sort AS (
    SELECT task_name, dag_name, call_fn, call_args, procedure_call,
           dependencies, layer, executor, 0 AS execution_level
    FROM dag_engine.tasks
    WHERE array_length(dependencies, 1) IS NULL OR array_length(dependencies, 1) = 0
    UNION ALL
    SELECT t.task_name, t.dag_name, t.call_fn, t.call_args, t.procedure_call,
           t.dependencies, t.layer, t.executor, ts.execution_level + 1
    FROM dag_engine.tasks t
    JOIN topo_sort ts ON ts.dag_name IS NOT DISTINCT FROM t.dag_name   -- dependências são do mesmo DAG
                     AND ts.task_name = ANY(t.dependencies)
    WHERE ts.execution_level < 100
)
SELECT
    task_name,
    dag_name,
    call_fn,
    call_args,
    procedure_call,
    dependencies,
    -- Override manual no spec tem precedência; fallback via WRITE target
    COALESCE(
        layer,
        dag_engine.fn_resolve_task_layer(dag_engine.fn_task_ref(call_fn, executor))
    ) AS layer,
    MAX(execution_level) AS topological_layer,
    executor   -- executor remoto (#77)
FROM topo_sort
GROUP BY task_name, dag_name, call_fn, call_args, procedure_call, dependencies, layer, executor
ORDER BY dag_name, topological_layer, task_name;

-- ============================================================
-- SEMANTIC 7b: rpt_historical_incidents — Classificação de Incidentes Históricos
-- ============================================================
-- Grain: 1 linha por (run_date, dag_name) onde ≥2 tasks ultrapassaram z_score > 2.
-- Classifica o tipo de incidente com base na topologia de dependências:
--   CASCADE       → tasks afetadas compartilham uma cadeia de dependência
--   INFRASTRUCTURE → tasks afetadas são paralelas (sem dependência entre si)
--   MIXED         → combinação de ambos os padrões
-- Uso: post-mortem, análise de padrão de incidentes, planejamento de capacidade.
DROP VIEW IF EXISTS dag_semantic.rpt_historical_incidents;
CREATE OR REPLACE VIEW dag_semantic.rpt_historical_incidents AS
WITH incident_days AS (
    SELECT
        run_date,
        dag_name,
        ARRAY_AGG(DISTINCT task_name ORDER BY task_name)               AS affected_task_arr,
        STRING_AGG(DISTINCT task_name, ', ' ORDER BY task_name)        AS affected_tasks,
        COUNT(DISTINCT task_name)                                      AS task_count,
        ROUND(MAX(z_score)::NUMERIC, 2)                                AS max_z_score,
        MAX(version_tag)                                               AS version_tag
    FROM dag_semantic.vw_anomaly_feed
    WHERE z_score > 2
    GROUP BY run_date, dag_name
    HAVING COUNT(DISTINCT task_name) >= 2
),
topo_data AS (
    SELECT dag_name, task_name, topological_layer, dependencies
    FROM dag_engine.vw_topological_sort
),
incident_enriched AS (
    SELECT
        id.run_date,
        id.dag_name,
        id.affected_task_arr,
        id.affected_tasks,
        id.task_count,
        id.max_z_score,
        id.version_tag,
        -- CASCADE: pelo menos uma task afetada depende de outra task afetada na mesma cadeia
        EXISTS (
            SELECT 1
            FROM topo_data t1
            WHERE t1.dag_name = id.dag_name
              AND t1.task_name = ANY(id.affected_task_arr)
              AND EXISTS (
                  SELECT 1 FROM topo_data t2
                  WHERE t2.dag_name = t1.dag_name
                    AND t2.task_name = ANY(id.affected_task_arr)
                    AND t2.task_name != t1.task_name
                    AND t2.task_name = ANY(t1.dependencies)
              )
        )                                                              AS has_chain,
        (
            SELECT COUNT(DISTINCT t.topological_layer)
            FROM topo_data t
            WHERE t.dag_name = id.dag_name
              AND t.task_name = ANY(id.affected_task_arr)
        )                                                              AS distinct_levels
    FROM incident_days id
)
SELECT
    run_date,
    dag_name,
    version_tag,
    task_count,
    max_z_score,
    affected_tasks,
    CASE
        WHEN has_chain AND distinct_levels > 1 THEN 'CASCADE'
        WHEN distinct_levels <= 1              THEN 'INFRASTRUCTURE'
        ELSE                                        'MIXED'
    END                                                                AS incident_type,
    CASE
        WHEN has_chain AND distinct_levels > 1
            THEN 'Identificar task raiz; bloquear propagação; checar dependências upstream'
        WHEN distinct_levels <= 1
            THEN 'Verificar recursos compartilhados: memória, I/O, conexões de banco'
        ELSE
            'Investigar task mais lenta; revisar fila de execução e resource contention'
    END                                                                AS recommended_action
FROM incident_enriched
ORDER BY run_date DESC, max_z_score DESC;

-- 8.5.1 fn_dag_to_mermaid: gera representação Mermaid da topologia de um DAG
DROP FUNCTION IF EXISTS dag_engine.fn_dag_to_mermaid(TEXT);
DROP FUNCTION IF EXISTS dag_engine.fn_dag_to_mermaid(TEXT, INT);
DROP FUNCTION IF EXISTS dag_engine.fn_dag_to_mermaid(TEXT, INT, BOOLEAN);
DROP FUNCTION IF EXISTS dag_engine.fn_dag_to_mermaid(TEXT, INT, BOOLEAN, BOOLEAN);
DROP FUNCTION IF EXISTS dag_engine.fn_dag_to_mermaid(TEXT, INT, BOOLEAN, BOOLEAN, BOOLEAN);

CREATE OR REPLACE FUNCTION dag_engine.fn_dag_to_mermaid(
    p_dag_name     TEXT,
    p_version_id   INT     DEFAULT NULL,
    p_show_health  BOOLEAN DEFAULT TRUE,
    p_show_tables  BOOLEAN DEFAULT FALSE,   -- modo lineage puro (comportamento anterior)
    p_show_lineage BOOLEAN DEFAULT FALSE    -- NOVO: overlay de lineage sobre topologia
) RETURNS TEXT
LANGUAGE plpgsql AS $$
DECLARE
    v_lines       TEXT[] := '{}';
    v_layer       INT;
    v_max_layer   INT;
    v_dep         TEXT;
    v_node_id     TEXT;
    v_dep_id      TEXT;
    v_class_list  TEXT;
    v_version_tag TEXT;
    v_title       TEXT;
    v_rec         RECORD;
    v_tbl_rec     RECORD;
    v_layer_rec   RECORD;
    v_lin_rec     RECORD;
    -- Conjuntos intermediários em memória (#74): tabelas temporárias não existem num
    -- hot standby, e o Mermaid precisa rodar na réplica
    v_topo        JSONB;
    v_lin         JSONB;
    v_tbl         JSONB;
    v_role        JSONB;
    v_colors TEXT[] := ARRAY[
        'fill:#4a90d9,stroke:#2c6ea5,color:#fff',
        'fill:#7db87d,stroke:#4a8c4a,color:#fff',
        'fill:#d4af37,stroke:#b8960e,color:#000',
        'fill:#e07b54,stroke:#b85a34,color:#fff',
        'fill:#9b59b6,stroke:#7d3c98,color:#fff',
        'fill:#a8a9ad,stroke:#7a7b7f,color:#000'
    ];
BEGIN
    IF p_version_id IS NOT NULL THEN
        SELECT version_tag INTO v_version_tag FROM dag_engine.dag_versions WHERE version_id = p_version_id;
        v_title := p_dag_name || ' · ' || COALESCE(v_version_tag, 'v?') || ' (snapshot)';
    ELSE
        SELECT version_tag INTO v_version_tag FROM dag_engine.dag_versions WHERE dag_name = p_dag_name AND is_active = TRUE;
        v_title := p_dag_name || ' · ' || COALESCE(v_version_tag, 'live');
    END IF;

    v_lines := array_append(v_lines, '%%{init: {"theme": "base"}}%%');
    v_lines := array_append(v_lines, 'graph LR');
    v_lines := array_append(v_lines, '    %% ' || v_title);

    IF p_version_id IS NULL THEN
        SELECT COALESCE(jsonb_agg(to_jsonb(x)), '[]') INTO v_topo FROM (
        SELECT v.task_name, v.topological_layer,
               COALESCE(v.layer, 'ORCHESTRATION'),
               dag_engine.fn_task_ref(v.call_fn, v.executor),
               v.procedure_call, v.dependencies
        FROM dag_engine.vw_topological_sort v
        WHERE v.dag_name = p_dag_name
        ) x(task_name, layer, sem_layer, call_fn, proc_call, deps);
    ELSE
        SELECT COALESCE(jsonb_agg(to_jsonb(x)), '[]') INTO v_topo FROM (
        WITH RECURSIVE spec_tasks AS (
            SELECT elem->>'task_name'      AS task_name,
                   dag_engine.fn_task_ref(elem->>'call_fn', elem->>'executor') AS call_fn,
                   elem->>'procedure_call' AS proc_call,
                   elem->>'layer'          AS spec_layer,
                   ARRAY(SELECT jsonb_array_elements_text(elem->'dependencies')) AS deps
            FROM dag_engine.dag_versions v,
                 dag_engine.fn_normalize_spec(v.spec) AS n(spec),
                 jsonb_array_elements(COALESCE(n.spec->'tasks', n.spec)) AS elem
            WHERE v.version_id = p_version_id
        ),
        topo AS (
            SELECT task_name, spec_layer, call_fn, proc_call, deps, 0 AS lvl
            FROM spec_tasks
            WHERE array_length(deps, 1) IS NULL OR array_length(deps, 1) = 0
            UNION ALL
            SELECT t.task_name, t.spec_layer, t.call_fn, t.proc_call, t.deps, ts.lvl + 1
            FROM spec_tasks t
            JOIN topo ts ON ts.task_name = ANY(t.deps)
            WHERE ts.lvl < 100
        )
        -- Versão histórica: as camadas gravadas no deploy (#69). Sem snapshot, a mesma
        -- precedência da versão ativa: layer do spec → camada da tabela → ORCHESTRATION
        SELECT task_name, MAX(lvl) AS layer,
               COALESCE((SELECT v.resolved_layers->>topo.task_name FROM dag_engine.dag_versions v
                         WHERE v.version_id = p_version_id AND NOT v.is_active),
                        spec_layer, dag_engine.fn_resolve_task_layer(call_fn), 'ORCHESTRATION'),
               call_fn, proc_call, deps
        FROM topo
        GROUP BY task_name, spec_layer, call_fn, proc_call, deps
        ) x(task_name, layer, sem_layer, call_fn, proc_call, deps);
    END IF;

    SELECT MAX(layer) INTO v_max_layer FROM jsonb_to_recordset(v_topo) AS _dag_mermaid_topo(task_name TEXT, layer INT, sem_layer TEXT, call_fn TEXT, proc_call TEXT, deps TEXT[]);
    IF v_max_layer IS NULL THEN
        RETURN '-- Nenhuma tarefa encontrada para o DAG "' || p_dag_name || '"';
    END IF;

    FOR v_layer IN 0..v_max_layer LOOP
        v_lines := array_append(v_lines, '    subgraph WAVE_' || v_layer || '["⚡ Wave ' || v_layer || CASE WHEN v_layer = 0 THEN ' · Roots"' ELSE '"' END || ']');
        FOR v_rec IN SELECT task_name FROM jsonb_to_recordset(v_topo) AS _dag_mermaid_topo(task_name TEXT, layer INT, sem_layer TEXT, call_fn TEXT, proc_call TEXT, deps TEXT[]) WHERE layer = v_layer ORDER BY task_name LOOP
            v_node_id := replace(replace(v_rec.task_name, '-', '_'), '.', '_');
            v_lines := array_append(v_lines, '        ' || v_node_id || '["' || v_rec.task_name || '"]');
        END LOOP;
        v_lines := array_append(v_lines, '    end');
    END LOOP;

    FOR v_rec IN SELECT task_name, deps FROM jsonb_to_recordset(v_topo) AS _dag_mermaid_topo(task_name TEXT, layer INT, sem_layer TEXT, call_fn TEXT, proc_call TEXT, deps TEXT[]) WHERE array_length(deps, 1) > 0 ORDER BY task_name LOOP
        v_node_id := replace(replace(v_rec.task_name, '-', '_'), '.', '_');
        FOREACH v_dep IN ARRAY v_rec.deps LOOP
            v_dep_id := replace(replace(v_dep, '-', '_'), '.', '_');
            v_lines := array_append(v_lines, '    ' || v_dep_id || ' --> ' || v_node_id);
        END LOOP;
    END LOOP;

    -- DAGs disparados em outros clusters (#79): um nó "remoto:dag" por task de disparo remoto
    FOR v_rec IN
        SELECT x->>'task_name' AS task_name, x->'call_args'->2->>'literal' AS remote,
               x->'call_args'->0->>'literal' AS child
        FROM dag_engine.dag_versions v,
             dag_engine.fn_normalize_spec(v.spec) AS n(spec),
             jsonb_array_elements(COALESCE(n.spec->'tasks', n.spec)) AS x
        WHERE v.dag_name = p_dag_name
          AND (v.version_id = p_version_id OR (p_version_id IS NULL AND v.is_active))
          AND x->>'call_fn' = 'conduit.trigger_dag' AND x->'call_args'->2->>'literal' IS NOT NULL
        ORDER BY 1
    LOOP
        v_node_id := replace(replace(v_rec.task_name, '-', '_'), '.', '_');
        v_dep_id  := 'REMOTE_' || translate(v_rec.remote || '_' || v_rec.child, '.:-', '___');
        v_lines := array_append(v_lines, '    ' || v_dep_id || '[/"🌐 ' || v_rec.remote || ':' || v_rec.child || '"/]');
        v_lines := array_append(v_lines, '    ' || v_node_id || ' -.-> ' || v_dep_id);
    END LOOP;

    IF p_show_tables THEN

        SELECT COALESCE(jsonb_agg(to_jsonb(x)), '[]') INTO v_lin FROM (
        SELECT t.task_name, tl.direction,
               tl.table_schema || '.' || tl.table_name,
               translate(tl.table_schema || '_' || tl.table_name, '.:', '__'),
               t.sem_layer
        FROM jsonb_to_recordset(v_topo) AS t(task_name TEXT, layer INT, sem_layer TEXT, call_fn TEXT, proc_call TEXT, deps TEXT[])
        CROSS JOIN LATERAL dag_engine.fn_table_lineage(COALESCE(
            t.call_fn,
            regexp_replace(t.proc_call, '^\s*(?:CALL|SELECT)\s+([^\s(]+)\s*\(.*$', '\1', 'i'))
        ) tl
        ) x(task_name, direction, tbl_fqn, tbl_nid, sem_layer);

        -- Cada tabela é declarada uma única vez: na camada da task que a escreve
        -- (ou, se só é lida, na primeira camada que a lê)
        SELECT COALESCE(jsonb_agg(to_jsonb(x)), '[]') INTO v_tbl FROM (
        SELECT DISTINCT ON (tbl_nid) tbl_nid, tbl_fqn, sem_layer
        FROM jsonb_to_recordset(v_lin) AS _dag_mermaid_lineage(task_name TEXT, direction TEXT, tbl_fqn TEXT, tbl_nid TEXT, sem_layer TEXT)
        WHERE sem_layer IS NOT NULL
        ORDER BY tbl_nid, (direction = 'WRITE') DESC, sem_layer
        ) x;

        FOR v_layer_rec IN SELECT DISTINCT sem_layer FROM jsonb_to_recordset(v_tbl) AS _dag_mermaid_tbl(tbl_nid TEXT, tbl_fqn TEXT, sem_layer TEXT) ORDER BY sem_layer LOOP
            v_lines := array_append(v_lines, '');
            v_lines := array_append(v_lines, '    subgraph ART_' || v_layer_rec.sem_layer || '["🥈 ' || v_layer_rec.sem_layer || '"]');
            FOR v_tbl_rec IN SELECT tbl_nid, tbl_fqn FROM jsonb_to_recordset(v_tbl) AS _dag_mermaid_tbl(tbl_nid TEXT, tbl_fqn TEXT, sem_layer TEXT) WHERE sem_layer = v_layer_rec.sem_layer ORDER BY tbl_nid LOOP
                v_lines := array_append(v_lines, '        ' || v_tbl_rec.tbl_nid || '[["' || v_tbl_rec.tbl_fqn || '"]]');
            END LOOP;
            v_lines := array_append(v_lines, '    end');
        END LOOP;

        FOR v_rec IN SELECT DISTINCT task_name, tbl_nid, direction FROM jsonb_to_recordset(v_lin) AS _dag_mermaid_lineage(task_name TEXT, direction TEXT, tbl_fqn TEXT, tbl_nid TEXT, sem_layer TEXT) ORDER BY 1, 2, 3 LOOP
            v_node_id := replace(replace(v_rec.task_name, '-', '_'), '.', '_');
            IF v_rec.direction = 'WRITE' THEN
                v_lines := array_append(v_lines, '    ' || v_node_id || ' -.-> ' || v_rec.tbl_nid);
            ELSE
                v_lines := array_append(v_lines, '    ' || v_rec.tbl_nid || ' -.-> ' || v_node_id);
            END IF;
        END LOOP;
    END IF;

    IF p_show_lineage AND NOT p_show_tables THEN

        -- Papel de cada tabela: escrita por alguma task → destino; só lida → fonte.
        -- Assim cada tabela vira um único nó.
        SELECT COALESCE(jsonb_agg(to_jsonb(x)), '[]') INTO v_role FROM (
        SELECT tl.table_schema,
               tl.table_schema || '.' || tl.table_name                     AS fqn,
               translate(tl.table_schema || '_' || tl.table_name, '.:', '__')  AS nid,
               CASE WHEN bool_or(tl.direction = 'WRITE') THEN 'TGT' ELSE 'SRC' END AS role
        FROM jsonb_to_recordset(v_topo) AS tp(task_name TEXT, layer INT, sem_layer TEXT, call_fn TEXT, proc_call TEXT, deps TEXT[])
        CROSS JOIN LATERAL dag_engine.fn_table_lineage(tp.call_fn) tl
        GROUP BY tl.table_schema, tl.table_name
        ) x;

        -- Subgraphs de fontes agrupadas por schema
        FOR v_layer_rec IN
            SELECT DISTINCT table_schema, 'SRC_' || translate(upper(table_schema), ':', '_') AS sg_id
            FROM jsonb_to_recordset(v_role) AS _dag_mermaid_role(table_schema TEXT, fqn TEXT, nid TEXT, role TEXT) WHERE role = 'SRC'
            ORDER BY table_schema
        LOOP
            v_lines := array_append(v_lines,
                '    subgraph ' || v_layer_rec.sg_id ||
                '["📥 ' || v_layer_rec.table_schema || '"]');
            FOR v_tbl_rec IN
                SELECT fqn, nid FROM jsonb_to_recordset(v_role) AS _dag_mermaid_role(table_schema TEXT, fqn TEXT, nid TEXT, role TEXT)
                WHERE role = 'SRC' AND table_schema = v_layer_rec.table_schema
                ORDER BY fqn
            LOOP
                v_lines := array_append(v_lines,
                    '        ' || v_tbl_rec.nid || '[("' || v_tbl_rec.fqn || '")]');
            END LOOP;
            v_lines := array_append(v_lines, '    end');
            v_lines := array_append(v_lines, '');
        END LOOP;

        -- Subgraphs de destinos agrupados por schema
        FOR v_layer_rec IN
            SELECT DISTINCT table_schema, 'TGT_' || translate(upper(table_schema), ':', '_') AS sg_id
            FROM jsonb_to_recordset(v_role) AS _dag_mermaid_role(table_schema TEXT, fqn TEXT, nid TEXT, role TEXT) WHERE role = 'TGT'
            ORDER BY table_schema
        LOOP
            v_lines := array_append(v_lines,
                '    subgraph ' || v_layer_rec.sg_id ||
                '["📤 ' || v_layer_rec.table_schema || '"]');
            FOR v_tbl_rec IN
                SELECT fqn, nid FROM jsonb_to_recordset(v_role) AS _dag_mermaid_role(table_schema TEXT, fqn TEXT, nid TEXT, role TEXT)
                WHERE role = 'TGT' AND table_schema = v_layer_rec.table_schema
                ORDER BY fqn
            LOOP
                v_lines := array_append(v_lines,
                    '        ' || v_tbl_rec.nid || '[["' || v_tbl_rec.fqn || '"]]');
            END LOOP;
            v_lines := array_append(v_lines, '    end');
            v_lines := array_append(v_lines, '');
        END LOOP;

        -- Arestas pontilhadas de lineage
        v_lines := array_append(v_lines, '    %% Lineage edges');
        FOR v_lin_rec IN
            SELECT DISTINCT
                translate(tl.table_schema || '_' || tl.table_name, '.:', '__') AS tbl_nid,
                replace(replace(tp.task_name, '-', '_'), '.', '_')          AS task_nid,
                tl.direction
            FROM jsonb_to_recordset(v_topo) AS tp(task_name TEXT, layer INT, sem_layer TEXT, call_fn TEXT, proc_call TEXT, deps TEXT[])
            CROSS JOIN LATERAL dag_engine.fn_table_lineage(tp.call_fn) tl
            ORDER BY tl.direction, task_nid, tbl_nid
        LOOP
            IF v_lin_rec.direction = 'READ' THEN
                v_lines := array_append(v_lines,
                    '    ' || v_lin_rec.tbl_nid || ' -. r .-> ' || v_lin_rec.task_nid);
            ELSE
                v_lines := array_append(v_lines,
                    '    ' || v_lin_rec.task_nid || ' -. w .-> ' || v_lin_rec.tbl_nid);
            END IF;
        END LOOP;

        -- Estilos dos nós de tabela
        v_lines := array_append(v_lines,
            '    classDef src_tbl fill:#f8f9fa,stroke:#6c757d,color:#555,stroke-dasharray:4');
        v_lines := array_append(v_lines,
            '    classDef tgt_tbl fill:#e8f5e9,stroke:#4caf50,color:#1b5e20,stroke-width:2px');
        SELECT string_agg(nid, ',' ORDER BY nid) INTO v_class_list FROM jsonb_to_recordset(v_role) AS _dag_mermaid_role(table_schema TEXT, fqn TEXT, nid TEXT, role TEXT) WHERE role = 'SRC';
        IF v_class_list IS NOT NULL THEN v_lines := array_append(v_lines, '    class ' || v_class_list || ' src_tbl'); END IF;
        SELECT string_agg(nid, ',' ORDER BY nid) INTO v_class_list FROM jsonb_to_recordset(v_role) AS _dag_mermaid_role(table_schema TEXT, fqn TEXT, nid TEXT, role TEXT) WHERE role = 'TGT';
        IF v_class_list IS NOT NULL THEN v_lines := array_append(v_lines, '    class ' || v_class_list || ' tgt_tbl'); END IF;

    END IF;

    FOR v_layer IN 0..v_max_layer LOOP
        v_lines := array_append(v_lines, '    classDef wave' || v_layer || ' ' || v_colors[LEAST(v_layer + 1, array_length(v_colors, 1))]);
        SELECT string_agg(replace(replace(task_name, '-', '_'), '.', '_'), ',') INTO v_class_list FROM jsonb_to_recordset(v_topo) AS _dag_mermaid_topo(task_name TEXT, layer INT, sem_layer TEXT, call_fn TEXT, proc_call TEXT, deps TEXT[]) WHERE layer = v_layer;
        IF v_class_list IS NOT NULL THEN v_lines := array_append(v_lines, '    class ' || v_class_list || ' wave' || v_layer); END IF;
    END LOOP;

    IF p_show_health THEN
        v_lines := array_append(v_lines, '    classDef health_ok fill:#2ecc71,stroke:#27ae60,color:#000');
        v_lines := array_append(v_lines, '    classDef health_warn fill:#f39c12,stroke:#d68910,color:#000');
        v_lines := array_append(v_lines, '    classDef health_critical fill:#e74c3c,stroke:#cb4335,color:#fff');
        v_lines := array_append(v_lines, '    classDef health_calibrating fill:#5dade2,stroke:#2e86c1,color:#000');
        -- Uma classe por rótulo de dag_medallion.fn_health_label (#145; antes o CASE procurava
        -- ANOMALIA/MODERADO, que o rótulo nunca tem, e toda task saía health_ok). Task sem
        -- execução não aparece em fn_engine_health e fica só com a classe da wave.
        FOR v_rec IN SELECT t.task_name,
                            CASE g.health_label WHEN '🟢 SAUDÁVEL'   THEN 'health_ok'
                                                WHEN '🟡 ATENÇÃO'    THEN 'health_warn'
                                                WHEN '🔴 CRÍTICO'    THEN 'health_critical'
                                                WHEN '🔵 CALIBRANDO' THEN 'health_calibrating' END AS health_class
                     FROM jsonb_to_recordset(v_topo) AS t(task_name TEXT, layer INT, sem_layer TEXT, call_fn TEXT, proc_call TEXT, deps TEXT[])
                     JOIN dag_semantic.fn_engine_health(ARRAY[p_dag_name]) g ON g.task_name = t.task_name
                     ORDER BY t.task_name LOOP
            CONTINUE WHEN v_rec.health_class IS NULL;
            v_node_id := replace(replace(v_rec.task_name, '-', '_'), '.', '_');
            v_lines := array_append(v_lines, '    class ' || v_node_id || ' ' || v_rec.health_class);
        END LOOP;
    END IF;

    RETURN array_to_string(v_lines, E'\n');
END;
$$;

-- ─────────────────────────────────────────────────────────────────────────────
-- Checagem de dependencies contra a linhagem de tabelas (como o ref() do dbt)
-- ─────────────────────────────────────────────────────────────────────────────
-- fn_task_lineage: linhagem de uma task para a checagem. Vazia para rotinas do motor
-- (conduit.trigger_dag, dag_engine.proc_noop), inexistentes ou sobrecarregadas
-- (to_regproc NULL), sem o NOTICE de fn_table_lineage. A leitura de uma view inclui,
-- recursivamente, as tabelas que ela lê. A escrita numa tabela com chave estrangeira
-- gera FK_READ da tabela referenciada: a constraint a lê, mas só a linha referenciada,
-- então FK_READ conta como tabela em comum (NO_SHARED_TABLE) e não como consumo
-- (MISSING_DEPENDENCY), já que tasks podem escrever fatias disjuntas da tabela referenciada.
CREATE OR REPLACE FUNCTION dag_engine.fn_task_lineage(p_call_fn TEXT)
RETURNS TABLE (direction TEXT, table_schema TEXT, table_name TEXT)
LANGUAGE plpgsql STABLE AS $$
BEGIN
    IF p_call_fn ~ '^[a-z_][a-z0-9_]*:' THEN
        -- Rotina de executor remoto (#77): a linhagem lida no catálogo de lá
        RETURN QUERY SELECT tl.direction, tl.table_schema, tl.table_name
                     FROM dag_engine.fn_table_lineage(p_call_fn) tl;
        RETURN;
    END IF;
    IF p_call_fn IS NULL OR split_part(p_call_fn, '.', 1) IN ('conduit', 'dag_engine')
       OR to_regproc(p_call_fn) IS NULL THEN
        RETURN;
    END IF;
    -- Leitura de uma view (ou materialized view) é leitura das tabelas sob ela
    RETURN QUERY
    WITH RECURSIVE base AS (
        SELECT tl.direction, c.oid, tl.table_schema, tl.table_name
        FROM dag_engine.fn_table_lineage(p_call_fn) tl
        JOIN pg_namespace n ON n.nspname = tl.table_schema
        JOIN pg_class c ON c.relnamespace = n.oid AND c.relname = tl.table_name
        UNION
        SELECT 'READ', dc.oid, dn.nspname::TEXT COLLATE "default", dc.relname::TEXT COLLATE "default"
        FROM base b
        JOIN pg_rewrite rw ON rw.ev_class = b.oid
        JOIN pg_depend d   ON d.classid = 'pg_rewrite'::regclass AND d.objid = rw.oid
                          AND d.refclassid = 'pg_class'::regclass AND d.refobjid <> b.oid
        JOIN pg_class dc   ON dc.oid = d.refobjid AND dc.relkind IN ('r', 'p', 'v', 'm')
        JOIN pg_namespace dn ON dn.oid = dc.relnamespace
        WHERE b.direction = 'READ'
    )
    SELECT DISTINCT b.direction, b.table_schema, b.table_name FROM base b
    UNION
    -- Escrever numa tabela com chave estrangeira lê a tabela referenciada (FK_READ)
    SELECT 'FK_READ', rn.nspname::TEXT, rc.relname::TEXT
    FROM base b
    JOIN pg_constraint fk ON fk.conrelid = b.oid AND fk.contype = 'f' AND fk.confrelid <> b.oid
    JOIN pg_class rc      ON rc.oid = fk.confrelid
    JOIN pg_namespace rn  ON rn.oid = rc.relnamespace
    WHERE b.direction = 'WRITE';
END;
$$;

-- fn_lineage_findings: confere as dependencies de um spec com o que as rotinas leem e
-- escrevem (fn_table_lineage). Trabalha no spec normalizado, antes da expansão de chunks
-- (chunks da mesma task são a mesma rotina). Uma task que dispara um DAG filho
-- (conduit.trigger_dag) lê e escreve o que as tasks dos DAGs que ele alcança leem e
-- escrevem (versões ativas). Achados:
--   MISSING_DEPENDENCY  (A) a task lê uma tabela que outra task do mesmo DAG escreve, e
--                           não depende dela (direta ou indiretamente)
--   MISSING_DAG_ORDER   (B) idem num orquestrador: o DAG disparado por uma task lê o que
--                           o DAG disparado por outra escreve, fora de ordem
--   NO_SHARED_TABLE     (C) dependência declarada entre tasks com linhagem e sem tabela
--                           em comum (FK, portão de validação, só de ordem): informativo
-- Ler uma tabela que a própria task (ou o próprio DAG filho) escreve não conta como
-- consumo: cobre DELETE FROM (que o parser também vê como leitura), o padrão
-- Yesterday + Today e tasks que escrevem fatias disjuntas da mesma tabela.
CREATE OR REPLACE FUNCTION dag_engine.fn_lineage_findings(p_spec JSONB)
RETURNS TABLE (finding TEXT, task_name TEXT, dependency TEXT, table_name TEXT, detail TEXT)
LANGUAGE sql STABLE AS $$
    WITH RECURSIVE
    spec AS (SELECT dag_engine.fn_normalize_spec(p_spec) AS s),
    t AS (
        SELECT x->>'task_name' AS tn,
               dag_engine.fn_task_ref(x->>'call_fn', x->>'executor') AS fn,
               -- Disparo remoto (#79): o DAG é de outro cluster, sem linhagem aqui
               CASE WHEN x->>'call_fn' = 'conduit.trigger_dag' AND x->'call_args'->2->>'literal' IS NULL
                    THEN x->'call_args'->0->>'literal' END AS child,
               ARRAY(SELECT jsonb_array_elements_text(x->'dependencies')) AS deps
        FROM spec, jsonb_array_elements(COALESCE(spec.s->'tasks', spec.s)) x
    ),
    -- DAGs alcançados por cada task de disparo (o filho e, recursivamente, os netos)
    sub(tn, dag, path) AS (
        SELECT tn, child, ARRAY[child] FROM t WHERE child IS NOT NULL
        UNION ALL
        SELECT s.tn, dt.call_args->0->>'literal', s.path || (dt.call_args->0->>'literal')
        FROM sub s JOIN dag_engine.tasks dt ON dt.dag_name = s.dag
        WHERE dt.call_fn = 'conduit.trigger_dag'
          AND dt.call_args->2->>'literal' IS NULL
          AND NOT (dt.call_args->0->>'literal') = ANY (s.path)
    ),
    fns AS (
        SELECT tn, fn, NULL::TEXT AS via FROM t WHERE child IS NULL
        UNION
        SELECT s.tn, dag_engine.fn_task_ref(dt.call_fn, dt.executor), s.dag
        FROM sub s JOIN dag_engine.tasks dt ON dt.dag_name = s.dag
        WHERE dt.call_fn <> 'conduit.trigger_dag'
    ),
    lin AS (
        SELECT DISTINCT f.tn, l.direction, l.table_schema || '.' || l.table_name AS tbl, f.via
        FROM (SELECT DISTINCT tn, fn, via FROM fns) f
        CROSS JOIN LATERAL dag_engine.fn_task_lineage(f.fn) l
    ),
    anc(tn, a) AS (
        SELECT tn, unnest(deps) FROM t
        UNION
        SELECT anc.tn, unnest(t.deps) FROM anc JOIN t ON t.tn = anc.a
    ),
    reads AS (
        SELECT DISTINCT r.tn, r.tbl, r.via FROM lin r
        WHERE r.direction = 'READ'
          AND NOT EXISTS (SELECT 1 FROM lin w
                          WHERE w.tn = r.tn AND w.direction = 'WRITE' AND w.tbl = r.tbl)
    ),
    writes AS (SELECT DISTINCT tn, tbl, via FROM lin WHERE direction = 'WRITE'),
    missing AS (
        SELECT CASE WHEN r.via IS NULL AND w.via IS NULL THEN 'MISSING_DEPENDENCY'
                    ELSE 'MISSING_DAG_ORDER' END AS finding,
               r.tn, w.tn AS dep, r.tbl,
               string_agg(DISTINCT format('%s lê, %s escreve',
                   COALESCE('o DAG ' || r.via, 'a task'), COALESCE('o DAG ' || w.via, 'a task')), '; ') AS detail
        FROM reads r JOIN writes w ON w.tbl = r.tbl AND w.tn <> r.tn
        WHERE NOT EXISTS (SELECT 1 FROM anc WHERE anc.tn = r.tn AND anc.a = w.tn)
        GROUP BY 1, 2, 3, 4
    ),
    unused AS (
        SELECT 'NO_SHARED_TABLE'::TEXT, t.tn, d.dep, NULL::TEXT,
               'dependência de controle: nenhuma tabela lida ou escrita pelas duas'::TEXT
        FROM t CROSS JOIN LATERAL unnest(t.deps) d(dep)
        WHERE EXISTS (SELECT 1 FROM lin WHERE lin.tn = t.tn)
          AND EXISTS (SELECT 1 FROM lin WHERE lin.tn = d.dep)
          AND NOT EXISTS (SELECT 1 FROM lin a JOIN lin b ON a.tbl = b.tbl
                          WHERE a.tn = t.tn AND b.tn = d.dep)
    )
    SELECT * FROM missing
    UNION ALL
    SELECT * FROM unused
    ORDER BY 1, 2, 3, 4;
$$;
