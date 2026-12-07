-- ==============================================================================
-- pg_conduit engine — 01_bootstrap
-- ==============================================================================
-- Extensões (pg_cron opcional, dblink), schema dag_engine, tabela tasks,
-- fn_build_call_sql, proc_noop, trigger anti-ciclo, table_layer_registry.
-- ==============================================================================

-- 1. Habilitamos extensões (pg_cron é opcional — requer shared_preload_libraries='pg_cron' no postgresql.conf)
DO $$
BEGIN
    CREATE EXTENSION IF NOT EXISTS pg_cron;
EXCEPTION WHEN OTHERS THEN
    RAISE NOTICE '⚠️  pg_cron não disponível (%). Agendamento automático desabilitado — chame fn_check_alerts() manualmente.', SQLERRM;
END $$;
CREATE EXTENSION IF NOT EXISTS dblink;

CREATE SCHEMA IF NOT EXISTS dag_engine;

-- 2. TABELA DE TAREFAS (A definição do nosso DAG Topológico)
CREATE TABLE IF NOT EXISTS dag_engine.tasks (
    task_id SERIAL PRIMARY KEY,
    task_name VARCHAR(100) NOT NULL,  -- único dentro do DAG: (dag_name, task_name)
    dag_name  VARCHAR(100),           -- nome do DAG/manifest ao qual esta task pertence
    procedure_call TEXT NOT NULL, 
    dependencies VARCHAR(100)[] DEFAULT '{}', -- Array de dependências topológicas (Quais tarefas precisam rodar antes?)
    max_retries INT DEFAULT 0,
    retry_delay_seconds INT DEFAULT 5,
    medallion_layer VARCHAR(25),      -- NOVO: Camada Medallion (BRONZE, SILVER, GOLD, etc.)
    sla_ms_override BIGINT DEFAULT NULL       -- NOVO: Âncora externa de SLA (manual)
);

-- Migração: garante coluna dag_name em tabelas que possam ter sido criadas antes deste campo
ALTER TABLE dag_engine.tasks ADD COLUMN IF NOT EXISTS dag_name VARCHAR(100);
ALTER TABLE dag_engine.tasks ADD COLUMN IF NOT EXISTS medallion_layer VARCHAR(25);
ALTER TABLE dag_engine.tasks ADD COLUMN IF NOT EXISTS call_fn   TEXT;
ALTER TABLE dag_engine.tasks ADD COLUMN IF NOT EXISTS call_args JSONB NOT NULL DEFAULT '["$1"]';
ALTER TABLE dag_engine.tasks ADD COLUMN IF NOT EXISTS layer     TEXT;
-- medallion_layer: obsoleta, só para leitura compatível; espelha layer (a chave
-- "medallion_layer" do manifest é sinônimo de "layer", ver fn_normalize_spec)
ALTER TABLE dag_engine.tasks ALTER COLUMN medallion_layer TYPE TEXT;
CREATE INDEX IF NOT EXISTS idx_tasks_dag_name ON dag_engine.tasks(dag_name);

-- task_name tem escopo de DAG (#28): a chave é (dag_name, task_name). Bancos antigos
-- tinham UNIQUE(task_name) — e a FK legada de task_instances, que dependia dele.
DO $$ BEGIN
    IF to_regclass('dag_engine.task_instances') IS NOT NULL THEN
        ALTER TABLE dag_engine.task_instances DROP CONSTRAINT IF EXISTS task_instances_task_name_fkey;
    END IF;
    ALTER TABLE dag_engine.tasks DROP CONSTRAINT IF EXISTS tasks_task_name_key;
    IF NOT EXISTS (SELECT 1 FROM pg_constraint WHERE conname = 'tasks_dag_name_task_name_key') THEN
        ALTER TABLE dag_engine.tasks ADD CONSTRAINT tasks_dag_name_task_name_key UNIQUE (dag_name, task_name);
    END IF;
END $$;

-- Migração 3: UNLOGGED para tabelas de estado transitório
-- Reduz WAL em 60-80% para dados efêmeros por run (descartáveis em crash/catchup)
-- As tabelas analíticas finais mantêm logging: dag_runs, dag_versions, fato_task_exec
-- Cada ALTER é guardado: executa somente se a tabela ainda for LOGGED (p=permanent),
-- evitando o AccessExclusiveLock desnecessário quando já é UNLOGGED (u).
DO $$
DECLARE r RECORD;
BEGIN
    FOR r IN
        SELECT schemaname, tablename FROM (VALUES
            ('dag_engine',    'task_instances'),
            ('dag_engine',    'state_transitions'),
            ('dag_engine',    'async_workers'),
            ('dag_medallion', 'brnz_task_instances_snap'),
            ('dag_medallion', 'brnz_state_transitions_snap')
        ) AS t(schemaname, tablename)
        JOIN pg_class c ON c.relname = t.tablename
        JOIN pg_namespace n ON n.oid = c.relnamespace AND n.nspname = t.schemaname
        WHERE c.relpersistence = 'p'   -- somente se ainda LOGGED
    LOOP
        EXECUTE format('ALTER TABLE %I.%I SET UNLOGGED', r.schemaname, r.tablename);
    END LOOP;
END $$;

-- Trigger de sincronização: mantém procedure_call derivada de call_fn/call_args
-- para retrocompatibilidade com views e procedures que ainda a referenciam.
CREATE OR REPLACE FUNCTION dag_engine.trg_sync_procedure_call()
RETURNS TRIGGER LANGUAGE plpgsql AS $$
BEGIN
    IF NEW.call_fn IS NOT NULL THEN
        NEW.procedure_call := 'CALL ' || NEW.call_fn || '(' ||
            COALESCE(
                (SELECT string_agg(arg #>> '{}', ', ' ORDER BY ordinality)
                 FROM jsonb_array_elements(COALESCE(NEW.call_args, '["$1"]'::JSONB))
                      WITH ORDINALITY AS arr(arg, ordinality)),
                ''
            ) || ')';
    END IF;
    RETURN NEW;
END;
$$;

DROP TRIGGER IF EXISTS trg_sync_procedure_call ON dag_engine.tasks;
CREATE TRIGGER trg_sync_procedure_call
BEFORE INSERT OR UPDATE OF call_fn, call_args ON dag_engine.tasks
FOR EACH ROW EXECUTE PROCEDURE dag_engine.trg_sync_procedure_call();

-- fn_build_call_sql: constrói o SQL de execução a partir de call_fn, call_args e p_date
-- Substitui o REPLACE(procedure_call, '$1', ...) usado anteriormente em proc_run_dag.
-- Detecta prokind via pg_proc: 'p' (procedure) → CALL, demais (função) → SELECT.
-- Também aceita p_chunk_index + p_chunk_config para substituir o token $chunk_filter
-- com o predicado de hash modular concreto quando method=hash.
CREATE OR REPLACE FUNCTION dag_engine.fn_build_call_sql(
    p_call_fn      TEXT,
    p_call_args    JSONB,
    p_date         DATE,
    p_chunk_index  INT  DEFAULT NULL,
    p_chunk_config JSONB DEFAULT NULL
) RETURNS TEXT LANGUAGE plpgsql STABLE AS $$
DECLARE
    v_kind        CHAR;
    v_args        TEXT;
BEGIN
    SELECT prokind INTO v_kind
    FROM pg_catalog.pg_proc
    WHERE proname = split_part(p_call_fn, '.', 2)
      AND pronamespace = (SELECT oid FROM pg_namespace
                          WHERE nspname = split_part(p_call_fn, '.', 1))
      AND pronargs >= jsonb_array_length(COALESCE(p_call_args, '["$1"]'::JSONB))
      AND (pronargs - pronargdefaults) <= jsonb_array_length(COALESCE(p_call_args, '["$1"]'::JSONB))
    LIMIT 1;

    -- Fallback: tenta sem qualificador de schema
    IF v_kind IS NULL THEN
        SELECT prokind INTO v_kind FROM pg_catalog.pg_proc
        WHERE oid = p_call_fn::regproc;
    END IF;

    v_args := dag_engine.fn_build_call_args(p_call_args, p_date, p_chunk_index, p_chunk_config);

    -- 'p' = procedure → CALL; qualquer outro prokind (f/w/a) → SELECT
    RETURN CASE v_kind
        WHEN 'p' THEN 'CALL ' || p_call_fn || '(' || v_args || ')'
        ELSE           'SELECT ' || p_call_fn || '(' || v_args || ')'
    END;
END;
$$;

-- fn_build_call_args: a lista de argumentos da chamada (call_args renderizados com a data,
-- o filtro do chunk hash e a janela do chunk range). fn_build_call_sql a usa para montar
-- o CALL/SELECT local; uma task num executor remoto (#77) envia só os argumentos, e o
-- executor decide CALL ou SELECT pelo próprio catálogo.
CREATE OR REPLACE FUNCTION dag_engine.fn_build_call_args(
    p_call_args    JSONB,
    p_date         DATE,
    p_chunk_index  INT   DEFAULT NULL,
    p_chunk_config JSONB DEFAULT NULL
) RETURNS TEXT LANGUAGE plpgsql STABLE AS $$
DECLARE
    v_chunk_filter TEXT := '';
    v_range_start  TEXT := '';
    v_range_end    TEXT := '';
    v_column       TEXT;
    v_buckets      INT;
    v_step         INTERVAL;
BEGIN
    -- Constrói predicado de hash modular se method=hash (token $chunk_filter, que exige
    -- "column"; sem ela a rotina filtra sozinha com conduit.in_chunk)
    IF p_chunk_index IS NOT NULL
       AND p_chunk_config IS NOT NULL
       AND (p_chunk_config->>'method') = 'hash'
       AND p_chunk_config ? 'column'
    THEN
        v_column  := p_chunk_config->>'column';
        v_buckets := (p_chunk_config->>'buckets')::INT;
        -- hashtext() tem sinal: sem a máscara, restos negativos não caem em nenhum bucket
        v_chunk_filter := format('(hashtext(%I::text) & 2147483647) %% %s = %s', v_column, v_buckets, p_chunk_index);
    END IF;

    -- Janela de tempo do chunk se method=range (padrão): divide o dia em N faixas
    -- [range_start, range_end] contíguas e inclusivas — cada uma termina 1 microssegundo
    -- antes da seguinte, então "ts BETWEEN $range_start AND $range_end" cobre o dia
    -- inteiro sem lacunas nem sobreposição.
    IF p_chunk_index IS NOT NULL
       AND p_chunk_config IS NOT NULL
       AND COALESCE(p_chunk_config->>'method', 'range') = 'range'
    THEN
        v_buckets     := COALESCE((p_chunk_config->>'buckets')::INT, 4);
        v_step        := INTERVAL '1 day' / v_buckets;
        v_range_start := (p_date::TIMESTAMP + v_step * p_chunk_index)::TEXT;
        v_range_end   := (CASE WHEN p_chunk_index = v_buckets - 1 THEN p_date::TIMESTAMP + INTERVAL '1 day'
                               ELSE p_date::TIMESTAMP + v_step * (p_chunk_index + 1)
                          END - INTERVAL '1 microsecond')::TEXT;
    END IF;

    RETURN COALESCE(
        (SELECT string_agg(
            dag_engine.fn_render_call_arg(arg, p_date, v_chunk_filter, v_range_start, v_range_end),
            ', '
            ORDER BY ordinality
        )
        FROM jsonb_array_elements(COALESCE(p_call_args, '["$1"]'::JSONB))
             WITH ORDINALITY AS arr(arg, ordinality)),
        ''
    );
END;
$$;

-- Executor remoto da task (#77; dag_engine.executors, engine/10). NULL: roda neste banco.
ALTER TABLE dag_engine.tasks ADD COLUMN IF NOT EXISTS executor TEXT;

-- fn_task_ref: como uma task aparece para a linhagem: "executor:schema.rotina" numa
-- task remota (#77), "schema.rotina" numa local
CREATE OR REPLACE FUNCTION dag_engine.fn_task_ref(p_call_fn TEXT, p_executor TEXT)
RETURNS TEXT LANGUAGE sql IMMUTABLE AS $$
    SELECT COALESCE(p_executor || ':', '') || p_call_fn;
$$;

-- proc_noop: stub para tasks de orquestração pura sem operação real (ex: 9_envio_relatorio).
-- Aceita p_date opcionalmente para compatibilidade com call_args: ["$1"].
CREATE OR REPLACE PROCEDURE dag_engine.proc_noop(p_date DATE DEFAULT NULL)
LANGUAGE plpgsql AS $$
BEGIN
    -- Tarefa de orquestração pura: sem operação.
    NULL;
END;
$$;

-- Protege contra inserção de deadlocks e dependências circulares na arvore
CREATE OR REPLACE FUNCTION dag_engine.trg_prevent_cycles() RETURNS TRIGGER AS $$
DECLARE
    v_has_cycle BOOLEAN;
BEGIN
    IF NEW.task_name = ANY(NEW.dependencies) THEN
        RAISE EXCEPTION 'Acyclic DAG Error: % cannot depend on itself', NEW.task_name;
    END IF;

    WITH RECURSIVE dep_tree AS (
        SELECT dep as ancestor, 1 AS depth FROM unnest(NEW.dependencies) as dep
        UNION ALL
        SELECT parent_dep as ancestor, dt.depth + 1
        FROM dag_engine.tasks t
        JOIN dep_tree dt ON dt.ancestor = t.task_name
                        AND t.dag_name IS NOT DISTINCT FROM NEW.dag_name,
        unnest(t.dependencies) as parent_dep
        WHERE dt.depth < 100 -- Segurança adicional caso a view seja adulterada
    )
    SELECT EXISTS (SELECT 1 FROM dep_tree WHERE ancestor = NEW.task_name)
    INTO v_has_cycle;

    IF v_has_cycle THEN
        RAISE EXCEPTION 'Acyclic DAG Error: Cyclic dependency detected for %!', NEW.task_name;
    END IF;
    RETURN NEW;
END;
$$ LANGUAGE plpgsql;

DROP TRIGGER IF EXISTS trg_check_cycles ON dag_engine.tasks;
CREATE TRIGGER trg_check_cycles
BEFORE INSERT OR UPDATE ON dag_engine.tasks
FOR EACH ROW EXECUTE PROCEDURE dag_engine.trg_prevent_cycles();

-- 2.2 TOPOLOGICAL SORTING (Ordens de Execução e Waves Paralelas)
-- Mapeia a árvore gerando em quais "Layers" (Níveis) de paralelismo as tarefas podem correr independentes
-- table_layer_registry: mapa de tabelas → camada medallion
CREATE TABLE IF NOT EXISTS dag_engine.table_layer_registry (
    table_schema TEXT NOT NULL,
    table_name   TEXT NOT NULL,
    layer        TEXT NOT NULL
        CHECK (layer IN ('Bronze','Silver','Gold','Semantic')),
    PRIMARY KEY (table_schema, table_name)
);
