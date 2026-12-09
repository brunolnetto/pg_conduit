-- ==============================================================================
-- pg_conduit engine — 03_runner_helpers
-- ==============================================================================
-- fn_prev_scheduled_date, v_task_health, v_task_percentiles,
-- fn_validate_single_graph (conectividade) e fn_validate_spec (validação completa do spec).
-- ==============================================================================

-- 4. O MOTOR RESOLVEDOR DE DEPENDÊNCIAS (DAG RUNNER)
-- Utilitário de Cadência: Retorna a data de execução agendada imediatamente anterior
-- Dia anterior em que o schedule roda, pelo campo dia-da-semana do cron (5º campo):
-- aceita *, números (0/7 = domingo), nomes (mon), faixas (1-5, mon-fri), listas e passos.
-- Schedules sem restrição de dia da semana (ou não-cron: @daily, N seconds) → D-1.
CREATE OR REPLACE FUNCTION dag_engine.fn_prev_scheduled_date(
    p_schedule TEXT,
    p_date     DATE
) RETURNS DATE LANGUAGE plpgsql IMMUTABLE AS $$
DECLARE
    v_field TEXT;
    v_part  TEXT;
    v_range TEXT;
    v_step  INT;
    v_from  INT;
    v_to    INT;
    v_days  INT[] := '{}';
    v_names CONSTANT TEXT[] := ARRAY['sun', 'mon', 'tue', 'wed', 'thu', 'fri', 'sat'];
    i       INT;
BEGIN
    IF p_schedule IS NULL OR btrim(p_schedule) !~ '^(\S+\s+){4}\S+$' THEN
        RETURN p_date - 1;
    END IF;
    v_field := lower((regexp_split_to_array(btrim(p_schedule), '\s+'))[5]);
    FOR i IN 1..7 LOOP
        v_field := regexp_replace(v_field, v_names[i], (i - 1)::TEXT, 'g');
    END LOOP;
    IF v_field = '*' THEN RETURN p_date - 1; END IF;

    FOREACH v_part IN ARRAY string_to_array(v_field, ',') LOOP
        v_range := split_part(v_part, '/', 1);
        v_step  := COALESCE(NULLIF(split_part(v_part, '/', 2), '')::INT, 1);
        IF v_range = '*' THEN
            v_from := 0; v_to := 6;
        ELSIF v_range LIKE '%-%' THEN
            v_from := split_part(v_range, '-', 1)::INT; v_to := split_part(v_range, '-', 2)::INT;
        ELSE
            v_from := v_range::INT; v_to := v_from;
        END IF;
        FOR i IN v_from..v_to BY v_step LOOP
            v_days := v_days || (i % 7);
        END LOOP;
    END LOOP;

    FOR i IN 1..7 LOOP
        IF EXTRACT(DOW FROM p_date - i)::INT = ANY (v_days) THEN
            RETURN p_date - i;
        END IF;
    END LOOP;
    RETURN p_date - 1;
EXCEPTION WHEN invalid_text_representation OR numeric_value_out_of_range THEN
    RETURN p_date - 1;
END;
$$;

-- O estado transitório (task_instances & cia.) pode ser lido neste nó? Não numa réplica
-- com as tabelas UNLOGGED (conduit.set_unlogged_state): o PostgreSQL recusa no
-- planejamento qualquer consulta que as referencie durante a recuperação. As consultas da
-- telemetria semântica usam então a forma durável, só com os cubos (#133), e as leituras
-- por task usam a fato (fn_task_instances, #138). Fica aqui, antes da primeira view que a
-- usa (v_task_health). dag_engine.test_as_replica = on simula a réplica (testes).
CREATE OR REPLACE FUNCTION dag_engine.fn_live_state_readable()
RETURNS BOOLEAN LANGUAGE plpgsql STABLE AS $$
BEGIN
    RETURN NOT ((pg_is_in_recovery() OR current_setting('dag_engine.test_as_replica', true) IS NOT DISTINCT FROM 'on')
                AND (SELECT c.relpersistence FROM pg_class c WHERE c.oid = 'dag_engine.task_instances'::regclass) = 'u');
END;
$$;
COMMENT ON FUNCTION dag_engine.fn_live_state_readable() IS
    'Falso numa réplica com o estado transitório UNLOGGED: as consultas da telemetria semântica leem só os cubos (#133) e as leituras por task, só a fato (#138).';

-- As tasks das runs (todas, ou as de p_run_id) para as leituras que respondem também numa
-- réplica (#138): conduit.runs, run_profile e, por v_task_health, report e anomalies.
-- O PostgreSQL recusa no planejamento uma consulta que cite tabela UNLOGGED durante a
-- recuperação, mesmo com filtro constante; aqui a escolha é feita em tempo de execução, e
-- só o ramo executado é planejado. No primário (ou com o estado LOGGED), as linhas de
-- task_instances. Numa réplica com o estado UNLOGGED, a tentativa final de cada task das
-- runs já carregadas na fato (mesmos valores: a fato copia task_instances na carga); a run
-- em andamento, ou terminada à espera da carga, fica de fora, e p_caller (a rotina
-- pública) recebe o NOTICE de resultado parcial.
CREATE OR REPLACE FUNCTION dag_engine.fn_task_instances(p_run_id INT DEFAULT NULL, p_caller TEXT DEFAULT NULL)
RETURNS TABLE (instance_id INT, run_id INT, task_name VARCHAR, status VARCHAR, attempt INT, start_ts TIMESTAMP,
               end_ts TIMESTAMP, duration_ms NUMERIC, rows_processed BIGINT, error_text TEXT)
LANGUAGE plpgsql STABLE AS $$
BEGIN
    IF dag_engine.fn_live_state_readable() THEN
        IF p_run_id IS NULL THEN
            RETURN QUERY SELECT ti.instance_id, ti.run_id, ti.task_name, ti.status, ti.attempt, ti.start_ts, ti.end_ts,
                                ti.duration_ms, ti.rows_processed, ti.error_text
                         FROM dag_engine.task_instances ti;
        ELSE
            RETURN QUERY SELECT ti.instance_id, ti.run_id, ti.task_name, ti.status, ti.attempt, ti.start_ts, ti.end_ts,
                                ti.duration_ms, ti.rows_processed, ti.error_text
                         FROM dag_engine.task_instances ti WHERE ti.run_id = p_run_id;
        END IF;
        RETURN;
    END IF;
    IF p_caller IS NOT NULL THEN
        PERFORM dag_engine.fn_notice_cube_only(p_caller);
    END IF;
    IF p_run_id IS NULL THEN
        RETURN QUERY SELECT f.exec_sk, f.run_id, f.task_name, f.final_status, f.attempt, f.start_ts, f.end_ts,
                            f.duration_ms, f.rows_processed, f.error_text
                     FROM dag_medallion.fato_task_exec f WHERE f.is_final_attempt;
    ELSE
        RETURN QUERY SELECT f.exec_sk, f.run_id, f.task_name, f.final_status, f.attempt, f.start_ts, f.end_ts,
                            f.duration_ms, f.rows_processed, f.error_text
                     FROM dag_medallion.fato_task_exec f WHERE f.run_id = p_run_id AND f.is_final_attempt;
    END IF;
END;
$$;
COMMENT ON FUNCTION dag_engine.fn_task_instances(INT, TEXT) IS
    'Tasks das runs (todas ou as de uma run): task_instances; numa réplica com o estado transitório UNLOGGED, a tentativa '
    'final de cada task das runs carregadas na fato, com NOTICE para p_caller (#138).';

-- ==============================================================================
-- NOVO: 4.2. VIEW DE ANOMALIAS E CRITICAL PATH (Health & Performance Z-Score)
-- ==============================================================================
CREATE OR REPLACE VIEW dag_engine.v_task_health AS
-- Estatística por (DAG, task): task_name só é único dentro do DAG (#28)
WITH stats AS (
    SELECT
        ti.task_name::VARCHAR(100) AS task_name, ti.run_id, ti.duration_ms, dr.dag_name,
        ROUND(AVG(ti.duration_ms)    OVER (PARTITION BY dr.dag_name, ti.task_name), 2) AS media_ms,
        ROUND(STDDEV(ti.duration_ms) OVER (PARTITION BY dr.dag_name, ti.task_name), 2) AS stddev_ms
    -- fn_task_instances (#138): no primário, task_instances; numa réplica com o estado
    -- UNLOGGED, as runs carregadas na fato (report e anomalies respondem lá)
    FROM dag_engine.fn_task_instances() ti
    JOIN dag_engine.dag_runs dr ON dr.run_id = ti.run_id
    WHERE ti.status = 'SUCCESS'
),
scored AS (
    SELECT *,
        ROUND((duration_ms - media_ms) / NULLIF(stddev_ms, 0), 2) AS z_score
    FROM stats
)
SELECT task_name, run_id, duration_ms, media_ms, stddev_ms, z_score,
    CASE
        WHEN z_score > 2.0 THEN '🔴 ANOMALIA ESTATISTICA (Lento)'
        WHEN z_score > 1.0 THEN '🟡 DEGRADACAO LENTA'
        ELSE                    '🟢 OK / DENTRO DO NORMAL'
    END AS health_flag,
    dag_name
FROM scored;

-- ==============================================================================
-- 4.3 VIEW DE PERCENTIS DE PERFORMANCE (Distribuição e Rolagem Total)
-- ==============================================================================
-- DROP CASCADE pois CREATE OR REPLACE VIEW não pode alterar tipo de coluna (ex: text → varchar)
DROP VIEW IF EXISTS dag_engine.v_task_percentiles CASCADE;
CREATE OR REPLACE VIEW dag_engine.v_task_percentiles AS
SELECT 
    COALESCE(dr.dag_name, 'unknown') AS pipeline_name,
    COALESCE(ti.task_name, '--- TOTAL DAG (Soma) ---') AS step_name,
    COUNT(*) as num_execucoes,
    ROUND(SUM(ti.duration_ms), 2) as sum_ms,
    ROUND((SUM(ti.duration_ms) / (NULLIF(SUM(SUM(ti.duration_ms)) OVER(PARTITION BY COALESCE(dr.dag_name, 'unknown')), 0) / 2)) * 100, 2) as pct_total,
    ROUND(PERCENTILE_CONT(0.25) WITHIN GROUP (ORDER BY ti.duration_ms)::NUMERIC, 2) AS p25_ms,
    ROUND(PERCENTILE_CONT(0.50) WITHIN GROUP (ORDER BY ti.duration_ms)::NUMERIC, 2) AS p50_mediana_ms,
    ROUND(PERCENTILE_CONT(0.75) WITHIN GROUP (ORDER BY ti.duration_ms)::NUMERIC, 2) AS p75_ms,
    ROUND(PERCENTILE_CONT(0.90) WITHIN GROUP (ORDER BY ti.duration_ms)::NUMERIC, 2) AS p90_ms,
    ROUND(PERCENTILE_CONT(0.95) WITHIN GROUP (ORDER BY ti.duration_ms)::NUMERIC, 2) AS p95_ms,
    ROUND(PERCENTILE_CONT(0.99) WITHIN GROUP (ORDER BY ti.duration_ms)::NUMERIC, 2) AS p99_ms
FROM dag_engine.task_instances ti
JOIN dag_engine.dag_runs dr ON dr.run_id = ti.run_id
WHERE ti.status = 'SUCCESS'
GROUP BY dr.dag_name, ROLLUP(ti.task_name)
ORDER BY pipeline_name, step_name;

-- ==============================================================================
-- 4.3 PROCEDURES DE DEPLOYMENT (DAG SPEC AS JSON)
-- ==============================================================================
-- Permite carregar a topologia do DAG via um payload JSON (estilo dbt/Airflow configs).

-- fn_default_call_args: call_args de uma task que não os declara, pela aridade de call_fn.
--   - a rotina aceita a chamada com 1 argumento → ["$1"] (a data da run). Tem precedência:
--     "p DATE DEFAULT NULL" e as sobrecargas f() + f(date) recebem $1;
--   - aceita só a chamada sem argumentos → [];
--   - não aceita nenhuma das duas, ou não existe → ["$1"] (fn_validate_spec recusa).
-- Task remota (#88, p_executor): a mesma regra, aplicada pelo deploy no catálogo do
-- executor (fn_refresh_remote_arity) e lida de dag_engine.executor_routines; nunca lida
-- lá, ["$1"]. p_routines: a regra sobre rotinas já lidas (o JSON de fn_remote_routine).
DROP FUNCTION IF EXISTS dag_engine.fn_default_call_args(TEXT);
CREATE OR REPLACE FUNCTION dag_engine.fn_default_call_args(
    p_call_fn  TEXT,
    p_executor TEXT  DEFAULT NULL,
    p_routines JSONB DEFAULT NULL
) RETURNS JSONB LANGUAGE plpgsql STABLE AS $$
DECLARE
    v_out JSONB;
BEGIN
    IF p_routines IS NOT NULL THEN
        SELECT CASE
            WHEN NOT bool_or((r->>'nargs')::INT >= 1 AND (r->>'nargs')::INT - (r->>'ndefaults')::INT <= 1)
             AND bool_or((r->>'nargs')::INT - (r->>'ndefaults')::INT = 0) THEN '[]'::JSONB
            ELSE '["$1"]'::JSONB
        END INTO v_out
        FROM jsonb_array_elements(p_routines) r;
        RETURN COALESCE(v_out, '["$1"]');
    END IF;
    IF p_executor IS NOT NULL THEN
        SELECT er.call_args INTO v_out FROM dag_engine.executor_routines er
        WHERE er.executor = p_executor AND er.call_fn = p_call_fn;
        RETURN COALESCE(v_out, '["$1"]');
    END IF;
    SELECT CASE
        WHEN NOT bool_or(p.pronargs >= 1 AND p.pronargs - p.pronargdefaults <= 1)
         AND bool_or(p.pronargs - p.pronargdefaults = 0) THEN '[]'::JSONB
        ELSE '["$1"]'::JSONB
    END INTO v_out
    FROM pg_catalog.pg_proc p
    JOIN pg_catalog.pg_namespace n ON n.oid = p.pronamespace
    WHERE n.nspname = split_part(p_call_fn, '.', 1)
      AND p.proname = split_part(p_call_fn, '.', 2)
      AND p_call_fn ~ '^[^.]+\.[^.]+$';
    RETURN v_out;
END;
$$;

-- fn_normalize_layer: valor canônico da chave "layer". O vocabulário do
-- table_layer_registry (Bronze, Silver, Gold, Semantic) é normalizado sem diferenciar
-- maiúsculas ("SILVER" → "Silver"); outros valores ficam como escritos.
CREATE OR REPLACE FUNCTION dag_engine.fn_normalize_layer(p_layer JSONB)
RETURNS JSONB LANGUAGE sql IMMUTABLE AS $$
    SELECT CASE
        WHEN jsonb_typeof(p_layer) = 'string' AND lower(p_layer #>> '{}') IN ('bronze', 'silver', 'gold', 'semantic')
        THEN to_jsonb(initcap(p_layer #>> '{}'))
        ELSE p_layer
    END;
$$;

-- fn_normalize_spec: forma canônica de um spec, lida por todo o motor (validação, load,
-- semver, diff de versões, Mermaid de versão histórica). dag_versions.spec guarda o que o
-- usuário escreveu; comparações entre versões usam esta forma, então escrever o mesmo
-- spec de outro jeito (atalho, defaults explícitos) não cria versão.
--   - atalho "trigger": "<dag>" → "call_fn": "conduit.trigger_dag",
--     "call_args": [{"literal": "<dag>"}, "$1"]; exclusivo com call_fn/call_args/chunk_config
--   - "medallion_layer" (obsoleta) vira "layer"; as duas com valores diferentes: erro.
--     layer com caixa normalizada (fn_normalize_layer)
--   - call_args ausente: resolvido pela aridade de call_fn (fn_default_call_args): ["$1"]
--     se a rotina aceita 1 argumento, [] se aceita só 0; numa task remota, a aridade
--     lida no executor pelo último deploy (dag_engine.executor_routines, #88)
--   - defaults da task: dependencies [], max_retries 0, retry_delay_seconds 5
--   - defaults de chunk_config: buckets 4, method "range"
--   - defaults do manifest: allow_disconnected false, lineage_check "warn"
--   - contracts: severity "error", name "<dag>__contract_<tabela>", tasks = escritores
--     (ou leitoras, com role consumer) da tabela pela linhagem (fn_contract_tasks)
-- Chaves opcionais sem default (layer, medallion_layer, sla_ms_override, chunk_config,
-- schedule, description) não são criadas. Idempotente e tolerante a specs malformados:
-- não converte tipos (isso é de fn_validate_spec, que valida o resultado desta função).
-- STABLE: a resolução de call_args lê o catálogo.

CREATE OR REPLACE FUNCTION dag_engine.fn_normalize_spec(p_spec JSONB)
RETURNS JSONB LANGUAGE plpgsql STABLE AS $$
DECLARE
    v_tasks    JSONB := COALESCE(p_spec->'tasks', p_spec);
    v_out      JSONB := '[]';
    v_task     JSONB;
    v_tname    TEXT;
    v_conflict TEXT;
    v_idx      INT   := 0;
BEGIN
    IF jsonb_typeof(v_tasks) IS DISTINCT FROM 'array' THEN
        RETURN p_spec;
    END IF;

    FOR v_task IN SELECT * FROM jsonb_array_elements(v_tasks) LOOP
        v_idx := v_idx + 1;
        IF jsonb_typeof(v_task) = 'object' THEN
            v_tname := COALESCE(v_task->>'task_name', format('#%s', v_idx));

            -- Trigger entre clusters (#79): "remote" nomeia a instalação do pg_conduit onde o
            -- DAG disparado roda (conduit.set_remote); vira o 3º argumento de trigger_dag
            IF v_task ? 'remote' AND NOT v_task ? 'trigger' THEN
                RAISE EXCEPTION 'DAG Spec Error: "remote" só vale com "trigger" (task "%").', v_tname
                    USING HINT = 'Use {"trigger": "<dag>", "remote": "<remoto>"}; para rodar uma rotina noutro servidor, "executor".';
            END IF;
            IF v_task ? 'trigger' THEN
                IF v_task ? 'remote' AND (jsonb_typeof(v_task->'remote') IS DISTINCT FROM 'string' OR btrim(v_task->>'remote') = '') THEN
                    RAISE EXCEPTION 'DAG Spec Error: "remote" da task "%" deve ser o nome de um remoto (texto).', v_tname;
                END IF;
                IF jsonb_typeof(v_task->'trigger') IS DISTINCT FROM 'string' OR btrim(v_task->>'trigger') = '' THEN
                    RAISE EXCEPTION 'DAG Spec Error: "trigger" da task "%" deve ser o nome de um DAG (texto).', v_tname;
                END IF;
                SELECT string_agg(format('"%s"', k), ', ' ORDER BY k) INTO v_conflict
                FROM unnest(ARRAY['call_fn', 'call_args', 'chunk_config']) k WHERE v_task ? k;
                IF v_task ? 'executor' THEN
                    RAISE EXCEPTION 'DAG Spec Error: "executor" não vale para tasks de disparo (task "%").', v_tname
                        USING HINT = 'O DAG disparado roda no coordenador; as tasks dele é que podem declarar "executor".';
                END IF;
                IF v_conflict IS NOT NULL THEN
                    RAISE EXCEPTION 'DAG Spec Error: a task "%" usa "trigger" junto com %.', v_tname, v_conflict
                        USING HINT = '"trigger": "<dag>" equivale a "call_fn": "conduit.trigger_dag" com '
                                  || '"call_args": [{"literal": "<dag>"}, "$1"]: use uma das duas formas.';
                END IF;
                v_task := (v_task - 'trigger' - 'remote') || jsonb_build_object(
                    'call_fn',   'conduit.trigger_dag',
                    'call_args', jsonb_build_array(jsonb_build_object('literal', v_task->'trigger'), '$1')
                                 || CASE WHEN v_task ? 'remote'
                                         THEN jsonb_build_array(jsonb_build_object('literal', v_task->'remote'))
                                         ELSE '[]'::JSONB END);
            END IF;

            IF v_task ? 'medallion_layer' THEN
                IF v_task ? 'layer' AND dag_engine.fn_normalize_layer(v_task->'layer')
                        IS DISTINCT FROM dag_engine.fn_normalize_layer(v_task->'medallion_layer') THEN
                    RAISE EXCEPTION 'DAG Spec Error: a task "%" declara "layer" (%) e "medallion_layer" (%) com valores diferentes.',
                        v_tname, v_task->'layer', v_task->'medallion_layer'
                        USING HINT = '"medallion_layer" é o nome antigo de "layer": use só "layer".';
                END IF;
                v_task := (v_task - 'medallion_layer')
                          || jsonb_build_object('layer', COALESCE(v_task->'layer', v_task->'medallion_layer'));
            END IF;
            IF v_task ? 'layer' THEN
                v_task := jsonb_set(v_task, '{layer}', dag_engine.fn_normalize_layer(v_task->'layer'));
            END IF;

            IF NOT v_task ? 'call_args' THEN
                v_task := v_task || jsonb_build_object('call_args', COALESCE(
                    CASE WHEN jsonb_typeof(v_task->'call_fn') = 'string'
                         THEN dag_engine.fn_default_call_args(v_task->>'call_fn',
                                  CASE WHEN jsonb_typeof(v_task->'executor') = 'string'
                                       THEN v_task->>'executor' END) END,
                    '["$1"]'::JSONB));
            END IF;
            v_task := jsonb_build_object('dependencies', '[]'::JSONB,
                                         'max_retries', 0, 'retry_delay_seconds', 5) || v_task;

            IF jsonb_typeof(v_task->'chunk_config') = 'object' THEN
                v_task := jsonb_set(v_task, '{chunk_config}',
                                    '{"buckets": 4, "method": "range"}'::JSONB || (v_task->'chunk_config'));
            END IF;
        END IF;
        v_out := v_out || jsonb_build_array(v_task);
    END LOOP;

    IF jsonb_typeof(p_spec) = 'object' THEN
        -- contracts: severity "error", role "producer", name "<dag>__contract_<tabela>" e
        -- tasks (escritores ou, com role "consumer", leitores, pela linhagem:
        -- fn_contract_tasks) quando ausentes
        IF jsonb_typeof(p_spec->'contracts') = 'array' THEN
            p_spec := jsonb_set(p_spec, '{contracts}', COALESCE((
                SELECT jsonb_agg(CASE
                    WHEN jsonb_typeof(c) = 'object' AND jsonb_typeof(c->'table') = 'string' THEN
                        jsonb_build_object(
                            'severity', 'error',
                            'role', 'producer',
                            'name', format('%s__contract_%s', COALESCE(p_spec->>'name', 'default'),
                                           regexp_replace(c->>'table', '^.*\.', '')),
                            'tasks', dag_engine.fn_contract_tasks(v_out, c->>'table',
                                                                  COALESCE(c->>'role', 'producer'))) || c
                    ELSE c END ORDER BY o)
                FROM jsonb_array_elements(p_spec->'contracts') WITH ORDINALITY AS x(c, o)), '[]'));
        END IF;
        RETURN '{"allow_disconnected": false, "lineage_check": "warn"}'::JSONB || jsonb_set(p_spec, '{tasks}', v_out);
    END IF;
    RETURN v_out;
END;
$$;

-- fn_tasks_with_contracts: as tasks de um spec normalizado com uma task-portão por
-- contrato (data contracts, engine/14). A portão chama dag_engine.proc_contract_gate.
--   - role "producer": depende dos escritores da tabela e passa a ser dependência dos
--     consumidores diretos deles (tasks que dependem de um escritor), exceto dos que
--     são ancestrais de um escritor (criaria ciclo);
--   - role "consumer": não depende de nada (roda no início da run) e passa a ser
--     dependência das tasks que leem a tabela.
-- Sem contracts: as tasks do spec.
CREATE OR REPLACE FUNCTION dag_engine.fn_tasks_with_contracts(p_spec JSONB)
RETURNS JSONB LANGUAGE plpgsql STABLE AS $$
DECLARE
    v_tasks   JSONB := COALESCE(p_spec->'tasks', p_spec);
    v_c       JSONB;
    v_writers TEXT[];
    v_anc     TEXT[];
BEGIN
    IF jsonb_typeof(p_spec) <> 'object' OR jsonb_typeof(p_spec->'contracts') IS DISTINCT FROM 'array' THEN
        RETURN v_tasks;
    END IF;
    FOR v_c IN SELECT * FROM jsonb_array_elements(p_spec->'contracts') LOOP
        IF v_c->>'role' = 'consumer' THEN
            SELECT jsonb_agg(CASE WHEN t->>'task_name' IN (SELECT jsonb_array_elements_text(v_c->'tasks'))
                                  THEN jsonb_set(t, '{dependencies}', COALESCE(t->'dependencies', '[]') || to_jsonb(v_c->>'name'))
                                  ELSE t END ORDER BY o)
            INTO v_tasks
            FROM jsonb_array_elements(v_tasks) WITH ORDINALITY AS x(t, o);
            v_tasks := v_tasks || jsonb_build_array(jsonb_build_object(
                'task_name', v_c->>'name',
                'call_fn', 'dag_engine.proc_contract_gate',
                'call_args', jsonb_build_array(jsonb_build_object('literal', v_c->>'table'), '$1'),
                'dependencies', '[]'::JSONB,
                'max_retries', 0,
                'retry_delay_seconds', 5));
            CONTINUE;
        END IF;
        v_writers := ARRAY(SELECT jsonb_array_elements_text(v_c->'tasks'));
        -- ancestrais dos escritores: não podem esperar pela portão
        WITH RECURSIVE anc(n) AS (
            SELECT d FROM jsonb_array_elements(v_tasks) t, jsonb_array_elements_text(t->'dependencies') d
            WHERE t->>'task_name' = ANY (v_writers)
            UNION
            SELECT d FROM anc JOIN jsonb_array_elements(v_tasks) t ON t->>'task_name' = anc.n,
                 jsonb_array_elements_text(t->'dependencies') d
        )
        SELECT array_agg(n) INTO v_anc FROM anc;

        SELECT jsonb_agg(CASE
                   WHEN NOT (t->>'task_name' = ANY (v_writers))
                    AND NOT (t->>'task_name' = ANY (COALESCE(v_anc, '{}')))
                    AND EXISTS (SELECT 1 FROM jsonb_array_elements_text(t->'dependencies') d WHERE d = ANY (v_writers))
                   THEN jsonb_set(t, '{dependencies}', (t->'dependencies') || to_jsonb(v_c->>'name'))
                   ELSE t END ORDER BY o)
        INTO v_tasks
        FROM jsonb_array_elements(v_tasks) WITH ORDINALITY AS x(t, o);

        v_tasks := v_tasks || jsonb_build_array(jsonb_build_object(
            'task_name', v_c->>'name',
            'call_fn', 'dag_engine.proc_contract_gate',
            'call_args', jsonb_build_array(jsonb_build_object('literal', v_c->>'table'), '$1'),
            'dependencies', v_c->'tasks',
            'max_retries', 0,
            'retry_delay_seconds', 5));
    END LOOP;
    RETURN v_tasks;
END;
$$;

CREATE OR REPLACE FUNCTION dag_engine.fn_validate_single_graph(
    p_spec JSONB
) RETURNS VOID
LANGUAGE plpgsql AS $$
DECLARE
    v_tasks     JSONB := COALESCE(p_spec->'tasks', p_spec);
    v_total     INT;
    v_reachable INT;
    v_start     TEXT;
    v_isolated  TEXT;
BEGIN
    v_total := jsonb_array_length(v_tasks);

    -- Grafo com 0 ou 1 nó é trivialmente conexo
    IF v_total <= 1 THEN RETURN; END IF;

    -- Ponto de partida: qualquer task (BFS não-dirigido é agnóstico à origem)
    SELECT elem->>'task_name'
    INTO v_start
    FROM jsonb_array_elements(v_tasks) AS elem
    LIMIT 1;

    -- BFS sobre grafo não-dirigido: cada dependência A→B gera arcos A↔B
    WITH RECURSIVE
    edges(a, b) AS (
        SELECT elem->>'task_name' AS a, dep AS b
        FROM jsonb_array_elements(v_tasks) AS elem,
             jsonb_array_elements_text(elem->'dependencies') AS dep
        UNION ALL
        SELECT dep AS a, elem->>'task_name' AS b
        FROM jsonb_array_elements(v_tasks) AS elem,
             jsonb_array_elements_text(elem->'dependencies') AS dep
    ),
    bfs(task_name) AS (
        SELECT v_start
        UNION                   -- UNION (não ALL) garante visita única por nó
        SELECT e.b
        FROM bfs
        JOIN edges e ON e.a = bfs.task_name
    )
    SELECT COUNT(*) INTO v_reachable FROM bfs;

    IF v_reachable < v_total THEN
        WITH RECURSIVE
        edges(a, b) AS (
            SELECT elem->>'task_name' AS a, dep AS b
            FROM jsonb_array_elements(v_tasks) AS elem,
                 jsonb_array_elements_text(elem->'dependencies') AS dep
            UNION ALL
            SELECT dep AS a, elem->>'task_name' AS b
            FROM jsonb_array_elements(v_tasks) AS elem,
                 jsonb_array_elements_text(elem->'dependencies') AS dep
        ),
        bfs(task_name) AS (
            SELECT v_start
            UNION
            SELECT e.b FROM bfs JOIN edges e ON e.a = bfs.task_name
        )
        SELECT string_agg(elem->>'task_name', ', ' ORDER BY elem->>'task_name')
        INTO v_isolated
        FROM jsonb_array_elements(v_tasks) AS elem
        WHERE (elem->>'task_name') NOT IN (SELECT task_name FROM bfs);

        RAISE EXCEPTION
            'DAG Connectivity Error: spec contém componentes desconexos. Tasks isoladas: %',
            v_isolated
            USING HINT = 'Ligue as tasks por "dependencies", separe-as em DAGs distintos '
                      || 'ou declare "allow_disconnected": true no manifest.';
    END IF;
END;
$$;

-- fn_validate_spec: validação completa de um manifest ANTES de qualquer escrita.
-- Chamada por proc_deploy_dag e proc_load_dag_spec. Valida o spec normalizado
-- (fn_normalize_spec: atalho "trigger" expandido, defaults explícitos). Recusa, com mensagem explícita:
--   - "trigger" que não é texto, ou combinado com call_fn/call_args/chunk_config
--   - chaves desconhecidas (manifest e tasks) e tipos errados
--   - task sem task_name/call_fn, task_name duplicado ou longo demais
--   - call_fn inexistente ou com aridade incompatível (lista as assinaturas existentes)
--   - call_args inválidos: cada argumento é analisado (PREPARE, sem executar), então
--     identificadores inexistentes falham no deploy e não na execução
--   - schedule que não é uma expressão cron
--   - dependência que não é uma task do próprio spec (typo, outro DAG)
--   - chunk_config inválido (chaves, column, buckets, method), ou task particionada que
--     não recebe o chunk: nem o token do método em call_args, nem uma chamada direta a
--     conduit.in_chunk (hash) / conduit.chunk_window (range) no corpo da rotina
--     (senão cada chunk processaria TODOS os dados)
--   - contracts inválidos (fn_validate_contracts: tabela, colunas, tipos, regras, escritores)
--   - task_name (inclusive sub-tasks _chunk_N e tasks-portão de contrato) que já pertence a OUTRO DAG
-- Por fim valida que o grafo é único e conexo (fn_validate_single_graph), a menos
-- que o manifest declare "allow_disconnected": true, e confere as dependencies com a
-- linhagem de tabelas (fn_lineage_findings), conforme "lineage_check":
--   "warn" (padrão): WARNING para dependência faltando, NOTICE para dependência sem
--   tabela em comum; "strict": dependência faltando é erro; "off": não confere.
-- p_warn: emite os WARNINGs (FALSE em proc_load_dag_spec, que revalida um spec que o
-- deploy acabou de validar). Avisa, sem recusar:
--   - task sem call_args cuja rotina recebe $1 num parâmetro que não é DATE/TIMESTAMP
--   - chave "medallion_layer" (obsoleta: sinônimo de "layer")
DROP FUNCTION IF EXISTS dag_engine.fn_validate_spec(JSONB);
CREATE OR REPLACE FUNCTION dag_engine.fn_validate_spec(p_spec JSONB, p_warn BOOLEAN DEFAULT TRUE)
RETURNS VOID LANGUAGE plpgsql AS $$
DECLARE
    c_spec_keys CONSTANT TEXT[] := ARRAY['name', 'description', 'schedule', 'tasks', 'allow_disconnected',
                                         'lineage_check', 'contracts'];
    c_task_keys CONSTANT TEXT[] := ARRAY['task_name', 'call_fn', 'call_args', 'trigger', 'dependencies',
                                         'medallion_layer', 'layer', 'max_retries',
                                         'retry_delay_seconds', 'sla_ms_override', 'chunk_config', 'executor'];
    v_tasks    JSONB;
    v_dag_name TEXT  := COALESCE(p_spec->>'name', 'default');
    v_names    TEXT[];
    v_task     JSONB;
    v_tname    TEXT;
    v_cfg      JSONB;
    v_method   TEXT;
    v_buckets  INT;
    v_args     TEXT;
    v_nargs    INT;
    v_arg      JSONB;
    v_idx      INT;
    v_expr     TEXT;
    v_key      TEXT;
    v_bad      TEXT;
    v_child    TEXT;
    v_implicit TEXT[];
    v_legacy   TEXT;
    v_exec     TEXT;
    v_remote   JSONB;
    v_rsrc     JSONB := '{}';   -- task → corpo da rotina no executor (checagem de chunking)
    v_rname    TEXT;
    v_rok      BOOLEAN;
    v_fetched  JSONB := '{}';   -- "executor:call_fn" → rotinas lidas no executor (#88)
BEGIN
    -- Tasks sem call_args no spec escrito: a normalização os resolve pela aridade
    SELECT array_agg(t->>'task_name') INTO v_implicit
    FROM jsonb_array_elements(CASE WHEN jsonb_typeof(COALESCE(p_spec->'tasks', p_spec)) = 'array'
                                   THEN COALESCE(p_spec->'tasks', p_spec) ELSE '[]' END) t
    WHERE jsonb_typeof(t) = 'object' AND NOT t ? 'call_args' AND NOT t ? 'trigger';
    SELECT string_agg(t->>'task_name', ', ') INTO v_legacy
    FROM jsonb_array_elements(CASE WHEN jsonb_typeof(COALESCE(p_spec->'tasks', p_spec)) = 'array'
                                   THEN COALESCE(p_spec->'tasks', p_spec) ELSE '[]' END) t
    WHERE jsonb_typeof(t) = 'object' AND t ? 'medallion_layer';

    -- Tasks remotas sem call_args (#88): a aridade é lida no catálogo do executor antes
    -- da normalização, que a usa (fn_refresh_remote_arity grava dag_engine.executor_routines)
    FOR v_task IN
        SELECT t FROM jsonb_array_elements(CASE WHEN jsonb_typeof(COALESCE(p_spec->'tasks', p_spec)) = 'array'
                                                THEN COALESCE(p_spec->'tasks', p_spec) ELSE '[]' END) t
        WHERE jsonb_typeof(t) = 'object' AND NOT t ? 'call_args' AND NOT t ? 'trigger'
          AND jsonb_typeof(t->'executor') = 'string' AND jsonb_typeof(t->'call_fn') = 'string'
    LOOP
        v_remote := dag_engine.fn_refresh_remote_arity(v_task->>'executor', v_task->>'call_fn');
        IF v_remote IS NOT NULL THEN
            v_fetched := v_fetched || jsonb_build_object((v_task->>'executor') || ':' || (v_task->>'call_fn'), v_remote);
        END IF;
    END LOOP;

    p_spec  := dag_engine.fn_normalize_spec(p_spec);
    IF p_warn AND v_legacy IS NOT NULL THEN
        RAISE WARNING 'DAG Spec: "medallion_layer" está obsoleta (tasks: %); use "layer".', v_legacy
            USING HINT = 'Trocar "medallion_layer" por "layer" com o mesmo valor não cria versão.';
    END IF;
    v_tasks := COALESCE(p_spec->'tasks', p_spec);

    IF jsonb_typeof(p_spec) = 'object' THEN
        SELECT string_agg(k, ', ') INTO v_bad
        FROM jsonb_object_keys(p_spec) k WHERE k <> ALL (c_spec_keys);
        IF v_bad IS NOT NULL THEN
            RAISE EXCEPTION 'DAG Spec Error: chave(s) desconhecida(s) no manifest: %.', v_bad
                USING HINT = 'Chaves aceitas: ' || array_to_string(c_spec_keys, ', ') || '.';
        END IF;
        IF p_spec ? 'allow_disconnected' AND jsonb_typeof(p_spec->'allow_disconnected') <> 'boolean' THEN
            RAISE EXCEPTION 'DAG Spec Error: "allow_disconnected" deve ser true ou false.';
        END IF;
        IF p_spec ? 'lineage_check' AND (jsonb_typeof(p_spec->'lineage_check') <> 'string'
                                         OR p_spec->>'lineage_check' NOT IN ('warn', 'strict', 'off')) THEN
            RAISE EXCEPTION 'DAG Spec Error: "lineage_check" inválido: %.', p_spec->'lineage_check'
                USING HINT = 'Use "warn" (padrão), "strict" ou "off".';
        END IF;
        IF p_spec ? 'schedule' AND jsonb_typeof(p_spec->'schedule') <> 'null' THEN
            IF jsonb_typeof(p_spec->'schedule') <> 'string'
               OR NOT dag_engine.fn_is_valid_schedule(p_spec->>'schedule') THEN
                RAISE EXCEPTION 'DAG Spec Error: schedule inválido: %.', p_spec->'schedule'
                    USING HINT = 'Use uma expressão cron de 5 campos (ex.: "0 2 * * *"), '
                              || 'um atalho (@daily, @hourly, ...) ou "N seconds".';
            END IF;
        END IF;
    END IF;

    IF jsonb_typeof(v_tasks) IS DISTINCT FROM 'array' OR jsonb_array_length(v_tasks) = 0 THEN
        RAISE EXCEPTION 'DAG Spec Error: "tasks" deve ser um array não vazio.';
    END IF;

    -- Forma de cada task: objeto, chaves conhecidas, tipos corretos
    v_idx := 0;
    FOR v_task IN SELECT * FROM jsonb_array_elements(v_tasks) LOOP
        v_idx := v_idx + 1;
        IF jsonb_typeof(v_task) <> 'object' THEN
            RAISE EXCEPTION 'DAG Spec Error: a task #% não é um objeto JSON: %.', v_idx, v_task;
        END IF;
        v_tname := COALESCE(v_task->>'task_name', format('#%s', v_idx));

        IF jsonb_typeof(v_task->'task_name') IS DISTINCT FROM 'string' OR btrim(v_task->>'task_name') = ''
           OR jsonb_typeof(v_task->'call_fn') IS DISTINCT FROM 'string' THEN
            RAISE EXCEPTION 'DAG Spec Error: "task_name" e "call_fn" são obrigatórios e devem ser texto (task %).', v_tname
                USING HINT = 'Para disparar outro DAG, "trigger": "<dag>" dispensa call_fn e call_args.';
        END IF;

        SELECT string_agg(k, ', ') INTO v_bad
        FROM jsonb_object_keys(v_task) k WHERE k <> ALL (c_task_keys);
        IF v_bad IS NOT NULL THEN
            RAISE EXCEPTION 'DAG Spec Error: chave(s) desconhecida(s) na task "%": %.', v_tname, v_bad
                USING HINT = 'Chaves aceitas: ' || array_to_string(c_task_keys, ', ') || '.';
        END IF;

        IF length(v_tname) > 90 THEN
            RAISE EXCEPTION 'DAG Spec Error: task_name "%" tem % caracteres (máximo 90).', v_tname, length(v_tname);
        END IF;

        IF v_task ? 'dependencies' AND (jsonb_typeof(v_task->'dependencies') <> 'array' OR EXISTS (
               SELECT 1 FROM jsonb_array_elements(v_task->'dependencies') d WHERE jsonb_typeof(d) <> 'string')) THEN
            RAISE EXCEPTION 'DAG Spec Error: "dependencies" da task "%" deve ser um array de nomes de task.', v_tname;
        END IF;

        IF v_task ? 'call_args' AND jsonb_typeof(v_task->'call_args') <> 'array' THEN
            RAISE EXCEPTION 'DAG Spec Error: "call_args" da task "%" deve ser um array.', v_tname;
        END IF;

        FOREACH v_key IN ARRAY ARRAY['max_retries', 'retry_delay_seconds', 'sla_ms_override'] LOOP
            IF v_task ? v_key AND (jsonb_typeof(v_task->v_key) <> 'number' OR (v_task->>v_key) !~ '^\d+$') THEN
                RAISE EXCEPTION 'DAG Spec Error: "%" da task "%" deve ser um inteiro >= 0 (recebido: %).',
                    v_key, v_tname, v_task->v_key;
            END IF;
        END LOOP;

        IF v_task ? 'layer' AND jsonb_typeof(v_task->'layer') NOT IN ('string', 'null') THEN
            RAISE EXCEPTION 'DAG Spec Error: "layer" da task "%" deve ser texto.', v_tname;
        END IF;

        -- Executor remoto (#77): um executor registrado (conduit.set_executor)
        IF v_task ? 'executor' THEN
            IF jsonb_typeof(v_task->'executor') <> 'string' THEN
                RAISE EXCEPTION 'DAG Spec Error: "executor" da task "%" deve ser o nome de um executor (texto).', v_tname;
            END IF;
            IF v_task->>'call_fn' = 'conduit.trigger_dag' THEN
                RAISE EXCEPTION 'DAG Spec Error: "executor" não vale para tasks de disparo (task "%").', v_tname;
            END IF;
            IF NOT EXISTS (SELECT 1 FROM dag_engine.executors e WHERE e.name = v_task->>'executor') THEN
                RAISE EXCEPTION 'DAG Spec Error: executor "%" (task "%") não está registrado.', v_task->>'executor', v_tname
                    USING HINT = 'Registre-o com conduit.set_executor(name, dsn); veja conduit.executors.';
            END IF;
        END IF;
    END LOOP;

    SELECT array_agg(t->>'task_name') INTO v_names FROM jsonb_array_elements(v_tasks) t;

    SELECT string_agg(n, ', ') INTO v_bad
    FROM (SELECT n FROM unnest(v_names) n GROUP BY n HAVING COUNT(*) > 1) d;
    IF v_bad IS NOT NULL THEN
        RAISE EXCEPTION 'DAG Spec Error: task_name duplicado no DAG "%": %.', v_dag_name, v_bad;
    END IF;

    FOR v_task IN SELECT * FROM jsonb_array_elements(v_tasks) LOOP
        v_tname := v_task->>'task_name';

        -- Dependências: precisam ser tasks do próprio spec
        SELECT string_agg(d, ', ') INTO v_bad
        FROM jsonb_array_elements_text(COALESCE(v_task->'dependencies', '[]')) d
        WHERE d <> ALL (v_names);
        IF v_bad IS NOT NULL THEN
            RAISE EXCEPTION 'DAG Spec Error: a task "%" depende de "%", que não existe no DAG "%".',
                v_tname, v_bad, v_dag_name
                USING HINT = 'Tasks declaradas: ' || array_to_string(v_names, ', ');
        END IF;

        -- call_fn: "schema.rotina" (vai literalmente para o SQL gerado), existe e aceita a aridade
        IF v_task->>'call_fn' !~ '^[A-Za-z_][A-Za-z0-9_$]*\.[A-Za-z_][A-Za-z0-9_$]*$' THEN
            RAISE EXCEPTION 'DAG Spec Error: call_fn "%" (task "%") deve ter a forma "schema.rotina".',
                v_task->>'call_fn', v_tname;
        END IF;
        v_nargs := jsonb_array_length(v_task->'call_args');

        -- Task remota (#77): a rotina existe no executor, não aqui. Confere no catálogo
        -- de lá; executor fora do ar não impede o deploy (aviso), a run é que falha.
        IF v_task ? 'executor' THEN
            v_exec := v_task->>'executor';
            BEGIN
                v_remote := COALESCE(v_fetched->(v_exec || ':' || (v_task->>'call_fn')),
                                     dag_engine.fn_remote_routine(v_exec, v_task->>'call_fn'));
            EXCEPTION WHEN OTHERS THEN
                GET STACKED DIAGNOSTICS v_bad = MESSAGE_TEXT;
                v_remote := NULL;
                IF p_warn THEN
                    RAISE WARNING 'DAG Spec: não foi possível conferir call_fn "%" (task "%") no executor "%": %',
                        v_task->>'call_fn', v_tname, v_exec, v_bad
                        USING HINT = 'O deploy segue; a run falha enquanto o executor não responder.';
                END IF;
            END;
            IF v_remote IS NOT NULL THEN
                IF jsonb_array_length(v_remote) = 0 THEN
                    RAISE EXCEPTION 'DAG Spec Error: call_fn "%" (task "%") não existe no executor "%".',
                        v_task->>'call_fn', v_tname, v_exec
                        USING HINT = 'Crie a rotina no executor, ou confira o nome "schema.rotina".';
                END IF;
                IF NOT EXISTS (SELECT 1 FROM jsonb_array_elements(v_remote) r
                               WHERE (r->>'nargs')::INT >= v_nargs
                                 AND (r->>'nargs')::INT - (r->>'ndefaults')::INT <= v_nargs) THEN
                    RAISE EXCEPTION 'DAG Spec Error: call_fn "%" (task "%") não aceita % argumento(s) no executor "%".',
                        v_task->>'call_fn', v_tname, v_nargs, v_exec
                        USING HINT = 'Assinatura(s) no executor: ' || (
                            SELECT string_agg(format('%s(%s)', v_task->>'call_fn', r->>'args'), '; ')
                            FROM jsonb_array_elements(v_remote) r) || '.';
                END IF;
                v_rsrc := v_rsrc || jsonb_build_object(v_tname,
                    (SELECT string_agg(r->>'src', E'\n') FROM jsonb_array_elements(v_remote) r));
                -- call_args resolvido para ["$1"] (#88): a mesma checagem da rotina local,
                -- com os tipos do catálogo do executor
                IF p_warn AND v_tname = ANY (v_implicit) AND v_task->'call_args' = '["$1"]'::JSONB THEN
                    SELECT string_agg(DISTINCT r->>'arg0', ', ') INTO v_bad
                    FROM jsonb_array_elements(v_remote) r
                    WHERE (r->>'nargs')::INT >= 1 AND (r->>'nargs')::INT - (r->>'ndefaults')::INT <= 1
                    HAVING NOT bool_or(r->>'arg0' IN ('date', 'timestamp without time zone',
                                                      'timestamp with time zone'));
                    IF v_bad IS NOT NULL THEN
                        RAISE WARNING 'DAG Spec: a task "%" não declara call_args e recebe a data da run ($1) num parâmetro % de "%" no executor "%".',
                            v_tname, v_bad, v_task->>'call_fn', v_exec
                            USING HINT = 'Se o parâmetro não é a data da run, declare "call_args".';
                    END IF;
                END IF;
            END IF;
        ELSIF NOT EXISTS (
            SELECT 1 FROM pg_catalog.pg_proc
            WHERE proname = split_part(v_task->>'call_fn', '.', 2)
              AND pronamespace = (SELECT oid FROM pg_namespace
                                  WHERE nspname = split_part(v_task->>'call_fn', '.', 1))
              AND pronargs >= v_nargs
              AND (pronargs - pronargdefaults) <= v_nargs
        ) THEN
            SELECT string_agg(format('%s(%s)', p.oid::regproc, pg_get_function_arguments(p.oid)), '; ')
            INTO v_bad
            FROM pg_catalog.pg_proc p
            WHERE p.proname = split_part(v_task->>'call_fn', '.', 2)
              AND p.pronamespace = (SELECT oid FROM pg_namespace
                                    WHERE nspname = split_part(v_task->>'call_fn', '.', 1));
            IF v_bad IS NULL THEN
                RAISE EXCEPTION 'DAG Spec Error: call_fn "%" (task "%") não existe.', v_task->>'call_fn', v_tname
                    USING HINT = 'Use o nome qualificado pelo schema: "schema.rotina".';
            END IF;
            RAISE EXCEPTION 'DAG Spec Error: call_fn "%" (task "%") não aceita % argumento(s).',
                v_task->>'call_fn', v_tname, v_nargs
                USING HINT = format('Assinatura(s) existente(s): %s. Sem "call_args", a rotina recebe $1 (a data '
                                 || 'da run) se aceita 1 argumento, ou nenhum se aceita só 0.', v_bad);
        END IF;

        -- call_args resolvido para ["$1"]: a data da run vai para o 1º parâmetro. Se nenhuma
        -- sobrecarga que aceita 1 argumento o declara como data, o texto da data seria
        -- convertido em silêncio para outro tipo: avisa.
        IF p_warn AND v_tname = ANY (v_implicit) AND v_task->'call_args' = '["$1"]'::JSONB
           AND NOT v_task ? 'executor' THEN
            SELECT string_agg(DISTINCT format_type(p.proargtypes[0], NULL), ', ') INTO v_bad
            FROM pg_catalog.pg_proc p
            WHERE p.proname = split_part(v_task->>'call_fn', '.', 2)
              AND p.pronamespace = (SELECT oid FROM pg_namespace
                                    WHERE nspname = split_part(v_task->>'call_fn', '.', 1))
              AND p.pronargs >= 1 AND p.pronargs - p.pronargdefaults <= 1
            HAVING NOT bool_or(p.proargtypes[0] IN ('date'::regtype, 'timestamp'::regtype, 'timestamptz'::regtype));
            IF v_bad IS NOT NULL THEN
                RAISE WARNING 'DAG Spec: a task "%" não declara call_args e recebe a data da run ($1) num parâmetro % de "%".',
                    v_tname, v_bad, v_task->>'call_fn'
                    USING HINT = 'Se o parâmetro não é a data da run, declare "call_args".';
            END IF;
        END IF;

        -- call_args: forma de cada argumento + análise sintática/semântica sem executar
        v_idx := 0;
        FOR v_arg IN SELECT * FROM jsonb_array_elements(v_task->'call_args') LOOP
            v_idx := v_idx + 1;
            IF jsonb_typeof(v_arg) = 'object' AND NOT (
                   (v_arg ?& ARRAY['literal'] AND (SELECT COUNT(*) FROM jsonb_object_keys(v_arg)) = 1
                    AND jsonb_typeof(v_arg->'literal') IN ('string', 'number', 'boolean', 'null'))
                OR (v_arg ?& ARRAY['sql'] AND (SELECT COUNT(*) FROM jsonb_object_keys(v_arg)) = 1
                    AND jsonb_typeof(v_arg->'sql') = 'string')) THEN
                RAISE EXCEPTION 'DAG Spec Error: argumento #% da task "%" inválido: %.', v_idx, v_tname, v_arg
                    USING HINT = 'Use {"literal": <valor>} para um valor (com quoting automático) ou {"sql": "<expressão>"} para SQL.';
            ELSIF jsonb_typeof(v_arg) = 'array' THEN
                RAISE EXCEPTION 'DAG Spec Error: argumento #% da task "%" não pode ser um array JSON.', v_idx, v_tname
                    USING HINT = 'Para um array SQL use {"sql": "ARRAY[1,2]"}; para JSON use {"literal": "[1,2]"}.';
            END IF;

            -- Task remota (#77): o argumento é avaliado no executor, não aqui
            CONTINUE WHEN v_task ? 'executor';
            v_expr := dag_engine.fn_render_call_arg(v_arg, DATE '2000-01-01',
                                                    'true', '2000-01-01 00:00:00', '2000-01-01 05:59:59');
            BEGIN
                EXECUTE format('PREPARE conduit_validate_arg AS SELECT (%s)', v_expr);
                DEALLOCATE conduit_validate_arg;
            EXCEPTION WHEN OTHERS THEN
                GET STACKED DIAGNOSTICS v_bad = MESSAGE_TEXT;
                RAISE EXCEPTION 'DAG Spec Error: argumento #% da task "%" (%) não é uma expressão SQL válida: %.',
                    v_idx, v_tname, v_arg, v_bad
                    USING HINT = 'Strings em call_args são SQL. Para passar texto use {"literal": "valor"} (ou "''valor''").';
            END;
        END LOOP;

        CONTINUE WHEN v_task ? 'executor';
        -- Chamada completa: resolve a assinatura com os tipos dos argumentos, sem executar.
        -- Para procedures, "SELECT proc(...)" só chega ao erro wrong_object_type
        -- ("is a procedure") depois de resolver a sobrecarga: isso significa OK.
        SELECT string_agg(dag_engine.fn_render_call_arg(a, DATE '2000-01-01', 'true',
                                                        '2000-01-01 00:00:00', '2000-01-01 05:59:59'),
                          ', ' ORDER BY o)
        INTO v_expr
        FROM jsonb_array_elements(v_task->'call_args') WITH ORDINALITY AS x(a, o);
        BEGIN
            EXECUTE format('PREPARE conduit_validate_call AS SELECT %s(%s)', v_task->>'call_fn', COALESCE(v_expr, ''));
            DEALLOCATE conduit_validate_call;
        EXCEPTION
            WHEN wrong_object_type THEN NULL;
            WHEN OTHERS THEN
                GET STACKED DIAGNOSTICS v_bad = MESSAGE_TEXT;
                RAISE EXCEPTION 'DAG Spec Error: a chamada da task "%" não é compatível com "%": %.',
                    v_tname, v_task->>'call_fn', replace(v_bad, 'function ', '')
                    USING HINT = format('Chamada gerada: %s(%s). Assinatura(s): %s.', v_task->>'call_fn', v_expr,
                        (SELECT string_agg(format('%s(%s)', p.oid::regproc, pg_get_function_arguments(p.oid)), '; ')
                         FROM pg_catalog.pg_proc p
                         WHERE p.proname = split_part(v_task->>'call_fn', '.', 2)
                           AND p.pronamespace = (SELECT oid FROM pg_namespace
                                                 WHERE nspname = split_part(v_task->>'call_fn', '.', 1))));
        END;
    END LOOP;

    -- chunk_config
    FOR v_task IN SELECT * FROM jsonb_array_elements(v_tasks) WHERE value ? 'chunk_config' LOOP
        v_cfg := v_task->'chunk_config';
        IF jsonb_typeof(v_cfg) <> 'object' THEN
            RAISE EXCEPTION 'DAG Spec Error: chunk_config da task "%" deve ser um objeto.', v_task->>'task_name';
        END IF;

        SELECT string_agg(k, ', ') INTO v_bad
        FROM jsonb_object_keys(v_cfg) k WHERE k NOT IN ('column', 'buckets', 'method');
        IF v_bad IS NOT NULL THEN
            RAISE EXCEPTION 'DAG Spec Error: chave(s) desconhecida(s) em chunk_config da task "%": %.',
                v_task->>'task_name', v_bad USING HINT = 'Chaves aceitas: column, buckets, method.';
        END IF;

        IF v_cfg ? 'column' AND (jsonb_typeof(v_cfg->'column') IS DISTINCT FROM 'string' OR btrim(v_cfg->>'column') = '') THEN
            RAISE EXCEPTION 'DAG Spec Error: chunk_config.column da task "%" deve ser texto.', v_task->>'task_name';
        END IF;

        IF v_cfg ? 'buckets' AND (jsonb_typeof(v_cfg->'buckets') <> 'number'
                                  OR (v_cfg->>'buckets') !~ '^\d+$') THEN
            RAISE EXCEPTION 'DAG Spec Error: chunk_config.buckets da task "%" deve ser inteiro (recebido: %).',
                v_task->>'task_name', v_cfg->'buckets';
        END IF;
        v_buckets := (v_cfg->>'buckets')::INT;
        IF v_buckets NOT BETWEEN 2 AND 64 THEN
            RAISE EXCEPTION 'DAG Spec Error: chunk_config.buckets da task "%" deve estar entre 2 e 64 (recebido: %).',
                v_task->>'task_name', v_buckets;
        END IF;

        v_method := v_cfg->>'method';
        IF v_method NOT IN ('hash', 'range') THEN
            RAISE EXCEPTION 'DAG Spec Error: chunk_config.method da task "%" inválido: "%".',
                v_task->>'task_name', v_method USING HINT = 'Métodos aceitos: hash, range (padrão).';
        END IF;

        -- A task precisa receber o chunk, senão todos os chunks processam tudo: pelos
        -- tokens em call_args (forma antiga) ou chamando conduit.in_chunk (hash) /
        -- conduit.chunk_window (range) diretamente no corpo da rotina. Só chamadas
        -- diretas são vistas (leitura do texto da rotina, como fn_table_lineage).
        v_args := (v_task->'call_args')::TEXT;
        IF NOT (CASE v_method
                    WHEN 'hash'  THEN strpos(v_args, '$chunk_filter') > 0
                    ELSE strpos(v_args, '$range_start') > 0 AND strpos(v_args, '$range_end') > 0
                END)
           AND NOT EXISTS (
                SELECT 1 FROM pg_catalog.pg_proc p
                WHERE NOT v_task ? 'executor'
                  AND p.proname = split_part(v_task->>'call_fn', '.', 2)
                  AND p.pronamespace = (SELECT oid FROM pg_namespace
                                        WHERE nspname = split_part(v_task->>'call_fn', '.', 1))
                  AND p.prosrc ~* ('conduit\s*\.\s*' || CASE v_method WHEN 'hash' THEN '(in_chunk|chunk_slot)' ELSE 'chunk_window' END || '\s*\('))
           -- Task remota (#77): o corpo lido no executor; sem ele (fora do ar), não confere
           AND NOT (v_task ? 'executor' AND COALESCE(v_rsrc->>(v_task->>'task_name'),
                    'conduit.in_chunk( conduit.chunk_window(') ~* ('conduit\s*\.\s*'
                    || CASE v_method WHEN 'hash' THEN '(in_chunk|chunk_slot)' ELSE 'chunk_window' END || '\s*\('))
        THEN
            RAISE EXCEPTION 'DAG Spec Error: task "%" usa chunking % mas não recebe o chunk: o corpo de "%" não chama %, e call_args não contém %.',
                v_task->>'task_name', v_method, v_task->>'call_fn',
                CASE v_method WHEN 'hash' THEN 'conduit.in_chunk(<coluna>)' ELSE 'conduit.chunk_window()' END,
                CASE v_method WHEN 'hash' THEN '"$chunk_filter"' ELSE '"$range_start" e "$range_end"' END
                USING HINT = CASE v_method
                    WHEN 'hash' THEN 'Filtre as linhas com WHERE conduit.in_chunk(<coluna>) na própria rotina (no Citus: (hashtext(<coluna>::text) & 2147483647) % conduit.chunk_modulus() = conduit.chunk_slot()).'
                    ELSE 'Filtre as linhas com WHERE <timestamp> <@ conduit.chunk_window() na própria rotina.' END;
        END IF;
        IF v_method = 'hash' AND strpos(v_args, '$chunk_filter') > 0 AND NOT v_cfg ? 'column' THEN
            RAISE EXCEPTION 'DAG Spec Error: chunk_config da task "%" exige "column" (texto) com o token "$chunk_filter".',
                v_task->>'task_name';
        END IF;

    END LOOP;

    -- Data contracts (engine/14): catálogo, escritores e nomes das tasks-portão.
    -- task_name só precisa ser único dentro do DAG (#28): outro DAG pode usar os mesmos nomes.
    PERFORM dag_engine.fn_validate_contracts(p_spec, p_warn);

    -- DAG de DAGs: conduit.trigger_dag recebe o DAG filho como literal; ele precisa
    -- existir e não pode (direta ou indiretamente) disparar este DAG.
    FOR v_task IN SELECT * FROM jsonb_array_elements(v_tasks) WHERE value->>'call_fn' = 'conduit.trigger_dag' LOOP
        v_child := v_task->'call_args'->0->>'literal';
        IF v_child IS NULL THEN
            RAISE EXCEPTION 'DAG Spec Error: a task "%" chama conduit.trigger_dag sem o nome do DAG como 1º argumento literal.',
                v_task->>'task_name'
                USING HINT = 'Use "trigger": "outro_dag" (ou "call_args": [{"literal": "outro_dag"}, "$1"]).';
        END IF;
        -- Trigger entre clusters (#79): o DAG existe no remoto, não aqui. Remoto fora do ar
        -- não impede o deploy (aviso); a run é que falha. Ciclos entre clusters não são vistos.
        v_rname := v_task->'call_args'->2->>'literal';
        IF v_rname IS NOT NULL THEN
            IF NOT EXISTS (SELECT 1 FROM dag_engine.remotes r WHERE r.name = v_rname) THEN
                RAISE EXCEPTION 'DAG Spec Error: remoto "%" (task "%") não está registrado.', v_rname, v_task->>'task_name'
                    USING HINT = 'Registre-o com conduit.set_remote(name, dsn); veja conduit.remotes.';
            END IF;
            BEGIN
                SELECT r.ok INTO v_rok
                FROM dblink(dag_engine.fn_remote_dsn(v_rname),
                            format('SELECT EXISTS (SELECT 1 FROM conduit.dags WHERE dag_name = %L)', v_child))
                     AS r(ok BOOLEAN);
            EXCEPTION WHEN OTHERS THEN
                GET STACKED DIAGNOSTICS v_bad = MESSAGE_TEXT;
                v_rok := NULL;
                IF p_warn THEN
                    RAISE WARNING 'DAG Spec: não foi possível conferir o DAG "%" no remoto "%" (task "%"): %',
                        v_child, v_rname, v_task->>'task_name', v_bad;
                END IF;
            END;
            IF v_rok IS FALSE THEN
                RAISE EXCEPTION 'DAG Spec Error: DAG "%" não existe no remoto "%" (task "%").', v_child, v_rname, v_task->>'task_name'
                    USING HINT = 'Faça o deploy do DAG no remoto antes do DAG que o dispara.';
            END IF;
            CONTINUE;
        END IF;
        IF v_child = v_dag_name THEN
            RAISE EXCEPTION 'DAG Spec Error: a task "%" dispara o próprio DAG "%".', v_task->>'task_name', v_dag_name;
        END IF;
        IF NOT EXISTS (SELECT 1 FROM dag_engine.dag_versions v WHERE v.dag_name = v_child AND v.is_active) THEN
            RAISE EXCEPTION 'DAG Spec Error: a task "%" dispara o DAG "%", que não existe.', v_task->>'task_name', v_child
                USING HINT = 'Faça o deploy dos DAGs disparados antes do DAG que os orquestra.';
        END IF;
        WITH RECURSIVE alcance(dag, caminho) AS (
            SELECT v_child::TEXT, ARRAY[v_dag_name, v_child]::TEXT[]
            UNION ALL
            SELECT (t.call_args->0->>'literal')::TEXT, a.caminho || (t.call_args->0->>'literal')::TEXT
            FROM dag_engine.tasks t JOIN alcance a ON t.dag_name = a.dag
            WHERE t.call_fn = 'conduit.trigger_dag'
              AND (t.call_args->2->>'literal') IS NULL   -- disparo remoto (#79): outro cluster
              AND NOT (t.call_args->0->>'literal') = ANY (a.caminho[2:])
        )
        SELECT array_to_string(caminho, ' → ') INTO v_bad FROM alcance WHERE dag = v_dag_name LIMIT 1;
        IF v_bad IS NOT NULL THEN
            RAISE EXCEPTION 'DAG Spec Error: ciclo entre DAGs: %.', v_bad;
        END IF;
    END LOOP;

    IF COALESCE((p_spec->>'allow_disconnected')::BOOLEAN, FALSE) IS FALSE THEN
        PERFORM dag_engine.fn_validate_single_graph(p_spec);
    END IF;

    -- dependencies × linhagem de tabelas (fn_lineage_findings): "warn" avisa, "strict"
    -- recusa as dependências faltando (no DAG e, num orquestrador, entre os DAGs filhos)
    IF COALESCE(p_spec->>'lineage_check', 'warn') <> 'off' THEN
        -- Tabela com data contract de produtor (#35): num orquestrador, o DAG que a lê precisa
        -- rodar depois do DAG que a escreve, também com "warn" (o contrato é declarado)
        SELECT string_agg(format('%s lê %s, escrita por %s (contrato no DAG %s)',
                                 f.task_name, f.table_name, f.dependency, c.dag_name), '; ')
        INTO v_bad
        FROM dag_engine.fn_lineage_findings(p_spec) f
        JOIN LATERAL (SELECT k.dag_name FROM conduit.contracts k
                      WHERE k.role = 'producer' AND dag_engine.fn_contract_key(k.table_name) = dag_engine.fn_contract_key(f.table_name)
                      ORDER BY k.dag_name LIMIT 1) c ON TRUE
        WHERE f.finding = 'MISSING_DAG_ORDER';
        IF v_bad IS NOT NULL THEN
            RAISE EXCEPTION 'DAG Spec Error: DAGs fora de ordem para tabela(s) com data contract: %.', v_bad
                USING HINT = 'Faça a task que dispara o DAG leitor depender da que dispara o DAG escritor, '
                          || 'para que ele leia a tabela já conferida pelo contrato.';
        END IF;

        SELECT string_agg(format('%s lê %s, escrita por %s%s', f.task_name, f.table_name, f.dependency,
                                 CASE WHEN f.finding = 'MISSING_DAG_ORDER' THEN ' (' || f.detail || ')' ELSE '' END),
                          '; ')
        INTO v_bad
        FROM dag_engine.fn_lineage_findings(p_spec) f
        WHERE f.finding IN ('MISSING_DEPENDENCY', 'MISSING_DAG_ORDER');
        IF v_bad IS NOT NULL AND p_spec->>'lineage_check' = 'strict' THEN
            RAISE EXCEPTION 'DAG Spec Error: dependência(s) faltando pela linhagem de tabelas: %.', v_bad
                USING HINT = 'Declare a dependência ou, se a ordem não importa (fatias disjuntas), '
                          || 'use "lineage_check": "warn". Detalhes: conduit.lineage_check(dag).';
        ELSIF v_bad IS NOT NULL AND p_warn THEN
            RAISE WARNING 'DAG Spec: dependência(s) faltando pela linhagem de tabelas: %.', v_bad
                USING HINT = 'Declare a dependência, ou "lineage_check": "off" se a ordem não importa.';
        END IF;
        IF p_warn THEN
            SELECT string_agg(format('%s → %s', f.task_name, f.dependency), ', ') INTO v_bad
            FROM dag_engine.fn_lineage_findings(p_spec) f WHERE f.finding = 'NO_SHARED_TABLE';
            IF v_bad IS NOT NULL THEN
                RAISE NOTICE 'DAG Spec: dependência(s) sem tabela em comum (só de ordem): %.', v_bad;
            END IF;
        END IF;
    END IF;
END;
$$;

-- fn_is_valid_schedule: aceita o que o pg_cron aceita — cron de 5 campos, atalhos
-- (@yearly, @daily, ...) e intervalos "N seconds" (1-59). Validação estrutural,
-- não semântica: campos com valores, listas, faixas, passos e nomes (jan, mon).
CREATE OR REPLACE FUNCTION dag_engine.fn_is_valid_schedule(p_schedule TEXT)
RETURNS BOOLEAN LANGUAGE sql IMMUTABLE AS $$
    SELECT p_schedule IS NOT NULL AND (
           lower(btrim(p_schedule)) IN ('@yearly', '@annually', '@monthly', '@weekly',
                                        '@daily', '@midnight', '@hourly', '@reboot')
        OR btrim(p_schedule) ~* '^([1-9]|[1-5][0-9]) seconds?$'
        OR btrim(p_schedule) ~ '^(\S+\s+){4}\S+$'
           AND NOT EXISTS (
               SELECT 1 FROM regexp_split_to_table(lower(btrim(p_schedule)), '\s+') f
               WHERE f !~ '^(\*|\d+|[a-z]{3})(-(\d+|[a-z]{3}))?(/\d+)?(,(\*|\d+|[a-z]{3})(-(\d+|[a-z]{3}))?(/\d+)?)*$')
           AND NOT EXISTS (
               SELECT 1 FROM regexp_matches(lower(p_schedule), '[a-z]+', 'g') m
               WHERE m[1] NOT IN ('jan', 'feb', 'mar', 'apr', 'may', 'jun', 'jul', 'aug', 'sep', 'oct',
                                  'nov', 'dec', 'sun', 'mon', 'tue', 'wed', 'thu', 'fri', 'sat'))
    );
$$;

-- fn_cron_field_int: n-ésimo campo (1 = minuto, 2 = hora, ...) de um cron de 5 campos
-- quando é um inteiro simples; NULL para '*', listas, faixas, passos, atalhos (@daily)
-- e "N seconds". Usado pelas views de aderência ao schedule e freshness.
CREATE OR REPLACE FUNCTION dag_engine.fn_cron_field_int(p_schedule TEXT, p_field INT)
RETURNS INT LANGUAGE sql IMMUTABLE AS $$
    SELECT CASE
        WHEN btrim(p_schedule) ~ '^(\S+\s+){4}\S+$'
         AND (regexp_split_to_array(btrim(p_schedule), '\s+'))[p_field] ~ '^\d+$'
        THEN (regexp_split_to_array(btrim(p_schedule), '\s+'))[p_field]::INT
    END;
$$;

-- fn_render_call_arg: converte um elemento de call_args em expressão SQL.
--   string            → fragmento SQL (formato legado), com tokens substituídos
--   {"sql": "..."}    → fragmento SQL explícito, com tokens substituídos
--   {"literal": v}    → literal com quoting automático; adota o tipo do parâmetro
--   número / booleano → literal; null → NULL
-- Tokens: $1 (data da run), $chunk_filter, $range_start, $range_end.
CREATE OR REPLACE FUNCTION dag_engine.fn_render_call_arg(
    p_arg          JSONB,
    p_date         DATE,
    p_chunk_filter TEXT DEFAULT '',
    p_range_start  TEXT DEFAULT '',
    p_range_end    TEXT DEFAULT ''
) RETURNS TEXT LANGUAGE plpgsql STABLE AS $$
DECLARE
    v_sql TEXT;
BEGIN
    CASE jsonb_typeof(p_arg)
        WHEN 'null'    THEN RETURN 'NULL';
        WHEN 'number'  THEN RETURN p_arg::TEXT;
        WHEN 'boolean' THEN RETURN upper(p_arg::TEXT);
        WHEN 'object'  THEN
            IF p_arg ? 'literal' THEN
                -- Sempre entre aspas (tipo unknown): o Postgres converte para o tipo do parâmetro
                RETURN CASE jsonb_typeof(p_arg->'literal')
                    WHEN 'null' THEN 'NULL'
                    ELSE quote_literal(p_arg->>'literal')
                END;
            END IF;
            v_sql := p_arg->>'sql';
        ELSE
            v_sql := p_arg #>> '{}';
    END CASE;

    RETURN REPLACE(REPLACE(REPLACE(REPLACE(v_sql,
        '$1',            quote_literal(p_date)),
        '$chunk_filter', quote_literal(p_chunk_filter)),
        '$range_start',  quote_literal(p_range_start)),
        '$range_end',    quote_literal(p_range_end));
END;
$$;

-- fn_count_statements: quantos comandos não vazios há num texto SQL. Separa por ';'
-- fora de strings ('...', E'...'), identificadores ("..."), dollar quotes ($tag$...$tag$)
-- e comentários (-- e /* */ aninhados). Usada para detectar a transação implícita.
CREATE OR REPLACE FUNCTION dag_engine.fn_count_statements(p_sql TEXT)
RETURNS INT LANGUAGE plpgsql IMMUTABLE AS $$
DECLARE
    n       INT := COALESCE(length(p_sql), 0);
    i       INT := 1;
    c       TEXT;
    prev    TEXT := '';
    v_tag   TEXT;
    v_depth INT;
    v_end   INT;
    v_esc   BOOLEAN;
    v_count INT := 0;
    v_body  BOOLEAN := FALSE;    -- o comando corrente já tem conteúdo
BEGIN
    WHILE i <= n LOOP
        c := substr(p_sql, i, 1);
        IF c = '-' AND substr(p_sql, i, 2) = '--' THEN
            v_end := strpos(substr(p_sql, i), E'\n');
            i := CASE WHEN v_end = 0 THEN n + 1 ELSE i + v_end END;
            prev := ' ';
            CONTINUE;
        ELSIF c = '/' AND substr(p_sql, i, 2) = '/*' THEN
            v_depth := 1; i := i + 2;
            WHILE i <= n AND v_depth > 0 LOOP
                IF substr(p_sql, i, 2) = '/*' THEN v_depth := v_depth + 1; i := i + 2;
                ELSIF substr(p_sql, i, 2) = '*/' THEN v_depth := v_depth - 1; i := i + 2;
                ELSE i := i + 1; END IF;
            END LOOP;
            prev := ' ';
            CONTINUE;
        ELSIF c = ';' THEN
            IF v_body THEN v_count := v_count + 1; END IF;
            v_body := FALSE;
        ELSIF c = '''' THEN
            -- E'...' aceita \' como escape; nos dois formatos '' é uma aspa literal
            v_esc := upper(prev) = 'E' AND COALESCE(substr(p_sql, i - 2, 1), '') !~ '[A-Za-z0-9_$]';
            i := i + 1;
            WHILE i <= n LOOP
                IF v_esc AND substr(p_sql, i, 1) = '\' THEN i := i + 2;
                ELSIF substr(p_sql, i, 2) = '''''' THEN i := i + 2;
                ELSIF substr(p_sql, i, 1) = '''' THEN EXIT;
                ELSE i := i + 1; END IF;
            END LOOP;
            v_body := TRUE;
        ELSIF c = '"' THEN
            i := i + 1;
            WHILE i <= n LOOP
                IF substr(p_sql, i, 2) = '""' THEN i := i + 2;
                ELSIF substr(p_sql, i, 1) = '"' THEN EXIT;
                ELSE i := i + 1; END IF;
            END LOOP;
            v_body := TRUE;
        ELSIF c = '$' AND prev !~ '[A-Za-z0-9_$]'
              AND substr(p_sql, i) ~ '^\$([A-Za-z_][A-Za-z0-9_]*)?\$' THEN
            v_tag := substring(substr(p_sql, i) FROM '^(\$(?:[A-Za-z_][A-Za-z0-9_]*)?\$)');
            v_end := strpos(substr(p_sql, i + length(v_tag)), v_tag);
            -- i passa a apontar para o último caractere do delimitador de fechamento
            i := CASE WHEN v_end = 0 THEN n ELSE i + length(v_tag) + v_end + length(v_tag) - 2 END;
            v_body := TRUE;
        ELSIF c !~ '\s' THEN
            v_body := TRUE;
        END IF;
        prev := c;
        i := i + 1;
    END LOOP;
    RETURN v_count + CASE WHEN v_body THEN 1 ELSE 0 END;
END;
$$;

-- fn_assert_not_in_transaction: procedures que fazem COMMIT interno não podem rodar
-- dentro de um bloco de transação, e falham com uma mensagem clara antes de qualquer
-- trabalho em dois casos:
--   - BEGIN explícito: a transação começou antes do statement atual. Após um COMMIT
--     interno, now() avança além de statement_timestamp(): chamadas aninhadas (ex.:
--     proc_catchup → proc_run_dag) continuam permitidas;
--   - transação implícita: vários comandos numa única mensagem (psql -c "CALL a; CALL b")
--     rodam numa transação só, com timestamps iguais aos de uma chamada isolada. O texto
--     enviado pelo cliente (current_query(), sem truncamento) revela os vários comandos.
CREATE OR REPLACE FUNCTION dag_engine.fn_assert_not_in_transaction(p_routine TEXT)
RETURNS VOID LANGUAGE plpgsql AS $$
BEGIN
    IF transaction_timestamp() < statement_timestamp() THEN
        RAISE EXCEPTION '% não pode ser chamada dentro de um bloco de transação (BEGIN ... COMMIT).', p_routine
            USING ERRCODE = 'active_sql_transaction',
                  HINT = 'A rotina faz COMMIT entre as etapas. Chame-a fora de BEGIN/COMMIT, um CALL por comando.';
    END IF;
    IF dag_engine.fn_count_statements(current_query()) > 1 THEN
        RAISE EXCEPTION '% não pode ser enviada junto com outros comandos numa única mensagem (ex.: psql -c "CALL a; CALL b"): o PostgreSQL executa todos numa transação implícita.', p_routine
            USING ERRCODE = 'active_sql_transaction',
                  HINT = 'A rotina faz COMMIT entre as etapas. Envie um comando por vez: '
                      || 'psql -c "CALL a" -c "CALL b", ou os comandos num arquivo com psql -f.';
    END IF;
END;
$$;
