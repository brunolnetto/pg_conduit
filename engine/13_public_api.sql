-- ==============================================================================
-- pg_conduit engine — 13_public_api
-- ==============================================================================
-- Schema conduit: a API pública e estável do motor. Nomes em inglês, parâmetros
-- sem prefixo (para chamada nomeada: run_date => ...), saída silenciosa por padrão.
--
--   Ações:     conduit.deploy, conduit.run, conduit.catchup, conduit.clear_run, conduit.reset_dag
--   Em tasks:  conduit.trigger_dag (DAG de DAGs), conduit.report_rows (volume processado)
--   Consulta:  conduit.dags, conduit.runs, conduit.versions, conduit.run_status(),
--              conduit.validate_spec(), conduit.mermaid(), conduit.diff_versions(),
--              conduit.lineage_check()
--   Diagnóstico: conduit.health, conduit.run_profile, conduit.version_performance, conduit.executions,
--              conduit.diff_versions(dag), conduit.report (por DAG, com os DAGs disparados)
--   Data contracts (engine/14): conduit.contracts, conduit.contract_results, conduit.check_contract()
--
-- dag_engine, dag_medallion e dag_semantic são internos: podem mudar entre versões.
-- As rotinas dag_engine.proc_* continuam disponíveis por compatibilidade.
-- ==============================================================================

CREATE SCHEMA IF NOT EXISTS conduit;

-- Réplicas (#74): num hot standby as rotinas que escrevem falhariam no meio do caminho
-- com o erro genérico de transação somente leitura. Esta guarda, no início de cada uma,
-- falha antes com uma mensagem clara. As de leitura (runs, report, diagnose...) rodam
-- normalmente na réplica. dag_engine.test_as_replica = on simula uma réplica (testes).
CREATE OR REPLACE FUNCTION dag_engine.fn_assert_primary(p_routine TEXT)
RETURNS VOID LANGUAGE plpgsql STABLE AS $$
BEGIN
    IF pg_is_in_recovery() OR current_setting('dag_engine.test_as_replica', true) = 'on' THEN
        RAISE EXCEPTION 'pg_conduit: este nó é uma réplica (somente leitura); execute % no primário', p_routine
            USING ERRCODE = 'read_only_sql_transaction',
                  HINT = 'Consultas (conduit.runs, conduit.report, conduit.diagnose...) funcionam na réplica.';
    END IF;
END;
$$;

-- Nó de controle (#102, multi-primário #76): num cluster em que todo nó aceita escrita,
-- o deploy (números de versão), a configuração global (camadas, executores, remotos) e
-- os jobs do pg_cron (runs agendadas, dag_alert_check, dag_recover_runs) ficam num nó
-- só, identificado pelo system_identifier (fn_node_identity, #75). A designação mora
-- numa tabela de uma linha, replicada com o resto do estado. Sem linha, todo nó é o de
-- controle: o comportamento de nó único.
CREATE TABLE IF NOT EXISTS dag_engine.control_node (
    singleton         BOOLEAN PRIMARY KEY DEFAULT TRUE CHECK (singleton),
    system_identifier BIGINT NOT NULL,
    set_at            TIMESTAMP NOT NULL DEFAULT clock_timestamp()
);

-- fn_is_control_node: este nó é o de controle (ou não há nó de controle definido)
CREATE OR REPLACE FUNCTION dag_engine.fn_is_control_node()
RETURNS BOOLEAN LANGUAGE plpgsql STABLE AS $$
DECLARE
    v_ctrl BIGINT;
BEGIN
    SELECT c.system_identifier INTO v_ctrl FROM dag_engine.control_node c;
    RETURN v_ctrl IS NULL
        OR v_ctrl IS NOT DISTINCT FROM (SELECT n.system_identifier FROM dag_engine.fn_node_identity() n);
END;
$$;

-- Guarda das rotinas globais, no molde de fn_assert_primary (que vem antes dela)
CREATE OR REPLACE FUNCTION dag_engine.fn_assert_control_node(p_routine TEXT)
RETURNS VOID LANGUAGE plpgsql STABLE AS $$
BEGIN
    IF NOT dag_engine.fn_is_control_node() THEN
        RAISE EXCEPTION 'pg_conduit: este nó não é o nó de controle (system_identifier %); execute % no nó de controle (system_identifier %)',
                        COALESCE((SELECT n.system_identifier FROM dag_engine.fn_node_identity() n)::TEXT, '?'),
                        p_routine, (SELECT c.system_identifier FROM dag_engine.control_node c)
            USING ERRCODE = 'object_not_in_prerequisite_state',
                  HINT = 'Veja conduit.control_node; conduit.set_control_node(), rodado num nó, faz dele o nó de controle.';
    END IF;
END;
$$;

-- Designa este nó como o de controle (rodar no nó escolhido); devolve o system_identifier.
-- Não exige ser o nó de controle: é assim que outro nó assume quando o atual cai.
CREATE OR REPLACE FUNCTION conduit.set_control_node()
RETURNS BIGINT LANGUAGE plpgsql AS $$
DECLARE
    v_me BIGINT := (SELECT n.system_identifier FROM dag_engine.fn_node_identity() n);
BEGIN
    PERFORM dag_engine.fn_assert_primary('conduit.set_control_node');
    IF v_me IS NULL THEN
        RAISE EXCEPTION 'pg_conduit: system_identifier deste nó indisponível (pg_control_system)'
            USING HINT = 'Rode conduit.set_control_node() com um papel que leia pg_control_system() (superusuário ou pg_monitor).';
    END IF;
    INSERT INTO dag_engine.control_node AS c (singleton, system_identifier) VALUES (TRUE, v_me)
    ON CONFLICT (singleton) DO UPDATE SET system_identifier = EXCLUDED.system_identifier, set_at = clock_timestamp()
    WHERE c.system_identifier IS DISTINCT FROM EXCLUDED.system_identifier;
    RETURN v_me;
END;
$$;

-- Remove a designação: volta o comportamento de nó único. FALSE se não havia.
CREATE OR REPLACE FUNCTION conduit.unset_control_node()
RETURNS BOOLEAN LANGUAGE plpgsql AS $$
BEGIN
    PERFORM dag_engine.fn_assert_primary('conduit.unset_control_node');
    DELETE FROM dag_engine.control_node;
    RETURN FOUND;
END;
$$;

CREATE OR REPLACE VIEW conduit.control_node AS
SELECT c.system_identifier,
       c.set_at,
       c.system_identifier IS NOT DISTINCT FROM (SELECT n.system_identifier FROM dag_engine.fn_node_identity() n) AS is_this_node
FROM dag_engine.control_node c;

-- Job dag_run_<dag> do pg_cron (proc_register_cron_job): o job fica registrado em todos
-- os nós, mas só age no primário e no nó de controle; nos outros, retorna sem criar run.
CREATE OR REPLACE PROCEDURE dag_engine.proc_scheduled_run(p_dag_name TEXT, p_run_date DATE)
LANGUAGE plpgsql AS $$
BEGIN
    IF pg_is_in_recovery() OR NOT dag_engine.fn_is_control_node() THEN
        RAISE NOTICE 'pg_conduit: run agendada de "%" em % ignorada: este nó não é o nó de controle (ou é uma réplica).',
                     p_dag_name, p_run_date;
        RETURN;
    END IF;
    PERFORM set_config('conduit.trigger_source', 'cron', true);   -- origem da run (#91)
    CALL dag_engine.proc_run_dag(p_dag_name, p_run_date);
END;
$$;

-- Jobs de DAG registrados antes do #102 chamavam proc_run_dag direto: recria-os
DO $$
DECLARE
    v_dag TEXT;
BEGIN
    IF EXISTS (SELECT 1 FROM pg_catalog.pg_extension WHERE extname = 'pg_cron') THEN
        FOR v_dag IN
            EXECUTE $q$SELECT substr(j.jobname, 9) FROM cron.job j
                      WHERE j.jobname LIKE 'dag\_run\_%' AND j.command LIKE 'CALL dag_engine.proc_run_dag(%'$q$
        LOOP
            CALL dag_engine.proc_register_cron_job(v_dag);
        END LOOP;
    END IF;
END $$;

-- ------------------------------------------------------------------------------
-- Ações
-- ------------------------------------------------------------------------------
CREATE OR REPLACE PROCEDURE conduit.deploy(spec JSONB, summary TEXT DEFAULT NULL)
LANGUAGE plpgsql AS $$
BEGIN
    PERFORM dag_engine.fn_assert_primary('conduit.deploy');
    PERFORM dag_engine.fn_assert_control_node('conduit.deploy');
    CALL dag_engine.proc_deploy_dag(spec, summary);
END;
$$;

CREATE OR REPLACE PROCEDURE conduit.run(
    dag_name         TEXT,
    run_date         DATE    DEFAULT CURRENT_DATE - 1,
    show_progress    BOOLEAN DEFAULT FALSE,
    raise_on_failure BOOLEAN DEFAULT TRUE
)
LANGUAGE plpgsql AS $$
BEGIN
    PERFORM dag_engine.fn_assert_primary('conduit.run');
    PERFORM set_config('conduit.trigger_source', 'manual', true);   -- origem da run (#91)
    CALL dag_engine.proc_run_dag(dag_name, run_date, show_progress, 'INCREMENTAL', raise_on_failure);
END;
$$;

CREATE OR REPLACE PROCEDURE conduit.catchup(
    dag_name      TEXT,
    date_from     DATE,
    date_to       DATE,
    show_progress BOOLEAN DEFAULT FALSE,
    version_id    INT     DEFAULT NULL
)
LANGUAGE plpgsql AS $$
BEGIN
    PERFORM dag_engine.fn_assert_primary('conduit.catchup');
    CALL dag_engine.proc_catchup(dag_name, date_from, date_to, show_progress, version_id);
END;
$$;

CREATE OR REPLACE PROCEDURE conduit.clear_run(dag_name TEXT, run_date DATE, show_progress BOOLEAN DEFAULT FALSE)
LANGUAGE plpgsql AS $$
BEGIN
    PERFORM dag_engine.fn_assert_primary('conduit.clear_run');
    CALL dag_engine.proc_clear_run(dag_name, run_date, show_progress);
END;
$$;

CREATE OR REPLACE PROCEDURE conduit.reset_dag(dag_name TEXT, show_progress BOOLEAN DEFAULT FALSE)
LANGUAGE plpgsql AS $$
BEGIN
    PERFORM dag_engine.fn_assert_primary('conduit.reset_dag');
    PERFORM dag_engine.fn_assert_control_node('conduit.reset_dag');
    CALL dag_engine.proc_reset_dag(dag_name, show_progress);
END;
$$;

-- Recuperação após failover (#73): runs RUNNING sem coordenador vivo
-- (dag_engine.fn_orphaned_runs) são retomadas (requeue: as tasks que estavam RUNNING
-- voltam a PENDING com tentativa nova e o loop continua; as SUCCESS não rodam de novo)
-- ou fechadas como FAILED com o erro de failover (fail). Uma run por vez, na ordem das
-- datas; uma run retomada que falha não interrompe as seguintes.
CREATE OR REPLACE PROCEDURE conduit.recover_runs(mode TEXT DEFAULT 'requeue', show_progress BOOLEAN DEFAULT FALSE)
LANGUAGE plpgsql AS $$
DECLARE
    v_mode TEXT := recover_runs.mode;
    v_ids  INT[];
    v_id   INT;
    v_run  RECORD;
BEGIN
    PERFORM dag_engine.fn_assert_primary('conduit.recover_runs');
    IF v_mode IS NULL OR v_mode NOT IN ('requeue', 'fail') THEN
        RAISE EXCEPTION 'conduit.recover_runs: mode deve ser requeue ou fail (veio: %)', v_mode;
    END IF;
    -- A lista é lida antes: cada run é recuperada com COMMIT próprio, e relida na hora
    -- (outra sessão pode tê-la recuperado nesse meio-tempo)
    SELECT COALESCE(array_agg(o.run_id ORDER BY o.run_date, o.run_id), '{}') INTO v_ids
    FROM dag_engine.fn_orphaned_runs() o;
    FOREACH v_id IN ARRAY v_ids LOOP
        SELECT * INTO v_run FROM dag_engine.fn_orphaned_runs() o WHERE o.run_id = v_id;
        CONTINUE WHEN NOT FOUND;
        IF v_mode = 'fail' THEN
            PERFORM dag_engine.fn_recover_run(v_run.run_id, 'fail', v_run.reason);
            COMMIT;
            CALL dag_medallion.proc_run_medallion(v_run.run_id);
            COMMIT;
        ELSE
            -- proc_run_dag vê a run órfã do dia, a recupera (fn_recover_run) e retoma o loop;
            -- a run retomada fica com trigger_source = recovery (#91)
            PERFORM set_config('conduit.trigger_source', 'recovery', true);
            CALL dag_engine.proc_run_dag(v_run.dag_name, v_run.run_date, show_progress,
                                         COALESCE(v_run.run_type, 'INCREMENTAL'), FALSE);
        END IF;
    END LOOP;
END;
$$;

-- Job dag_recover_runs do pg_cron (opt-in): só age com dag_engine.auto_recover = on,
-- no primário e no nó de controle (#102) (o job roda em todos os nós que têm o pg_cron ativo).
--   ALTER DATABASE conduit SET dag_engine.auto_recover = on;
CREATE OR REPLACE PROCEDURE dag_engine.proc_auto_recover()
LANGUAGE plpgsql AS $$
BEGIN
    IF COALESCE(NULLIF(current_setting('dag_engine.auto_recover', true), ''), 'off') NOT IN ('on', 'true', '1')
       OR pg_is_in_recovery() OR NOT dag_engine.fn_is_control_node() THEN
        RETURN;
    END IF;
    CALL conduit.recover_runs('requeue');
END;
$$;

DO $$
BEGIN
    IF EXISTS (SELECT 1 FROM pg_catalog.pg_extension WHERE extname = 'pg_cron') THEN
        BEGIN PERFORM cron.unschedule('dag_recover_runs'); EXCEPTION WHEN OTHERS THEN NULL; END;
        PERFORM cron.schedule('dag_recover_runs', '*/2 * * * *', 'CALL dag_engine.proc_auto_recover()');
    END IF;
END $$;

-- DAG de DAGs: chamada pelas tasks do orquestrador. No manifest, o atalho
--   {"task_name": "...", "trigger": "filho"}
-- equivale à forma longa (fn_normalize_spec expande uma na outra):
--   {"task_name": "...", "call_fn": "conduit.trigger_dag", "call_args": [{"literal": "filho"}, "$1"]}
-- Roda o DAG filho numa sessão própria (tasks executam dentro de uma função, onde o
-- COMMIT interno de conduit.run não é permitido), espera o fim e falha se ele falhar.
-- Run filha já em SUCCESS no dia é reaproveitada; FAILED/DEADLOCK é refeita.
-- A run filha herda o run_type da run do orquestrador e guarda parent_run_id.
-- Trigger entre clusters (#79): com remote, o DAG roda noutra instalação do pg_conduit
-- (conduit.set_remote), por dag_engine.fn_trigger_remote.
DROP PROCEDURE IF EXISTS conduit.trigger_dag(TEXT, DATE);
CREATE OR REPLACE PROCEDURE conduit.trigger_dag(dag_name TEXT, run_date DATE, remote TEXT DEFAULT NULL)
LANGUAGE plpgsql AS $$
DECLARE
    v_dag      TEXT := trigger_dag.dag_name;
    v_date     DATE := trigger_dag.run_date;
    v_parent   INT  := NULLIF(current_setting('conduit.current_run_id', true), '')::INT;
    v_run_type TEXT;
    v_run_id   INT;
    v_status   TEXT;
    v_conn     TEXT := 'conduit_trigger_' || pg_backend_pid();
    v_err      TEXT;
BEGIN
    PERFORM dag_engine.fn_assert_primary('conduit.trigger_dag');
    IF trigger_dag.remote IS NOT NULL THEN
        PERFORM dag_engine.fn_trigger_remote(trigger_dag.remote, v_dag, v_date);
        RETURN;
    END IF;
    IF NOT EXISTS (SELECT 1 FROM dag_engine.dag_versions v WHERE v.dag_name = v_dag AND v.is_active) THEN
        RAISE EXCEPTION 'DAG "%" não encontrado', v_dag USING HINT = 'Consulte conduit.dags.';
    END IF;
    SELECT r.run_type INTO v_run_type FROM dag_engine.dag_runs r WHERE r.run_id = v_parent;

    SELECT r.run_id, r.status INTO v_run_id, v_status
    FROM dag_engine.dag_runs r WHERE r.dag_name = v_dag AND r.run_date = v_date;
    IF v_status = 'SUCCESS' THEN
        UPDATE dag_engine.dag_runs SET parent_run_id = COALESCE(v_parent, parent_run_id) WHERE run_id = v_run_id;
        RAISE NOTICE '⏭️  DAG "%" já concluído em %: run reaproveitada.', v_dag, v_date;
        RETURN;
    ELSIF v_status = 'RUNNING' THEN
        RAISE EXCEPTION 'DAG "%" já está RUNNING em %', v_dag, v_date
            USING HINT = 'Outra run (ou um orquestrador concorrente) está processando o mesmo dia.';
    END IF;
    -- Data reivindicada por outro nó (multi-primário, #103): a run dele (FAILED, ou ainda
    -- a caminho pela replicação) não é limpa nem refeita aqui
    PERFORM dag_engine.fn_claim_assert_free(v_dag, v_date);

    PERFORM dblink_connect(v_conn, dag_engine.fn_worker_dsn());
    BEGIN
        IF v_run_id IS NOT NULL THEN
            PERFORM dblink_exec(v_conn, format('CALL dag_engine.proc_clear_run(%L, %L, FALSE)', v_dag, v_date));
        END IF;
        -- A run filha nasce com parent_run_id (proc_run_dag lê o GUC da sessão)
        PERFORM dblink_exec(v_conn, format('SET conduit.parent_run_id = %L', COALESCE(v_parent::TEXT, '')));
        PERFORM dblink_exec(v_conn, 'SET conduit.trigger_source = orchestrator');   -- origem da run (#91)
        PERFORM dblink_exec(v_conn, format('CALL dag_engine.proc_run_dag(%L, %L, FALSE, %L, FALSE)',
                                           v_dag, v_date, COALESCE(v_run_type, 'INCREMENTAL')));
        PERFORM dblink_exec(v_conn, format(
            'UPDATE dag_engine.dag_runs SET parent_run_id = %s WHERE dag_name = %L AND run_date = %L',
            COALESCE(v_parent::TEXT, 'NULL'), v_dag, v_date));
    EXCEPTION WHEN OTHERS THEN
        GET STACKED DIAGNOSTICS v_err = MESSAGE_TEXT;
        PERFORM dblink_disconnect(v_conn);
        RAISE EXCEPTION 'Falha ao disparar o DAG "%" em %: %', v_dag, v_date, v_err;
    END;
    PERFORM dblink_disconnect(v_conn);

    SELECT r.status, r.first_error INTO v_status, v_err
    FROM conduit.runs r WHERE r.dag_name = v_dag AND r.run_date = v_date;
    IF v_status IS DISTINCT FROM 'SUCCESS' THEN
        RAISE EXCEPTION 'DAG "%" terminou % em %: %', v_dag, COALESCE(v_status, 'sem run'), v_date,
            COALESCE(v_err, 'sem erro registrado')
            USING HINT = format('Detalhes: SELECT * FROM conduit.run_status(%L, %L);', v_dag, v_date);
    END IF;
END;
$$;

-- Volume processado: chamada de dentro de uma task (procedure ou função) para
-- informar quantas linhas ela processou. Soma quando chamada mais de uma vez na mesma
-- execução; o motor grava o total em task_instances.rows_processed ao fim da task, e
-- daí ele chega a fato_task_exec, silver_throughput e à detecção de anomalia de volume.
--   INSERT ...; GET DIAGNOSTICS v_n = ROW_COUNT; PERFORM conduit.report_rows(v_n);
CREATE OR REPLACE FUNCTION conduit.report_rows(rows BIGINT)
RETURNS VOID LANGUAGE sql AS $$
    SELECT set_config('conduit.rows_processed',
        (COALESCE(NULLIF(current_setting('conduit.rows_processed', true), '')::BIGINT, 0)
         + COALESCE(report_rows.rows, 0))::TEXT,
        true);
$$;

-- Contexto da run, para usar de dentro de uma task (fn_bgw_task define
-- conduit.current_run_id na sessão da task, assíncrona ou no fallback síncrono).
-- O parâmetro de data explícito ($1) continua a forma recomendada: deixa a procedure
-- chamável à mão. Estas funções completam, não substituem.
CREATE OR REPLACE FUNCTION conduit.run_id()
RETURNS INT LANGUAGE sql STABLE AS $$
    SELECT NULLIF(current_setting('conduit.current_run_id', true), '')::INT;
$$;

-- dag_name e run_date leem primeiro as configurações que o motor define na sessão da
-- task (fn_task_context): assim funcionam também num executor remoto (#77), que não tem
-- dag_runs.
CREATE OR REPLACE FUNCTION conduit.dag_name()
RETURNS TEXT LANGUAGE sql STABLE AS $$
    SELECT COALESCE(NULLIF(current_setting('conduit.current_dag_name', true), ''),
                    (SELECT r.dag_name::TEXT FROM dag_engine.dag_runs r WHERE r.run_id = conduit.run_id()));
$$;

CREATE OR REPLACE FUNCTION conduit.run_date()
RETURNS DATE LANGUAGE plpgsql STABLE AS $$
DECLARE
    v_date DATE := NULLIF(current_setting('conduit.current_run_date', true), '')::DATE;
BEGIN
    IF v_date IS NULL THEN
        SELECT r.run_date INTO v_date FROM dag_engine.dag_runs r WHERE r.run_id = conduit.run_id();
    END IF;
    IF v_date IS NULL THEN
        RAISE EXCEPTION 'conduit.run_date() chamada fora de uma run'
            USING HINT = 'Só existe dentro de uma task executada pelo pg_conduit; fora dela, passe a data como parâmetro.';
    END IF;
    RETURN v_date;
END;
$$;

-- Data agendada anterior a d (padrão: a data da run), pelo schedule da versão que a
-- run executa. DAG sem schedule (filho de um DAG de DAGs) usa o schedule do
-- orquestrador que o disparou (parent_run_id, subindo enquanto não houver schedule);
-- sem schedule em nenhum nível, ou fora de uma run, d - 1. Dentro de uma task, o
-- contexto da run (fn_task_context) já traz o valor e o schedule (#88): assim ela
-- funciona também num executor remoto, que não tem dag_runs.
CREATE OR REPLACE FUNCTION conduit.prev_run_date(d DATE DEFAULT NULL)
RETURNS DATE LANGUAGE plpgsql STABLE AS $$
DECLARE
    v_date DATE := COALESCE(prev_run_date.d, conduit.run_date());
    v_ctx  DATE := NULLIF(current_setting('conduit.prev_run_date', true), '')::DATE;
BEGIN
    IF v_ctx IS NOT NULL THEN
        IF v_date = conduit.run_date() THEN
            RETURN v_ctx;
        END IF;
        RETURN dag_engine.fn_prev_scheduled_date(NULLIF(current_setting('conduit.current_schedule', true), ''), v_date);
    END IF;
    RETURN dag_engine.fn_prev_scheduled_date(dag_engine.fn_run_schedule(conduit.run_id()), v_date);
END;
$$;

-- Chunking sem SQL dinâmico: numa task com chunk_config, fn_bgw_task define o chunk
-- corrente na sessão (conduit.chunk_index, conduit.chunk_buckets, conduit.chunk_method) e a
-- rotina filtra as próprias linhas com SQL estático, sem mudar de assinatura:
--   ... WHERE conduit.in_chunk(cliente_id)         -- method "hash"
--   ... WHERE ts <@ conduit.chunk_window()         -- method "range"
-- O deploy exige a chamada direta no corpo da rotina (ou os tokens em call_args).
--
-- in_chunk: o mesmo predicado do token $chunk_filter, (hashtext(v::text) & 2147483647)
-- % buckets = index, exceto que valor NULL cai no chunk 0 (com o token, NULL não caía
-- em nenhum chunk); true fora de um chunk hash. SQL simples e STABLE: o planner a
-- expande na consulta (inline). Custo medido: ~0,2 µs por linha acima do predicado
-- literal (as 3 leituras de configuração são por linha), pequeno perto do trabalho
-- de uma task.
-- Sem CASE (#78): fora de um chunk hash as configurações conduit.chunk_hash_* estão
-- vazias, o módulo vira 1 e o índice 0, e o predicado é sempre verdadeiro. Assim a parte
-- que depende da sessão não referencia coluna: o Citus a avalia no coordenador e envia
-- aos workers só constantes (ele recusa função não imutável dentro de CASE/COALESCE).
CREATE OR REPLACE FUNCTION conduit.in_chunk(value anyelement)
RETURNS BOOLEAN LANGUAGE sql STABLE AS $$
    SELECT (COALESCE(hashtext(value::TEXT), 0) & 2147483647)
           % greatest(1, nullif(current_setting('conduit.chunk_hash_buckets', true), '')::INT)
         = greatest(0, nullif(current_setting('conduit.chunk_hash_index', true), '')::INT);
$$;

-- chunk_modulus / chunk_slot (#78): o predicado de in_chunk escrito na própria rotina,
--   WHERE (hashtext(<coluna>::text) & 2147483647) % conduit.chunk_modulus() = conduit.chunk_slot()
-- para o Citus, que recusa função STABLE chamada com coluna (in_chunk(coluna)) numa
-- consulta distribuída: estas não recebem coluna, o Citus as avalia no coordenador e
-- envia constantes aos workers. Fora de um chunk hash: módulo 1 e slot 0 (tudo passa).
-- Diferença de in_chunk: valor NULL não cai em nenhum chunk (hashtext(NULL) é NULL).
CREATE OR REPLACE FUNCTION conduit.chunk_modulus()
RETURNS INT LANGUAGE plpgsql STABLE AS $$
BEGIN
    RETURN greatest(1, nullif(current_setting('conduit.chunk_hash_buckets', true), '')::INT);
END;
$$;

CREATE OR REPLACE FUNCTION conduit.chunk_slot()
RETURNS INT LANGUAGE plpgsql STABLE AS $$
BEGIN
    RETURN greatest(0, nullif(current_setting('conduit.chunk_hash_index', true), '')::INT);
END;
$$;

-- chunk_window: janela semiaberta [início, fim) do chunk "range" dentro do dia da run
-- (o dia dividido em buckets faixas contíguas); fora de um chunk range, o dia inteiro
-- de conduit.run_date() (fora de uma run: ERROR, como run_date()).
CREATE OR REPLACE FUNCTION conduit.chunk_window()
RETURNS TSRANGE LANGUAGE plpgsql STABLE AS $$
DECLARE
    v_day     TIMESTAMP := conduit.run_date()::TIMESTAMP;
    v_index   INT;
    v_buckets INT;
    v_step    INTERVAL;
BEGIN
    IF current_setting('conduit.chunk_method', true) IS DISTINCT FROM 'range' THEN
        RETURN tsrange(v_day, v_day + INTERVAL '1 day', '[)');
    END IF;
    v_index   := current_setting('conduit.chunk_index')::INT;
    v_buckets := current_setting('conduit.chunk_buckets')::INT;
    v_step    := INTERVAL '1 day' / v_buckets;
    RETURN tsrange(v_day + v_step * v_index,
                   CASE WHEN v_index = v_buckets - 1 THEN v_day + INTERVAL '1 day'
                        ELSE v_day + v_step * (v_index + 1) END,
                   '[)');
END;
$$;

-- ------------------------------------------------------------------------------
-- Consulta
-- ------------------------------------------------------------------------------
-- ------------------------------------------------------------------------------
-- Manifest em SQL (#39): funções puras que montam o JSON do manifest. O JSON continua
-- sendo o artefato versionado (hash, diff e bump são calculados sobre o spec
-- normalizado), então um DAG escrito com estas funções e o mesmo DAG em JSON são a
-- mesma versão. Cada função emite só as chaves dos parâmetros passados (não NULL); a
-- validação continua toda no deploy. Nomes dos parâmetros = chaves do manifest, exceto:
--   depends_on → dependencies, retries → max_retries (task/trigger), dag → trigger,
--   table_name → table, unique_key → unique (contract: table e unique são reservadas)
-- ------------------------------------------------------------------------------
-- fn_manifest_object: objeto só com os pares de valor não NULL. Não usa jsonb_strip_nulls,
-- que removeria também os null legítimos de dentro dos valores (ex.: em call_args).
CREATE OR REPLACE FUNCTION dag_engine.fn_manifest_object(p_pairs JSONB[])
RETURNS JSONB LANGUAGE sql IMMUTABLE AS $$
    -- jsonb_build_array('k', NULL) guarda um null JSON: o parâmetro não passado
    SELECT COALESCE(jsonb_object_agg(p->>0, p->1) FILTER (WHERE jsonb_typeof(p->1) <> 'null'), '{}'::JSONB)
    FROM unnest(p_pairs) p;
$$;

-- executor (#77) entrou no fim: a assinatura antiga sai para não haver duas sobrecargas
DROP FUNCTION IF EXISTS conduit.task(TEXT, TEXT, JSONB, TEXT[], INT, INT, BIGINT, TEXT, JSONB);
CREATE OR REPLACE FUNCTION conduit.task(
    task_name           TEXT,
    call_fn             TEXT,
    call_args           JSONB   DEFAULT NULL,
    depends_on          TEXT[]  DEFAULT NULL,
    retries             INT     DEFAULT NULL,
    retry_delay_seconds INT     DEFAULT NULL,
    sla_ms_override     BIGINT  DEFAULT NULL,
    layer               TEXT    DEFAULT NULL,
    chunk_config        JSONB   DEFAULT NULL,
    executor            TEXT    DEFAULT NULL
) RETURNS JSONB LANGUAGE sql IMMUTABLE AS $$
    SELECT dag_engine.fn_manifest_object(ARRAY[
        jsonb_build_array('task_name', task.task_name),
        jsonb_build_array('call_fn', task.call_fn),
        jsonb_build_array('call_args', task.call_args),
        jsonb_build_array('dependencies', to_jsonb(task.depends_on)),
        jsonb_build_array('max_retries', task.retries),
        jsonb_build_array('retry_delay_seconds', task.retry_delay_seconds),
        jsonb_build_array('sla_ms_override', task.sla_ms_override),
        jsonb_build_array('layer', task.layer),
        jsonb_build_array('chunk_config', task.chunk_config),
        jsonb_build_array('executor', task.executor)]);
$$;

-- Task que dispara outro DAG para a mesma data (atalho "trigger" do manifest)
-- remote (#79) entrou no fim: a assinatura antiga sai para não haver duas sobrecargas
DROP FUNCTION IF EXISTS conduit.trigger(TEXT, TEXT, TEXT[], INT, INT, BIGINT, TEXT);
CREATE OR REPLACE FUNCTION conduit.trigger(
    task_name           TEXT,
    dag                 TEXT,
    depends_on          TEXT[]  DEFAULT NULL,
    retries             INT     DEFAULT NULL,
    retry_delay_seconds INT     DEFAULT NULL,
    sla_ms_override     BIGINT  DEFAULT NULL,
    layer               TEXT    DEFAULT NULL,
    remote              TEXT    DEFAULT NULL
) RETURNS JSONB LANGUAGE sql IMMUTABLE AS $$
    SELECT dag_engine.fn_manifest_object(ARRAY[
        jsonb_build_array('task_name', trigger.task_name),
        jsonb_build_array('trigger', trigger.dag),
        jsonb_build_array('dependencies', to_jsonb(trigger.depends_on)),
        jsonb_build_array('max_retries', trigger.retries),
        jsonb_build_array('retry_delay_seconds', trigger.retry_delay_seconds),
        jsonb_build_array('sla_ms_override', trigger.sla_ms_override),
        jsonb_build_array('layer', trigger.layer),
        jsonb_build_array('remote', trigger.remote)]);
$$;

CREATE OR REPLACE FUNCTION conduit.contract(
    table_name     TEXT,
    name           TEXT    DEFAULT NULL,
    role           TEXT    DEFAULT NULL,
    partition      TEXT    DEFAULT NULL,
    columns        JSONB   DEFAULT NULL,
    unique_key     TEXT[]  DEFAULT NULL,
    rows           JSONB   DEFAULT NULL,
    volume         JSONB   DEFAULT NULL,
    freshness      JSONB   DEFAULT NULL,
    expressions    JSONB   DEFAULT NULL,
    strict_columns BOOLEAN DEFAULT NULL,
    severity       TEXT    DEFAULT NULL,
    tasks          TEXT[]  DEFAULT NULL
) RETURNS JSONB LANGUAGE sql IMMUTABLE AS $$
    SELECT dag_engine.fn_manifest_object(ARRAY[
        jsonb_build_array('table', contract.table_name),
        jsonb_build_array('name', contract.name),
        jsonb_build_array('role', contract.role),
        jsonb_build_array('partition', contract.partition),
        jsonb_build_array('columns', contract.columns),
        jsonb_build_array('unique', to_jsonb(contract.unique_key)),
        jsonb_build_array('rows', contract.rows),
        jsonb_build_array('volume', contract.volume),
        jsonb_build_array('freshness', contract.freshness),
        jsonb_build_array('expressions', contract.expressions),
        jsonb_build_array('strict_columns', contract.strict_columns),
        jsonb_build_array('severity', contract.severity),
        jsonb_build_array('tasks', to_jsonb(contract.tasks))]);
$$;

CREATE OR REPLACE FUNCTION conduit.dag(
    name               TEXT,
    tasks              JSONB[],
    description        TEXT    DEFAULT NULL,
    schedule           TEXT    DEFAULT NULL,
    allow_disconnected BOOLEAN DEFAULT NULL,
    lineage_check      TEXT    DEFAULT NULL,
    contracts          JSONB[] DEFAULT NULL
) RETURNS JSONB LANGUAGE sql IMMUTABLE AS $$
    SELECT dag_engine.fn_manifest_object(ARRAY[
        jsonb_build_array('name', dag.name),
        jsonb_build_array('description', dag.description),
        jsonb_build_array('schedule', dag.schedule),
        jsonb_build_array('tasks', to_jsonb(dag.tasks)),
        jsonb_build_array('allow_disconnected', dag.allow_disconnected),
        jsonb_build_array('lineage_check', dag.lineage_check),
        jsonb_build_array('contracts', to_jsonb(dag.contracts))]);
$$;

CREATE OR REPLACE FUNCTION conduit.validate_spec(spec JSONB)
RETURNS VOID LANGUAGE plpgsql AS $$
BEGIN
    IF jsonb_typeof(spec) IS DISTINCT FROM 'object' OR spec->>'name' IS NULL THEN
        RAISE EXCEPTION 'Manifest Error: o manifest deve ser um objeto com o campo "name".';
    END IF;
    PERFORM dag_engine.fn_validate_spec(spec);
END;
$$;

CREATE OR REPLACE VIEW conduit.dags AS
SELECT
    t.dag_name,
    v.version_tag    AS version,
    v.version_id,
    v.schedule,
    v.description,
    v.deployed_at,
    t.task_count,
    lr.run_date      AS last_run_date,
    lr.status        AS last_run_status
FROM (SELECT dag_name, COUNT(*) AS task_count
      FROM dag_engine.tasks GROUP BY dag_name) t
LEFT JOIN dag_engine.dag_versions v
       ON v.dag_name = t.dag_name AND v.is_active
LEFT JOIN LATERAL (
    SELECT r.run_date, r.status FROM dag_engine.dag_runs r
    WHERE r.dag_name = t.dag_name
    ORDER BY r.run_date DESC LIMIT 1
) lr ON TRUE;

CREATE OR REPLACE VIEW conduit.runs AS
SELECT
    r.run_id,
    r.dag_name,
    r.run_date,
    r.run_type,
    r.status,
    v.version_tag                                                       AS version,
    r.start_ts                                                          AS started_at,
    r.end_ts                                                            AS finished_at,
    ROUND(EXTRACT(EPOCH FROM (r.end_ts - r.start_ts)) * 1000)::BIGINT   AS duration_ms,
    COUNT(ti.instance_id)                                               AS tasks_total,
    COUNT(*) FILTER (WHERE ti.status = 'SUCCESS')                       AS tasks_succeeded,
    COUNT(*) FILTER (WHERE ti.status IN ('FAILED', 'UPSTREAM_FAILED'))  AS tasks_failed,
    COUNT(*) FILTER (WHERE ti.status IN ('PENDING', 'RUNNING'))         AS tasks_pending,
    (array_agg(ti.task_name || ': ' || ti.error_text ORDER BY ti.end_ts)
        FILTER (WHERE ti.status = 'FAILED'))[1]                         AS first_error,
    r.parent_run_id,
    r.trigger_source                                                    -- #91; NULL nas runs antigas
FROM dag_engine.dag_runs r
LEFT JOIN dag_engine.dag_versions v   ON v.version_id = r.version_id
LEFT JOIN dag_engine.task_instances ti ON ti.run_id = r.run_id
GROUP BY r.run_id, v.version_tag;

-- Leases de coordenador (#75): quem coordena cada run em andamento (nó, timeline, pid)
-- e quanto falta para o lease vencer. A run fechada libera o lease; um lease vencido
-- (expired) é de um coordenador que morreu ou travou, e pode ser assumido.
CREATE OR REPLACE VIEW conduit.coordinators AS
SELECT
    l.run_id,
    r.dag_name,
    r.run_date,
    r.status                                                             AS run_status,
    l.system_identifier,
    l.timeline,
    l.pid,
    l.acquired_at,
    l.renewed_at,
    l.expires_at,
    GREATEST(l.expires_at - clock_timestamp()::TIMESTAMP, INTERVAL '0')  AS remaining,
    l.expires_at <= clock_timestamp()::TIMESTAMP                         AS expired
FROM dag_engine.coordinator_lease l
JOIN dag_engine.dag_runs r ON r.run_id = l.run_id;

-- Reivindicações de run (#103, multi-primário): de que nó é cada (DAG, data), uma
-- linha por data: a reivindicação dona, a de menor (claimed_at, system_identifier)
-- (#104). run_id NULL: a run ainda não existe neste nó (na janela de assentamento, ou a
-- run de outro nó ainda não chegou pela replicação). claims: quantos nós reivindicaram.
CREATE OR REPLACE VIEW conduit.run_claims AS
SELECT
    c.dag_name,
    c.run_date,
    NULLIF(c.system_identifier, 0)                                       AS system_identifier,
    c.claimed_at,
    c.system_identifier = dag_engine.fn_claim_node()                     AS is_this_node,
    r.run_id,
    r.status                                                             AS run_status,
    c.claims
FROM (
    SELECT DISTINCT ON (x.dag_name, x.run_date) x.*,
           count(*) OVER (PARTITION BY x.dag_name, x.run_date)::INT AS claims
    FROM dag_engine.run_claims x
    ORDER BY x.dag_name, x.run_date, x.claimed_at, x.system_identifier
) c
LEFT JOIN dag_engine.dag_runs r ON r.dag_name = c.dag_name AND r.run_date = c.run_date;

-- ------------------------------------------------------------------------------
-- Executores remotos (#77): tasks com "executor" rodam noutro servidor PostgreSQL.
-- O coordenador (este banco) guarda todo o estado; o executor só tem as rotinas.
-- ------------------------------------------------------------------------------
-- Executores registrados, com a senha do DSN mascarada
CREATE OR REPLACE VIEW conduit.executors AS
SELECT
    e.name,
    regexp_replace(regexp_replace(e.dsn,
        '(password\s*=\s*)(''[^'']*''|\S+)', '\1***', 'gi'),
        '(://[^:/@]+:)[^@]+@', '\1***@')  AS dsn,
    e.created_at,
    e.updated_at
FROM dag_engine.executors e;

CREATE OR REPLACE FUNCTION conduit.set_executor(name TEXT, dsn TEXT)
RETURNS VOID LANGUAGE plpgsql AS $$
#variable_conflict use_variable
BEGIN
    PERFORM dag_engine.fn_assert_primary('conduit.set_executor');
    PERFORM dag_engine.fn_assert_control_node('conduit.set_executor');
    IF name IS NULL OR name !~ '^[a-z_][a-z0-9_]*$' THEN
        RAISE EXCEPTION 'nome de executor inválido: "%"', name
            USING HINT = 'Use letras minúsculas, dígitos e _, começando por letra ou _.';
    END IF;
    IF dsn IS NULL OR btrim(dsn) = '' THEN
        RAISE EXCEPTION 'o DSN do executor "%" está vazio', name;
    END IF;
    INSERT INTO dag_engine.executors AS e (name, dsn) VALUES (name, dsn)
    ON CONFLICT ON CONSTRAINT executors_pkey
    DO UPDATE SET dsn = EXCLUDED.dsn, updated_at = clock_timestamp();
END;
$$;

-- Remove um executor que nenhuma versão ativa usa. Devolve FALSE se ele não existia.
CREATE OR REPLACE FUNCTION conduit.unset_executor(name TEXT)
RETURNS BOOLEAN LANGUAGE plpgsql AS $$
#variable_conflict use_variable
DECLARE
    v_dags TEXT;
BEGIN
    PERFORM dag_engine.fn_assert_primary('conduit.unset_executor');
    PERFORM dag_engine.fn_assert_control_node('conduit.unset_executor');
    SELECT string_agg(DISTINCT v.dag_name, ', ') INTO v_dags
    FROM dag_engine.dag_versions v,
         jsonb_array_elements(COALESCE(v.spec->'tasks', v.spec)) t
    WHERE v.is_active AND t->>'executor' = name;
    IF v_dags IS NOT NULL THEN
        RAISE EXCEPTION 'executor "%" está em uso (DAGs: %)', name, v_dags
            USING HINT = 'Faça o deploy desses DAGs sem o executor (ou com outro) antes de removê-lo.';
    END IF;
    DELETE FROM dag_engine.executors e WHERE e.name = name;
    RETURN FOUND;
END;
$$;

-- fn_executor_script: o que conduit.install_executor cria no executor.
--   conduit_executor.run_task(call_fn, args, context): aplica o contexto da run
--   (fn_task_context) na sessão, chama a rotina (CALL ou SELECT, pelo catálogo de lá) e
--   devolve {"rows": n} — o volume de conduit.report_rows ou o retorno inteiro da função.
--   Com p_context (o executor não é um nó pg_conduit): o schema conduit com as funções
--   de contexto que uma rotina pode chamar — run_id, dag_name, run_date e prev_run_date
--   (lidas da sessão), report_rows, in_chunk, chunk_modulus, chunk_slot e chunk_window
--   (as daqui) — e conduit_executor.prev_scheduled_date (a regra de fn_prev_scheduled_date).
CREATE OR REPLACE FUNCTION dag_engine.fn_executor_script(p_context BOOLEAN)
RETURNS TEXT LANGUAGE plpgsql STABLE AS $$
DECLARE
    v_script TEXT;
BEGIN
    v_script := $s$
SET LOCAL check_function_bodies = off;
CREATE SCHEMA IF NOT EXISTS conduit_executor;
CREATE OR REPLACE FUNCTION conduit_executor.run_task(p_call_fn TEXT, p_args TEXT, p_context JSONB)
RETURNS TEXT LANGUAGE plpgsql AS $f$
DECLARE
    v_kind     "char";
    v_ret_type TEXT;
    v_ret      TEXT;
BEGIN
    PERFORM set_config(c.key, c.value, true) FROM jsonb_each_text(p_context) c;
    SELECT p.prokind INTO v_kind FROM pg_catalog.pg_proc p
    WHERE p.proname = split_part(p_call_fn, '.', 2)
      AND p.pronamespace = to_regnamespace(split_part(p_call_fn, '.', 1))
    ORDER BY p.oid LIMIT 1;
    IF v_kind IS NULL THEN
        RAISE EXCEPTION 'call_fn "%" não existe neste executor', p_call_fn;
    END IF;
    IF v_kind = 'p' THEN
        EXECUTE format('CALL %s(%s)', p_call_fn, p_args);
    ELSE
        EXECUTE format('SELECT pg_typeof(r)::TEXT, r::TEXT FROM (SELECT %s(%s)) AS q(r)', p_call_fn, p_args)
        INTO v_ret_type, v_ret;
    END IF;
    RETURN json_build_object('rows', COALESCE(
        NULLIF(current_setting('conduit.rows_processed', true), '')::BIGINT,
        CASE WHEN v_ret_type IN ('smallint', 'integer', 'bigint') THEN v_ret::BIGINT END))::TEXT;
END;
$f$;
$s$;
    IF p_context THEN
        v_script := v_script || $s$
CREATE SCHEMA IF NOT EXISTS conduit;
CREATE OR REPLACE FUNCTION conduit.run_id()
RETURNS INT LANGUAGE sql STABLE AS $f$
    SELECT NULLIF(current_setting('conduit.current_run_id', true), '')::INT;
$f$;
CREATE OR REPLACE FUNCTION conduit.dag_name()
RETURNS TEXT LANGUAGE sql STABLE AS $f$
    SELECT NULLIF(current_setting('conduit.current_dag_name', true), '');
$f$;
CREATE OR REPLACE FUNCTION conduit.run_date()
RETURNS DATE LANGUAGE plpgsql STABLE AS $f$
DECLARE
    v_date DATE := NULLIF(current_setting('conduit.current_run_date', true), '')::DATE;
BEGIN
    IF v_date IS NULL THEN
        RAISE EXCEPTION 'conduit.run_date() chamada fora de uma run';
    END IF;
    RETURN v_date;
END;
$f$;
-- prev_run_date (#88): o valor da data da run vem pronto no contexto; outra data usa o
-- schedule do contexto com a mesma regra do coordenador (conduit_executor.prev_scheduled_date)
CREATE OR REPLACE FUNCTION conduit.prev_run_date(d DATE DEFAULT NULL)
RETURNS DATE LANGUAGE plpgsql STABLE AS $f$
DECLARE
    v_date DATE := COALESCE(d, conduit.run_date());
BEGIN
    IF v_date = NULLIF(current_setting('conduit.current_run_date', true), '')::DATE
       AND NULLIF(current_setting('conduit.prev_run_date', true), '') IS NOT NULL THEN
        RETURN current_setting('conduit.prev_run_date')::DATE;
    END IF;
    RETURN conduit_executor.prev_scheduled_date(NULLIF(current_setting('conduit.current_schedule', true), ''), v_date);
END;
$f$;
$s$ || replace((
            SELECT pg_get_functiondef('dag_engine.fn_prev_scheduled_date(text,date)'::regprocedure)),
            'dag_engine.fn_prev_scheduled_date', 'conduit_executor.prev_scheduled_date') || E';\n' || (
            SELECT string_agg(pg_get_functiondef(p.oid) || ';', E'\n' ORDER BY p.proname)
            FROM pg_catalog.pg_proc p
            WHERE p.pronamespace = 'conduit'::regnamespace
              AND p.proname IN ('report_rows', 'in_chunk', 'chunk_modulus', 'chunk_slot', 'chunk_window'));
    END IF;
    RETURN v_script;
END;
$$;

-- Instala no executor o que torna a execução completa (fn_executor_script). Sem ela,
-- tasks remotas rodam do mesmo jeito, mas sem as funções de contexto e com volume só
-- pelo retorno da função. Idempotente; precisa de CREATE no banco do executor.
CREATE OR REPLACE FUNCTION conduit.install_executor(name TEXT)
RETURNS TEXT LANGUAGE plpgsql AS $$
#variable_conflict use_variable
DECLARE
    v_dsn    TEXT := dag_engine.fn_executor_dsn(name);
    v_engine BOOLEAN;
BEGIN
    PERFORM dag_engine.fn_assert_primary('conduit.install_executor');
    SELECT r.engine INTO v_engine
    FROM dblink(v_dsn, 'SELECT to_regnamespace(''dag_engine'') IS NOT NULL') AS r(engine BOOLEAN);
    PERFORM dblink_exec(v_dsn, 'BEGIN;' || dag_engine.fn_executor_script(NOT v_engine) || 'COMMIT;');
    RETURN format('executor "%s": conduit_executor.run_task instalada%s', name,
                  CASE WHEN v_engine THEN ' (o executor já tem o pg_conduit: funções de contexto dele)'
                       ELSE ', com as funções de contexto (conduit.run_date, conduit.in_chunk...)' END);
END;
$$;

-- ------------------------------------------------------------------------------
-- Orquestração entre clusters (#79): remotos são outras instalações do pg_conduit.
-- {"trigger": "dag", "remote": "<nome>"} roda o DAG lá; o vínculo fica em
-- dag_engine.remote_child_runs, e conduit.federated_runs reúne as runs dos clusters.
-- ------------------------------------------------------------------------------
CREATE OR REPLACE VIEW conduit.remotes AS
SELECT
    r.name,
    regexp_replace(regexp_replace(r.dsn,
        '(password\s*=\s*)(''[^'']*''|\S+)', '\1***', 'gi'),
        '(://[^:/@]+:)[^@]+@', '\1***@')  AS dsn,
    r.pg_conduit_version,
    r.created_at,
    r.updated_at
FROM dag_engine.remotes r;

-- fn_remote_dsn: DSN de um remoto registrado
CREATE OR REPLACE FUNCTION dag_engine.fn_remote_dsn(p_remote TEXT)
RETURNS TEXT LANGUAGE plpgsql STABLE AS $$
DECLARE
    v_dsn TEXT;
BEGIN
    SELECT r.dsn INTO v_dsn FROM dag_engine.remotes r WHERE r.name = p_remote;
    IF v_dsn IS NULL THEN
        RAISE EXCEPTION 'remoto "%" não está registrado', p_remote
            USING HINT = 'Registre-o com conduit.set_remote(name, dsn); veja conduit.remotes.';
    END IF;
    RETURN v_dsn;
END;
$$;

-- Registra um remoto: ele precisa responder, ter o pg_conduit (conduit.runs e
-- dag_engine.proc_run_dag) e, quando os dois lados são extensão, a mesma versão maior.
CREATE OR REPLACE FUNCTION conduit.set_remote(name TEXT, dsn TEXT)
RETURNS VOID LANGUAGE plpgsql AS $$
#variable_conflict use_variable
DECLARE
    v_ok     BOOLEAN;
    v_remote TEXT;
    v_local  TEXT := (SELECT e.extversion FROM pg_extension e WHERE e.extname = 'pg_conduit');
BEGIN
    PERFORM dag_engine.fn_assert_primary('conduit.set_remote');
    PERFORM dag_engine.fn_assert_control_node('conduit.set_remote');
    IF name IS NULL OR name !~ '^[a-z_][a-z0-9_]*$' THEN
        RAISE EXCEPTION 'nome de remoto inválido: "%"', name
            USING HINT = 'Use letras minúsculas, dígitos e _, começando por letra ou _.';
    END IF;
    BEGIN
        SELECT r.ok, r.ver INTO v_ok, v_remote
        FROM dblink(dsn, $q$SELECT to_regclass('conduit.runs') IS NOT NULL
                                   AND to_regprocedure('dag_engine.proc_run_dag(text,date,boolean,character varying,boolean,integer)') IS NOT NULL,
                                   (SELECT extversion FROM pg_extension WHERE extname = 'pg_conduit')$q$)
             AS r(ok BOOLEAN, ver TEXT);
    EXCEPTION WHEN OTHERS THEN
        RAISE EXCEPTION 'remoto "%" inacessível: %', name, SQLERRM
            USING HINT = 'Confira o DSN e se o servidor aceita conexões deste (pg_hba.conf).';
    END;
    IF NOT v_ok THEN
        RAISE EXCEPTION 'remoto "%" não tem o pg_conduit (conduit.runs, dag_engine.proc_run_dag)', name
            USING HINT = 'Instale o pg_conduit no banco do remoto (CREATE EXTENSION pg_conduit CASCADE).';
    END IF;
    IF v_local IS NOT NULL AND v_remote IS NOT NULL
       AND split_part(v_local, '.', 1) <> split_part(v_remote, '.', 1) THEN
        RAISE EXCEPTION 'remoto "%" roda o pg_conduit %, incompatível com o % deste cluster', name, v_remote, v_local
            USING HINT = 'Os dois lados precisam da mesma versão maior.';
    END IF;
    INSERT INTO dag_engine.remotes AS r (name, dsn, pg_conduit_version) VALUES (name, dsn, v_remote)
    ON CONFLICT ON CONSTRAINT remotes_pkey
    DO UPDATE SET dsn = EXCLUDED.dsn, pg_conduit_version = EXCLUDED.pg_conduit_version, updated_at = clock_timestamp();
END;
$$;

-- Remove um remoto que nenhuma versão ativa dispara. Devolve FALSE se ele não existia.
CREATE OR REPLACE FUNCTION conduit.unset_remote(name TEXT)
RETURNS BOOLEAN LANGUAGE plpgsql AS $$
#variable_conflict use_variable
DECLARE
    v_dags TEXT;
BEGIN
    PERFORM dag_engine.fn_assert_primary('conduit.unset_remote');
    PERFORM dag_engine.fn_assert_control_node('conduit.unset_remote');
    SELECT string_agg(DISTINCT v.dag_name, ', ') INTO v_dags
    FROM dag_engine.dag_versions v,
         jsonb_array_elements(COALESCE(v.spec->'tasks', v.spec)) t
    WHERE v.is_active
      AND (t->>'remote' = name OR (t->>'call_fn' = 'conduit.trigger_dag' AND t->'call_args'->2->>'literal' = name));
    IF v_dags IS NOT NULL THEN
        RAISE EXCEPTION 'remoto "%" está em uso (DAGs: %)', name, v_dags
            USING HINT = 'Faça o deploy desses DAGs sem o disparo remoto antes de removê-lo.';
    END IF;
    DELETE FROM dag_engine.remotes r WHERE r.name = name;
    RETURN FOUND;
END;
$$;

-- fn_record_remote_child: grava (ou atualiza) o vínculo de uma task com a run remota
CREATE OR REPLACE FUNCTION dag_engine.fn_record_remote_child(
    p_parent_run_id INT, p_task_name TEXT, p_remote TEXT, p_dag_name TEXT, p_run_date DATE,
    p_remote_run_id INT, p_status TEXT, p_error TEXT
) RETURNS VOID LANGUAGE sql AS $$
    INSERT INTO dag_engine.remote_child_runs AS c
        (parent_run_id, task_name, remote, dag_name, run_date, remote_run_id, status, first_error, finished_at)
    VALUES (p_parent_run_id, p_task_name, p_remote, p_dag_name, p_run_date, p_remote_run_id, p_status, p_error,
            CASE WHEN p_status <> 'RUNNING' THEN clock_timestamp() END)
    ON CONFLICT (parent_run_id, task_name) DO UPDATE SET
        remote = EXCLUDED.remote, dag_name = EXCLUDED.dag_name, run_date = EXCLUDED.run_date,
        remote_run_id = EXCLUDED.remote_run_id, status = EXCLUDED.status, first_error = EXCLUDED.first_error,
        started_at = CASE WHEN EXCLUDED.status = 'RUNNING' THEN clock_timestamp() ELSE c.started_at END,
        finished_at = EXCLUDED.finished_at;
$$;

-- fn_note_remote_child: fn_record_remote_child por uma conexão própria a este banco, para
-- o registro sobreviver ao rollback da tentativa que falha. Fora de uma run: nada.
CREATE OR REPLACE FUNCTION dag_engine.fn_note_remote_child(
    p_parent_run_id INT, p_task_name TEXT, p_remote TEXT, p_dag_name TEXT, p_run_date DATE,
    p_remote_run_id INT, p_status TEXT, p_error TEXT
) RETURNS VOID LANGUAGE plpgsql AS $$
BEGIN
    IF p_parent_run_id IS NULL OR p_task_name IS NULL THEN RETURN; END IF;
    PERFORM 1 FROM dblink(dag_engine.fn_worker_dsn(), format(
        'SELECT 1 FROM (SELECT dag_engine.fn_record_remote_child(%s, %L, %L, %L, %L, %s, %L, %L)) s',
        p_parent_run_id, p_task_name, p_remote, p_dag_name, p_run_date,
        COALESCE(p_remote_run_id::TEXT, 'NULL'), p_status, p_error)) AS r(ok INT);
END;
$$;

-- fn_trigger_remote: conduit.trigger_dag com remote. No remoto, como num disparo local:
-- run já em SUCCESS no dia é reaproveitada, RUNNING é recusada, FAILED/DEADLOCK é refeita;
-- a run nasce com o run_type do orquestrador. Espera o fim, lê o status e o primeiro
-- erro da run remota e falha se ela não terminou em SUCCESS.
CREATE OR REPLACE FUNCTION dag_engine.fn_trigger_remote(p_remote TEXT, p_dag TEXT, p_date DATE)
RETURNS VOID LANGUAGE plpgsql AS $$
DECLARE
    v_parent   INT  := NULLIF(current_setting('conduit.current_run_id', true), '')::INT;
    v_task     TEXT := NULLIF(current_setting('conduit.current_task', true), '');
    v_dsn      TEXT := dag_engine.fn_remote_dsn(p_remote);
    v_conn     TEXT := 'conduit_remote_' || pg_backend_pid();
    v_run_type TEXT;
    v_run_id   INT;
    v_status   TEXT;
    v_first    TEXT;
    v_err      TEXT;
    v_reused   BOOLEAN := FALSE;
BEGIN
    SELECT r.run_type INTO v_run_type FROM dag_engine.dag_runs r WHERE r.run_id = v_parent;
    BEGIN
        PERFORM dblink_connect(v_conn, v_dsn);
    EXCEPTION WHEN OTHERS THEN
        v_err := format('remoto "%s" inacessível: %s', p_remote, SQLERRM);
        PERFORM dag_engine.fn_note_remote_child(v_parent, v_task, p_remote, p_dag, p_date, NULL, 'UNREACHABLE', v_err);
        RAISE EXCEPTION '%', v_err USING HINT = 'Confira o remoto em conduit.remotes e conduit.federated_runs.';
    END;

    BEGIN
        SELECT r.run_id, r.status INTO v_run_id, v_status
        FROM dblink(v_conn, format('SELECT run_id, status::TEXT FROM conduit.runs WHERE dag_name = %L AND run_date = %L',
                                   p_dag, p_date)) AS r(run_id INT, status TEXT);
        IF v_status = 'SUCCESS' THEN
            v_reused := TRUE;
        ELSIF v_status = 'RUNNING' THEN
            RAISE EXCEPTION 'DAG "%" já está RUNNING no remoto "%" em %', p_dag, p_remote, p_date;
        ELSE
            IF v_run_id IS NOT NULL THEN
                PERFORM dblink_exec(v_conn, format('CALL dag_engine.proc_clear_run(%L, %L, FALSE)', p_dag, p_date));
            END IF;
            PERFORM dag_engine.fn_note_remote_child(v_parent, v_task, p_remote, p_dag, p_date, NULL, 'RUNNING', NULL);
            -- Origem da run remota (#91); um remoto de versão anterior ignora o GUC
            PERFORM dblink_exec(v_conn, 'SET conduit.trigger_source = orchestrator');
            PERFORM dblink_exec(v_conn, format('CALL dag_engine.proc_run_dag(%L, %L, FALSE, %L, FALSE)',
                                               p_dag, p_date, COALESCE(v_run_type, 'INCREMENTAL')));
        END IF;
        SELECT r.run_id, r.status, r.first_error INTO v_run_id, v_status, v_first
        FROM dblink(v_conn, format('SELECT run_id, status::TEXT, first_error FROM conduit.runs WHERE dag_name = %L AND run_date = %L',
                                   p_dag, p_date)) AS r(run_id INT, status TEXT, first_error TEXT);
    EXCEPTION WHEN OTHERS THEN
        v_err := SQLERRM;
    END;
    BEGIN PERFORM dblink_disconnect(v_conn); EXCEPTION WHEN OTHERS THEN NULL; END;

    IF v_err IS NOT NULL THEN
        PERFORM dag_engine.fn_note_remote_child(v_parent, v_task, p_remote, p_dag, p_date, v_run_id, 'FAILED', v_err);
        RAISE EXCEPTION 'Falha ao disparar o DAG "%" no remoto "%" em %: %', p_dag, p_remote, p_date, v_err;
    END IF;
    PERFORM dag_engine.fn_note_remote_child(v_parent, v_task, p_remote, p_dag, p_date, v_run_id,
                                            COALESCE(v_status, 'sem run'), v_first);
    IF v_reused THEN
        RAISE NOTICE '⏭️  DAG "%" já concluído no remoto "%" em %: run reaproveitada.', p_dag, p_remote, p_date;
    ELSIF v_status IS DISTINCT FROM 'SUCCESS' THEN
        RAISE EXCEPTION 'DAG "%" no remoto "%" terminou % em %: %', p_dag, p_remote, COALESCE(v_status, 'sem run'),
            p_date, COALESCE(v_first, 'sem erro registrado')
            USING HINT = format('No remoto: SELECT * FROM conduit.run_status(%L, %L);', p_dag, p_date);
    END IF;
END;
$$;

CREATE OR REPLACE VIEW conduit.remote_runs AS
SELECT
    c.parent_run_id,
    r.dag_name::TEXT  AS parent_dag_name,
    r.run_date        AS parent_run_date,
    c.task_name::TEXT AS task_name,
    c.remote,
    c.dag_name,
    c.run_date,
    c.remote_run_id,
    c.status,
    c.first_error,
    c.started_at,
    c.finished_at
FROM dag_engine.remote_child_runs c
JOIN dag_engine.dag_runs r ON r.run_id = c.parent_run_id;

-- fn_remote_diagnose: conduit.diagnose(dag) lido no remoto; {"error": ...} se não responde
CREATE OR REPLACE FUNCTION dag_engine.fn_remote_diagnose(p_remote TEXT, p_dag TEXT)
RETURNS JSONB LANGUAGE plpgsql STABLE AS $$
DECLARE
    v_doc TEXT;
BEGIN
    SELECT r.doc INTO v_doc
    FROM dblink(dag_engine.fn_remote_dsn(p_remote), format('SELECT conduit.diagnose(%L)::TEXT', p_dag)) AS r(doc TEXT);
    RETURN v_doc::JSONB;
EXCEPTION WHEN OTHERS THEN
    RETURN jsonb_build_object('error', SQLERRM);
END;
$$;

-- fn_federated_runs: conduit.runs deste cluster e de cada remoto, com a coluna cluster
-- (este: GUC dag_engine.cluster_name, padrão 'local'). Remoto que não responde: uma
-- linha com status UNREACHABLE e o erro em first_error.
CREATE OR REPLACE FUNCTION dag_engine.fn_federated_runs()
RETURNS TABLE (cluster TEXT, run_id INT, dag_name TEXT, run_date DATE, run_type TEXT, status TEXT, version TEXT,
               started_at TIMESTAMP, finished_at TIMESTAMP, duration_ms BIGINT, tasks_total BIGINT,
               tasks_failed BIGINT, first_error TEXT, parent_run_id INT)
LANGUAGE plpgsql STABLE AS $$
DECLARE
    v_rem RECORD;
BEGIN
    RETURN QUERY
    SELECT COALESCE(NULLIF(current_setting('dag_engine.cluster_name', true), ''), 'local'),
           r.run_id, r.dag_name::TEXT, r.run_date, r.run_type::TEXT, r.status::TEXT, r.version::TEXT,
           r.started_at, r.finished_at, r.duration_ms, r.tasks_total, r.tasks_failed, r.first_error, r.parent_run_id
    FROM conduit.runs r;
    FOR v_rem IN SELECT x.name, x.dsn FROM dag_engine.remotes x ORDER BY x.name LOOP
        BEGIN
            RETURN QUERY
            SELECT v_rem.name, q.*
            FROM dblink(v_rem.dsn,
                 'SELECT run_id, dag_name::TEXT, run_date, run_type::TEXT, status::TEXT, version::TEXT, started_at,
                         finished_at, duration_ms, tasks_total, tasks_failed, first_error, parent_run_id
                  FROM conduit.runs')
                 AS q(run_id INT, dag_name TEXT, run_date DATE, run_type TEXT, status TEXT, version TEXT,
                      started_at TIMESTAMP, finished_at TIMESTAMP, duration_ms BIGINT, tasks_total BIGINT,
                      tasks_failed BIGINT, first_error TEXT, parent_run_id INT);
        EXCEPTION WHEN OTHERS THEN
            RETURN QUERY
            SELECT v_rem.name, NULL::INT, NULL::TEXT, NULL::DATE, NULL::TEXT, 'UNREACHABLE'::TEXT, NULL::TEXT,
                   NULL::TIMESTAMP, NULL::TIMESTAMP, NULL::BIGINT, NULL::BIGINT, NULL::BIGINT, SQLERRM, NULL::INT;
        END;
    END LOOP;
END;
$$;

CREATE OR REPLACE VIEW conduit.federated_runs AS
SELECT * FROM dag_engine.fn_federated_runs();

CREATE OR REPLACE VIEW conduit.versions AS
SELECT
    dag_name,
    version_id,
    version_tag     AS version,
    is_active,
    deployed_at,
    deployed_by,
    change_summary,
    parent_version  AS parent_version_id,
    schedule,
    spec,
    -- Linhagem (#63): geração na árvore de versões, tag da versão pai e runs executadas
    (SELECT l.generation FROM dag_engine.vw_version_lineage l WHERE l.version_id = dv.version_id) AS generation,
    (SELECT p.version_tag::TEXT FROM dag_engine.dag_versions p WHERE p.version_id = dv.parent_version) AS parent_version,
    (SELECT count(*) FROM dag_engine.dag_runs r WHERE r.version_id = dv.version_id) AS total_runs
FROM dag_engine.dag_versions dv;

-- rows_processed entrou no retorno: CREATE OR REPLACE não muda o tipo de retorno
DROP FUNCTION IF EXISTS conduit.run_status(TEXT, DATE);
CREATE FUNCTION conduit.run_status(dag_name TEXT, run_date DATE DEFAULT NULL)
RETURNS TABLE (
    run_id      INT,
    task_name   TEXT,
    status      TEXT,
    attempt     INT,
    started_at  TIMESTAMP,
    finished_at TIMESTAMP,
    duration_ms NUMERIC,
    worker      TEXT,
    error       TEXT,
    rows_processed BIGINT
)
LANGUAGE plpgsql STABLE AS $$
DECLARE
    v_run_id INT;
BEGIN
    SELECT r.run_id INTO v_run_id
    FROM dag_engine.dag_runs r
    WHERE r.dag_name = run_status.dag_name
      AND (run_status.run_date IS NULL OR r.run_date = run_status.run_date)
    ORDER BY r.run_date DESC
    LIMIT 1;

    IF v_run_id IS NULL THEN
        RAISE EXCEPTION 'Nenhuma run do DAG "%"%.', run_status.dag_name,
            COALESCE(' em ' || run_status.run_date, '');
    END IF;

    RETURN QUERY
    SELECT ti.run_id, ti.task_name::TEXT, ti.status::TEXT, ti.attempt,
           ti.start_ts, ti.end_ts, ti.duration_ms, ti.worker_conn, ti.error_text,
           ti.rows_processed
    FROM dag_engine.task_instances ti
    WHERE ti.run_id = v_run_id
    ORDER BY ti.start_ts NULLS LAST, ti.task_name;
END;
$$;

CREATE OR REPLACE FUNCTION conduit.mermaid(dag_name TEXT, version_id INT DEFAULT NULL)
RETURNS TEXT LANGUAGE sql STABLE AS $$
    SELECT dag_engine.fn_dag_to_mermaid(mermaid.dag_name, mermaid.version_id);
$$;

CREATE OR REPLACE FUNCTION conduit.diff_versions(from_version_id INT, to_version_id INT)
RETURNS TABLE (change_type TEXT, task_name TEXT, detail TEXT)
LANGUAGE sql STABLE AS $$
    SELECT * FROM dag_engine.fn_diff_versions(from_version_id, to_version_id);
$$;

-- Dependencies do DAG ativo × linhagem de tabelas das rotinas (o que o deploy avisa)
CREATE OR REPLACE FUNCTION conduit.lineage_check(dag_name TEXT)
RETURNS TABLE (finding TEXT, task_name TEXT, dependency TEXT, table_name TEXT, detail TEXT)
LANGUAGE plpgsql STABLE AS $$
DECLARE
    v_spec JSONB;
BEGIN
    SELECT v.spec INTO v_spec FROM dag_engine.dag_versions v
    WHERE v.dag_name = lineage_check.dag_name AND v.is_active;
    IF v_spec IS NULL THEN
        RAISE EXCEPTION 'DAG "%" não encontrado', lineage_check.dag_name USING HINT = 'Consulte conduit.dags.';
    END IF;
    RETURN QUERY SELECT * FROM dag_engine.fn_lineage_findings(v_spec);
END;
$$;

-- Os mesmos achados para um spec ainda não deployado (antes do deploy, num CI ou ao
-- escrever o DAG). Um literal sem tipo continua indo para a versão por nome; passe o spec
-- como jsonb. Só a linhagem: a estrutura do spec é conferida por conduit.validate_spec.
CREATE OR REPLACE FUNCTION conduit.lineage_check(spec JSONB)
RETURNS TABLE (finding TEXT, task_name TEXT, dependency TEXT, table_name TEXT, detail TEXT)
LANGUAGE plpgsql STABLE AS $$
BEGIN
    -- manifest ({"tasks": [...]}) ou o formato legado (o array de tasks)
    IF spec IS NULL OR jsonb_typeof(COALESCE(dag_engine.fn_normalize_spec(spec)->'tasks',
                                             dag_engine.fn_normalize_spec(spec))) IS DISTINCT FROM 'array' THEN
        RAISE EXCEPTION 'conduit.lineage_check: spec sem "tasks"'
            USING HINT = 'Passe o manifest do DAG ({"name": ..., "tasks": [...]}); confira a estrutura com conduit.validate_spec.';
    END IF;
    RETURN QUERY SELECT * FROM dag_engine.fn_lineage_findings(spec);
END;
$$;

-- ------------------------------------------------------------------------------
-- Diagnóstico por DAG: fachada fina sobre as views de telemetria, filtrada por DAG.
-- Num orquestrador, inclui os DAGs que ele dispara (recursivamente); cada linha
-- traz o dag_name, e nenhuma linha mistura DAGs.
-- ------------------------------------------------------------------------------
-- fn_dag_family: o DAG e os que ele alcança por conduit.trigger_dag (versões ativas)
CREATE OR REPLACE FUNCTION dag_engine.fn_dag_family(p_dag_name TEXT)
RETURNS TABLE (dag_name TEXT, depth INT)
LANGUAGE plpgsql STABLE AS $$
BEGIN
    IF NOT EXISTS (SELECT 1 FROM dag_engine.dag_versions v WHERE v.dag_name = p_dag_name AND v.is_active) THEN
        RAISE EXCEPTION 'DAG "%" não encontrado', p_dag_name USING HINT = 'Consulte conduit.dags.';
    END IF;
    RETURN QUERY
    WITH RECURSIVE fam(dag, depth, path) AS (
        SELECT p_dag_name, 0, ARRAY[p_dag_name]
        UNION ALL
        SELECT (t.call_args->0->>'literal')::TEXT, f.depth + 1, f.path || (t.call_args->0->>'literal')::TEXT
        FROM fam f JOIN dag_engine.tasks t ON t.dag_name = f.dag
        WHERE t.call_fn = 'conduit.trigger_dag'
          AND t.call_args->2->>'literal' IS NULL   -- disparo remoto (#79): outro cluster
          AND NOT (t.call_args->0->>'literal') = ANY (f.path)
    )
    SELECT fam.dag, min(fam.depth)::INT FROM fam GROUP BY fam.dag;
END;
$$;

-- fn_dag_family_tasks: tasks ativas da família, como o motor as executa (task particionada
-- = suas sub-tasks <task>_chunk_<i>, com parent_task)
CREATE OR REPLACE FUNCTION dag_engine.fn_dag_family_tasks(p_dag_name TEXT)
RETURNS TABLE (dag_name TEXT, task_name TEXT, parent_task TEXT)
LANGUAGE sql STABLE AS $$
    SELECT t.dag_name::TEXT, t.task_name::TEXT,
           CASE WHEN t.chunk_config IS NOT NULL THEN regexp_replace(t.task_name, '_chunk_[0-9]+$', '') END
    FROM dag_engine.fn_dag_family(p_dag_name) f
    JOIN dag_engine.tasks t ON t.dag_name = f.dag_name;
$$;

CREATE OR REPLACE FUNCTION conduit.health(dag_name TEXT)
RETURNS TABLE (dag_name TEXT, task_name TEXT, total_runs BIGINT, success_rate NUMERIC, retry_rate NUMERIC,
               p50_ms NUMERIC, p95_ms NUMERIC, health_score NUMERIC, health_label TEXT)
LANGUAGE sql STABLE AS $$
    SELECT ft.dag_name, h.task_name::TEXT, h.total_runs::BIGINT, h.success_rate::NUMERIC, h.retry_rate::NUMERIC,
           h.p50_ms::NUMERIC, h.p95_ms::NUMERIC, h.health_score::NUMERIC, h.health_label::TEXT
    FROM dag_engine.fn_dag_family_tasks(health.dag_name) ft
    JOIN dag_medallion.gold_pipeline_health h ON h.dag_name = ft.dag_name AND h.task_name = ft.task_name
    ORDER BY ft.dag_name, h.health_score, h.task_name;
$$;

CREATE OR REPLACE FUNCTION conduit.run_profile(dag_name TEXT, run_date DATE DEFAULT NULL)
RETURNS TABLE (dag_name TEXT, task_name TEXT, status TEXT, attempt INT, start_offset_ms NUMERIC,
               queue_wait_ms NUMERIC, duration_ms NUMERIC, rows_processed BIGINT, sla_status TEXT, anomaly TEXT)
LANGUAGE sql STABLE AS $$
    WITH RECURSIVE
    fam AS (SELECT f.dag_name FROM dag_engine.fn_dag_family(run_profile.dag_name) f),
    root AS (
        SELECT r.run_id, r.start_ts FROM dag_engine.dag_runs r
        WHERE r.dag_name = run_profile.dag_name
          AND (run_profile.run_date IS NULL OR r.run_date = run_profile.run_date)
          AND EXISTS (SELECT 1 FROM fam)
        ORDER BY r.run_date DESC, r.run_id DESC LIMIT 1
    ),
    runs(run_id) AS (
        SELECT run_id FROM root
        UNION ALL
        SELECT r.run_id FROM dag_engine.dag_runs r JOIN runs ON r.parent_run_id = runs.run_id
    )
    SELECT r.dag_name, ti.task_name::TEXT, ti.status::TEXT, ti.attempt::INT,
           round((extract(epoch FROM ti.start_ts - (SELECT start_ts FROM root)) * 1000)::NUMERIC, 1),
           round(f.queue_wait_ms::NUMERIC, 1), round(ti.duration_ms::NUMERIC, 1), ti.rows_processed::BIGINT,
           s.sla_status::TEXT, a.health_flag::TEXT
    FROM runs
    JOIN dag_engine.dag_runs r        ON r.run_id = runs.run_id
    JOIN dag_engine.task_instances ti ON ti.run_id = r.run_id
    LEFT JOIN LATERAL (
        SELECT fe.queue_wait_ms FROM dag_medallion.fato_task_exec fe
        WHERE fe.run_id = ti.run_id AND fe.task_name = ti.task_name AND fe.is_final_attempt) f ON TRUE
    LEFT JOIN dag_medallion.gold_sla_breach s ON s.run_date = r.run_date AND s.dag_name = r.dag_name
                                             AND s.task_name = ti.task_name
    LEFT JOIN dag_semantic.vw_anomaly_feed a  ON a.run_id = ti.run_id AND a.task_name = ti.task_name
    ORDER BY ti.start_ts NULLS LAST, r.dag_name, ti.task_name;
$$;

CREATE OR REPLACE FUNCTION conduit.version_performance(dag_name TEXT)
RETURNS TABLE (dag_name TEXT, version TEXT, is_active BOOLEAN, deployed_at TIMESTAMP, runs BIGINT,
               success_rate NUMERIC, avg_wall_ms NUMERIC, median_wall_ms NUMERIC)
LANGUAGE sql STABLE AS $$
    SELECT v.dag_name, v.version::TEXT, v.is_active, v.deployed_at::TIMESTAMP,
           count(r.run_id),
           round(100.0 * count(r.run_id) FILTER (WHERE r.status = 'SUCCESS') / NULLIF(count(r.run_id), 0), 1),
           round(avg(r.duration_ms)::NUMERIC, 1),
           round((percentile_cont(0.5) WITHIN GROUP (ORDER BY r.duration_ms))::NUMERIC, 1)
    FROM dag_engine.fn_dag_family(version_performance.dag_name) f
    JOIN conduit.versions v ON v.dag_name = f.dag_name AND f.depth = 0
    LEFT JOIN conduit.runs r ON r.dag_name = v.dag_name AND r.version = v.version
    GROUP BY v.dag_name, v.version_id, v.version, v.is_active, v.deployed_at
    ORDER BY v.version_id;
$$;

-- Desempenho por task e versão, com os chunks de uma task somados na task lógica (#55):
--   avg_wall_ms = do primeiro início ao último fim dos chunks (o que a run espera);
--   avg_work_ms = soma das durações (o trabalho que o chunking reparte).
-- Médias só das execuções em que todos os pedaços terminaram em SUCCESS.
CREATE OR REPLACE FUNCTION conduit.task_performance(dag_name TEXT)
RETURNS TABLE (dag_name TEXT, task_name TEXT, version TEXT, chunks INT, runs BIGINT,
               avg_wall_ms NUMERIC, median_wall_ms NUMERIC, avg_work_ms NUMERIC)
LANGUAGE sql STABLE AS $$
    WITH per_run AS (
        SELECT r.dag_name, r.version_id,
               COALESCE(ti.parent_task, ti.task_name)::TEXT                    AS logical_task,
               count(*)::INT                                                  AS pieces,
               bool_and(ti.status = 'SUCCESS')                                AS ok,
               extract(epoch FROM (max(ti.end_ts) - min(ti.start_ts))) * 1000 AS wall_ms,
               sum(ti.duration_ms)                                            AS work_ms
        FROM dag_engine.fn_dag_family(task_performance.dag_name) f
        JOIN dag_engine.dag_runs r        ON r.dag_name = f.dag_name AND f.depth = 0
        JOIN dag_engine.task_instances ti ON ti.run_id = r.run_id
        GROUP BY r.run_id, r.dag_name, r.version_id, COALESCE(ti.parent_task, ti.task_name)
    )
    SELECT p.dag_name::TEXT, p.logical_task, v.version_tag::TEXT, max(p.pieces),
           count(*) FILTER (WHERE p.ok),
           round((avg(p.wall_ms) FILTER (WHERE p.ok))::NUMERIC, 1),
           round((percentile_cont(0.5) WITHIN GROUP (ORDER BY p.wall_ms) FILTER (WHERE p.ok))::NUMERIC, 1),
           round((avg(p.work_ms) FILTER (WHERE p.ok))::NUMERIC, 1)
    FROM per_run p
    JOIN dag_engine.dag_versions v ON v.version_id = p.version_id
    GROUP BY p.dag_name, p.logical_task, v.version_id, v.version_tag
    ORDER BY p.logical_task, v.version_id;
$$;

-- Diff entre as duas últimas versões do DAG (vazio se só há uma)
CREATE OR REPLACE FUNCTION conduit.diff_versions(dag_name TEXT)
RETURNS TABLE (change_type TEXT, task_name TEXT, detail TEXT)
LANGUAGE sql STABLE AS $$
    WITH last2 AS (
        SELECT v.version_id, row_number() OVER (ORDER BY v.version_id DESC) AS n
        FROM dag_engine.fn_dag_family(diff_versions.dag_name) f
        JOIN dag_engine.dag_versions v ON v.dag_name = f.dag_name AND f.depth = 0
    )
    SELECT d.* FROM dag_engine.fn_diff_versions(
        (SELECT version_id FROM last2 WHERE n = 2), (SELECT version_id FROM last2 WHERE n = 1)) d
    WHERE EXISTS (SELECT 1 FROM last2 WHERE n = 2);
$$;

CREATE OR REPLACE FUNCTION conduit.report(dag_name TEXT)
RETURNS TABLE (dag_name TEXT, run_date DATE, run_type TEXT, run_status TEXT, total_tasks BIGINT,
               failed_tasks BIGINT, upstream_failed_tasks BIGINT, retried_tasks BIGINT, wall_clock_ms NUMERIC,
               sla_breaches BIGINT, failure_detail TEXT, sla_breach_detail TEXT, anomaly_detail TEXT)
LANGUAGE sql STABLE AS $$
    SELECT h.dag_name::TEXT, h.run_date::DATE, h.run_type::TEXT, h.run_status::TEXT, h.total_tasks::BIGINT,
           h.failed_tasks::BIGINT, h.upstream_fail_tasks::BIGINT, h.retried_tasks::BIGINT,
           h.wall_clock_ms::NUMERIC, h.sla_breach_count::BIGINT,
           h.failure_detail::TEXT, h.sla_breach_detail::TEXT, h.anomaly_detail::TEXT
    FROM dag_engine.fn_dag_family(report.dag_name) f
    JOIN dag_semantic.rpt_oncall_handoff h ON h.dag_name = f.dag_name
    ORDER BY f.depth, h.dag_name;
$$;

-- ------------------------------------------------------------------------------
-- Telemetria por DAG (#63): concorrência, throughput, alertas, confiabilidade,
-- histórico de saúde e anomalias. Mesmo padrão de health/report: num orquestrador,
-- incluem os DAGs que ele dispara; cada linha traz o dag_name.
-- ------------------------------------------------------------------------------

-- Linha do tempo de execução e fila da run (padrão: a última), com as runs filhas
CREATE OR REPLACE FUNCTION conduit.concurrency(dag_name TEXT, run_date DATE DEFAULT NULL)
RETURNS TABLE (dag_name TEXT, run_date DATE, offset_ms NUMERIC, trigger_task TEXT, running INT,
               queued INT, blocked_by_deps INT, pct_queued NUMERIC)
LANGUAGE sql STABLE AS $$
    WITH RECURSIVE
    fam AS (SELECT f.dag_name FROM dag_engine.fn_dag_family(concurrency.dag_name) f),
    root AS (
        SELECT r.run_id, r.start_ts FROM dag_engine.dag_runs r
        WHERE r.dag_name = concurrency.dag_name
          AND (concurrency.run_date IS NULL OR r.run_date = concurrency.run_date)
          AND EXISTS (SELECT 1 FROM fam)
        ORDER BY r.run_date DESC, r.run_id DESC LIMIT 1
    ),
    runs(run_id) AS (
        SELECT run_id FROM root
        UNION ALL
        SELECT r.run_id FROM dag_engine.dag_runs r JOIN runs ON r.parent_run_id = runs.run_id
    )
    SELECT r.dag_name::TEXT, q.run_date::DATE,
           round((extract(epoch FROM q.transition_ts - (SELECT start_ts FROM root)) * 1000)::NUMERIC, 1),
           q.trigger_task::TEXT, q.concurrent_running::INT, q.queued_pending::INT,
           q.blocked_by_deps::INT, q.pct_queued::NUMERIC
    FROM runs
    JOIN dag_engine.dag_runs r                ON r.run_id = runs.run_id
    JOIN dag_engine.v_queue_depth_timeline q  ON q.run_id = r.run_id
    ORDER BY q.transition_ts, r.dag_name;
$$;

-- Trilha de auditoria da run (padrão: a última) e das filhas: cada mudança de estado de
-- cada task, na ordem, com a tentativa e, na transição final de falha, o erro.
-- Lê as transições vivas, não o snapshot Bronze: vale para runs em andamento.
CREATE OR REPLACE FUNCTION conduit.audit_trail(dag_name TEXT, run_date DATE DEFAULT NULL)
RETURNS TABLE (dag_name TEXT, run_date DATE, offset_ms NUMERIC, task_name TEXT, old_state TEXT,
               new_state TEXT, attempt INT, transition_ts TIMESTAMP, error_text TEXT)
LANGUAGE sql STABLE AS $$
    WITH RECURSIVE
    fam AS (SELECT f.dag_name FROM dag_engine.fn_dag_family(audit_trail.dag_name) f),
    root AS (
        SELECT r.run_id, r.start_ts FROM dag_engine.dag_runs r
        WHERE r.dag_name = audit_trail.dag_name
          AND (audit_trail.run_date IS NULL OR r.run_date = audit_trail.run_date)
          AND EXISTS (SELECT 1 FROM fam)
        ORDER BY r.run_date DESC, r.run_id DESC LIMIT 1
    ),
    runs(run_id) AS (
        SELECT run_id FROM root
        UNION ALL
        SELECT r.run_id FROM dag_engine.dag_runs r JOIN runs ON r.parent_run_id = runs.run_id
    ),
    tr AS (
        SELECT r.dag_name, r.run_date, st.run_id, st.task_name, st.old_state, st.new_state,
               st.transition_ts, st.transition_id, st.error_text,
               -- tentativa = quantas vezes a task entrou em RUNNING até aqui (0 antes da primeira)
               count(*) FILTER (WHERE st.new_state = 'RUNNING')
                   OVER (PARTITION BY st.run_id, st.task_name ORDER BY st.transition_ts, st.transition_id) AS attempt,
               row_number() OVER (PARTITION BY st.run_id, st.task_name
                                  ORDER BY st.transition_ts DESC, st.transition_id DESC) AS from_last
        FROM runs
        JOIN dag_engine.dag_runs r          ON r.run_id = runs.run_id
        JOIN dag_engine.state_transitions st ON st.run_id = r.run_id AND st.task_name IS NOT NULL
    )
    SELECT tr.dag_name::TEXT, tr.run_date::DATE,
           round((extract(epoch FROM tr.transition_ts - (SELECT start_ts FROM root)) * 1000)::NUMERIC, 1),
           tr.task_name::TEXT, tr.old_state::TEXT, tr.new_state::TEXT, tr.attempt::INT, tr.transition_ts,
           -- o erro de cada tentativa (#67); transições anteriores a ele: só o da falha final
           COALESCE(tr.error_text, CASE WHEN tr.from_last = 1 AND tr.new_state = 'FAILED' THEN ti.error_text::TEXT END)
    FROM tr
    LEFT JOIN dag_engine.task_instances ti ON ti.run_id = tr.run_id AND ti.task_name = tr.task_name
    ORDER BY tr.transition_ts, tr.transition_id;
$$;

-- Cubo de execução (#67): uma linha por run × task × tentativa do DAG e dos DAGs que ele
-- dispara (dag_medallion.gold_execution_cube), com as métricas acumuladas até cada run.
CREATE OR REPLACE FUNCTION conduit.executions(dag_name TEXT)
RETURNS TABLE (dag_name TEXT, run_id INT, run_date DATE, version TEXT, run_type TEXT,
               task_name TEXT, logical_task_name TEXT, is_chunk BOOLEAN, chunk_index INT,
               attempt INT, is_final_attempt BOOLEAN, outcome TEXT, had_retry BOOLEAN,
               is_upstream_victim BOOLEAN, error_class TEXT, error_text TEXT,
               start_ts TIMESTAMP, end_ts TIMESTAMP, duration_ms NUMERIC, queue_wait_ms NUMERIC,
               rows_processed BIGINT, sla_target_ms NUMERIC, sla_breached BOOLEAN,
               topological_layer INT, is_root BOOLEAN, is_leaf BOOLEAN, day_of_week INT, month DATE,
               window_days INT, days_executions INT, days_success_rate NUMERIC, days_retry_rate NUMERIC,
               days_p50_ms NUMERIC, days_p95_ms NUMERIC,
               window_runs INT, runs_executions INT, runs_success_rate NUMERIC, runs_retry_rate NUMERIC,
               runs_p50_ms NUMERIC, runs_p95_ms NUMERIC)
LANGUAGE sql STABLE AS $$
    SELECT c.dag_name::TEXT, c.run_id, c.run_date, c.version_tag::TEXT, c.run_type::TEXT,
           c.task_name::TEXT, c.logical_task_name::TEXT, c.is_chunk, c.chunk_index,
           c.attempt, c.is_final_attempt, c.outcome::TEXT, c.had_retry,
           c.is_upstream_victim, c.error_class::TEXT, c.error_text,
           c.start_ts, c.end_ts, c.duration_ms, c.queue_wait_ms,
           c.rows_processed, c.sla_target_ms, c.sla_breached,
           c.topological_layer, c.is_root, c.is_leaf, c.day_of_week, c.month,
           c.window_days, c.days_executions, c.days_success_rate, c.days_retry_rate,
           c.days_p50_ms, c.days_p95_ms,
           c.window_runs, c.runs_executions, c.runs_success_rate, c.runs_retry_rate,
           c.runs_p50_ms, c.runs_p95_ms
    FROM dag_engine.fn_dag_family(executions.dag_name) f
    JOIN dag_medallion.gold_execution_cube c ON c.dag_name = f.dag_name
    ORDER BY c.run_date, f.depth, c.dag_name, c.task_name, c.attempt;
$$;

-- Cubo de run (#91): uma linha por run do DAG e dos DAGs que ele dispara
-- (dag_medallion.gold_run_cube): marcos, origem (trigger_source), wall, trabalho,
-- paralelismo, caminho crítico, fila, tasks por status, retries e volume.
CREATE OR REPLACE FUNCTION conduit.run_facts(dag_name TEXT)
RETURNS TABLE (dag_name TEXT, run_id INT, run_date DATE, version TEXT, run_type TEXT, status TEXT,
               trigger_source TEXT, origin TEXT, parent_run_id INT, parent_dag_name TEXT,
               day_of_week INT, month DATE,
               created_at TIMESTAMP, first_task_start_at TIMESTAMP, last_task_end_at TIMESTAMP,
               finished_at TIMESTAMP, loaded_at TIMESTAMP,
               wall_ms NUMERIC, startup_ms NUMERIC, tasks_wall_ms NUMERIC, work_ms NUMERIC,
               avg_parallelism NUMERIC, critical_path_ms NUMERIC, queue_ms NUMERIC,
               tasks_total INT, tasks_succeeded INT, tasks_failed INT, tasks_upstream_failed INT,
               tasks_skipped INT, tasks_pending INT, retries INT, rows_processed BIGINT)
LANGUAGE sql STABLE AS $$
    SELECT c.dag_name::TEXT, c.run_id, c.run_date, c.version_tag::TEXT, c.run_type::TEXT, c.run_status::TEXT,
           c.trigger_source::TEXT, c.origin::TEXT, c.parent_run_id, c.parent_dag_name::TEXT,
           c.day_of_week, c.month,
           c.created_at, c.first_task_start_at, c.last_task_end_at, c.finished_at, c.loaded_at,
           c.wall_ms, c.startup_ms, c.tasks_wall_ms, c.work_ms,
           c.avg_parallelism, c.critical_path_ms, c.queue_ms,
           c.tasks_total, c.tasks_succeeded, c.tasks_failed, c.tasks_upstream_failed,
           c.tasks_skipped, c.tasks_pending, c.retries, c.rows_processed
    FROM dag_engine.fn_dag_family(run_facts.dag_name) f
    JOIN dag_medallion.gold_run_cube c ON c.dag_name = f.dag_name
    ORDER BY c.run_date, f.depth, c.dag_name, c.run_id;
$$;

-- Impacto de cada versão sobre cada task, contra a versão anterior: sucesso, wall da
-- task lógica (chunks somados), p95 e fila. Só runs INCREMENTAL, como a camada semântica.
CREATE OR REPLACE FUNCTION conduit.version_impact(dag_name TEXT)
RETURNS TABLE (dag_name TEXT, task_name TEXT, version TEXT, prev_version TEXT, deployed_at TIMESTAMP,
               chunk_count BIGINT, executions NUMERIC, success_rate NUMERIC, success_rate_delta NUMERIC,
               wall_ms NUMERIC, wall_ms_delta NUMERIC, p95_ms NUMERIC, p95_ms_delta NUMERIC,
               queue_wait_ms NUMERIC, queue_improvement_ms NUMERIC, signal TEXT)
LANGUAGE sql STABLE AS $$
    SELECT i.dag_name::TEXT, i.task_name, i.version_tag::TEXT, i.prev_version_tag::TEXT, i.deployed_at,
           i.chunk_count, i.total_execs, i.success_rate, i.success_rate_delta,
           i.effective_exec_ms, i.effective_exec_ms_delta, i.p95_ms, i.p95_ms_delta,
           i.avg_queue_wait_ms, i.queue_improvement_ms, i.impact_signal
    FROM dag_engine.fn_dag_family(version_impact.dag_name) f
    JOIN dag_semantic.rpt_version_impact i ON i.dag_name = f.dag_name
    ORDER BY i.dag_name, i.task_name, i.deployed_at DESC;
$$;

-- Throughput diário: tasks/h normalizado pelo wall, paralelismo médio, média de 7 dias
CREATE OR REPLACE FUNCTION conduit.throughput(dag_name TEXT)
RETURNS TABLE (dag_name TEXT, run_date DATE, tasks_total BIGINT, tasks_succeeded BIGINT, tasks_failed BIGINT,
               success_rate NUMERIC, wall_min NUMERIC, avg_parallelism NUMERIC, tasks_per_hour NUMERIC,
               tasks_per_hour_7d_avg NUMERIC, tasks_per_hour_dod_pct NUMERIC)
LANGUAGE sql STABLE AS $$
    SELECT t.dag_name::TEXT, t.run_date::DATE, t.tasks_total::BIGINT, t.tasks_succeeded::BIGINT,
           t.tasks_failed::BIGINT, t.success_rate_pct::NUMERIC, round(t.wall_min::NUMERIC, 3),
           t.avg_parallelism::NUMERIC, t.tasks_per_run_hour::NUMERIC, t.throughput_7d_avg::NUMERIC,
           t.throughput_dod_pct::NUMERIC
    FROM dag_engine.fn_dag_family(throughput.dag_name) f
    JOIN dag_engine.v_throughput_metrics t ON t.dag_name = f.dag_name
    ORDER BY t.run_date DESC, f.depth, t.dag_name;
$$;

-- Alertas disparados (conduit.check_alerts ou o job dag_alert_check do pg_cron)
CREATE OR REPLACE FUNCTION conduit.alerts(dag_name TEXT)
RETURNS TABLE (dag_name TEXT, fired_at TIMESTAMP, alert_type TEXT, task_name TEXT, run_date DATE,
               health_label TEXT, health_score NUMERIC, breach_pct NUMERIC, sla_status TEXT)
LANGUAGE sql STABLE AS $$
    SELECT a.dag_name::TEXT, a.fired_at::TIMESTAMP, a.alert_type::TEXT, a.task_name::TEXT, a.run_date::DATE,
           a.health_label::TEXT, a.health_score::NUMERIC, a.breach_pct::NUMERIC, a.sla_status::TEXT
    FROM dag_engine.fn_dag_family(alerts.dag_name) f
    JOIN dag_engine.v_alert_log a ON a.dag_name = f.dag_name
    ORDER BY a.fired_at DESC, a.dag_name, a.task_name;
$$;

-- Avalia as condições de alerta agora (o que o job dag_alert_check faz a cada 5 min)
CREATE OR REPLACE FUNCTION conduit.check_alerts()
RETURNS INT LANGUAGE sql AS $$
    SELECT dag_engine.fn_assert_primary('conduit.check_alerts');
    SELECT dag_engine.fn_assert_control_node('conduit.check_alerts');
    SELECT dag_engine.fn_check_alerts();
$$;

-- Agendamentos: o job de cada DAG com schedule e o de alertas. Sem pg_cron, os
-- schedules aparecem com scheduled = false (o motor não agenda sem ele).
CREATE OR REPLACE FUNCTION conduit.schedules()
RETURNS TABLE (job TEXT, dag_name TEXT, schedule TEXT, scheduled BOOLEAN, active BOOLEAN,
               last_started_at TIMESTAMPTZ, last_status TEXT, last_message TEXT)
LANGUAGE plpgsql STABLE AS $$
BEGIN
    IF NOT EXISTS (SELECT 1 FROM pg_extension WHERE extname = 'pg_cron') THEN
        RETURN QUERY
        SELECT 'dag_run_' || v.dag_name, v.dag_name::TEXT, v.schedule::TEXT, FALSE, NULL::BOOLEAN,
               NULL::TIMESTAMPTZ, NULL::TEXT, 'pg_cron não instalado'::TEXT
        FROM dag_engine.dag_versions v WHERE v.is_active AND v.schedule IS NOT NULL
        ORDER BY 1;
        RETURN;
    END IF;
    RETURN QUERY EXECUTE $q$
        WITH wanted AS (
            SELECT 'dag_run_' || v.dag_name AS job, v.dag_name::TEXT AS dag_name, v.schedule::TEXT AS schedule
            FROM dag_engine.dag_versions v WHERE v.is_active AND v.schedule IS NOT NULL
            UNION ALL
            SELECT 'dag_alert_check', NULL, NULL
            UNION ALL
            SELECT 'dag_recover_runs', NULL, NULL
        )
        SELECT w.job, w.dag_name, COALESCE(j.schedule, w.schedule)::TEXT, j.jobid IS NOT NULL, j.active,
               d.start_time, d.status::TEXT, d.return_message::TEXT
        FROM wanted w
        LEFT JOIN cron.job j ON j.jobname = w.job
        LEFT JOIN LATERAL (
            SELECT rd.start_time, rd.status, rd.return_message FROM cron.job_run_details rd
            WHERE rd.jobid = j.jobid ORDER BY rd.start_time DESC LIMIT 1) d ON TRUE
        ORDER BY w.dag_name NULLS LAST, w.job
    $q$;
END;
$$;

-- Confiabilidade por semana (8 semanas, contra as 4 anteriores) e por mês (× SLA).
-- Só runs INCREMENTAL, como a camada semântica.
CREATE OR REPLACE FUNCTION conduit.reliability(dag_name TEXT)
RETURNS TABLE (dag_name TEXT, grain TEXT, period_start DATE, total_runs BIGINT, ok_runs BIGINT,
               success_rate NUMERIC, success_rate_delta NUMERIC, pct_tasks_within_sla NUMERIC,
               avg_health_score NUMERIC, signal TEXT)
LANGUAGE sql STABLE AS $$
    SELECT * FROM (
        SELECT w.dag_name::TEXT, 'week'::TEXT, w.week_start::DATE, w.total_runs::BIGINT, w.ok_runs::BIGINT,
               w.success_rate::NUMERIC, w.success_rate_delta::NUMERIC, NULL::NUMERIC, NULL::NUMERIC,
               w.weekly_signal::TEXT
        FROM dag_engine.fn_dag_family(reliability.dag_name) f
        JOIN dag_semantic.rpt_weekly_reliability w ON w.dag_name = f.dag_name
        UNION ALL
        SELECT m.dag_name::TEXT, 'month', m.mes_referencia::DATE, m.total_runs::BIGINT, m.ok_runs::BIGINT,
               m.success_rate_mes::NUMERIC, NULL, m.pct_tasks_dentro_sla::NUMERIC, m.avg_health_score::NUMERIC,
               m.commitment_status::TEXT
        FROM dag_engine.fn_dag_family(reliability.dag_name) f
        JOIN dag_semantic.rpt_monthly_sla_delivery m ON m.dag_name = f.dag_name
    ) x(dag_name, grain, period_start, total_runs, ok_runs, success_rate, success_rate_delta,
        pct_tasks_within_sla, avg_health_score, signal)
    ORDER BY x.dag_name, x.grain DESC, x.period_start DESC;
$$;

-- Histórico de saúde por task: sequências (ilhas) de dias SAUDAVEL/DEGRADADO por versão;
-- na sequência corrente, o bitmap dos últimos 32 dias (bit mais à direita = hoje)
CREATE OR REPLACE FUNCTION conduit.health_history(dag_name TEXT)
RETURNS TABLE (dag_name TEXT, task_name TEXT, version TEXT, health_state TEXT, streak_start DATE,
               streak_end DATE, streak_days BIGINT, is_current BOOLEAN, last_32d TEXT)
LANGUAGE sql STABLE AS $$
    SELECT s.dag_name, s.task_name::TEXT, v.version_tag::TEXT, s.health_state::TEXT, s.streak_start::DATE,
           s.streak_end::DATE, s.streak_days::BIGINT, s.is_current,
           CASE WHEN s.is_current THEN (
               SELECT g.bitmap_visual::TEXT FROM dag_medallion.gold_health_streak g
               WHERE g.version_id = s.version_id AND g.task_name = s.task_name
               ORDER BY g.data_snapshot DESC LIMIT 1) END
    FROM dag_engine.fn_dag_family(health_history.dag_name) f
    JOIN dag_medallion.gold_degradation_streaks s ON s.dag_name = f.dag_name
    JOIN dag_engine.dag_versions v ON v.version_id = s.version_id
    ORDER BY s.dag_name, s.task_name, v.version_id, s.streak_start DESC;
$$;

-- Anomalias: duração fora do normal (z-score por task), volume fora do normal
-- (conduit.report_rows) e incidentes do dia classificados pela topologia
CREATE OR REPLACE FUNCTION conduit.anomalies(dag_name TEXT)
RETURNS TABLE (dag_name TEXT, run_date DATE, kind TEXT, task_name TEXT, z_score NUMERIC, flag TEXT, detail TEXT)
LANGUAGE sql STABLE AS $$
    SELECT * FROM (
        SELECT a.dag_name::TEXT, a.run_date::DATE, 'duration'::TEXT, a.task_name::TEXT, a.z_score::NUMERIC,
               a.health_flag::TEXT, format('%s ms (média %s ms)', round(a.duration_ms::NUMERIC), round(a.media_ms::NUMERIC))
        FROM dag_engine.fn_dag_family(anomalies.dag_name) f
        JOIN dag_semantic.vw_anomaly_feed a ON a.dag_name = f.dag_name
        UNION ALL
        SELECT t.dag_name::TEXT, t.run_date::DATE, 'volume', t.task_name::TEXT, t.volume_z_score::NUMERIC,
               t.volume_flag::TEXT, format('%s linhas (média de 7 dias %s)', t.rows_processed, round(t.rows_7d_avg::NUMERIC))
        FROM dag_engine.fn_dag_family(anomalies.dag_name) f
        JOIN dag_semantic.vw_rows_throughput t ON t.dag_name = f.dag_name
        WHERE t.volume_flag IS NOT NULL AND t.volume_flag NOT LIKE '🟢%'
        UNION ALL
        SELECT i.dag_name::TEXT, i.run_date::DATE, 'incident', NULL, i.max_z_score::NUMERIC,
               i.incident_type::TEXT, concat_ws(' — ', i.affected_tasks::TEXT, i.recommended_action::TEXT)
        FROM dag_engine.fn_dag_family(anomalies.dag_name) f
        JOIN dag_semantic.rpt_historical_incidents i ON i.dag_name = f.dag_name
    ) x(dag_name, run_date, kind, task_name, z_score, flag, detail)
    ORDER BY x.run_date DESC, x.dag_name, x.kind, x.task_name;
$$;

-- ------------------------------------------------------------------------------
-- conduit.diagnose (#56): o diagnóstico de um DAG num documento só.
--   diagnose(dag)            → JSONB, uma chave por seção (contrato para ferramentas)
--   diagnose(dag, format)    → TEXT: 'json' (indentado) ou 'markdown' (renderização do JSON)
-- Cada seção traz as linhas da função pública de mesmo nome; num orquestrador, inclui os
-- DAGs que ele dispara. contracts: os checks da última run de cada DAG da família, falhas
-- primeiro.
-- ------------------------------------------------------------------------------

-- Seções do diagnóstico, na ordem do documento, e a rotina/visão de onde vêm as colunas
CREATE OR REPLACE FUNCTION dag_engine.fn_diagnose_sections()
RETURNS TABLE (ord INT, section TEXT, title TEXT, columns TEXT[])
LANGUAGE plpgsql STABLE AS $$
BEGIN
    RETURN QUERY
    SELECT s.ord, s.section, s.title,
           CASE WHEN s.src IS NULL THEN s.cols
                ELSE (SELECT array_agg(a.n ORDER BY a.i)
                      FROM pg_proc p,
                           unnest(p.proargnames, p.proargmodes::TEXT[]) WITH ORDINALITY a(n, m, i)
                      WHERE p.oid = s.src::regprocedure AND a.m = 't') END
    FROM (VALUES
        (1,  'dag',                 'DAG',                                      NULL,
             ARRAY['dag_name','version','version_id','schedule','description','deployed_at','task_count','last_run_date','last_run_status']),
        (2,  'report',              'Resumo de plantão da última run',          'conduit.report(text)', NULL),
        (3,  'run_profile',         'Perfil da última run',                     'conduit.run_profile(text,date)', NULL),
        (4,  'health',              'Saúde por task',                           'conduit.health(text)', NULL),
        (5,  'version_performance', 'Desempenho por versão',                    'conduit.version_performance(text)', NULL),
        (6,  'task_performance',    'Desempenho por task e versão (chunks somados)', 'conduit.task_performance(text)', NULL),
        (8,  'diff',                'O que mudou na última versão',             'conduit.diff_versions(text)', NULL),
        (9,  'contracts',           'Data contracts da última run',             NULL,
             ARRAY['dag_name','table_name','check_name','column_name','severity','status','failing_rows','detail']),
        (10, 'lineage',             'dependencies × linhagem de tabelas',       'conduit.lineage_check(text)', NULL),
        (11, 'concurrency',         'Concorrência e fila da última run',        'conduit.concurrency(text,date)', NULL),
        (7,  'version_impact',      'Impacto de cada versão por task',          'conduit.version_impact(text)', NULL),
        (12, 'audit_trail',         'Trilha de auditoria da última run',        'conduit.audit_trail(text,date)', NULL),
        (13, 'throughput',          'Throughput por dia',                       'conduit.throughput(text)', NULL),
        (14, 'reliability',         'Confiabilidade por semana e por mês',      'conduit.reliability(text)', NULL),
        (15, 'health_history',      'Histórico de saúde por task',              'conduit.health_history(text)', NULL),
        (16, 'anomalies',           'Anomalias de duração e volume, e incidentes', 'conduit.anomalies(text)', NULL),
        (17, 'alerts',              'Alertas disparados',                       'conduit.alerts(text)', NULL),
        (18, 'remote_dags',         'DAGs disparados em outros clusters',       NULL,
             ARRAY['parent_dag_name','task_name','remote','dag_name','run_date','status','remote_run_id','first_error']),
        (99, 'mermaid',             'Topologia',                                NULL, NULL),
        -- Qualidade de dados (#92): por check, a última checagem e as taxas acumuladas
        (20, 'quality',             'Qualidade de dados por check',             NULL,
             ARRAY['dag_name','layer','table_name','check_name','column_name','severity','last_run_date','last_status',
                   'runs_evaluations','runs_pass_rate','days_evaluations','days_pass_rate']),
        (21, 'run_facts',           'Fatos por run',                            NULL,   -- #91
             ARRAY['dag_name','run_date','version','run_type','status','trigger_source','origin','wall_ms',
                   'tasks_wall_ms','work_ms','avg_parallelism','critical_path_ms','queue_ms','tasks_total',
                   'tasks_failed','retries']),
        (22, 'dora',                'Métricas DORA',                            NULL,   -- #93
             ARRAY['dag_name','deployments','deploys_per_week','lead_time_median_ms','changes_evaluated',
                   'changes_failed','change_failure_rate','incidents','incidents_open','time_to_restore_median_ms'])
    ) s(ord, section, title, src, cols);
END;
$$;

CREATE OR REPLACE FUNCTION conduit.diagnose(dag_name TEXT)
RETURNS JSONB
LANGUAGE plpgsql STABLE AS $$
DECLARE
    v_dag         TEXT := diagnose.dag_name;
    v_doc         JSONB;
    v_key         TEXT;
    v_sql         TEXT;
    v_val         JSONB;
    v_unavailable TEXT[] := '{}';
BEGIN
    PERFORM 1 FROM dag_engine.fn_dag_family(v_dag);   -- DAG inexistente: mesmo erro das demais
    v_doc := jsonb_build_object(
        'dag_name',     v_dag,
        'generated_at', now(),
        -- Nó que respondeu (#74): numa réplica, os dados têm a defasagem de replicação
        'node',         jsonb_build_object(
                            'is_replica',     pg_is_in_recovery(),
                            'last_replay_at', CASE WHEN pg_is_in_recovery() THEN pg_last_xact_replay_timestamp() END,
                            'replay_lag_s',   CASE WHEN pg_is_in_recovery() THEN
                                round(extract(epoch FROM now() - pg_last_xact_replay_timestamp())::NUMERIC, 1) END,
                            -- Multi-primário (#102): o nó de controle (NULL = não definido)
                            'system_identifier', (SELECT n.system_identifier FROM dag_engine.fn_node_identity() n),
                            'is_control_node',   dag_engine.fn_is_control_node(),
                            'control_node',      (SELECT c.system_identifier FROM dag_engine.control_node c),
                            -- Estado transitório (task_instances & cia.) UNLOGGED neste nó (conduit.set_unlogged_state)
                            'unlogged_state',    (SELECT c.relpersistence = 'u' FROM pg_class c
                                                  WHERE c.oid = 'dag_engine.task_instances'::regclass))
                        -- Multi-primário (#101): índice e quantidade de nós (0 de 1 sem
                        -- configuração) e se as sequências do motor estão intercaladas
                        || (SELECT to_jsonb(n) FROM dag_engine.fn_node_ids_status() n));
    -- Uma consulta por seção ($1 = o DAG). Numa réplica, as tabelas UNLOGGED do motor
    -- (task_instances, state_transitions, async_workers, snapshots do Bronze) não podem ser
    -- lidas: a seção que depende delas fica NULL e entra em node.unavailable_sections, e as
    -- demais saem normalmente. No primário, o erro sobe como antes.
    FOR v_key, v_sql IN VALUES
        ('dag',                 $q$SELECT to_jsonb(d) FROM conduit.dags d WHERE d.dag_name = $1$q$),
        ('report',              $q$SELECT COALESCE(jsonb_agg(to_jsonb(x)), '[]') FROM conduit.report($1) x$q$),
        ('run_profile',         $q$SELECT COALESCE(jsonb_agg(to_jsonb(x)), '[]') FROM conduit.run_profile($1) x$q$),
        ('health',              $q$SELECT COALESCE(jsonb_agg(to_jsonb(x)), '[]') FROM conduit.health($1) x$q$),
        ('version_performance', $q$SELECT COALESCE(jsonb_agg(to_jsonb(x)), '[]') FROM conduit.version_performance($1) x$q$),
        ('task_performance',    $q$SELECT COALESCE(jsonb_agg(to_jsonb(x)), '[]') FROM conduit.task_performance($1) x$q$),
        ('diff',                $q$SELECT COALESCE(jsonb_agg(to_jsonb(x)), '[]') FROM conduit.diff_versions($1) x$q$),
        ('contracts',           $q$SELECT COALESCE(jsonb_agg(to_jsonb(x) ORDER BY x.status = 'PASS', x.dag_name, x.table_name, x.check_name), '[]')
                                   FROM (SELECT c.dag_name, c.table_name, c.check_name, c.column_name, c.severity,
                                                c.status, c.failing_rows, c.detail
                                         FROM dag_engine.fn_dag_family($1) f
                                         JOIN conduit.contract_results c ON c.dag_name = f.dag_name
                                         WHERE c.run_id = (SELECT max(r.run_id) FROM dag_engine.dag_runs r
                                                           WHERE r.dag_name = f.dag_name)) x$q$),
        ('lineage',             $q$SELECT COALESCE(jsonb_agg(to_jsonb(x)), '[]') FROM conduit.lineage_check($1) x$q$),
        ('concurrency',         $q$SELECT COALESCE(jsonb_agg(to_jsonb(x)), '[]') FROM conduit.concurrency($1) x$q$),
        ('version_impact',      $q$SELECT COALESCE(jsonb_agg(to_jsonb(x)), '[]') FROM conduit.version_impact($1) x$q$),
        ('audit_trail',         $q$SELECT COALESCE(jsonb_agg(to_jsonb(x)), '[]') FROM conduit.audit_trail($1) x$q$),
        ('throughput',          $q$SELECT COALESCE(jsonb_agg(to_jsonb(x)), '[]') FROM conduit.throughput($1) x$q$),
        ('reliability',         $q$SELECT COALESCE(jsonb_agg(to_jsonb(x)), '[]') FROM conduit.reliability($1) x$q$),
        ('health_history',      $q$SELECT COALESCE(jsonb_agg(to_jsonb(x)), '[]') FROM conduit.health_history($1) x$q$),
        ('anomalies',           $q$SELECT COALESCE(jsonb_agg(to_jsonb(x)), '[]') FROM conduit.anomalies($1) x$q$),
        ('alerts',              $q$SELECT COALESCE(jsonb_agg(to_jsonb(x)), '[]') FROM conduit.alerts($1) x$q$),
        -- DAGs disparados em outros clusters (#79), na última run de cada DAG da família,
        -- com o diagnóstico do remoto ({"error": ...} se ele não responde)
        ('remote_dags',         $q$SELECT COALESCE(jsonb_agg(to_jsonb(x) ORDER BY x.parent_dag_name, x.task_name), '[]')
                                   FROM (SELECT rr.parent_dag_name, rr.task_name, rr.remote, rr.dag_name, rr.run_date,
                                                rr.status, rr.remote_run_id, rr.first_error,
                                                dag_engine.fn_remote_diagnose(rr.remote, rr.dag_name) AS diagnose
                                         FROM dag_engine.fn_dag_family($1) f
                                         JOIN conduit.remote_runs rr ON rr.parent_dag_name = f.dag_name
                                         WHERE rr.parent_run_id = (SELECT max(r.run_id) FROM dag_engine.dag_runs r
                                                                   WHERE r.dag_name = f.dag_name)) x$q$),
        ('mermaid',             $q$SELECT to_jsonb(conduit.mermaid($1))$q$),
        -- Qualidade de dados (#92): a última checagem de cada check (DAG, tabela, check,
        -- coluna) da família, com as taxas acumuladas até ela; menor aprovação primeiro
        ('quality',             $q$SELECT COALESCE(jsonb_agg(to_jsonb(x) ORDER BY x.runs_pass_rate, x.dag_name, x.table_name,
                                                             x.check_name, x.column_name), '[]')
                                   FROM (SELECT DISTINCT ON (q.dag_name, q.table_name, q.check_name, q.column_name)
                                                q.dag_name, q.layer, q.table_name, q.check_name, q.column_name, q.severity,
                                                q.run_date AS last_run_date, q.status AS last_status,
                                                q.runs_evaluations, q.runs_pass_rate, q.days_evaluations, q.days_pass_rate
                                         FROM conduit.quality($1) q
                                         ORDER BY q.dag_name, q.table_name, q.check_name, q.column_name,
                                                  q.run_date DESC, q.run_id DESC, q.attempt DESC) x$q$),
        -- Cubo de run (#91): as 30 runs mais recentes da família
        ('run_facts',           $q$SELECT COALESCE(jsonb_agg(to_jsonb(x) ORDER BY x.run_date, x.run_id), '[]')
                                   FROM (SELECT * FROM conduit.run_facts($1) r
                                         ORDER BY r.run_date DESC, r.run_id DESC LIMIT 30) x$q$),
        -- Métricas DORA (#93): os últimos dag_engine.analytics_window_days dias, por DAG da família
        ('dora',                $q$SELECT COALESCE(jsonb_agg(to_jsonb(x)), '[]') FROM conduit.dora($1) x$q$)
    LOOP
        BEGIN
            EXECUTE v_sql INTO v_val USING v_dag;
        EXCEPTION WHEN feature_not_supported THEN
            IF NOT pg_is_in_recovery() THEN
                RAISE;
            END IF;
            v_val := NULL;
            v_unavailable := v_unavailable || v_key;
        END;
        v_doc := v_doc || jsonb_build_object(v_key, v_val);
    END LOOP;
    RETURN jsonb_set(v_doc, '{node,unavailable_sections}', to_jsonb(v_unavailable));
END;
$$;

-- Célula de tabela Markdown: NULL vazio, | escapado, quebras de linha como <br>
CREATE OR REPLACE FUNCTION dag_engine.fn_md_cell(v JSONB)
RETURNS TEXT
LANGUAGE sql IMMUTABLE AS $$
    SELECT CASE WHEN v IS NULL OR v = 'null'::JSONB THEN ''
                ELSE replace(replace(CASE jsonb_typeof(v) WHEN 'string' THEN v #>> '{}' ELSE v::TEXT END,
                                     '|', '\|'), E'\n', '<br>') END;
$$;

CREATE OR REPLACE FUNCTION conduit.diagnose(dag_name TEXT, format TEXT)
RETURNS TEXT
LANGUAGE plpgsql STABLE AS $$
DECLARE
    v_doc  JSONB;
    v_out  TEXT;
    v_rows JSONB;
    s      RECORD;
BEGIN
    IF format IS NULL OR format NOT IN ('json', 'markdown') THEN
        RAISE EXCEPTION 'format "%" inválido', format USING HINT = 'Use ''json'' ou ''markdown''.';
    END IF;
    v_doc := conduit.diagnose(diagnose.dag_name);
    IF format = 'json' THEN
        RETURN jsonb_pretty(v_doc);
    END IF;

    v_out := format(E'# Diagnóstico de `%s`\n\nGerado em %s.\n',
                    diagnose.dag_name, to_char((v_doc->>'generated_at')::TIMESTAMPTZ, 'YYYY-MM-DD HH24:MI:SS TZ'));
    IF (v_doc#>>'{node,is_replica}')::BOOLEAN THEN
        v_out := v_out || format(E'\nGerado numa réplica: dados com %s s de defasagem de replicação.\n',
                                 COALESCE(v_doc#>>'{node,replay_lag_s}', '?'));
    END IF;
    IF NOT (v_doc#>>'{node,is_control_node}')::BOOLEAN THEN
        v_out := v_out || format(E'\nGerado fora do nó de controle (system_identifier %s): deploy, agendamento e '
                                 'jobs globais agem só nele.\n', v_doc#>>'{node,control_node}');
    END IF;
    IF (v_doc#>>'{node,node_count}')::INT > 1 OR NOT (v_doc#>>'{node,ids_interleaved}')::BOOLEAN THEN
        v_out := v_out || format(E'\nGerado no nó %s de %s (multi-primário).%s\n',
                                 v_doc#>>'{node,node_index}', v_doc#>>'{node,node_count}',
                                 CASE WHEN NOT (v_doc#>>'{node,ids_interleaved}')::BOOLEAN
                                      THEN ' Há sequências do motor fora do intercalamento: rode conduit.configure_node de novo.' ELSE '' END);
    END IF;
    -- #110: ocupação carregada sem dag_engine.worker_slots não tem ocupação nem saturação
    IF EXISTS (SELECT 1 FROM dag_medallion.gold_occupancy_cube c
               JOIN dag_engine.fn_dag_family(diagnose.dag_name) f ON f.dag_name = c.dag_name
               WHERE c.worker_slots IS NULL) THEN
        v_out := v_out || E'\nOcupação sem capacidade conhecida: configure dag_engine.worker_slots (workers '
                          'simultâneos que o servidor aguenta) para conduit.occupancy calcular ocupação e saturação.\n';
    END IF;
    FOR s IN SELECT * FROM dag_engine.fn_diagnose_sections() ORDER BY ord LOOP
        v_out := v_out || format(E'\n## %s\n\n', s.title);
        IF s.section = 'mermaid' THEN
            v_out := v_out || E'```mermaid\n' || COALESCE(v_doc->>'mermaid', '') || E'\n```\n';
            CONTINUE;
        END IF;
        IF v_doc#>'{node,unavailable_sections}' ? s.section THEN
            v_out := v_out || E'_indisponível nesta réplica: a seção lê tabelas UNLOGGED do motor; consulte o primário_\n';
            CONTINUE;
        END IF;
        v_rows := v_doc->s.section;
        IF jsonb_typeof(v_rows) = 'object' THEN v_rows := jsonb_build_array(v_rows); END IF;
        IF v_rows IS NULL OR jsonb_typeof(v_rows) <> 'array' OR jsonb_array_length(v_rows) = 0 THEN
            v_out := v_out || E'_sem linhas_\n';
            CONTINUE;
        END IF;
        v_out := v_out
            || '| ' || array_to_string(s.columns, ' | ') || E' |\n'
            || '|' || repeat('---|', cardinality(s.columns)) || E'\n'
            || (SELECT string_agg('| ' || (SELECT string_agg(dag_engine.fn_md_cell(r.row -> c.col), ' | ' ORDER BY c.i)
                                           FROM unnest(s.columns) WITH ORDINALITY c(col, i)) || ' |',
                                  E'\n' ORDER BY r.i)
                FROM jsonb_array_elements(v_rows) WITH ORDINALITY r(row, i))
            || E'\n';
    END LOOP;
    RETURN v_out;
END;
$$;

-- Cubo de ocupação (#94): argumentos de conduit.occupancy. Devolve o grão em segundos.
CREATE OR REPLACE FUNCTION dag_engine.fn_occupancy_grain(p_from TIMESTAMP, p_to TIMESTAMP, p_grain INTERVAL)
RETURNS NUMERIC LANGUAGE plpgsql IMMUTABLE AS $$
DECLARE
    v_secs NUMERIC := EXTRACT(EPOCH FROM p_grain);
BEGIN
    IF p_from IS NULL OR p_to IS NULL OR p_to <= p_from THEN
        RAISE EXCEPTION 'Janela inválida: to_ts (%) deve ser posterior a from_ts (%)', p_to, p_from;
    END IF;
    IF p_grain IS NULL OR v_secs < 60 OR v_secs % 60 <> 0
       OR EXTRACT(MONTH FROM p_grain) <> 0 OR EXTRACT(YEAR FROM p_grain) <> 0 THEN
        RAISE EXCEPTION 'grain inválido (%): use um múltiplo de 1 minuto, sem meses nem anos', p_grain
            USING HINT = 'Ex.: ''1 minute'', ''15 minutes'', ''1 hour'', ''1 day''.';
    END IF;
    IF EXTRACT(EPOCH FROM p_to - p_from) / v_secs > 100000 THEN
        RAISE EXCEPTION 'Janela com mais de 100000 intervalos de %: aumente o grain ou encurte a janela', p_grain;
    END IF;
    RETURN v_secs;
END;
$$;

-- Ocupação do DAG e dos DAGs que ele dispara (dag_medallion.gold_occupancy_cube), por
-- intervalo do grão (alinhado a 2000-01-01 00:00; o primeiro contém from_ts) até to_ts.
-- Intervalo sem atividade aparece com zero. Médias: segundos-task / duração do intervalo;
-- picos: o maior do intervalo; tempos com fila e sem slot livre: somados.
CREATE OR REPLACE FUNCTION conduit.occupancy(dag_name TEXT, from_ts TIMESTAMP, to_ts TIMESTAMP,
                                             grain INTERVAL DEFAULT INTERVAL '1 minute')
RETURNS TABLE (dag_name TEXT, bucket_start TIMESTAMP, bucket_end TIMESTAMP,
               running_avg NUMERIC, running_peak INT, queued_avg NUMERIC, queued_peak INT,
               worker_slots INT, occupancy_pct NUMERIC, queued_seconds NUMERIC, saturated_seconds NUMERIC)
LANGUAGE sql STABLE AS $$
    WITH g AS (   -- valida os argumentos; o passo vem daqui, então é avaliado antes da série
        SELECT s.secs, make_interval(secs => s.secs) AS step
        FROM (SELECT dag_engine.fn_occupancy_grain(occupancy.from_ts, occupancy.to_ts, occupancy.grain) AS secs) s
    ),
    fam AS (SELECT f.dag_name, f.depth FROM dag_engine.fn_dag_family(occupancy.dag_name) f),
    b AS (
        SELECT bs AS bucket_start, bs + g.step AS bucket_end, g.secs
        FROM g, generate_series(date_bin(g.step, occupancy.from_ts, TIMESTAMP '2000-01-01'),
                                occupancy.to_ts - INTERVAL '1 microsecond', g.step) bs
    )
    SELECT fam.dag_name::TEXT, b.bucket_start, b.bucket_end,
           round(COALESCE(sum(c.running_task_seconds), 0) / b.secs, 3),
           COALESCE(max(c.running_peak), 0),
           round(COALESCE(sum(c.queued_task_seconds), 0) / b.secs, 3),
           COALESCE(max(c.queued_peak), 0),
           max(c.worker_slots),
           -- sem worker_slots na carga (#110) a ocupação e a saturação são desconhecidas
           CASE WHEN NOT COALESCE(bool_or(c.dag_name IS NOT NULL AND c.worker_slots IS NULL), FALSE)
                THEN round(100 * COALESCE(sum(c.running_task_seconds / c.worker_slots), 0) / b.secs, 2) END,
           COALESCE(sum(c.queued_seconds), 0),
           CASE WHEN NOT COALESCE(bool_or(c.dag_name IS NOT NULL AND c.worker_slots IS NULL), FALSE)
                THEN COALESCE(sum(c.saturated_seconds), 0) END
    FROM fam CROSS JOIN b
    LEFT JOIN dag_medallion.gold_occupancy_cube c
           ON c.dag_name = fam.dag_name
          AND c.bucket_start >= b.bucket_start AND c.bucket_start < b.bucket_end
    GROUP BY fam.dag_name, fam.depth, b.bucket_start, b.bucket_end, b.secs
    ORDER BY b.bucket_start, fam.depth, fam.dag_name;
$$;

-- ------------------------------------------------------------------------------
-- Documentação (\dn+, \df+, \dv+ e ferramentas de catálogo leem estes comentários)
-- ------------------------------------------------------------------------------
-- Tabelas temporárias de trabalho (DROP TABLE IF EXISTS) não devem gerar NOTICE para o usuário
ALTER FUNCTION dag_engine.fn_dag_to_mermaid(TEXT, INT, BOOLEAN, BOOLEAN, BOOLEAN) SET client_min_messages = warning;
-- JIT desligado em conduit.diagnose: a consulta única que monta o documento incorpora as
-- funções SQL de todas as seções, e a estimativa de custo passa de jit_above_cost. Compilar
-- custava ~20 s por chamada para uma consulta que roda em ~0,25 s (como no #45).
ALTER FUNCTION conduit.diagnose(TEXT) SET jit = off;

COMMENT ON SCHEMA conduit IS
    'API pública do pg_conduit (estável). Ações: deploy, run, catchup, clear_run, reset_dag. '
    'Consulta: dags, runs, versions, run_status(), validate_spec(), mermaid(), diff_versions(), lineage_check(). '
    'Diagnóstico por DAG: health(), run_profile(), version_performance(), task_performance(), diff_versions(dag), report(), version_impact(), concurrency(), audit_trail(), throughput(), reliability(), health_history(), anomalies(), alerts(), check_alerts(), schedules(), diagnose(), executions(), quality(), run_facts(), occupancy(), changes(), incidents(), dora(). '
    'Data contracts: contracts, contract_results, check_contract().';
COMMENT ON SCHEMA dag_engine IS
    'Interno do pg_conduit: metadados, execução e versionamento. Use o schema conduit; '
    'as rotinas proc_* daqui são mantidas por compatibilidade.';
COMMENT ON SCHEMA dag_medallion IS
    'Interno do pg_conduit: telemetria de execução em camadas Bronze/Silver/Gold (somente leitura).';
COMMENT ON SCHEMA dag_semantic IS
    'Interno do pg_conduit: relatórios operacionais e gerenciais sobre a telemetria (somente leitura).';

COMMENT ON FUNCTION conduit.dag(TEXT, JSONB[], TEXT, TEXT, BOOLEAN, TEXT, JSONB[]) IS
    'Monta o manifest de um DAG (o JSON de conduit.deploy) a partir de conduit.task, conduit.trigger e conduit.contract. '
    'Emite só as chaves passadas; a validação acontece no deploy. O mesmo DAG em JSON é a mesma versão.';
COMMENT ON FUNCTION conduit.task(TEXT, TEXT, JSONB, TEXT[], INT, INT, BIGINT, TEXT, JSONB, TEXT) IS
    'Uma task do manifest: task_name, call_fn e as chaves opcionais (depends_on = dependencies, retries = max_retries, '
    'executor = servidor remoto registrado com conduit.set_executor).';
COMMENT ON FUNCTION conduit.trigger(TEXT, TEXT, TEXT[], INT, INT, BIGINT, TEXT, TEXT) IS
    'Uma task que dispara outro DAG para a mesma data (chave "trigger" do manifest).';
COMMENT ON FUNCTION conduit.contract(TEXT, TEXT, TEXT, TEXT, JSONB, TEXT[], JSONB, JSONB, JSONB, JSONB, BOOLEAN, TEXT, TEXT[]) IS
    'Um data contract do manifest (table_name = table, unique_key = unique; as regras de colunas seguem em JSON).';
COMMENT ON PROCEDURE conduit.deploy(JSONB, TEXT) IS
    'Valida e publica um manifest {name, description?, schedule?, allow_disconnected?, lineage_check?, contracts?, tasks[]}. '
    'Cria uma nova versão (semver automático) só quando o spec muda; registra o job pg_cron se houver schedule.';
COMMENT ON PROCEDURE conduit.run(TEXT, DATE, BOOLEAN, BOOLEAN) IS
    'Executa o DAG para run_date (padrão: ontem). Falha com ERROR se o DAG não existe, se a run '
    'já existe (use clear_run) ou se a run termina FAILED/DEADLOCK (raise_on_failure => false só reporta). '
    'Faz COMMIT interno: não chame dentro de BEGIN/COMMIT.';
COMMENT ON PROCEDURE conduit.catchup(TEXT, DATE, DATE, BOOLEAN, INT) IS
    'Backfill de date_from a date_to (inclusivos). Pula dias com SUCCESS, refaz os demais e, '
    'ao final, falha com ERROR listando os dias que não terminaram em SUCCESS. '
    'version_id fixa uma versão histórica durante o backfill. Não chame dentro de BEGIN/COMMIT.';
COMMENT ON PROCEDURE conduit.recover_runs(TEXT, BOOLEAN) IS
    'Recupera runs RUNNING sem coordenador vivo, como as que ficam de um failover (#73). '
    'mode => requeue (padrão): as tasks RUNNING voltam a PENDING com tentativa nova e a run é retomada, '
    'sem refazer as SUCCESS; mode => fail: a run fecha FAILED com o erro de failover. '
    'Antes, cancela no executor as consultas de tasks remotas que estavam rodando (cancelled_remote no alerta). '
    'Gera o alerta FAILOVER_RECOVERY. O job dag_recover_runs do pg_cron a chama com dag_engine.auto_recover = on.';
COMMENT ON PROCEDURE conduit.clear_run(TEXT, DATE, BOOLEAN) IS
    'Remove a run (e sua telemetria) de um dia para permitir reprocessá-lo, junto com as runs '
    'que ela disparou via conduit.trigger_dag. Não desfaz dados de negócio: tasks devem ser idempotentes.';
COMMENT ON PROCEDURE conduit.reset_dag(TEXT, BOOLEAN) IS
    'Remove todo o estado de um DAG (runs, versões, tasks, telemetria, alertas, job pg_cron). '
    'Outros DAGs e as tabelas de negócio não são afetados.';
COMMENT ON PROCEDURE conduit.trigger_dag(TEXT, DATE, TEXT) IS
    'DAG de DAGs: executa outro DAG na mesma data. No manifest: "trigger": "<dag>" '
    '(ou call_fn conduit.trigger_dag com call_args [{"literal": "<dag>"}, "$1"]). '
    'Espera o fim e falha se ele falhar; run filha já em SUCCESS é reaproveitada. '
    'A run filha registra parent_run_id, e clear_run do orquestrador limpa também as runs filhas. '
    'Com remote ("remote": "<nome>" no manifest), o DAG roda noutra instalação do pg_conduit (conduit.set_remote).';
COMMENT ON VIEW conduit.remotes IS
    'Outras instalações do pg_conduit registradas (#79): nome, DSN (senha mascarada) e versão do pg_conduit no registro.';
COMMENT ON FUNCTION conduit.set_remote(TEXT, TEXT) IS
    'Registra (ou troca o DSN de) outra instalação do pg_conduit, alvo de {"trigger": "<dag>", "remote": "<nome>"}. '
    'Confere que ela responde, tem o pg_conduit e uma versão compatível.';
COMMENT ON FUNCTION conduit.unset_remote(TEXT) IS
    'Remove um remoto; recusa se a versão ativa de algum DAG o dispara. FALSE se ele não existia.';
COMMENT ON VIEW conduit.remote_runs IS
    'Runs disparadas em outros clusters (#79): a task do orquestrador, o remoto, o DAG, a run remota (remote_run_id), status e erro.';
COMMENT ON VIEW conduit.federated_runs IS
    'conduit.runs deste cluster (cluster = dag_engine.cluster_name, padrão local) e de cada remoto registrado; '
    'remoto que não responde aparece com status UNREACHABLE e o erro em first_error.';
COMMENT ON FUNCTION conduit.validate_spec(JSONB) IS
    'Dry-run: valida um manifest sem gravar nada. Retorna sem erro se conduit.deploy aceitaria o spec.';
COMMENT ON FUNCTION conduit.run_status(TEXT, DATE) IS
    'Tasks de uma run (padrão: a mais recente do DAG) com status, tentativa, tempos, worker, erro e linhas processadas.';
COMMENT ON FUNCTION conduit.report_rows(BIGINT) IS
    'Chamada de dentro de uma task: informa (e soma) as linhas processadas, gravadas em rows_processed.';
COMMENT ON FUNCTION conduit.run_id() IS
    'Chamada de dentro de uma task: run_id da run corrente (NULL fora de uma run).';
COMMENT ON FUNCTION conduit.dag_name() IS
    'Chamada de dentro de uma task: nome do DAG da run corrente (NULL fora de uma run).';
COMMENT ON FUNCTION conduit.run_date() IS
    'Chamada de dentro de uma task: data da run corrente (a mesma de $1, inclusive em backfill). '
    'Fora de uma run: ERROR.';
COMMENT ON FUNCTION conduit.prev_run_date(DATE) IS
    'Data agendada anterior a d (padrão: conduit.run_date()), pelo schedule da versão da run ou, '
    'num DAG filho sem schedule, do orquestrador que o disparou. Sem schedule ou fora de uma run: d - 1. '
    'Dentro de uma task, lida do contexto da run: funciona também num executor remoto.';
COMMENT ON FUNCTION conduit.in_chunk(anyelement) IS
    'Chamada de dentro de uma task com chunk_config method "hash": true se value pertence ao chunk '
    'corrente ((hashtext(value::text) & 2147483647) % buckets = index; NULL cai no chunk 0). Fora de um chunk hash: true.';
COMMENT ON FUNCTION conduit.chunk_modulus() IS
    'Chunk hash corrente: número de buckets (1 fora de um chunk hash). Para escrever o predicado de in_chunk na rotina (Citus).';
COMMENT ON FUNCTION conduit.chunk_slot() IS
    'Chunk hash corrente: índice do bucket (0 fora de um chunk hash). Uso: (hashtext(col::text) & 2147483647) % conduit.chunk_modulus() = conduit.chunk_slot().';
COMMENT ON FUNCTION conduit.chunk_window() IS
    'Chamada de dentro de uma task com chunk_config method "range": janela semiaberta [início, fim) '
    'do chunk corrente no dia da run. Fora de um chunk range: o dia inteiro de conduit.run_date().';
COMMENT ON FUNCTION conduit.mermaid(TEXT, INT) IS
    'Diagrama Mermaid (flowchart) do DAG; version_id renderiza uma versão histórica.';
COMMENT ON FUNCTION conduit.diff_versions(INT, INT) IS
    'Diferenças entre duas versões de um DAG: tasks adicionadas, removidas e alteradas.';
COMMENT ON FUNCTION conduit.health(TEXT) IS
    'Saúde por task ativa do DAG (e dos DAGs que ele dispara): execuções, taxa de sucesso e de retry, '
    'p50/p95 e health score com rótulo (dag_medallion.gold_pipeline_health).';
COMMENT ON FUNCTION conduit.run_profile(TEXT, DATE) IS
    'Perfil de uma run (padrão: a última) e das runs filhas que ela disparou: por task, início relativo '
    'ao começo da run, espera na fila, duração, volume, status, SLA e anomalia.';
COMMENT ON FUNCTION conduit.version_performance(TEXT) IS
    'Por versão do DAG: runs, taxa de sucesso e wall time médio e mediano.';
COMMENT ON FUNCTION conduit.task_performance(TEXT) IS
    'Por task e versão, chunks somados na task lógica: wall (primeiro início → último fim) e trabalho (soma das durações).';
COMMENT ON FUNCTION conduit.concurrency(TEXT, DATE) IS
    'Linha do tempo da run (padrão: a última) e das filhas: tasks rodando, na fila e bloqueadas por dependência a cada transição.';
COMMENT ON FUNCTION conduit.version_impact(TEXT) IS
    'Por task e versão, contra a anterior: sucesso, wall da task lógica, p95, fila e sinal de impacto (só runs INCREMENTAL).';
COMMENT ON FUNCTION conduit.audit_trail(TEXT, DATE) IS
    'Cada mudança de estado das tasks da run (padrão: a última) e das filhas, na ordem: tentativa e, quando a '
    'tentativa falha (retry ou falha final), o erro dela.';
COMMENT ON FUNCTION conduit.executions(TEXT) IS
    'Cubo de execução do DAG e dos DAGs que ele dispara: uma linha por run × task × tentativa, com DAG, versão, '
    'data, camada, chunk, resultado, duração, fila, volume, SLA e as métricas acumuladas até aquela run em duas '
    'janelas (dias e execuções; GUCs dag_engine.analytics_window_days e analytics_window_runs).';
COMMENT ON FUNCTION conduit.run_facts(TEXT) IS
    'Cubo de run do DAG e dos DAGs que ele dispara (#91): uma linha por run, com versão, data, tipo, status, '
    'origem (trigger_source; NULL nas runs anteriores à coluna) e run pai, os marcos (criada, primeira task, '
    'última task, fim, carga do Gold), wall, wall das tasks, trabalho, paralelismo médio, caminho crítico, '
    'fila, tasks por status, retries e volume.';
COMMENT ON FUNCTION conduit.throughput(TEXT) IS
    'Por dia: tasks, sucesso, wall, paralelismo médio, tasks por hora de wall, média de 7 dias e variação dia a dia.';
COMMENT ON FUNCTION conduit.alerts(TEXT) IS
    'Alertas disparados (saúde baixa, SLA, degradação contínua) para o DAG e os que ele dispara.';
COMMENT ON FUNCTION conduit.check_alerts() IS
    'Avalia agora as condições de alerta, grava e notifica (pg_notify); devolve quantos disparou. O pg_cron faz o mesmo a cada 5 min.';
COMMENT ON FUNCTION conduit.schedules() IS
    'Jobs do pg_cron de cada DAG com schedule e o de alertas: agenda, se está agendado e ativo, e a última execução.';
COMMENT ON FUNCTION conduit.reliability(TEXT) IS
    'Confiabilidade por semana (contra as 4 anteriores) e por mês (× SLA), só runs INCREMENTAL.';
COMMENT ON FUNCTION conduit.health_history(TEXT) IS
    'Sequências de dias saudáveis/degradados por task e versão; na sequência corrente, o bitmap dos últimos 32 dias.';
COMMENT ON FUNCTION conduit.anomalies(TEXT) IS
    'Duração fora do normal (z-score), volume fora do normal e incidentes classificados pela topologia.';
COMMENT ON FUNCTION conduit.diagnose(TEXT) IS
    'Diagnóstico do DAG (e dos que ele dispara) num JSONB: dag, report, run_profile, health, version_performance, task_performance, diff, contracts, lineage, version_impact, concurrency, audit_trail, throughput, reliability, health_history, anomalies, alerts, remote_dags, mermaid, quality, run_facts, dora.';
COMMENT ON FUNCTION conduit.diagnose(TEXT, TEXT) IS
    'O diagnóstico como texto: format ''json'' (indentado) ou ''markdown'' (uma tabela por seção e o Mermaid num bloco).';
COMMENT ON FUNCTION conduit.diff_versions(TEXT) IS
    'Diferenças entre as duas últimas versões do DAG (vazio se há só uma).';
COMMENT ON FUNCTION conduit.report(TEXT) IS
    'Resumo de plantão da última run do DAG e dos DAGs que ele dispara: status, falhas, retries, '
    'breaches de SLA e anomalias (dag_semantic.rpt_oncall_handoff).';
COMMENT ON FUNCTION conduit.occupancy(TEXT, TIMESTAMP, TIMESTAMP, INTERVAL) IS
    'Cubo de ocupação do DAG e dos DAGs que ele dispara, por intervalo do grain (padrão 1 minuto, múltiplo de '
    '1 minuto): tasks rodando e na fila (média e pico), ocupação dos worker_slots, tempo com fila e tempo com fila '
    'sem slot livre (ocupação e saturação são NULL sem o GUC dag_engine.worker_slots). Intervalo sem atividade '
    'aparece com zero. Lê dag_medallion.gold_occupancy_cube, carregado no '
    'refresh global (só os minutos novos).';
-- ------------------------------------------------------------------------------
-- Camada das tabelas (#68): a camada de uma task no Mermaid é a da tabela que ela
-- escreve. Propriedade da tabela, não do DAG (uma tabela Bronze serve a vários DAGs).
-- ------------------------------------------------------------------------------
CREATE OR REPLACE FUNCTION conduit.set_layer(layer TEXT, VARIADIC tables REGCLASS[])
RETURNS INT LANGUAGE plpgsql AS $$
DECLARE
    v_layer TEXT := initcap(lower(trim(set_layer.layer)));
    v_t     REGCLASS;
    v_sch   TEXT;
    v_tab   TEXT;
    v_old   TEXT;
    v_n     INT := 0;
    v_moved TEXT[] := '{}';   -- schema.tabela cuja camada mudou
    v_dags  TEXT;
BEGIN
    PERFORM dag_engine.fn_assert_primary('conduit.set_layer');
    PERFORM dag_engine.fn_assert_control_node('conduit.set_layer');
    IF v_layer IS NULL OR v_layer NOT IN ('Bronze', 'Silver', 'Gold', 'Semantic') THEN
        RAISE EXCEPTION 'camada "%" inválida: use Bronze, Silver, Gold ou Semantic', set_layer.layer;
    END IF;
    FOREACH v_t IN ARRAY tables LOOP
        SELECT n.nspname, c.relname INTO v_sch, v_tab
        FROM pg_class c JOIN pg_namespace n ON n.oid = c.relnamespace WHERE c.oid = v_t;
        SELECT r.layer INTO v_old FROM dag_engine.table_layer_registry r
        WHERE r.table_schema = v_sch AND r.table_name = v_tab;
        CONTINUE WHEN v_old IS NOT DISTINCT FROM v_layer;
        INSERT INTO dag_engine.table_layer_registry (table_schema, table_name, layer)
        VALUES (v_sch, v_tab, v_layer)
        ON CONFLICT (table_schema, table_name) DO UPDATE SET layer = EXCLUDED.layer;
        IF v_old IS NOT NULL THEN
            RAISE NOTICE 'camada de %.%: % → %', v_sch, v_tab, v_old, v_layer;
        END IF;
        v_moved := v_moved || (v_sch || '.' || v_tab);
        v_n := v_n + 1;
    END LOOP;

    -- DAGs ativos cujo diagrama muda (#69): as tasks que escrevem essas tabelas. As
    -- versões anteriores guardam as camadas do próprio deploy e não mudam.
    IF v_n > 0 THEN
        SELECT string_agg(DISTINCT t.dag_name, ', ' ORDER BY t.dag_name) INTO v_dags
        FROM dag_engine.tasks t
        CROSS JOIN LATERAL dag_engine.fn_table_lineage(t.call_fn) l
        WHERE t.call_fn IS NOT NULL AND l.direction = 'WRITE'
          AND l.table_schema || '.' || l.table_name = ANY(v_moved);
        IF v_dags IS NOT NULL THEN
            RAISE NOTICE 'diagrama da versão ativa muda em: % (versões anteriores mantêm as camadas do deploy)', v_dags;
        END IF;
    END IF;
    RETURN v_n;
END;
$$;

CREATE OR REPLACE FUNCTION conduit.unset_layer(VARIADIC tables REGCLASS[])
RETURNS INT LANGUAGE plpgsql AS $$
DECLARE
    v_n INT;
BEGIN
    PERFORM dag_engine.fn_assert_primary('conduit.unset_layer');
    PERFORM dag_engine.fn_assert_control_node('conduit.unset_layer');
    DELETE FROM dag_engine.table_layer_registry r
    USING pg_class c JOIN pg_namespace n ON n.oid = c.relnamespace
    WHERE c.oid = ANY(tables) AND r.table_schema = n.nspname AND r.table_name = c.relname;
    GET DIAGNOSTICS v_n = ROW_COUNT;
    RETURN v_n;
END;
$$;

-- Tabelas com camada registrada ou escritas/lidas por alguma task ativa: quem escreve
-- uma tabela sem camada aparece como ORCHESTRATION no Mermaid
CREATE OR REPLACE VIEW conduit.table_layers AS
WITH lineage AS (
    -- Chunks aparecem como a task lógica (agregar, não agregar_chunk_0..3)
    SELECT DISTINCT t.dag_name,
           CASE WHEN t.chunk_config IS NOT NULL THEN regexp_replace(t.task_name, '_chunk_[0-9]+$', '')
                ELSE t.task_name END AS task_name,
           l.direction, l.table_schema, l.table_name
    FROM dag_engine.tasks t
    CROSS JOIN LATERAL dag_engine.fn_table_lineage(t.call_fn) l
    WHERE t.call_fn IS NOT NULL
),
tabs AS (
    SELECT table_schema, table_name FROM dag_engine.table_layer_registry
    UNION
    SELECT table_schema, table_name FROM lineage
)
SELECT
    tb.table_schema,
    tb.table_name,
    r.layer,
    (SELECT array_agg(DISTINCT l.dag_name || '.' || l.task_name ORDER BY l.dag_name || '.' || l.task_name)
     FROM lineage l WHERE l.direction = 'WRITE'
       AND (l.table_schema, l.table_name) = (tb.table_schema, tb.table_name)) AS written_by,
    (SELECT array_agg(DISTINCT l.dag_name || '.' || l.task_name ORDER BY l.dag_name || '.' || l.task_name)
     FROM lineage l WHERE l.direction = 'READ'
       AND (l.table_schema, l.table_name) = (tb.table_schema, tb.table_name)) AS read_by
FROM tabs tb
LEFT JOIN dag_engine.table_layer_registry r USING (table_schema, table_name)
ORDER BY tb.table_schema, tb.table_name;

COMMENT ON FUNCTION conduit.set_layer(TEXT, REGCLASS[]) IS
    'Define a camada (Bronze, Silver, Gold, Semantic) das tabelas; avisa quando muda e devolve quantas mudaram.';
COMMENT ON FUNCTION conduit.unset_layer(REGCLASS[]) IS
    'Remove a camada registrada das tabelas; devolve quantas tinham.';
COMMENT ON VIEW conduit.table_layers IS
    'Tabelas com camada registrada ou tocadas por tasks ativas: camada (NULL = sem registro), quem escreve e quem lê.';

COMMENT ON FUNCTION conduit.lineage_check(TEXT) IS
    'Confere as dependencies do DAG ativo com as tabelas que as rotinas leem e escrevem. '
    'MISSING_DEPENDENCY: a task lê uma tabela escrita por outra task do DAG sem depender dela; '
    'MISSING_DAG_ORDER: idem num orquestrador, entre os DAGs disparados; '
    'NO_SHARED_TABLE: dependência sem tabela em comum (informativo). '
    'O deploy faz a mesma checagem conforme "lineage_check" (warn, strict, off).';
COMMENT ON FUNCTION conduit.lineage_check(JSONB) IS
    'Os mesmos achados de conduit.lineage_check(dag_name) para um spec ainda não deployado, '
    'por exemplo antes do deploy ou num CI. Só a linhagem: a estrutura é conferida por conduit.validate_spec.';
COMMENT ON VIEW conduit.dags IS
    'Um registro por DAG deployado: versão ativa, schedule, número de tasks e última run.';
COMMENT ON VIEW conduit.runs IS
    'Um registro por run: status, versão, duração, contagem de tasks por estado, primeiro erro e, '
    'para runs disparadas por conduit.trigger_dag, a run do orquestrador (parent_run_id).';
COMMENT ON VIEW conduit.executors IS
    'Executores remotos registrados (#77): nome e DSN (senha mascarada). Tasks com "executor" rodam neles.';
COMMENT ON FUNCTION conduit.set_executor(TEXT, TEXT) IS
    'Registra (ou troca o DSN de) um executor remoto: um servidor PostgreSQL onde tasks com "executor": "<nome>" rodam. '
    'O DSN é de libpq (host=... dbname=... user=...).';
COMMENT ON FUNCTION conduit.unset_executor(TEXT) IS
    'Remove um executor remoto; recusa se a versão ativa de algum DAG o usa. FALSE se ele não existia.';
COMMENT ON FUNCTION conduit.install_executor(TEXT) IS
    'Instala no executor conduit_executor.run_task e, se ele não é um nó pg_conduit, as funções de contexto '
    '(conduit.run_date, conduit.prev_run_date, conduit.in_chunk, conduit.report_rows...). Idempotente.';
COMMENT ON FUNCTION conduit.set_control_node() IS
    'Multi-primário (#102): faz deste nó (system_identifier) o nó de controle, o único onde deploy, reset_dag, '
    'set_layer/unset_layer, set_executor/unset_executor, set_remote/unset_remote e check_alerts rodam e onde os '
    'jobs do pg_cron (runs agendadas, dag_alert_check, dag_recover_runs) agem. Devolve o system_identifier.';
COMMENT ON FUNCTION conduit.unset_control_node() IS
    'Remove a designação do nó de controle: todo nó volta a agir como nó único. FALSE se não havia.';
COMMENT ON VIEW conduit.control_node IS
    'Nó de controle designado (#102): system_identifier, quando foi definido e se é este nó. Vazia = nó único.';
COMMENT ON TABLE dag_engine.control_node IS
    'Interno: o nó de controle (uma linha, replicada). Use conduit.set_control_node e conduit.control_node.';
COMMENT ON VIEW conduit.coordinators IS
    'Lease de coordenador por run em andamento (#75): nó (system_identifier), timeline e pid de quem '
    'coordena, prazo e tempo restante. expired = coordenador morto ou travado; o lease pode ser assumido.';
COMMENT ON VIEW conduit.run_claims IS
    'Reivindicação de run por (DAG, data) (#103, multi-primário): o nó dono (system_identifier, a reivindicação de '
    'menor claimed_at e system_identifier), quando reivindicou, se é este nó, a run (NULL enquanto ela não existe '
    'aqui) e quantos nós reivindicaram (claims). conduit.clear_run libera a data.';
COMMENT ON TABLE dag_engine.run_claims IS
    'Interno: as reivindicações de cada (DAG, data), uma por nó (#103, #104), gravadas antes da run; replicada. '
    'A dona é a de menor (claimed_at, system_identifier). Consulte conduit.run_claims.';
COMMENT ON VIEW conduit.versions IS
    'Histórico de versões de todos os DAGs, com o spec publicado e a versão pai.';

COMMENT ON TABLE dag_engine.tasks          IS 'Interno: tasks da versão ativa de cada DAG (chave: dag_name, task_name).';
COMMENT ON TABLE dag_engine.dag_runs       IS 'Interno: uma linha por (DAG, data). Consulte conduit.runs.';
COMMENT ON TABLE dag_engine.task_instances IS 'Interno: execução de cada task em cada run. Consulte conduit.run_status().';
COMMENT ON TABLE dag_engine.dag_versions   IS 'Interno: versões publicadas. Consulte conduit.versions.';
COMMENT ON PROCEDURE dag_engine.proc_deploy_dag(JSONB, TEXT)                      IS 'Compatibilidade: prefira conduit.deploy.';
COMMENT ON PROCEDURE dag_engine.proc_run_dag(TEXT, DATE, BOOLEAN, VARCHAR, BOOLEAN, INT) IS 'Compatibilidade: prefira conduit.run.';
COMMENT ON PROCEDURE dag_engine.proc_catchup(TEXT, DATE, DATE, BOOLEAN, INT)      IS 'Compatibilidade: prefira conduit.catchup.';
COMMENT ON PROCEDURE dag_engine.proc_clear_run(TEXT, DATE, BOOLEAN)               IS 'Compatibilidade: prefira conduit.clear_run.';
COMMENT ON PROCEDURE dag_engine.proc_reset_dag(TEXT, BOOLEAN)                     IS 'Compatibilidade: prefira conduit.reset_dag.';
