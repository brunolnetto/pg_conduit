-- ==============================================================================
-- 99 — Finalização da instalação (sempre o último módulo de pg_conduit.sql)
-- ==============================================================================
-- Passos que dependem de todos os objetos do motor já existirem. Um módulo novo entra
-- antes deste, e o que ele criar é coberto aqui sem precisar repetir nada.
--
-- Multi-primário (#101): reaplica a configuração de nó (dag_engine.node_config) a todas
-- as sequências do motor, inclusive às que esta versão acrescentou. Sem configuração
-- (um nó só), não faz nada.
DO $$
DECLARE
    c RECORD;
BEGIN
    SELECT * INTO c FROM dag_engine.node_config;
    IF FOUND THEN
        PERFORM dag_engine.fn_apply_node_config(c.node_index, c.node_count);
    END IF;
END $$;

-- Cubos de execução e de run (#126): as funções por DAG os leem, então as runs que estão no
-- fato e não neles (instalação atualizada de uma versão sem os cubos) são carregadas aqui.
CALL dag_medallion.proc_load_missing_cubes();

-- Estado transitório de execução: task_instances, state_transitions, async_workers e os
-- snapshots do Bronze (brnz_task_instances_snap, brnz_state_transitions_snap). LOGGED por
-- padrão: réplicas de leitura veem o estado por task (conduit.runs, report, diagnose) e o
-- failover o preserva. UNLOGGED é opt-in (conduit.set_unlogged_state(true)) e reduz o WAL
-- de cada run, mas uma réplica não lê tabela UNLOGGED e o primário novo a recebe vazia
-- após um failover. A escolha é do nó (não replique esta tabela) e é reaplicada aqui, no
-- fim de cada carga do motor (pg_conduit.sql ou ALTER EXTENSION UPDATE), depois de 02, 04
-- e 10 criarem as tabelas.
CREATE TABLE IF NOT EXISTS dag_engine.state_storage (
    singleton      BOOLEAN     PRIMARY KEY DEFAULT TRUE CHECK (singleton),
    unlogged_state BOOLEAN     NOT NULL DEFAULT FALSE,
    changed_at     TIMESTAMPTZ NOT NULL DEFAULT now()
);
COMMENT ON TABLE dag_engine.state_storage IS
    'Persistência do estado transitório de execução neste nó: unlogged_state = true torna task_instances, state_transitions, async_workers e os snapshots do Bronze UNLOGGED. Altere com conduit.set_unlogged_state. Local de cada nó: não inclua na replicação.';

-- Tabelas do estado transitório e sua persistência atual (p = LOGGED, u = UNLOGGED)
CREATE OR REPLACE FUNCTION dag_engine.fn_state_tables()
RETURNS TABLE (table_name REGCLASS, persistence "char")
LANGUAGE plpgsql STABLE AS $$
BEGIN
    RETURN QUERY
    SELECT c.oid::regclass, c.relpersistence
    FROM (VALUES ('dag_engine', 'task_instances'), ('dag_engine', 'state_transitions'),
                 ('dag_engine', 'async_workers'), ('dag_medallion', 'brnz_task_instances_snap'),
                 ('dag_medallion', 'brnz_state_transitions_snap')) t(nsp, rel)
    JOIN pg_namespace n ON n.nspname = t.nsp
    JOIN pg_class c ON c.relnamespace = n.oid AND c.relname = t.rel
    ORDER BY 1;
END;
$$;

-- Aplica a persistência pedida; cada ALTER só roda se a tabela ainda não está nela (evita
-- o AccessExclusiveLock e a reescrita desnecessários). Devolve quantas tabelas mudaram.
CREATE OR REPLACE FUNCTION dag_engine.fn_apply_state_storage(p_unlogged BOOLEAN)
RETURNS INT LANGUAGE plpgsql AS $$
DECLARE
    r RECORD;
    n INT := 0;
BEGIN
    FOR r IN SELECT * FROM dag_engine.fn_state_tables() t
             WHERE t.persistence <> CASE WHEN p_unlogged THEN 'u' ELSE 'p' END::"char"
    LOOP
        EXECUTE format('ALTER TABLE %s SET %s', r.table_name, CASE WHEN p_unlogged THEN 'UNLOGGED' ELSE 'LOGGED' END);
        n := n + 1;
    END LOOP;
    RETURN n;
END;
$$;

-- conduit.set_unlogged_state(enabled): liga (true) ou desliga (false) o estado transitório
-- UNLOGGED neste nó. Reescreve as tabelas que mudam; recusa com run em andamento.
CREATE OR REPLACE PROCEDURE conduit.set_unlogged_state(enabled BOOLEAN)
LANGUAGE plpgsql AS $$
DECLARE
    v_changed INT;
BEGIN
    PERFORM dag_engine.fn_assert_primary('conduit.set_unlogged_state');
    IF enabled IS NULL THEN
        RAISE EXCEPTION 'conduit.set_unlogged_state: enabled não pode ser NULL' USING ERRCODE = 'invalid_parameter_value';
    END IF;
    IF EXISTS (SELECT 1 FROM dag_engine.dag_runs WHERE status = 'RUNNING') THEN
        RAISE EXCEPTION 'conduit.set_unlogged_state: há runs em andamento'
            USING ERRCODE = 'object_in_use',
                  HINT = 'Mudar a persistência reescreve as tabelas de execução; rode com o motor parado (SELECT * FROM conduit.runs WHERE status = ''RUNNING'').';
    END IF;
    INSERT INTO dag_engine.state_storage AS s (unlogged_state) VALUES (enabled)
    ON CONFLICT (singleton) DO UPDATE SET unlogged_state = EXCLUDED.unlogged_state, changed_at = now()
    WHERE s.unlogged_state IS DISTINCT FROM EXCLUDED.unlogged_state;
    v_changed := dag_engine.fn_apply_state_storage(enabled);
    RAISE NOTICE 'pg_conduit: estado transitório %; % tabela(s) alterada(s)',
        CASE WHEN enabled THEN 'UNLOGGED' ELSE 'LOGGED' END, v_changed;
END;
$$;
COMMENT ON PROCEDURE conduit.set_unlogged_state(BOOLEAN) IS
    'Estado transitório de execução (task_instances, state_transitions, async_workers, snapshots do Bronze) UNLOGGED (true: menos WAL; réplicas não o leem e o failover o perde) ou LOGGED (false, padrão). Recusa com run em andamento.';

DO $$
BEGIN
    PERFORM dag_engine.fn_apply_state_storage(
        COALESCE((SELECT s.unlogged_state FROM dag_engine.state_storage s), FALSE));
END $$;
