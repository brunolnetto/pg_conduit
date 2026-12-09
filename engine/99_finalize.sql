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
