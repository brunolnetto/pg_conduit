-- ==============================================================================
-- Domínio saúde — analise/verificacoes.sql
-- ==============================================================================
-- Sem verificações à parte: a regra deste domínio (as duas alocações concordam e não
-- inflam o valor da fato) é a task reconciliar_alocacao do orquestrador saude_diario,
-- que falha a run se for violada.
-- Pré-requisito: executar.sql
-- ==============================================================================

-- Contrato de task (README, "Escrevendo uma task"): toda task que escreve dados
-- reporta o volume com conduit.report_rows. Ficam de fora os disparos de DAG filho,
-- o no-op, as tasks-portão de data contracts e as tasks que só validam/reconciliam.
DO $$
DECLARE
    v_sem_volume TEXT;
BEGIN
    SELECT string_agg(DISTINCT r.dag_name || '.' || ti.task_name, ', ')
    INTO v_sem_volume
    FROM dag_engine.task_instances ti
    JOIN dag_engine.dag_runs r USING (run_id)
    WHERE r.dag_name LIKE 'saude\_%'
      AND ti.status = 'SUCCESS'
      AND ti.rows_processed IS NULL
      AND ti.call_fn NOT IN ('conduit.trigger_dag', 'dag_engine.proc_noop', 'dag_engine.proc_contract_gate')
      AND ti.call_fn !~ '\.proc_(validar|reconciliar)_';
    IF v_sem_volume IS NOT NULL THEN
        RAISE EXCEPTION 'Tasks sem volume reportado (conduit.report_rows): %', v_sem_volume;
    END IF;
    RAISE NOTICE 'Saude: todas as tasks de escrita reportam volume ✅';
END $$;

-- Data contracts: toda task-portão dos DAGs do domínio rodou e passou em todas as checagens
DO $$
DECLARE
    v_falhas TEXT;
    v_n      INT;
BEGIN
    SELECT count(*), string_agg(DISTINCT dag_name || ': ' || table_name || ' ' || check_name || ' ' || status, '; ')
             FILTER (WHERE status <> 'PASS')
    INTO v_n, v_falhas
    FROM conduit.contract_results WHERE dag_name LIKE 'saude\_%';
    IF v_n = 0 THEN
        RAISE EXCEPTION 'Nenhum resultado de data contract nos DAGs de saude';
    END IF;
    IF v_falhas IS NOT NULL THEN
        RAISE EXCEPTION 'Data contracts com violação: %', v_falhas;
    END IF;
    RAISE NOTICE 'Saude: % checagens de data contracts, todas PASS ✅', v_n;
END $$;
