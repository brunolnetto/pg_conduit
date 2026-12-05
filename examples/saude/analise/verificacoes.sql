-- ==============================================================================
-- Domínio saúde — analise/verificacoes.sql
-- ==============================================================================
-- Sem verificações à parte: a regra deste domínio (as duas alocações concordam e não
-- inflam o valor da fato) é a task reconciliar_alocacao do orquestrador saude_diario,
-- que falha a run se for violada.
-- Pré-requisito: executar.sql
-- ==============================================================================

-- Contrato de task (README, "Escrevendo uma task"): toda task que escreve dados
-- reporta o volume com pgflow.report_rows. Ficam de fora os disparos de DAG filho,
-- o no-op e as tasks que só validam/reconciliam.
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
      AND ti.call_fn NOT IN ('pgflow.trigger_dag', 'dag_engine.proc_noop')
      AND ti.call_fn !~ '\.proc_(validar|reconciliar)_';
    IF v_sem_volume IS NOT NULL THEN
        RAISE EXCEPTION 'Tasks sem volume reportado (pgflow.report_rows): %', v_sem_volume;
    END IF;
    RAISE NOTICE 'Saude: todas as tasks de escrita reportam volume ✅';
END $$;
