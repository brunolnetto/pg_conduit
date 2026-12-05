-- ==============================================================================
-- Domínio varejo — analise/verificacoes.sql
-- ==============================================================================
-- Verificações das quais a validação depende (como os singular tests do dbt):
-- cada bloco falha com RAISE EXCEPTION se a regra for violada.
-- Pré-requisito: executar.sql
-- ==============================================================================

-- A task reconciliar_scd2 compara as duas derivações na data de cada run. Aqui:
-- (1) num dia antigo (antes da mudança do cliente 101) não há falso positivo, embora
--     ativo/data_fim da view sejam relativos ao último snapshot;
-- (2) uma divergência real (dim alterada à mão) é detectada. O bloco interno desfaz
--     a alteração ao capturar o erro.
DO $$
DECLARE
    v_erro TEXT;
BEGIN
    CALL varejo.proc_reconciliar_scd2('2024-05-29');
    CALL varejo.proc_reconciliar_scd2('2024-05-30');

    BEGIN
        UPDATE varejo.dim_cliente_type2 SET properties = properties || '{"estado": "XX"}'
        WHERE cliente_id = 101 AND ativo;
        CALL varejo.proc_reconciliar_scd2('2024-06-04');
        RAISE EXCEPTION 'reconciliar_scd2 não detectou a dim alterada';
    EXCEPTION WHEN raise_exception THEN
        v_erro := SQLERRM;
    END;
    IF v_erro NOT LIKE 'SCD2 divergente em 2024-06-04: 1 versão(ões) só na dim, 1 só na reconstrução%' THEN
        RAISE EXCEPTION 'reconciliar_scd2: erro inesperado: %', v_erro;
    END IF;
    RAISE NOTICE 'SCD2: dim = reconstrução nos dias 29 e 30/05; divergência detectada ✅ (%)', v_erro;
END $$;

-- Reconciliação: a acumulada precisa bater com a fato para TODOS os usuários
DO $$
DECLARE
    v_snap DATE;
    v_divergentes INT;
BEGIN
    SELECT MAX(data_snapshot) INTO v_snap FROM engajamento.usuarios_atividade_acumulada;

    SELECT COUNT(*) INTO v_divergentes
    FROM (
        SELECT usuario_id, COUNT(*) AS dias
        FROM engajamento.usuarios_atividade_fato
        WHERE data_evento <= v_snap
        GROUP BY usuario_id
    ) f
    FULL JOIN (
        SELECT usuario_id, total_dias_ativos AS dias
        FROM engajamento.usuarios_atividade_acumulada
        WHERE data_snapshot = v_snap AND total_dias_ativos > 0
    ) a USING (usuario_id)
    WHERE f.dias IS DISTINCT FROM a.dias;

    IF v_divergentes > 0 THEN
        RAISE EXCEPTION 'Acumulada diverge da fato para % usuário(s) no snapshot %', v_divergentes, v_snap;
    END IF;
    RAISE NOTICE 'Engajamento: acumulada = fato para todos os usuários em % ✅', v_snap;
END $$;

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
    WHERE r.dag_name LIKE 'varejo\_%'
      AND ti.status = 'SUCCESS'
      AND ti.rows_processed IS NULL
      AND ti.call_fn NOT IN ('conduit.trigger_dag', 'dag_engine.proc_noop', 'dag_engine.proc_contract_gate')
      AND ti.call_fn !~ '\.proc_(validar|reconciliar)_';
    IF v_sem_volume IS NOT NULL THEN
        RAISE EXCEPTION 'Tasks sem volume reportado (conduit.report_rows): %', v_sem_volume;
    END IF;
    RAISE NOTICE 'Varejo: todas as tasks de escrita reportam volume ✅';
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
    FROM conduit.contract_results WHERE dag_name LIKE 'varejo\_%';
    IF v_n = 0 THEN
        RAISE EXCEPTION 'Nenhum resultado de data contract nos DAGs de varejo';
    END IF;
    IF v_falhas IS NOT NULL THEN
        RAISE EXCEPTION 'Data contracts com violação: %', v_falhas;
    END IF;
    RAISE NOTICE 'Varejo: % checagens de data contracts, todas PASS ✅', v_n;
END $$;
