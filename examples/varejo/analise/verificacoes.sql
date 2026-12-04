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
    CALL varejo.proc_reconciliar_scd2('2024-05-04');
    CALL varejo.proc_reconciliar_scd2('2024-05-05');

    BEGIN
        UPDATE varejo.dim_cliente_type2 SET properties = properties || '{"estado": "XX"}'
        WHERE cliente_id = 101 AND ativo;
        CALL varejo.proc_reconciliar_scd2('2024-07-04');
        RAISE EXCEPTION 'reconciliar_scd2 não detectou a dim alterada';
    EXCEPTION WHEN raise_exception THEN
        v_erro := SQLERRM;
    END;
    IF v_erro NOT LIKE 'SCD2 divergente em 2024-07-04: 1 versão(ões) só na dim, 1 só na reconstrução%' THEN
        RAISE EXCEPTION 'reconciliar_scd2: erro inesperado: %', v_erro;
    END IF;
    RAISE NOTICE 'SCD2: dim = reconstrução nos dias 04 e 05/05; divergência detectada ✅ (%)', v_erro;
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
