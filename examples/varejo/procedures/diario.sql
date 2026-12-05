-- ==============================================================================
-- Domínio varejo — procedures/diario.sql (DAG varejo_diario, orquestrador)
-- ==============================================================================
--   reconciliar_clientes_ativos → varejo.proc_reconciliar_clientes_ativos(date)
--
-- Requer: procedures/vendas.sql e procedures/engajamento.sql.
-- ==============================================================================

-- ==============================================================================
-- QUALIDADE ENTRE DAGs (task final do orquestrador varejo_diario)
-- ==============================================================================
-- A fato de vendas (DAG varejo_vendas, SK resolvida point-in-time na SCD2) e a fato
-- de atividade (DAG varejo_engajamento, derivada direto do raw) precisam enxergar os
-- mesmos clientes ativos no dia: divergência = venda perdida no point-in-time.
CREATE OR REPLACE PROCEDURE varejo.proc_reconciliar_clientes_ativos(p_data DATE)
LANGUAGE plpgsql AS $$
DECLARE
    v_dw          INT;
    v_engajamento INT;
BEGIN
    SELECT COUNT(DISTINCT c.cliente_id) INTO v_dw
    FROM varejo.fato_vendas f
    JOIN varejo.dim_cliente_type2 c ON c.cliente_sk = f.cliente_sk
    WHERE f.data_venda = p_data;

    SELECT COUNT(*) INTO v_engajamento
    FROM engajamento.usuarios_atividade_fato
    WHERE data_evento = p_data;

    IF v_dw <> v_engajamento THEN
        RAISE EXCEPTION 'Clientes ativos em %: fato_vendas=% × engajamento=%', p_data, v_dw, v_engajamento;
    END IF;
END;
$$;
