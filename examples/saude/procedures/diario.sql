-- ==============================================================================
-- Domínio saúde — procedures/diario.sql (DAG saude_diario, orquestrador)
-- ==============================================================================
--   reconciliar_alocacao     → saude.proc_reconciliar_alocacao(date)
--
-- Requer: procedures/alocacao_bridge.sql e procedures/alocacao_array.sql.
-- ==============================================================================

-- Data quality entre DAGs: as duas abordagens devem concordar e não inflar o total da fato
CREATE OR REPLACE PROCEDURE saude.proc_reconciliar_alocacao(p_data DATE)
LANGUAGE plpgsql AS $$
DECLARE
    v_divergentes INT;
    v_total_fato  DECIMAL;
    v_total_bridge DECIMAL;
BEGIN
    SELECT COUNT(*) INTO v_divergentes
    FROM (SELECT codigo_cid, valor_alocado FROM saude.alocacao_bridge WHERE data_consulta = p_data) b
    FULL JOIN (SELECT codigo_cid, valor_alocado FROM saude.alocacao_array WHERE data_consulta = p_data) a
        USING (codigo_cid)
    WHERE b.valor_alocado IS DISTINCT FROM a.valor_alocado;

    SELECT COALESCE(SUM(valor_consulta), 0) INTO v_total_fato
    FROM saude.fato_consulta WHERE data_consulta = p_data;
    SELECT COALESCE(SUM(valor_alocado), 0) INTO v_total_bridge
    FROM saude.alocacao_bridge WHERE data_consulta = p_data;

    IF v_divergentes > 0 THEN
        RAISE EXCEPTION 'Bridge e array divergem em % CID(s) em %', v_divergentes, p_data;
    END IF;
    IF v_total_bridge <> v_total_fato THEN
        RAISE EXCEPTION 'Alocação inflou/perdeu valor em %: fato=% alocado=%', p_data, v_total_fato, v_total_bridge;
    END IF;
END;
$$;
