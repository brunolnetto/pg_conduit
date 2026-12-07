-- ==============================================================================
-- Domínio saúde — procedures/alocacao_array.sql (DAG saude_alocacao_array)
-- ==============================================================================
-- B. Big Data (array metrics): diagnósticos e pesos aninhados na própria fato.
--
--   derivar_fato_array       → saude.proc_derivar_fato_array(date)
--   alocar_valor_array       → saude.proc_alocar_valor_array(date)
--
-- Requer: setup.sql.
-- ==============================================================================

-- Fato no formato Big Data: arrays de CIDs e pesos (derivada, não inserida à mão)
CREATE TABLE IF NOT EXISTS saude.fato_consulta_bigdata (
    consulta_id      INTEGER PRIMARY KEY,
    data_consulta    DATE,
    valor_consulta   DECIMAL(10, 2),
    diagnosticos_cid TEXT[],     -- Array de códigos na própria Fato
    pesos_relevancia DECIMAL[]   -- Array de pesos equivalentes
);
CREATE TABLE IF NOT EXISTS saude.alocacao_array (
    data_consulta DATE,
    codigo_cid    VARCHAR(10),
    valor_alocado DECIMAL(12, 4),
    PRIMARY KEY (data_consulta, codigo_cid)
);
-- B.1 Desnormaliza a bridge para dentro da fato (arrays alinhados por posição)
CREATE OR REPLACE PROCEDURE saude.proc_derivar_fato_array(p_data DATE)
LANGUAGE plpgsql AS $$
DECLARE
    v_n BIGINT;
BEGIN
    -- conduit.in_chunk(consulta_id): com chunk_config hash, cada chunk apaga e grava só
    -- as suas consultas (linhas disjuntas); sem chunking é sempre verdadeiro
    DELETE FROM saude.fato_consulta_bigdata WHERE data_consulta = p_data AND conduit.in_chunk(consulta_id);

    INSERT INTO saude.fato_consulta_bigdata
        (consulta_id, data_consulta, valor_consulta, diagnosticos_cid, pesos_relevancia)
    SELECT
        f.consulta_id,
        f.data_consulta,
        f.valor_consulta,
        ARRAY_AGG(d.codigo_cid::TEXT ORDER BY d.codigo_cid),
        ARRAY_AGG(b.peso_alocacao    ORDER BY d.codigo_cid)
    FROM saude.fato_consulta f
    JOIN saude.bridge_grupo_diagnostico b ON f.grupo_diagnostico_key = b.grupo_diagnostico_key
    JOIN saude.dim_diagnostico d ON b.diagnostico_id = d.diagnostico_id
    WHERE f.data_consulta = p_data AND conduit.in_chunk(f.consulta_id)
    GROUP BY f.consulta_id, f.data_consulta, f.valor_consulta;
    GET DIAGNOSTICS v_n = ROW_COUNT;
    PERFORM conduit.report_rows(v_n);
END;
$$;

-- B.2 Alocação no estilo Big Data (EXPLODE/UNNEST, sem JOIN com bridge/dimensão)
CREATE OR REPLACE PROCEDURE saude.proc_alocar_valor_array(p_data DATE)
LANGUAGE plpgsql AS $$
DECLARE
    v_n BIGINT;
BEGIN
    DELETE FROM saude.alocacao_array WHERE data_consulta = p_data;

    INSERT INTO saude.alocacao_array (data_consulta, codigo_cid, valor_alocado)
    SELECT
        f.data_consulta,
        t.cid_diagnostico,
        SUM(f.valor_consulta * t.peso)
    FROM saude.fato_consulta_bigdata f,
         UNNEST(f.diagnosticos_cid, f.pesos_relevancia) AS t(cid_diagnostico, peso)
    WHERE f.data_consulta = p_data
    GROUP BY f.data_consulta, t.cid_diagnostico;
    GET DIAGNOSTICS v_n = ROW_COUNT;
    PERFORM conduit.report_rows(v_n);
END;
$$;
