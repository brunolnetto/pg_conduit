-- ==============================================================================
-- Exemplo tabelas_ponte (Aula 07) — procedures.sql
-- ==============================================================================
-- Duas formas de alocar o valor de uma fato multi-valorada, derivadas do mesmo raw:
--   A. Relacional (Kimball): fato ↔ bridge (com pesos) ↔ dimensão
--   B. Big Data (array metrics): diagnósticos e pesos aninhados na própria fato
--
--   alocar_valor_bridge      → ponte.proc_alocar_valor_bridge(date)
--   derivar_fato_array       → ponte.proc_derivar_fato_array(date)
--   alocar_valor_array       → ponte.proc_alocar_valor_array(date)
--   reconciliar_alocacao     → ponte.proc_reconciliar_alocacao(date)
-- ==============================================================================

-- Fato no formato Big Data: arrays de CIDs e pesos (derivada, não inserida à mão)
CREATE TABLE IF NOT EXISTS ponte.fato_consulta_bigdata (
    consulta_id      INTEGER PRIMARY KEY,
    data_consulta    DATE,
    valor_consulta   DECIMAL(10, 2),
    diagnosticos_cid TEXT[],     -- Array de códigos na própria Fato
    pesos_relevancia DECIMAL[]   -- Array de pesos equivalentes
);

CREATE TABLE IF NOT EXISTS ponte.alocacao_bridge (
    data_consulta DATE,
    codigo_cid    VARCHAR(10),
    descricao     VARCHAR(200),
    valor_alocado DECIMAL(12, 4),
    PRIMARY KEY (data_consulta, codigo_cid)
);

CREATE TABLE IF NOT EXISTS ponte.alocacao_array (
    data_consulta DATE,
    codigo_cid    VARCHAR(10),
    valor_alocado DECIMAL(12, 4),
    PRIMARY KEY (data_consulta, codigo_cid)
);

-- A. Query correta da aula, com peso (sem ele o valor por diagnóstico inflaria)
CREATE OR REPLACE PROCEDURE ponte.proc_alocar_valor_bridge(p_data DATE)
LANGUAGE plpgsql AS $$
BEGIN
    DELETE FROM ponte.alocacao_bridge WHERE data_consulta = p_data;

    INSERT INTO ponte.alocacao_bridge (data_consulta, codigo_cid, descricao, valor_alocado)
    SELECT
        f.data_consulta,
        d.codigo_cid,
        d.descricao,
        SUM(f.valor_consulta * b.peso_alocacao)
    FROM ponte.fato_consulta f
    JOIN ponte.bridge_grupo_diagnostico b ON f.grupo_diagnostico_key = b.grupo_diagnostico_key
    JOIN ponte.dim_diagnostico d ON b.diagnostico_id = d.diagnostico_id
    WHERE f.data_consulta = p_data
    GROUP BY f.data_consulta, d.codigo_cid, d.descricao;
END;
$$;

-- B.1 Desnormaliza a bridge para dentro da fato (arrays alinhados por posição)
CREATE OR REPLACE PROCEDURE ponte.proc_derivar_fato_array(p_data DATE)
LANGUAGE plpgsql AS $$
BEGIN
    DELETE FROM ponte.fato_consulta_bigdata WHERE data_consulta = p_data;

    INSERT INTO ponte.fato_consulta_bigdata
        (consulta_id, data_consulta, valor_consulta, diagnosticos_cid, pesos_relevancia)
    SELECT
        f.consulta_id,
        f.data_consulta,
        f.valor_consulta,
        ARRAY_AGG(d.codigo_cid::TEXT ORDER BY d.codigo_cid),
        ARRAY_AGG(b.peso_alocacao    ORDER BY d.codigo_cid)
    FROM ponte.fato_consulta f
    JOIN ponte.bridge_grupo_diagnostico b ON f.grupo_diagnostico_key = b.grupo_diagnostico_key
    JOIN ponte.dim_diagnostico d ON b.diagnostico_id = d.diagnostico_id
    WHERE f.data_consulta = p_data
    GROUP BY f.consulta_id, f.data_consulta, f.valor_consulta;
END;
$$;

-- B.2 Query Big Data da aula (EXPLODE/UNNEST, sem JOIN com bridge/dimensão)
CREATE OR REPLACE PROCEDURE ponte.proc_alocar_valor_array(p_data DATE)
LANGUAGE plpgsql AS $$
BEGIN
    DELETE FROM ponte.alocacao_array WHERE data_consulta = p_data;

    INSERT INTO ponte.alocacao_array (data_consulta, codigo_cid, valor_alocado)
    SELECT
        f.data_consulta,
        t.cid_diagnostico,
        SUM(f.valor_consulta * t.peso)
    FROM ponte.fato_consulta_bigdata f,
         UNNEST(f.diagnosticos_cid, f.pesos_relevancia) AS t(cid_diagnostico, peso)
    WHERE f.data_consulta = p_data
    GROUP BY f.data_consulta, t.cid_diagnostico;
END;
$$;

-- Data quality: as duas abordagens devem concordar e não inflar o total da fato
CREATE OR REPLACE PROCEDURE ponte.proc_reconciliar_alocacao(p_data DATE)
LANGUAGE plpgsql AS $$
DECLARE
    v_divergentes INT;
    v_total_fato  DECIMAL;
    v_total_bridge DECIMAL;
BEGIN
    SELECT COUNT(*) INTO v_divergentes
    FROM (SELECT codigo_cid, valor_alocado FROM ponte.alocacao_bridge WHERE data_consulta = p_data) b
    FULL JOIN (SELECT codigo_cid, valor_alocado FROM ponte.alocacao_array WHERE data_consulta = p_data) a
        USING (codigo_cid)
    WHERE b.valor_alocado IS DISTINCT FROM a.valor_alocado;

    SELECT COALESCE(SUM(valor_consulta), 0) INTO v_total_fato
    FROM ponte.fato_consulta WHERE data_consulta = p_data;
    SELECT COALESCE(SUM(valor_alocado), 0) INTO v_total_bridge
    FROM ponte.alocacao_bridge WHERE data_consulta = p_data;

    IF v_divergentes > 0 THEN
        RAISE EXCEPTION 'Bridge e array divergem em % CID(s) em %', v_divergentes, p_data;
    END IF;
    IF v_total_bridge <> v_total_fato THEN
        RAISE EXCEPTION 'Alocação inflou/perdeu valor em %: fato=% alocado=%', p_data, v_total_fato, v_total_bridge;
    END IF;
END;
$$;
