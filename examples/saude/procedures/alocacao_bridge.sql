-- ==============================================================================
-- Domínio saúde — procedures/alocacao_bridge.sql (DAG saude_alocacao_bridge)
-- ==============================================================================
-- A. Relacional (Kimball): fato ↔ bridge (com pesos) ↔ dimensão.
--
--   validar_pesos_bridge     → saude.proc_validar_pesos_bridge(date)
--   alocar_valor_bridge      → saude.proc_alocar_valor_bridge(date)
--
-- Requer: setup.sql.
-- ==============================================================================

CREATE TABLE IF NOT EXISTS saude.alocacao_bridge (
    data_consulta DATE,
    codigo_cid    VARCHAR(10),
    descricao     VARCHAR(200),
    valor_alocado DECIMAL(12, 4),
    PRIMARY KEY (data_consulta, codigo_cid)
);
-- A.1 Qualidade do raw: os pesos de cada grupo usado no dia somam 1. Com pesos
-- errados a alocação infla (ou perde) valor — melhor falhar antes de alocar.
CREATE OR REPLACE PROCEDURE saude.proc_validar_pesos_bridge(p_data DATE)
LANGUAGE plpgsql AS $$
DECLARE
    v_grupos TEXT;
BEGIN
    SELECT string_agg(format('%s (soma %s)', b.grupo_diagnostico_key, b.soma), ', ') INTO v_grupos
    FROM (
        SELECT grupo_diagnostico_key, SUM(peso_alocacao) AS soma
        FROM saude.bridge_grupo_diagnostico
        WHERE grupo_diagnostico_key IN (SELECT grupo_diagnostico_key FROM saude.fato_consulta
                                        WHERE data_consulta = p_data)
        GROUP BY grupo_diagnostico_key
    ) b
    WHERE b.soma <> 1;
    IF v_grupos IS NOT NULL THEN
        RAISE EXCEPTION 'Pesos da bridge não somam 1 em %: grupo(s) %', p_data, v_grupos;
    END IF;
END;
$$;

-- A.2 Alocação com peso (sem ele o valor por diagnóstico inflaria)
CREATE OR REPLACE PROCEDURE saude.proc_alocar_valor_bridge(p_data DATE)
LANGUAGE plpgsql AS $$
DECLARE
    v_n BIGINT;
BEGIN
    DELETE FROM saude.alocacao_bridge WHERE data_consulta = p_data;

    INSERT INTO saude.alocacao_bridge (data_consulta, codigo_cid, descricao, valor_alocado)
    SELECT
        f.data_consulta,
        d.codigo_cid,
        d.descricao,
        SUM(f.valor_consulta * b.peso_alocacao)
    FROM saude.fato_consulta f
    JOIN saude.bridge_grupo_diagnostico b ON f.grupo_diagnostico_key = b.grupo_diagnostico_key
    JOIN saude.dim_diagnostico d ON b.diagnostico_id = d.diagnostico_id
    WHERE f.data_consulta = p_data
    GROUP BY f.data_consulta, d.codigo_cid, d.descricao;
    GET DIAGNOSTICS v_n = ROW_COUNT;
    PERFORM conduit.report_rows(v_n);
END;
$$;
