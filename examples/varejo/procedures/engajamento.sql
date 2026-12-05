-- ==============================================================================
-- Domínio varejo — procedures/engajamento.sql (DAG varejo_engajamento)
-- ==============================================================================
-- Fato transacional (Kimball) → Tabela Cumulativa (padrão "Yesterday + Today").
-- Usuário = cliente do varejo; atividade = dia com compra. Tudo é derivado do raw
-- (origem_cliente, origem_venda): nenhuma tabela de usuários é carregada à parte.
--
--   derivar_usuarios_dim       → engajamento.proc_derivar_usuarios_dim()
--   derivar_atividade_fato     → engajamento.proc_derivar_atividade_fato(date)
--   acumular_atividade_usuario → engajamento.proc_acumular_atividade(date)
--   engajamento_por_segmento   → engajamento.proc_engajamento_por_segmento(date)
--
-- Todas idempotentes: reprocessar um dia sobrescreve o mesmo resultado.
-- Requer: setup.sql (raw do varejo).
-- ==============================================================================

DROP SCHEMA IF EXISTS engajamento CASCADE;
CREATE SCHEMA engajamento;

-- Dimensão de usuários (SCD1 a partir do raw de clientes)
CREATE TABLE IF NOT EXISTS engajamento.usuarios_dim (
    usuario_id INTEGER PRIMARY KEY,
    nome       VARCHAR(100),
    segmento   VARCHAR(50)
);

-- Fato de grão fino: 1 linha por usuário × dia ativo
CREATE TABLE IF NOT EXISTS engajamento.usuarios_atividade_fato (
    usuario_id  INTEGER,
    data_evento DATE,
    PRIMARY KEY (usuario_id, data_evento)
);

-- Tabela acumulada: comprime N linhas de fato em 1 array por usuário/snapshot
CREATE TABLE IF NOT EXISTS engajamento.usuarios_atividade_acumulada (
    usuario_id        INTEGER  NOT NULL,
    data_snapshot     DATE     NOT NULL,
    datas_atividade   DATE[]   NOT NULL DEFAULT '{}',
    total_dias_ativos INTEGER  GENERATED ALWAYS AS (CARDINALITY(datas_atividade)) STORED,
    PRIMARY KEY (usuario_id, data_snapshot)
);

-- Gold: distribuição de engajamento (retention buckets) por segmento e snapshot
CREATE TABLE IF NOT EXISTS engajamento.engajamento_diario (
    data_snapshot DATE        NOT NULL,
    segmento      VARCHAR(50) NOT NULL,
    bucket        TEXT        NOT NULL,
    usuarios      INTEGER     NOT NULL,
    PRIMARY KEY (data_snapshot, segmento, bucket)
);

CREATE OR REPLACE PROCEDURE engajamento.proc_derivar_usuarios_dim()
LANGUAGE plpgsql AS $$
DECLARE
    v_n BIGINT;
BEGIN
    INSERT INTO engajamento.usuarios_dim AS tgt (usuario_id, nome, segmento)
    SELECT src.cliente_id, src.nome, src.segmento
    FROM varejo.origem_cliente src
    ON CONFLICT (usuario_id) DO UPDATE
        SET nome = EXCLUDED.nome, segmento = EXCLUDED.segmento
        WHERE ROW(tgt.nome, tgt.segmento) IS DISTINCT FROM ROW(EXCLUDED.nome, EXCLUDED.segmento);
    GET DIAGNOSTICS v_n = ROW_COUNT;
    PERFORM conduit.report_rows(v_n);
END;
$$;

-- APPEND incremental da fato: só o dia processado (delete + insert = idempotente)
CREATE OR REPLACE PROCEDURE engajamento.proc_derivar_atividade_fato(p_data DATE)
LANGUAGE plpgsql AS $$
DECLARE
    v_n BIGINT;
BEGIN
    DELETE FROM engajamento.usuarios_atividade_fato WHERE data_evento = p_data;

    INSERT INTO engajamento.usuarios_atividade_fato (usuario_id, data_evento)
    SELECT DISTINCT v.cliente_id, v.data_venda
    FROM varejo.origem_venda v
    WHERE v.data_venda = p_data;
    GET DIAGNOSTICS v_n = ROW_COUNT;
    PERFORM conduit.report_rows(v_n);
END;
$$;

-- UPSERT "Yesterday + Today". Ontem = data agendada anterior (conduit.prev_run_date):
-- o dia anterior num schedule diário; fora de uma run, p_data_hoje - 1.
CREATE OR REPLACE PROCEDURE engajamento.proc_acumular_atividade(p_data_hoje DATE)
LANGUAGE plpgsql AS $$
DECLARE
    v_n BIGINT;
    v_data_ontem DATE := conduit.prev_run_date(p_data_hoje);
BEGIN
    WITH yesterday AS (
        -- Estado comprimido do dia anterior (leitura de 1 linha por usuário)
        SELECT usuario_id, datas_atividade
        FROM engajamento.usuarios_atividade_acumulada
        WHERE data_snapshot = v_data_ontem
    ),
    today AS (
        -- Delta: apenas eventos novos do dia corrente (APPEND da fato)
        SELECT usuario_id, data_evento
        FROM engajamento.usuarios_atividade_fato
        WHERE data_evento = p_data_hoje
    ),
    merged AS (
        SELECT
            COALESCE(y.usuario_id, t.usuario_id)         AS usuario_id,
            p_data_hoje                                  AS data_snapshot,
            COALESCE(y.datas_atividade, ARRAY[]::DATE[])
                || CASE
                     WHEN t.usuario_id IS NOT NULL
                     THEN ARRAY[t.data_evento]
                     ELSE ARRAY[]::DATE[]
                   END                                   AS datas_atividade
        FROM yesterday y
        FULL OUTER JOIN today t ON y.usuario_id = t.usuario_id
    )
    INSERT INTO engajamento.usuarios_atividade_acumulada (usuario_id, data_snapshot, datas_atividade)
    SELECT usuario_id, data_snapshot, datas_atividade
    FROM merged
    ON CONFLICT (usuario_id, data_snapshot) DO UPDATE
        SET datas_atividade = EXCLUDED.datas_atividade;
    GET DIAGNOSTICS v_n = ROW_COUNT;
    PERFORM conduit.report_rows(v_n);
END;
$$;

-- Distribuição de engajamento materializada como camada Gold (O(1) sobre a acumulada)
CREATE OR REPLACE PROCEDURE engajamento.proc_engajamento_por_segmento(p_data DATE)
LANGUAGE plpgsql AS $$
DECLARE
    v_n BIGINT;
BEGIN
    DELETE FROM engajamento.engajamento_diario WHERE data_snapshot = p_data;

    INSERT INTO engajamento.engajamento_diario (data_snapshot, segmento, bucket, usuarios)
    SELECT
        p_data,
        d.segmento,
        CASE
            WHEN a.total_dias_ativos >= 25 THEN 'Power User (25+d)'
            WHEN a.total_dias_ativos >= 14 THEN 'Regular (14-24d)'
            WHEN a.total_dias_ativos >= 7  THEN 'Casual (7-13d)'
            WHEN a.total_dias_ativos >= 1  THEN 'Dormant (1-6d)'
            ELSE                                'Inativo'
        END AS bucket,
        COUNT(*)
    FROM engajamento.usuarios_atividade_acumulada a
    JOIN engajamento.usuarios_dim d ON d.usuario_id = a.usuario_id
    WHERE a.data_snapshot = p_data
    GROUP BY 1, 2, 3;
    GET DIAGNOSTICS v_n = ROW_COUNT;
    PERFORM conduit.report_rows(v_n);
END;
$$;
