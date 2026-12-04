-- ==============================================================================
-- Exemplo atividade_acumulada (Aula 05) — procedures.sql
-- ==============================================================================
-- Fato transacional (Kimball) → Tabela Cumulativa (padrão "Yesterday + Today").
--
--   derivar_usuarios_dim       → atividade.proc_derivar_usuarios_dim()
--   derivar_atividade_fato     → atividade.proc_derivar_atividade_fato(date)
--   acumular_atividade_usuario → atividade.proc_acumular_atividade(date, date)
--   engajamento_por_segmento   → atividade.proc_engajamento_por_segmento(date)
--
-- Todas idempotentes: reprocessar um dia sobrescreve o mesmo resultado.
-- ==============================================================================

-- Dimensão de usuários (SCD1 a partir do raw de clientes)
CREATE TABLE IF NOT EXISTS atividade.usuarios_dim (
    usuario_id INTEGER PRIMARY KEY,
    nome       VARCHAR(100),
    segmento   VARCHAR(50)
);

-- Fato de grão fino: 1 linha por usuário × dia ativo (estrutura do gabarito da aula)
CREATE TABLE IF NOT EXISTS atividade.usuarios_atividade_fato (
    usuario_id  INTEGER,
    data_evento DATE,
    PRIMARY KEY (usuario_id, data_evento)
);

-- Tabela acumulada: comprime N linhas de fato em 1 array por usuário/snapshot
CREATE TABLE IF NOT EXISTS atividade.usuarios_atividade_acumulada (
    usuario_id        INTEGER  NOT NULL,
    data_snapshot     DATE     NOT NULL,
    datas_atividade   DATE[]   NOT NULL DEFAULT '{}',
    total_dias_ativos INTEGER  GENERATED ALWAYS AS (CARDINALITY(datas_atividade)) STORED,
    PRIMARY KEY (usuario_id, data_snapshot)
);

-- Gold: distribuição de engajamento (retention buckets) por segmento e snapshot
CREATE TABLE IF NOT EXISTS atividade.engajamento_diario (
    data_snapshot DATE        NOT NULL,
    segmento      VARCHAR(50) NOT NULL,
    bucket        TEXT        NOT NULL,
    usuarios      INTEGER     NOT NULL,
    PRIMARY KEY (data_snapshot, segmento, bucket)
);

CREATE OR REPLACE PROCEDURE atividade.proc_derivar_usuarios_dim()
LANGUAGE plpgsql AS $$
BEGIN
    INSERT INTO atividade.usuarios_dim AS tgt (usuario_id, nome, segmento)
    SELECT src.cliente_id, src.nome, src.segmento
    FROM varejo.origem_cliente src
    ON CONFLICT (usuario_id) DO UPDATE
        SET nome = EXCLUDED.nome, segmento = EXCLUDED.segmento
        WHERE ROW(tgt.nome, tgt.segmento) IS DISTINCT FROM ROW(EXCLUDED.nome, EXCLUDED.segmento);
END;
$$;

-- APPEND incremental da fato: só o dia processado (delete + insert = idempotente)
CREATE OR REPLACE PROCEDURE atividade.proc_derivar_atividade_fato(p_data DATE)
LANGUAGE plpgsql AS $$
BEGIN
    DELETE FROM atividade.usuarios_atividade_fato WHERE data_evento = p_data;

    INSERT INTO atividade.usuarios_atividade_fato (usuario_id, data_evento)
    SELECT DISTINCT v.cliente_id, v.data_venda
    FROM varejo.origem_venda v
    WHERE v.data_venda = p_data;
END;
$$;

-- UPSERT "Yesterday + Today" (lógica da aula, parametrizada pelo motor)
CREATE OR REPLACE PROCEDURE atividade.proc_acumular_atividade(p_data_ontem DATE, p_data_hoje DATE)
LANGUAGE plpgsql AS $$
BEGIN
    WITH yesterday AS (
        -- Estado comprimido do dia anterior (leitura de 1 linha por usuário)
        SELECT usuario_id, datas_atividade
        FROM atividade.usuarios_atividade_acumulada
        WHERE data_snapshot = p_data_ontem
    ),
    today AS (
        -- Delta: apenas eventos novos do dia corrente (APPEND da fato)
        SELECT usuario_id, data_evento
        FROM atividade.usuarios_atividade_fato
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
    INSERT INTO atividade.usuarios_atividade_acumulada (usuario_id, data_snapshot, datas_atividade)
    SELECT usuario_id, data_snapshot, datas_atividade
    FROM merged
    ON CONFLICT (usuario_id, data_snapshot) DO UPDATE
        SET datas_atividade = EXCLUDED.datas_atividade;
END;
$$;

-- Query V3 da aula materializada como camada Gold (O(1) sobre a acumulada)
CREATE OR REPLACE PROCEDURE atividade.proc_engajamento_por_segmento(p_data DATE)
LANGUAGE plpgsql AS $$
BEGIN
    DELETE FROM atividade.engajamento_diario WHERE data_snapshot = p_data;

    INSERT INTO atividade.engajamento_diario (data_snapshot, segmento, bucket, usuarios)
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
    FROM atividade.usuarios_atividade_acumulada a
    JOIN atividade.usuarios_dim d ON d.usuario_id = a.usuario_id
    WHERE a.data_snapshot = p_data
    GROUP BY 1, 2, 3;
END;
$$;
