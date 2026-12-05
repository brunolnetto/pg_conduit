-- ==============================================================================
-- Domínio varejo — procedures/vendas.sql (DAG varejo_vendas)
-- ==============================================================================
-- Fato de vendas, acumuladas, arrays mensais, OBT diária e marts de retenção.
--
--   ingestao_fato_vendas   → varejo.proc_ingestao_fato_vendas(date)
--   acumular_atividade     → varejo.proc_acumular_atividade(date)
--   acumular_vendas_mes    → varejo.proc_acumular_vendas_mensal(date)
--   ingestao_gold_diaria   → varejo.proc_ingestao_gold_diaria(date)
--
-- Requer: procedures/dimensoes.sql (SK point-in-time na dim_cliente_type2).
-- ==============================================================================

-- ==============================================================================
-- TABELA FATO: PROCEDURE IDEMPOTENTE DE INGESTÃO
-- ==============================================================================
-- Padrão clássico para fatos de evento (vendas, cliques, transações):
-- Cada dia é uma "partição lógica". Reprocessar = deletar o dia e reinserir.
-- A Fato resolve as Surrogate Keys no momento da ingestão (Point-In-Time).

DROP TABLE IF EXISTS varejo.fato_vendas;
CREATE TABLE varejo.fato_vendas (
    venda_id SERIAL PRIMARY KEY,
    data_venda DATE NOT NULL,
    produto_id VARCHAR(20),     -- NK do Produto (SCD3 usa NK como PK)
    cliente_sk INTEGER,         -- SK do Cliente (SCD2 gera Surrogate Keys)
    quantidade INTEGER NOT NULL,
    valor_total DECIMAL(10, 2) NOT NULL
);

CREATE OR REPLACE PROCEDURE varejo.proc_ingestao_fato_vendas(p_data_processamento DATE)
LANGUAGE plpgsql
AS $$
DECLARE
    v_linhas BIGINT;
BEGIN
    -- 1. Idempotência: Limpa a janela do dia
    DELETE FROM varejo.fato_vendas WHERE data_venda = p_data_processamento;

    -- 2. Insere os fatos do dia resolvendo a SK da Dimensão SCD2 via Point-In-Time
    INSERT INTO varejo.fato_vendas (data_venda, produto_id, cliente_sk, quantidade, valor_total)
    SELECT 
        src.data_venda,
        src.produto_id,            -- NK direta (SCD3 não gera SK)
        c.cliente_sk,              -- Surrogate Key resolvida via Point-In-Time!
        src.quantidade,
        src.valor_total
    FROM varejo.origem_venda src
    JOIN varejo.dim_cliente_type2 c
        ON c.cliente_id = src.cliente_id
       AND c.data_inicio <= src.data_venda
       AND (c.data_fim >= src.data_venda OR c.data_fim IS NULL)
    WHERE src.data_venda = p_data_processamento;

    -- 3. Volume do dia para a telemetria do motor (rows_processed, anomalia de volume)
    GET DIAGNOSTICS v_linhas = ROW_COUNT;
    PERFORM conduit.report_rows(v_linhas);
END;
$$;

-- ==============================================================================
-- FATO ACUMULADA (Cumulative Table - Yesterday + Today Pattern)
-- ==============================================================================
-- Comprime N linhas de evento em 1 array por cliente/snapshot.
-- Encapsulamos o pipeline Yesterday+Today numa Procedure parametrizada.

-- ==============================================================================
-- DATINT UTILITIES: Funções para Manipulação do Bitmap de 32 dias O(1)
-- ==============================================================================
CREATE OR REPLACE FUNCTION varejo.shift_activity_bitmap(current_bitmap BIGINT, is_active BOOLEAN)
RETURNS BIGINT LANGUAGE sql IMMUTABLE AS $$
    -- Desloca toda a máscara 1 bit para a direita usando Shift Bitwise genuíno ( >> 1)
    -- E acende o 31º bit (mais significativo) se houve atividade hoje.
    SELECT (COALESCE(current_bitmap, 0::BIGINT) >> 1) | CASE WHEN is_active THEN (1::BIGINT << 31) ELSE 0::BIGINT END;
$$;

CREATE OR REPLACE FUNCTION varejo.is_active_on_day(activity_bitmap_32d BIGINT, days_ago INT)
RETURNS BOOLEAN LANGUAGE sql IMMUTABLE AS $$
    -- days_ago: 0 = hoje (D0), 1 = ontem (D1), 7 = semana passada (D7)
    -- O bit mais recente fica na posição 31, recuando para a direita com o tempo.
    SELECT (activity_bitmap_32d & (1::BIGINT << (31 - days_ago))) > 0;
$$;

DROP TABLE IF EXISTS varejo.fct_atividade_acum CASCADE;
CREATE TABLE varejo.fct_atividade_acum (
    cliente_id        INTEGER  NOT NULL,
    data_snapshot     DATE     NOT NULL,
    datas_atividade   DATE[]   NOT NULL DEFAULT '{}',
    activity_bitmap_32d BIGINT NOT NULL DEFAULT 0,
    activity_bitmap_32m BIGINT NOT NULL DEFAULT 0,
    total_dias_ativos INTEGER  GENERATED ALWAYS AS (CARDINALITY(datas_atividade)) STORED,
    PRIMARY KEY (cliente_id, data_snapshot)
);

-- Ontem = data agendada anterior (conduit.prev_run_date): o dia anterior num schedule
-- diário; fora de uma run, p_data_hoje - 1. Pronta para chunking hash
-- (tour/05_chunking.sql): conduit.in_chunk(cliente_id) deixa passar só os clientes do
-- chunk corrente, e é true quando a task não é particionada.
DROP PROCEDURE IF EXISTS varejo.proc_acumular_atividade(DATE, DATE);
DROP PROCEDURE IF EXISTS varejo.proc_acumular_atividade(DATE, DATE, TEXT);
DROP PROCEDURE IF EXISTS varejo.proc_acumular_atividade(DATE, TEXT);
CREATE OR REPLACE PROCEDURE varejo.proc_acumular_atividade(p_data_hoje DATE)
LANGUAGE plpgsql
AS $$
DECLARE
    v_data_ontem DATE := conduit.prev_run_date(p_data_hoje);
    v_n          BIGINT;
BEGIN
    WITH yesterday AS (
        SELECT cliente_id, datas_atividade, activity_bitmap_32d, activity_bitmap_32m
        FROM varejo.fct_atividade_acum
        WHERE data_snapshot = v_data_ontem
          AND conduit.in_chunk(cliente_id)
    ),
    today AS (
        SELECT DISTINCT c.cliente_id, f.data_venda AS data_evento
        FROM varejo.fato_vendas f
        JOIN varejo.dim_cliente_type2 c ON c.cliente_sk = f.cliente_sk
        WHERE f.data_venda = p_data_hoje
          AND conduit.in_chunk(c.cliente_id)
    ),
    merged AS (
        SELECT
            COALESCE(y.cliente_id, t.cliente_id) AS cliente_id,
            p_data_hoje                          AS data_snapshot,
            CASE
                WHEN t.cliente_id IS NOT NULL
                THEN array_append(COALESCE(y.datas_atividade, ARRAY[]::DATE[]), t.data_evento)
                ELSE COALESCE(y.datas_atividade, ARRAY[]::DATE[])
            END AS datas_atividade,
            varejo.shift_activity_bitmap(y.activity_bitmap_32d, t.cliente_id IS NOT NULL) AS activity_bitmap_32d,
            (CASE WHEN EXTRACT(month FROM p_data_hoje) != EXTRACT(month FROM v_data_ontem)
                  THEN COALESCE(y.activity_bitmap_32m, 0::BIGINT) >> 1
                  ELSE COALESCE(y.activity_bitmap_32m, 0::BIGINT)
             END) | CASE WHEN t.cliente_id IS NOT NULL THEN (1::BIGINT << 31) ELSE 0::BIGINT END AS activity_bitmap_32m
        FROM yesterday y
        FULL OUTER JOIN today t ON y.cliente_id = t.cliente_id
    )
    INSERT INTO varejo.fct_atividade_acum
        (cliente_id, data_snapshot, datas_atividade, activity_bitmap_32d, activity_bitmap_32m)
    SELECT cliente_id, data_snapshot, datas_atividade, activity_bitmap_32d, activity_bitmap_32m
    FROM merged
    ON CONFLICT (cliente_id, data_snapshot) DO UPDATE SET
        datas_atividade     = EXCLUDED.datas_atividade,
        activity_bitmap_32d = EXCLUDED.activity_bitmap_32d,
        activity_bitmap_32m = EXCLUDED.activity_bitmap_32m;
    GET DIAGNOSTICS v_n = ROW_COUNT;
    PERFORM conduit.report_rows(v_n);
END;
$$;

-- ==============================================================================
-- POSITIONAL ARRAY METRICS & BITWISE RETENTION (DATINT)
-- ==============================================================================
-- 1. Positional Array Form (Monthly Array Metrics)
-- Arrays index-aligned to the day of the month for fast aggregation:

DROP TABLE IF EXISTS varejo.fct_vendas_mensal_array;
CREATE TABLE varejo.fct_vendas_mensal_array (
    cliente_id INTEGER,
    mes_referencia DATE,
    valores_diarios DECIMAL(10,2)[],
    valor_acumulado_mes DECIMAL(10,2) NOT NULL DEFAULT 0.00,
    atividade_bitmap BIGINT NOT NULL DEFAULT 0,
    PRIMARY KEY (cliente_id, mes_referencia)
);

-- Procedure to populate the monthly array (Daily execution)
CREATE OR REPLACE PROCEDURE varejo.proc_acumular_vendas_mensal(p_data_hoje DATE)
LANGUAGE plpgsql
AS $$
DECLARE
    v_n BIGINT;
    v_primeiro_dia DATE;
    v_dia_do_mes INTEGER;
BEGIN
    v_primeiro_dia := DATE_TRUNC('month', p_data_hoje)::DATE;
    v_dia_do_mes := CAST(EXTRACT(DAY FROM p_data_hoje) AS INTEGER);

    WITH today AS (
        -- Aggregates sales for the specific day
        SELECT c.cliente_id, SUM(f.valor_total) as valor_dia
        FROM varejo.fato_vendas f
        JOIN varejo.dim_cliente_type2 c ON c.cliente_sk = f.cliente_sk
        WHERE f.data_venda = p_data_hoje
        GROUP BY c.cliente_id
    )
    INSERT INTO varejo.fct_vendas_mensal_array (cliente_id, mes_referencia, valores_diarios, valor_acumulado_mes, atividade_bitmap)
    SELECT
        t.cliente_id,
        v_primeiro_dia,
        -- Inicializa o array com zeros até o dia atual
        array_fill(0.00::DECIMAL(10,2), ARRAY[v_dia_do_mes-1]) || ARRAY[COALESCE(t.valor_dia, 0.00)],
        COALESCE(t.valor_dia, 0.00),
        -- Monthly Bitmap: Bit 31 = Dia 1, Bit 30 = Dia 2... (Visualização Esquerda -> Direita)
        (1::BIGINT << (31 - (v_dia_do_mes - 1)))
    FROM today t
    ON CONFLICT (cliente_id, mes_referencia) DO UPDATE SET
        -- Garante preenchimento com 0.00 em vez de NULL ao estender o array para novos dias
        valores_diarios = CASE 
            WHEN array_length(fct_vendas_mensal_array.valores_diarios, 1) < v_dia_do_mes 
            THEN fct_vendas_mensal_array.valores_diarios 
                 || array_fill(0.00::DECIMAL(10,2), ARRAY[v_dia_do_mes - 1 - COALESCE(array_length(fct_vendas_mensal_array.valores_diarios, 1), 0)])
                 || ARRAY[EXCLUDED.valores_diarios[v_dia_do_mes]]
            ELSE 
                fct_vendas_mensal_array.valores_diarios[1 : v_dia_do_mes-1] 
                || EXCLUDED.valores_diarios[v_dia_do_mes] 
                || COALESCE(fct_vendas_mensal_array.valores_diarios[v_dia_do_mes+1 : 31], '{}'::DECIMAL(10,2)[])
        END,
        -- Atualiza acumulado de forma idempotente
        valor_acumulado_mes = fct_vendas_mensal_array.valor_acumulado_mes 
                            - COALESCE(fct_vendas_mensal_array.valores_diarios[v_dia_do_mes], 0.00) 
                            + EXCLUDED.valores_diarios[v_dia_do_mes],
        -- Bitwise OR para marcar presença no dia sem perder o histórico do mês
        atividade_bitmap = fct_vendas_mensal_array.atividade_bitmap | EXCLUDED.atividade_bitmap;
    GET DIAGNOSTICS v_n = ROW_COUNT;
    PERFORM conduit.report_rows(v_n);
END;
$$;

-- Bitwise History (Datint Pattern for Retention Analysis)
-- Convert date arrays into bitmaps representing rolling 32-day retention
CREATE OR REPLACE VIEW varejo.dataviz_retencao_bitwise AS
SELECT 
    cliente_id,
    data_snapshot,
    datas_atividade,
    activity_bitmap_32d,
    activity_bitmap_32m
FROM varejo.fct_atividade_acum;

-- ==============================================================================
-- CAMADA GOLD: TABELA OBT INCREMENTAL PARA DATAVIZ
-- ==============================================================================
-- Ferramentas de DataViz (Tableau, PowerBI) brilham com "One Big Tables" (OBT).
-- Materializamos métricas diárias de forma idempotente, consumindo os passos
-- anteriores do pipeline como um DAG (fato_vendas + cliente_atividade_acumulada).

DROP TABLE IF EXISTS varejo.fct_metricas_diarias CASCADE;
CREATE TABLE varejo.fct_metricas_diarias (
    data_ref DATE,
    segmento VARCHAR(50),
    daily_active_users INTEGER DEFAULT 0,
    cumulative_active_users INTEGER DEFAULT 0,
    day_revenue DECIMAL(10, 2) DEFAULT 0.00,
    PRIMARY KEY (data_ref, segmento)
);

-- Procedure Incremental da Camada Gold (Dependente da Cumulative Table + Fato)
CREATE OR REPLACE PROCEDURE varejo.proc_ingestao_gold_diaria(p_data_processamento DATE)
LANGUAGE plpgsql
AS $$
DECLARE
    v_n BIGINT;
BEGIN
    DELETE FROM varejo.fct_metricas_diarias WHERE data_ref = p_data_processamento;

    WITH vendas AS (
        SELECT 
            CASE c.properties->>'segmento'
                WHEN 'Ouro' THEN 'premium'
                WHEN 'Prata' THEN 'standard'
                WHEN 'Bronze' THEN 'trial'
                ELSE 'trial'
            END as segmento,
            -- Captura o valor exato do dia no array posicional (Performance O(1) por cliente)
            SUM(v.valores_diarios[EXTRACT(DAY FROM p_data_processamento)]) as day_revenue
        FROM varejo.fct_vendas_mensal_array v
        JOIN varejo.dim_cliente_type2 c ON c.cliente_id = v.cliente_id 
             AND c.data_inicio <= p_data_processamento 
             AND (c.data_fim >= p_data_processamento OR c.data_fim IS NULL)
        WHERE v.mes_referencia = DATE_TRUNC('month', p_data_processamento)::DATE
        GROUP BY 1
    ),
    atividade_acumulada AS (
        -- PERFORMANCE BOOST: Uso do Bitmap em vez de scan no array de datas
        SELECT 
            CASE c.properties->>'segmento'
                WHEN 'Ouro' THEN 'premium'
                WHEN 'Prata' THEN 'standard'
                WHEN 'Bronze' THEN 'trial'
                ELSE 'trial'
            END as segmento,
            -- D0 Check via Bitmap (Bit 31)
            COUNT(*) FILTER (WHERE varejo.is_active_on_day(a.activity_bitmap_32d, 0)) as daily_active_users,
            COUNT(*) as total_active_users_to_date
        FROM varejo.fct_atividade_acum a
        JOIN varejo.dim_cliente_type2 c ON c.cliente_id = a.cliente_id 
             AND c.data_inicio <= p_data_processamento 
             AND (c.data_fim >= p_data_processamento OR c.data_fim IS NULL)
        WHERE a.data_snapshot = p_data_processamento
        GROUP BY 1
    )
    INSERT INTO varejo.fct_metricas_diarias (
        data_ref, segmento, daily_active_users, cumulative_active_users, day_revenue
    )
        SELECT
            p_data_processamento,
            COALESCE(v.segmento, a.segmento),
            COALESCE(a.daily_active_users, 0),
            COALESCE(a.total_active_users_to_date, 0),
            COALESCE(v.day_revenue, 0)
        FROM vendas v
        FULL OUTER JOIN atividade_acumulada a ON v.segmento = a.segmento;
    GET DIAGNOSTICS v_n = ROW_COUNT;
    PERFORM conduit.report_rows(v_n);
END;
$$;

-- View leve sobre a Gold (apenas acumula receita via Window Function)
CREATE OR REPLACE VIEW varejo.mart_metricas_acumuladas AS
SELECT 
    data_ref,
    segmento,
    daily_active_users,
    cumulative_active_users,
    day_revenue,
    SUM(day_revenue) OVER (PARTITION BY segmento ORDER BY data_ref) as cumulative_revenue
FROM varejo.fct_metricas_diarias
ORDER BY data_ref, segmento;

-- View Avançada para Dashboard: Curva de Retenção (J-Curve)
-- Totaliza as métricas de coorte (D1, D3, D7, D14, D30) em O(1) usando a abstração do Bitmap (bitshifts escalares)
CREATE OR REPLACE VIEW varejo.mart_jcurve_retencao AS
SELECT 
    data_snapshot as data_coorte,
    -- Quantos usuários da base estavam ativos hoje (D0)?
    COUNT(cliente_id) FILTER (WHERE varejo.is_active_on_day(activity_bitmap_32d, 0)) as safra_total,
    -- D1: Presente no D0 e no D-1
    COUNT(cliente_id) FILTER (WHERE varejo.is_active_on_day(activity_bitmap_32d, 0) AND varejo.is_active_on_day(activity_bitmap_32d, 1)) as retidos_d1,
    -- D3: Presente no D0 e no D-3
    COUNT(cliente_id) FILTER (WHERE varejo.is_active_on_day(activity_bitmap_32d, 0) AND varejo.is_active_on_day(activity_bitmap_32d, 3)) as retidos_d3,
    -- D7: Presente no D0 e no D-7
    COUNT(cliente_id) FILTER (WHERE varejo.is_active_on_day(activity_bitmap_32d, 0) AND varejo.is_active_on_day(activity_bitmap_32d, 7)) as retidos_d7,
    -- D14: Presente no D0 e no D-14
    COUNT(cliente_id) FILTER (WHERE varejo.is_active_on_day(activity_bitmap_32d, 0) AND varejo.is_active_on_day(activity_bitmap_32d, 14)) as retidos_d14,
    -- D21: Presente no D0 e no D-21
    COUNT(cliente_id) FILTER (WHERE varejo.is_active_on_day(activity_bitmap_32d, 0) AND varejo.is_active_on_day(activity_bitmap_32d, 21)) as retidos_d21,
    -- D28: Presente no D0 e no D-28
    COUNT(cliente_id) FILTER (WHERE varejo.is_active_on_day(activity_bitmap_32d, 0) AND varejo.is_active_on_day(activity_bitmap_32d, 28)) as retidos_d28,
    -- D30: Presente no D0 e no D-30 (limite inferior da nossa janela de 32 bits)
    COUNT(cliente_id) FILTER (WHERE varejo.is_active_on_day(activity_bitmap_32d, 0) AND varejo.is_active_on_day(activity_bitmap_32d, 30)) as retidos_d30
FROM varejo.dataviz_retencao_bitwise
GROUP BY data_snapshot;

-- ==============================================================================
-- ÍNDICES DE HOT-PATH (joins point-in-time e filtros temporais do backfill)
-- ==============================================================================
CREATE INDEX IF NOT EXISTS idx_fato_data ON varejo.fato_vendas(data_venda);
CREATE INDEX IF NOT EXISTS idx_ativ_acum_data ON varejo.fct_atividade_acum(data_snapshot);
CREATE INDEX IF NOT EXISTS idx_vendas_arr_mes ON varejo.fct_vendas_mensal_array(mes_referencia);
CREATE INDEX IF NOT EXISTS idx_snap_diario_data ON varejo.cliente_snapshot_diario(data_snapshot);
-- Hot-path: a fato_vendas filtra origem_venda por data 150k+ linhas sem índice = Seq Scan!
CREATE INDEX IF NOT EXISTS idx_origem_venda_data ON varejo.origem_venda(data_venda);
-- Hot-path: O JOIN Point-In-Time necessita de busca rápida por cliente + janela temporal (SCD2)
CREATE INDEX IF NOT EXISTS idx_dim_cli2_pit ON varejo.dim_cliente_type2(cliente_id, data_inicio, data_fim);
-- Hot-path: Agregações (Steps 6 e 7) buscam cliente_id via cliente_sk na fato_vendas
CREATE INDEX IF NOT EXISTS idx_fato_vendas_sk ON varejo.fato_vendas(cliente_sk);

-- ==============================================================================
-- MARTS FINAIS (retenção D7 via bitwise AND e J-Curve em percentuais)
-- ==============================================================================
CREATE OR REPLACE VIEW varejo.mart_retencao_d7 AS
SELECT 
    data_snapshot,
    COUNT(cliente_id) as dau_total,
    -- O & binário cruza a máscara; se o bit bater, ele retorna > 0
    COUNT(cliente_id) FILTER (
        WHERE varejo.is_active_on_day(activity_bitmap_32d, 0)
          AND varejo.is_active_on_day(activity_bitmap_32d, 7)
    ) as retidos_d7
FROM varejo.dataviz_retencao_bitwise
GROUP BY data_snapshot;

CREATE OR REPLACE VIEW varejo.mart_jcurve_formatado AS
SELECT 
    data_coorte,
    safra_total,
    ROUND(retidos_d1 * 100.0 / NULLIF(safra_total, 0), 2) as d1_pct,
    ROUND(retidos_d3 * 100.0 / NULLIF(safra_total, 0), 2) as d3_pct,
    ROUND(retidos_d7 * 100.0 / NULLIF(safra_total, 0), 2) as d7_pct,
    ROUND(retidos_d14 * 100.0 / NULLIF(safra_total, 0), 2) as d14_pct,
    ROUND(retidos_d21 * 100.0 / NULLIF(safra_total, 0), 2) as d21_pct,
    ROUND(retidos_d28 * 100.0 / NULLIF(safra_total, 0), 2) as d28_pct,
    ROUND(retidos_d30 * 100.0 / NULLIF(safra_total, 0), 2) as d30_pct
FROM varejo.mart_jcurve_retencao;
