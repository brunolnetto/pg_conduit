-- ==============================================================================
-- Domínio varejo — procedures.sql: data warehouse derivado do raw
-- ==============================================================================
-- Dimensões, fato e marts derivados das tabelas raw (origem_*) de setup.sql.
-- Cada procedure é uma task de um DAG do domínio (dags.sql):
--
--   DAG varejo_dimensoes
--     snapshot_clientes      → varejo.proc_snapshot_clientes(date, filter)
--     upsert_clientes_scd1   → varejo.proc_upsert_clientes_scd1()
--     upsert_clientes_scd2   → varejo.proc_upsert_clientes_scd2(date)
--     reconciliar_scd2       → varejo.proc_reconciliar_scd2(date)
--     upsert_produtos_scd3   → varejo.proc_upsert_produtos_scd3(date)
--   DAG varejo_vendas
--     ingestao_fato_vendas   → varejo.proc_ingestao_fato_vendas(date)
--     acumular_atividade     → varejo.proc_acumular_atividade(date, date, filter)
--     acumular_vendas_mes    → varejo.proc_acumular_vendas_mensal(date)
--     ingestao_gold_diaria   → varejo.proc_ingestao_gold_diaria(date)
--   DAG varejo_diario (orquestrador)
--     reconciliar_clientes_ativos → varejo.proc_reconciliar_clientes_ativos(date)
--
-- Requer: setup.sql (schema varejo + tabelas raw origem_*).
-- ==============================================================================

-- ==============================================================================
-- SCD TYPE 1: SOBRESCREVE (SEM HISTÓRICO)
-- ==============================================================================
-- A Procedure apenas toca nas linhas que divergem entre Origem e Destino.
-- Linhas iguais = zero I/O.

DROP TABLE IF EXISTS varejo.dim_cliente_type1;
CREATE TABLE varejo.dim_cliente_type1 (
    cliente_id INTEGER PRIMARY KEY,
    nome VARCHAR(100),
    estado VARCHAR(2),
    segmento VARCHAR(50)
);

CREATE OR REPLACE PROCEDURE varejo.proc_upsert_clientes_scd1()
LANGUAGE plpgsql
AS $$
BEGIN
    INSERT INTO varejo.dim_cliente_type1 AS tgt (cliente_id, nome, estado, segmento)
        SELECT src.cliente_id, src.nome, src.estado, src.segmento
        FROM varejo.origem_cliente src
        LEFT JOIN varejo.dim_cliente_type1 cur ON cur.cliente_id = src.cliente_id
        WHERE ROW(cur.nome, cur.estado, cur.segmento)
            IS DISTINCT FROM ROW(src.nome, src.estado, src.segmento)
    ON CONFLICT (cliente_id) 
    DO UPDATE SET 
        nome = EXCLUDED.nome,
        estado = EXCLUDED.estado,
        segmento = EXCLUDED.segmento;
END;
$$;

-- ==============================================================================
-- SCD TYPE 2: HISTÓRICO COMPLETO COM JSONB
-- ==============================================================================

DROP TABLE IF EXISTS varejo.dim_cliente_type2 CASCADE;
CREATE TABLE varejo.dim_cliente_type2 (
    cliente_sk SERIAL PRIMARY KEY,        -- Surrogate key (gerada pelo DW)
    cliente_id INTEGER,                   -- Natural key (vinda do OLTP)
    nome VARCHAR(100),
    properties JSONB,                     -- Atributos variáveis (ex: estado, segmento)
    properties_diff JSONB,                -- Registro de deltas: {"estado": {"from":"SP","to":"RJ"}}
    data_inicio DATE,                     -- Início validade
    data_fim DATE,                        -- NULL = registro atual
    versao INTEGER,                       -- Número da versão
    ativo BOOLEAN,                        -- Flag atual
    UNIQUE (cliente_id, versao)
);

-- Função Auxiliar para calcular a Diferença de Propriedades (JSONB Diff)
CREATE OR REPLACE FUNCTION varejo.get_jsonb_diff(old_json JSONB, new_json JSONB)
RETURNS JSONB AS $$
DECLARE
    result JSONB := '{}'::JSONB;
    k TEXT;
    v JSONB;
BEGIN
    IF old_json IS NULL THEN old_json := '{}'::JSONB; END IF;
    IF new_json IS NULL THEN new_json := '{}'::JSONB; END IF;

    FOR k, v IN SELECT * FROM jsonb_each(new_json) LOOP
        IF old_json->k IS DISTINCT FROM v THEN
            result := jsonb_set(result, ARRAY[k], jsonb_build_object('from', old_json->k, 'to', v));
        END IF;
    END LOOP;
    RETURN result;
END;
$$ LANGUAGE plpgsql;

-- Procedure Incremental SCD2 (Fast-Forward a partir do OLTP)
-- Toca APENAS nos clientes que mudaram ou são novos. Não lê os snapshots: a
-- reconstrução por gap-and-island deles (view_reconstrucao_scd2, abaixo) é a
-- segunda derivação, comparada com esta por proc_reconciliar_scd2.
CREATE OR REPLACE PROCEDURE varejo.proc_upsert_clientes_scd2(p_data_processamento DATE)
LANGUAGE plpgsql
AS $$
BEGIN
    WITH deltas AS (
        SELECT 
            src.cliente_id,
            src.nome,
            jsonb_build_object('estado', src.estado, 'segmento', src.segmento) AS new_props,
            tgt.properties AS old_props,
            tgt.cliente_sk AS old_sk
        FROM varejo.origem_cliente src
        LEFT JOIN varejo.dim_cliente_type2 tgt 
            ON tgt.cliente_id = src.cliente_id AND tgt.ativo = TRUE
        WHERE tgt.cliente_sk IS NULL
           OR tgt.properties IS DISTINCT FROM jsonb_build_object('estado', src.estado, 'segmento', src.segmento)
    ),
    fechados AS (
        UPDATE varejo.dim_cliente_type2 AS tgt
        SET data_fim = p_data_processamento - 1,
            ativo = FALSE
        FROM deltas d
        WHERE tgt.cliente_id = d.cliente_id
          AND tgt.ativo = TRUE
          AND d.old_sk IS NOT NULL
        RETURNING tgt.cliente_id
    )
    INSERT INTO varejo.dim_cliente_type2 (cliente_id, nome, properties, properties_diff, data_inicio, data_fim, versao, ativo)
        SELECT 
            d.cliente_id,
            d.nome,
            d.new_props,
            varejo.get_jsonb_diff(d.old_props, d.new_props),
            p_data_processamento,
            NULL::DATE,
            COALESCE((SELECT MAX(versao) FROM varejo.dim_cliente_type2 WHERE cliente_id = d.cliente_id), 0) + 1,
            TRUE
        FROM deltas d
    ON CONFLICT (cliente_id, versao) 
    DO UPDATE SET 
        nome = EXCLUDED.nome,
        properties = EXCLUDED.properties,
        properties_diff = EXCLUDED.properties_diff;
END;
$$;

-- ==============================================================================
-- GAP-AND-ISLAND: RECONSTRUÇÃO SCD2 A PARTIR DE SNAPSHOTS INCREMENTAIS
-- ==============================================================================
-- Em produção, a origem dos dados para reconstruir um SCD2 é um log CDC ou
-- um dump diário dos atributos. Simulamos isso com uma tabela de snapshots
-- alimentada incrementalmente pela mesma filosofia "Fast-Forward" do pipeline.

DROP TABLE IF EXISTS varejo.cliente_snapshot_diario CASCADE;
CREATE TABLE varejo.cliente_snapshot_diario (
    cliente_id   INTEGER  NOT NULL,
    data_snapshot DATE    NOT NULL,
    nome         VARCHAR(100),
    estado       VARCHAR(2),
    segmento     VARCHAR(50),
    PRIMARY KEY (cliente_id, data_snapshot)
);

-- Procedure Incremental: Captura o estado atual do OLTP como uma "foto" do dia.
-- Idempotente via ON CONFLICT (reprocessar o dia = sobrescrever a foto).
-- O overload de 1 argumento é removido para evitar ambiguidade com a versão
-- que aceita p_filter (usada pelo motor de DAG para hash chunking).
DROP PROCEDURE IF EXISTS varejo.proc_snapshot_clientes(DATE);
CREATE OR REPLACE PROCEDURE varejo.proc_snapshot_clientes(p_data DATE, p_filter TEXT DEFAULT '')
LANGUAGE plpgsql
AS $$
BEGIN
    EXECUTE format(
        'INSERT INTO varejo.cliente_snapshot_diario
             (cliente_id, data_snapshot, nome, estado, segmento)
         SELECT cliente_id, %L, nome, estado, segmento
         FROM varejo.origem_cliente
         %s
         ON CONFLICT (cliente_id, data_snapshot) DO UPDATE SET
             nome     = EXCLUDED.nome,
             estado   = EXCLUDED.estado,
             segmento = EXCLUDED.segmento',
        p_data,
        CASE WHEN p_filter <> '' THEN 'WHERE ' || p_filter ELSE '' END
    );
END;
$$;

-- View Gap-And-Island: Reconstrói o SCD2 a partir dos snapshots brutos acumulados.
-- Nenhuma dependência da dim_cliente_type2 — prova que o padrão funciona do zero.
-- ativo/data_fim são relativos ao snapshot mais recente da tabela, não a uma data:
-- para comparar com a dim num dia específico, use as versões vigentes naquele dia.
CREATE OR REPLACE VIEW varejo.view_reconstrucao_scd2 AS
WITH streak_started AS (
    -- 1. Detecta a "quebra" (Gap) comparando o estado de hoje com o de ontem
    SELECT 
        cliente_id, nome, estado, segmento, data_snapshot,
        LAG(ROW(estado, segmento), 1) OVER (PARTITION BY cliente_id ORDER BY data_snapshot) 
        IS DISTINCT FROM ROW(estado, segmento) AS did_change
    FROM varejo.cliente_snapshot_diario
),
streak_identified AS (
    -- 2. Acumula a flag de mudança para criar um "Agrupamento" (Island) único por versão contínua
    SELECT *,
        SUM(CASE WHEN did_change THEN 1 ELSE 0 END) OVER (PARTITION BY cliente_id ORDER BY data_snapshot) as streak_id
    FROM streak_started
)
-- 3. Reagrupa as "Ilhas" em datas de início e fim recriando o SCD2!
SELECT 
    cliente_id,
    MAX(nome) as nome,
    jsonb_build_object('estado', MAX(estado), 'segmento', MAX(segmento)) AS properties,
    MIN(data_snapshot) AS data_inicio,
    CASE WHEN MAX(data_snapshot) = (SELECT MAX(data_snapshot) FROM varejo.cliente_snapshot_diario) 
         THEN NULL 
         ELSE MAX(data_snapshot) END AS data_fim,
    streak_id AS versao,
    CASE WHEN MAX(data_snapshot) = (SELECT MAX(data_snapshot) FROM varejo.cliente_snapshot_diario) 
         THEN TRUE 
         ELSE FALSE END AS ativo
FROM streak_identified
GROUP BY cliente_id, streak_id;

-- Reconciliação das duas derivações da SCD2 (task reconciliar_scd2 de varejo_dimensoes):
-- a dim incremental (OLTP) e a reconstrução por gap-and-island (snapshots) precisam ter
-- as mesmas versões vigentes na data da run. Compara só (cliente_id, properties,
-- data_inicio): ativo/data_fim da view dependem do snapshot mais recente, e reprocessar
-- uma data antiga faria a view "ver o futuro" em relação à run.
CREATE OR REPLACE PROCEDURE varejo.proc_reconciliar_scd2(p_data DATE)
LANGUAGE plpgsql AS $$
DECLARE
    v_vigentes INT;
    v_so_dim   INT;
    v_so_view  INT;
    v_exemplo  TEXT;
BEGIN
    WITH dim AS (
        SELECT cliente_id, properties, data_inicio FROM varejo.dim_cliente_type2
        WHERE data_inicio <= p_data AND (data_fim IS NULL OR data_fim >= p_data)
    ),
    reconstrucao AS (
        SELECT cliente_id, properties, data_inicio FROM varejo.view_reconstrucao_scd2
        WHERE data_inicio <= p_data AND (data_fim IS NULL OR data_fim >= p_data)
    ),
    comparacao AS (
        SELECT COALESCE(d.cliente_id, r.cliente_id) AS cliente_id,
               COALESCE(d.properties, r.properties) AS properties,
               COALESCE(d.data_inicio, r.data_inicio) AS data_inicio,
               d.cliente_id IS NOT NULL AS na_dim,
               r.cliente_id IS NOT NULL AS na_reconstrucao
        FROM dim d
        FULL JOIN reconstrucao r
          ON (r.cliente_id, r.properties, r.data_inicio) = (d.cliente_id, d.properties, d.data_inicio)
    )
    SELECT COUNT(*) FILTER (WHERE na_dim),
           COUNT(*) FILTER (WHERE NOT na_reconstrucao),
           COUNT(*) FILTER (WHERE NOT na_dim),
           (array_agg(format('cliente %s: %s desde %s só na %s', cliente_id, properties, data_inicio,
                             CASE WHEN na_dim THEN 'dim' ELSE 'reconstrução' END)
                      ORDER BY cliente_id, na_dim DESC) FILTER (WHERE NOT (na_dim AND na_reconstrucao)))[1]
    INTO v_vigentes, v_so_dim, v_so_view, v_exemplo
    FROM comparacao;

    IF v_so_dim + v_so_view > 0 THEN
        RAISE EXCEPTION 'SCD2 divergente em %: % versão(ões) só na dim, % só na reconstrução (ex.: %)',
            p_data, v_so_dim, v_so_view, v_exemplo
            USING HINT = 'Snapshot e SCD2 leem o OLTP atual: reprocessar uma data passada depois de '
                      || 'mudanças no OLTP grava no snapshot daquele dia o estado de hoje. Ver o README '
                      || 'de examples/ (varejo_dimensoes).';
    END IF;

    PERFORM pgflow.report_rows(v_vigentes);
END;
$$;

-- ==============================================================================
-- SCD TYPE 3: HISTÓRICO LIMITADO (COLUNA ANTERIOR - PRODUTO)
-- ==============================================================================

DROP TABLE IF EXISTS varejo.dim_produto_type3;
CREATE TABLE varejo.dim_produto_type3 (
    produto_id VARCHAR(20) PRIMARY KEY,
    nome_produto VARCHAR(200),
    categoria_atual VARCHAR(50),
    categoria_anterior VARCHAR(50),
    data_mudanca_categoria DATE
);

-- Procedure Incremental SCD3
CREATE OR REPLACE PROCEDURE varejo.proc_upsert_produtos_scd3(p_data_processamento DATE)
LANGUAGE plpgsql
AS $$
BEGIN
    INSERT INTO varejo.dim_produto_type3 (
        produto_id, nome_produto, categoria_atual, categoria_anterior, data_mudanca_categoria
    )
    SELECT 
        src.produto_id, 
        src.nome_produto, 
        src.categoria, 
        NULL,
        p_data_processamento
    FROM varejo.origem_produto src
    LEFT JOIN varejo.dim_produto_type3 cur ON cur.produto_id = src.produto_id
    WHERE cur.produto_id IS NULL
       OR cur.categoria_atual IS DISTINCT FROM src.categoria
    ON CONFLICT (produto_id) 
    DO UPDATE SET 
        categoria_anterior = CASE 
            WHEN varejo.dim_produto_type3.categoria_atual <> EXCLUDED.categoria_atual 
            THEN varejo.dim_produto_type3.categoria_atual 
            ELSE varejo.dim_produto_type3.categoria_anterior 
        END,
        data_mudanca_categoria = CASE 
            WHEN varejo.dim_produto_type3.categoria_atual <> EXCLUDED.categoria_atual 
            THEN p_data_processamento 
            ELSE varejo.dim_produto_type3.data_mudanca_categoria 
        END,
        categoria_atual = EXCLUDED.categoria_atual,
        nome_produto = EXCLUDED.nome_produto;
END;
$$;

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
    PERFORM pgflow.report_rows(v_linhas);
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

DROP PROCEDURE IF EXISTS varejo.proc_acumular_atividade(DATE, DATE);
CREATE OR REPLACE PROCEDURE varejo.proc_acumular_atividade(p_data_ontem DATE, p_data_hoje DATE, p_filter TEXT DEFAULT '')
LANGUAGE plpgsql
AS $$
DECLARE
    v_where TEXT := CASE WHEN p_filter <> '' THEN ' AND (' || p_filter || ')' ELSE '' END;
BEGIN
    EXECUTE format($sql$
        WITH yesterday AS (
            SELECT cliente_id, datas_atividade, activity_bitmap_32d, activity_bitmap_32m
            FROM varejo.fct_atividade_acum
            WHERE data_snapshot = %L::DATE %s
        ),
        today AS (
            SELECT DISTINCT c.cliente_id, f.data_venda AS data_evento
            FROM varejo.fato_vendas f
            JOIN varejo.dim_cliente_type2 c ON c.cliente_sk = f.cliente_sk
            WHERE f.data_venda = %L::DATE %s
        ),
        merged AS (
            SELECT
                COALESCE(y.cliente_id, t.cliente_id) AS cliente_id,
                %L::DATE                             AS data_snapshot,
                CASE
                    WHEN t.cliente_id IS NOT NULL
                    THEN array_append(COALESCE(y.datas_atividade, ARRAY[]::DATE[]), t.data_evento)
                    ELSE COALESCE(y.datas_atividade, ARRAY[]::DATE[])
                END AS datas_atividade,
                varejo.shift_activity_bitmap(y.activity_bitmap_32d, t.cliente_id IS NOT NULL) AS activity_bitmap_32d,
                (CASE WHEN EXTRACT(month FROM %L::DATE) != EXTRACT(month FROM %L::DATE)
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
            activity_bitmap_32m = EXCLUDED.activity_bitmap_32m
    $sql$,
        p_data_ontem, v_where,
        p_data_hoje,  v_where,
        p_data_hoje,
        p_data_hoje, p_data_ontem
    );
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
