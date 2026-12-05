-- ==============================================================================
-- Domínio varejo — procedures/dimensoes.sql (DAG varejo_dimensoes)
-- ==============================================================================
-- Dimensões de clientes e produtos derivadas do raw (origem_*) de setup.sql.
--
--   snapshot_clientes      → varejo.proc_snapshot_clientes(date)
--   upsert_clientes_scd1   → varejo.proc_upsert_clientes_scd1()
--   upsert_clientes_scd2   → varejo.proc_upsert_clientes_scd2(date)
--   reconciliar_scd2       → varejo.proc_reconciliar_scd2(date)
--   upsert_produtos_scd3   → varejo.proc_upsert_produtos_scd3(date)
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
DECLARE
    v_n BIGINT;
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
    GET DIAGNOSTICS v_n = ROW_COUNT;
    PERFORM conduit.report_rows(v_n);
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
DECLARE
    v_n BIGINT;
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
    GET DIAGNOSTICS v_n = ROW_COUNT;
    PERFORM conduit.report_rows(v_n);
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
-- Pronta para chunking hash (tour/05_chunking.sql): conduit.in_chunk(cliente_id) deixa
-- passar só os clientes do chunk corrente, e é true quando a task não é particionada.
DROP PROCEDURE IF EXISTS varejo.proc_snapshot_clientes(DATE, TEXT);
CREATE OR REPLACE PROCEDURE varejo.proc_snapshot_clientes(p_data DATE)
LANGUAGE plpgsql
AS $$
DECLARE
    v_n BIGINT;
BEGIN
    INSERT INTO varejo.cliente_snapshot_diario
        (cliente_id, data_snapshot, nome, estado, segmento)
    SELECT cliente_id, p_data, nome, estado, segmento
    FROM varejo.origem_cliente
    WHERE conduit.in_chunk(cliente_id)
    ON CONFLICT (cliente_id, data_snapshot) DO UPDATE SET
        nome     = EXCLUDED.nome,
        estado   = EXCLUDED.estado,
        segmento = EXCLUDED.segmento;
    GET DIAGNOSTICS v_n = ROW_COUNT;
    PERFORM conduit.report_rows(v_n);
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

    PERFORM conduit.report_rows(v_vigentes);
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
DECLARE
    v_n BIGINT;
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
    GET DIAGNOSTICS v_n = ROW_COUNT;
    PERFORM conduit.report_rows(v_n);
END;
$$;
