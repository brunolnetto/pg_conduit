-- ==============================================================================
-- Domínio varejo — analise.sql
-- ==============================================================================
-- Consultas sobre as camadas derivadas pelos DAGs do domínio: dimensões SCD,
-- point-in-time, arrays/bitmaps, marts (OBT, retenção, J-Curve) e engajamento.
-- A telemetria vem do próprio motor: veja dag_engine.v_task_percentiles e
-- tour/01_observability.sql.
--
-- Pré-requisito: executar.sql
-- ==============================================================================
-- ==============================================================================
-- AUDITORIA: VERIFICANDO O COMPORTAMENTO "AS-WAS" E PROGRESSÃO DIMENSIONAL
-- ==============================================================================

-- ------------------------------------------------------------------------------
-- PARTE A. AS BASES DIMENSIONAIS
-- ------------------------------------------------------------------------------
-- Parametrizando o cliente focado na demonstração:
\set p_cliente_id 101

-- A.1 O Cliente (SCD1 e SCD2: Observe a preservação x perda de histórico)
SELECT * FROM varejo.dim_cliente_type1 WHERE cliente_id = :p_cliente_id;
SELECT * FROM varejo.dim_cliente_type2 WHERE cliente_id = :p_cliente_id ORDER BY versao;

-- A mesma SCD2 reconstruída por gap-and-island dos snapshots diários (segunda derivação)
SELECT * FROM varejo.view_reconstrucao_scd2 WHERE cliente_id = :p_cliente_id ORDER BY versao;

-- A task reconciliar_scd2 compara as duas derivações na data de cada run. Aqui:
-- (1) num dia antigo (antes da mudança do cliente 101) não há falso positivo, embora
--     ativo/data_fim da view sejam relativos ao último snapshot;
-- (2) uma divergência real (dim alterada à mão) é detectada. O bloco interno desfaz
--     a alteração ao capturar o erro.
DO $$
DECLARE
    v_erro TEXT;
BEGIN
    CALL varejo.proc_reconciliar_scd2('2024-05-04');
    CALL varejo.proc_reconciliar_scd2('2024-05-05');

    BEGIN
        UPDATE varejo.dim_cliente_type2 SET properties = properties || '{"estado": "XX"}'
        WHERE cliente_id = 101 AND ativo;
        CALL varejo.proc_reconciliar_scd2('2024-07-04');
        RAISE EXCEPTION 'reconciliar_scd2 não detectou a dim alterada';
    EXCEPTION WHEN raise_exception THEN
        v_erro := SQLERRM;
    END;
    IF v_erro NOT LIKE 'SCD2 divergente em 2024-07-04: 1 versão(ões) só na dim, 1 só na reconstrução%' THEN
        RAISE EXCEPTION 'reconciliar_scd2: erro inesperado: %', v_erro;
    END IF;
    RAISE NOTICE 'SCD2: dim = reconstrução nos dias 04 e 05/05; divergência detectada ✅ (%)', v_erro;
END $$;

-- A.2 O Produto (SCD3: Histórico Colunar)
SELECT * FROM varejo.dim_produto_type3 WHERE produto_id = 'PROD001';

-- ------------------------------------------------------------------------------
-- PARTE B. TRANSAÇÕES E RESOLUÇÃO POINT-IN-TIME
-- ------------------------------------------------------------------------------
-- B.1 A Fato e a Mágica do Point-In-Time (SCD2)
-- Observe como as vendas do dia 04 e 05 se ligam a SKs diferentes, 
-- preservando o "estado_venda" correto da época, não o atual!
SELECT 
    f.venda_id, 
    f.data_venda, 
    c.nome, 
    c.properties->>'estado' as estado_venda
FROM varejo.fato_vendas f
JOIN varejo.dim_cliente_type2 c 
    ON c.cliente_sk = f.cliente_sk
WHERE f.data_venda IN ('2024-05-04', '2024-05-05')
  AND c.cliente_id = :p_cliente_id
ORDER BY f.venda_id;

-- ------------------------------------------------------------------------------
-- PARTE C. MODELAGEM COMPORTAMENTAL E COMPRESSÃO (ARRAYS E DATINT)
-- ------------------------------------------------------------------------------
-- C.1 A Cumulative Table (O Padrão Clássico: Dias Ativos em Array)
SELECT 
    cliente_id, 
    data_snapshot, 
    total_dias_ativos, 
    datas_atividade[1:5] as primeiros_5_dias
FROM varejo.fct_atividade_acum 
WHERE cliente_id = :p_cliente_id
ORDER BY data_snapshot DESC ;

-- C.2 Positional Array Form (Evolução: Métricas indexadas ao dia do mês)
-- Enriquecido com a máscara mensal rolling de 32 meses e receita acumulada
SELECT 
    mes_referencia,
    valores_diarios, 
    atividade_bitmap::BIT(32) as mes_bitmap_visual,
    valor_acumulado_mes
FROM varejo.fct_vendas_mensal_array 
WHERE cliente_id = :p_cliente_id
ORDER BY mes_referencia DESC;

-- C.3 Retenção Bitwise (Datint Pattern: Retenção rolling 32d como um bitmap)
-- Parte A: Visualizando o BitMap diário gerado pelo cruzamento (0s e 1s)
SELECT 
    cliente_id, 
    data_snapshot, 
    activity_bitmap_32d, 
    activity_bitmap_32d::BIT(32) as bitmap_visual
FROM varejo.dataviz_retencao_bitwise 
WHERE cliente_id = :p_cliente_id 
ORDER BY data_snapshot DESC;

-- Parte B: O "Pulo do Gato" - Usando Álgebra Booleana (Bitwise AND) para Retenção Analítica!
-- Pergunta de Negócio: "Quantos clientes acessaram HOJE (D0) e também há exatos 7 DIAS (D7)?"
-- Ao invés de fazer JOINs custosos com 7 dias atrás, calculamos a retenção varrendo os INTs em O(1):

SELECT * FROM varejo.mart_retencao_d7 
ORDER BY data_snapshot DESC 
LIMIT 5;

-- ------------------------------------------------------------------------------
-- PARTE D. CAMADA AGREGADA (ONE BIG TABLE - OBT)
-- ------------------------------------------------------------------------------
-- D.1 Dashboard Ouro
SELECT * 
FROM varejo.mart_metricas_acumuladas
ORDER BY segmento, data_ref;

-- D.2 Visão de Produto (The J-Curve / Retention Dashboard)
-- Lendo a mart view e formatando as métricas para plotagem na ferramenta gráfica (em percentuais)

SELECT * FROM varejo.mart_jcurve_formatado 
ORDER BY data_coorte DESC 
LIMIT 5;

-- Telemetria por task, medida pelo motor
SELECT * FROM dag_engine.v_task_percentiles ORDER BY p99_ms DESC;

-- ==============================================================================
-- ENGAJAMENTO (DAG varejo_engajamento): fato de atividade × tabela cumulativa
-- ==============================================================================
-- Último snapshot disponível
SELECT MAX(data_snapshot) AS data_hoje FROM engajamento.usuarios_atividade_acumulada \gset

-- V1. Sanidade do dataset: volume por camada
SELECT 'usuarios_dim' AS tabela, COUNT(*) AS total_linhas, NULL::NUMERIC AS media_dias_ativos
FROM engajamento.usuarios_dim
UNION ALL
SELECT 'usuarios_atividade_fato', COUNT(*), NULL
FROM engajamento.usuarios_atividade_fato
UNION ALL
SELECT 'usuarios_atividade_acumulada (snapshot ' || :'data_hoje' || ')', COUNT(*), ROUND(AVG(total_dias_ativos), 2)
FROM engajamento.usuarios_atividade_acumulada
WHERE data_snapshot = :'data_hoje'::DATE;

-- V2. Consulta O(1): dias ativos de um usuário sem scan de histórico
SELECT
    a.usuario_id,
    d.segmento,
    a.total_dias_ativos,
    a.datas_atividade[1]                              AS primeira_atividade,
    a.datas_atividade[CARDINALITY(a.datas_atividade)] AS ultima_atividade
FROM engajamento.usuarios_atividade_acumulada a
JOIN engajamento.usuarios_dim d ON d.usuario_id = a.usuario_id
WHERE a.data_snapshot = :'data_hoje'::DATE
  AND a.usuario_id IN (101, 102, 103);

-- V3. Distribuição de engajamento (lida da camada Gold materializada pelo DAG)
SELECT segmento, bucket, usuarios
FROM engajamento.engajamento_diario
WHERE data_snapshot = :'data_hoje'::DATE
ORDER BY segmento, usuarios DESC;

-- Scan da fato (O(N)) × leitura da acumulada (O(1)): mesmo resultado
SELECT COUNT(DISTINCT data_evento) AS dias_via_fato
FROM engajamento.usuarios_atividade_fato
WHERE usuario_id = 101 AND data_evento <= :'data_hoje'::DATE;

SELECT total_dias_ativos AS dias_via_acumulada
FROM engajamento.usuarios_atividade_acumulada
WHERE usuario_id = 101 AND data_snapshot = :'data_hoje'::DATE;

-- Reconciliação: a acumulada precisa bater com a fato para TODOS os usuários
DO $$
DECLARE
    v_snap DATE;
    v_divergentes INT;
BEGIN
    SELECT MAX(data_snapshot) INTO v_snap FROM engajamento.usuarios_atividade_acumulada;

    SELECT COUNT(*) INTO v_divergentes
    FROM (
        SELECT usuario_id, COUNT(*) AS dias
        FROM engajamento.usuarios_atividade_fato
        WHERE data_evento <= v_snap
        GROUP BY usuario_id
    ) f
    FULL JOIN (
        SELECT usuario_id, total_dias_ativos AS dias
        FROM engajamento.usuarios_atividade_acumulada
        WHERE data_snapshot = v_snap AND total_dias_ativos > 0
    ) a USING (usuario_id)
    WHERE f.dias IS DISTINCT FROM a.dias;

    IF v_divergentes > 0 THEN
        RAISE EXCEPTION 'Acumulada diverge da fato para % usuário(s) no snapshot %', v_divergentes, v_snap;
    END IF;
    RAISE NOTICE 'Engajamento: acumulada = fato para todos os usuários em % ✅', v_snap;
END $$;
