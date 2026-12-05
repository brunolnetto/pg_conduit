-- ==============================================================================
-- Domínio varejo — analise/vendas.sql (varejo_vendas)
-- ==============================================================================
-- Consultas, só leitura: point-in-time, arrays/bitmaps e marts (OBT, retenção, J-Curve).
-- A telemetria vem do próprio motor: veja tour/01_observability.sql.
-- Pré-requisito: executar.sql
-- ==============================================================================

\set p_cliente_id 101

-- ------------------------------------------------------------------------------
-- PARTE B. TRANSAÇÕES E RESOLUÇÃO POINT-IN-TIME
-- ------------------------------------------------------------------------------
-- B.1 A Fato e a Mágica do Point-In-Time (SCD2)
-- Observe como as vendas dos dias 29 e 30/05 se ligam a SKs diferentes, 
-- preservando o "estado_venda" correto da época, não o atual!
SELECT 
    f.venda_id, 
    f.data_venda, 
    c.nome, 
    c.properties->>'estado' as estado_venda
FROM varejo.fato_vendas f
JOIN varejo.dim_cliente_type2 c 
    ON c.cliente_sk = f.cliente_sk
WHERE f.data_venda IN ('2024-05-29', '2024-05-30')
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
