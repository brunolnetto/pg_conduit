-- ==============================================================================
-- Domínio varejo — analise/engajamento.sql (varejo_engajamento)
-- ==============================================================================
-- Consultas, só leitura: fato de atividade × tabela cumulativa.
-- Pré-requisito: executar.sql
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
