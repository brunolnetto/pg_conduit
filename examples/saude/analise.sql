-- ==============================================================================
-- Exemplo tabelas_ponte (Aula 07) — analise.sql
-- ==============================================================================
-- Pré-requisito: dag.sql
-- ==============================================================================

-- Alocação correta via bridge (R$ 100 para cada diagnóstico do grupo)
SELECT descricao, valor_alocado FROM ponte.alocacao_bridge ORDER BY codigo_cid;

-- Mesmo resultado via arrays, sem JOIN
SELECT codigo_cid, valor_alocado FROM ponte.alocacao_array ORDER BY codigo_cid;

-- A fato no formato Big Data, derivada pelo DAG
SELECT * FROM ponte.fato_consulta_bigdata;

-- O erro que a aula alerta: sem o peso, a análise por diagnóstico infla o total
SELECT
    SUM(f.valor_consulta)                   AS total_sem_peso,   -- R$ 400 (errado)
    SUM(f.valor_consulta * b.peso_alocacao) AS total_com_peso    -- R$ 200 (correto)
FROM ponte.fato_consulta f
JOIN ponte.bridge_grupo_diagnostico b ON f.grupo_diagnostico_key = b.grupo_diagnostico_key;
