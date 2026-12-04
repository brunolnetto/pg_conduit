-- ==============================================================================
-- Domínio saúde — analise/alocacao.sql (saude_alocacao_bridge × saude_alocacao_array)
-- ==============================================================================
-- Consultas, só leitura.
-- Pré-requisito: executar.sql
-- ==============================================================================


-- Alocação correta via bridge (R$ 100 para cada diagnóstico do grupo)
SELECT descricao, valor_alocado FROM saude.alocacao_bridge ORDER BY codigo_cid;

-- Mesmo resultado via arrays, sem JOIN
SELECT codigo_cid, valor_alocado FROM saude.alocacao_array ORDER BY codigo_cid;

-- A fato no formato Big Data, derivada pelo DAG
SELECT * FROM saude.fato_consulta_bigdata;

-- O erro clássico: sem o peso, a análise por diagnóstico infla o total
SELECT
    SUM(f.valor_consulta)                   AS total_sem_peso,   -- R$ 400 (errado)
    SUM(f.valor_consulta * b.peso_alocacao) AS total_com_peso    -- R$ 200 (correto)
FROM saude.fato_consulta f
JOIN saude.bridge_grupo_diagnostico b ON f.grupo_diagnostico_key = b.grupo_diagnostico_key;
