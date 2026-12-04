-- ==============================================================================
-- Exemplo varejo_dw — tour/03_async_execution
-- ==============================================================================
-- Expansão de chunks, linhagem via catálogo, workers órfãos e waves paralelas.
--
-- Pré-requisito: tour/02_versioning.sql (os passos são cumulativos)
-- ==============================================================================

-- ==============================================================================
-- 7.7. BACKLOG DEMO: EXECUÇÃO ASSÍNCRONA
-- ==============================================================================

-- Testa expansão de chunks manualmente
SELECT * FROM dag_engine.fn_expand_chunk_tasks(
    '5_ingestao_fato_vendas',
    'CALL varejo.proc_ingestao_fato_vendas($1, $range_start::TIMESTAMP, $range_end::TIMESTAMP)',
    ARRAY['3_upsert_clientes_scd2', '4_upsert_produtos_scd3'],
    '{"column": "data_venda", "buckets": 4}'::JSONB,
    '2024-05-04'::DATE
);

-- Testa extração de tabelas via catálogo
SELECT * FROM dag_engine.fn_extract_tables_from_proc('varejo.proc_ingestao_fato_vendas');

-- Confirma que não há workers dblink órfãos após as runs
SELECT * FROM dag_engine.async_workers;  -- deve retornar 0 linhas

-- Topologia vw_topological_sort: confirma layers e camadas de paralelismo
SELECT dag_name, task_name, topological_layer, dependencies
FROM dag_engine.vw_topological_sort
WHERE dag_name = 'daily_varejo_dw'
ORDER BY topological_layer, task_name;
