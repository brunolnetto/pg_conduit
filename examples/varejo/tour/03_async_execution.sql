-- ==============================================================================
-- Domínio varejo — tour/03_async_execution
-- ==============================================================================
-- Expansão de chunks: as linhas de task que uma run deste spec grava em
-- task_instances, com a chamada SQL de cada chunk na data (o tour/05 aplica
-- chunking ao DAG de verdade)
SELECT r.task_name, r.parent_task, r.chunk_index, r.dependencies,
       dag_engine.fn_build_call_sql(r.call_fn, r.call_args, '2024-05-04', r.chunk_index, r.chunk_config) AS call_sql
FROM dag_engine.fn_spec_task_rows('{
  "name": "exemplo_chunks",
  "tasks": [
    {"task_name": "ingestao", "call_fn": "varejo.proc_ingestao_fato_vendas",
     "call_args": ["$1", "$range_start::TIMESTAMP", "$range_end::TIMESTAMP"],
     "chunk_config": {"column": "data_venda", "buckets": 4}},
    {"task_name": "acumular", "call_fn": "varejo.proc_acumular_atividade",
     "dependencies": ["ingestao"]}
  ]
}'::JSONB) r
ORDER BY r.task_order;

-- Testa extração de tabelas via catálogo
SELECT * FROM dag_engine.fn_extract_tables_from_proc('varejo.proc_ingestao_fato_vendas');

-- Confirma que não há workers dblink órfãos após as runs
SELECT * FROM dag_engine.async_workers;  -- deve retornar 0 linhas

-- Topologia vw_topological_sort: confirma layers e camadas de paralelismo
SELECT dag_name, task_name, topological_layer, dependencies
FROM dag_engine.vw_topological_sort
WHERE dag_name LIKE 'varejo_%'
ORDER BY dag_name, topological_layer, task_name;
