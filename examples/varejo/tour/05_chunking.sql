-- ==============================================================================
-- Domínio varejo — tour/05_chunking
-- ==============================================================================
-- Redeploy com chunking hash 4x no critical path, nova run e comparação
-- entre versões, pela API pública.
--
-- Pré-requisito: tour/04_proactive_alerts.sql (os passos são cumulativos)
-- ==============================================================================

-- ==============================================================================
-- Redeploy com chunking do critical path
-- snapshot_clientes (varejo_dimensoes) e acumular_atividade (varejo_vendas) são
-- particionadas em 4 chunks paralelos por hash de cliente_id. A task original é
-- substituída pelos chunks: bump MAJOR calculado pelo motor. As procedures não mudam:
-- já filtram com pgflow.in_chunk(cliente_id), então o manifest só declara chunk_config.
-- ==============================================================================
CALL pgflow.deploy('{
    "name": "varejo_dimensoes",
    "description": "Dimensões de clientes (SCD1/SCD2) e produtos (SCD3) do varejo",
    "allow_disconnected": true,
    "tasks": [
    {"task_name": "snapshot_clientes", "call_fn": "varejo.proc_snapshot_clientes",
     "chunk_config": {"buckets": 4, "method": "hash"}},
    {"task_name": "upsert_clientes_scd1", "call_fn": "varejo.proc_upsert_clientes_scd1"},
    {"task_name": "upsert_clientes_scd2", "call_fn": "varejo.proc_upsert_clientes_scd2"},
    {"task_name": "reconciliar_scd2", "call_fn": "varejo.proc_reconciliar_scd2",
     "dependencies": ["snapshot_clientes", "upsert_clientes_scd2"]},
    {"task_name": "upsert_produtos_scd3", "call_fn": "varejo.proc_upsert_produtos_scd3"}
    ]
}', 'Chunking hash 4x em snapshot_clientes por cliente_id');

CALL pgflow.deploy('{
    "name": "varejo_vendas",
    "description": "Fato de vendas point-in-time, acumuladas e métricas diárias (OBT)",
    "tasks": [
    {"task_name": "ingestao_fato_vendas", "call_fn": "varejo.proc_ingestao_fato_vendas",
     "max_retries": 1, "retry_delay_seconds": 10},
    {"task_name": "acumular_atividade", "call_fn": "varejo.proc_acumular_atividade",
     "dependencies": ["ingestao_fato_vendas"],
     "chunk_config": {"buckets": 4, "method": "hash"}},
    {"task_name": "acumular_vendas_mes", "call_fn": "varejo.proc_acumular_vendas_mensal",
     "dependencies": ["acumular_atividade"]},
    {"task_name": "ingestao_gold_diaria", "call_fn": "varejo.proc_ingestao_gold_diaria",
     "dependencies": ["acumular_vendas_mes"]},
    {"task_name": "envio_relatorio", "call_fn": "dag_engine.proc_noop",
     "dependencies": ["ingestao_gold_diaria"]}
    ],
    "contracts": [
    {"table": "varejo.fato_vendas", "partition": "data_venda",
     "columns": {
       "venda_id":    {"type": "integer", "not_null": true, "unique": true},
       "cliente_sk":  {"not_null": true,
                       "references": {"table": "varejo.dim_cliente_type2", "column": "cliente_sk"}},
       "produto_id":  {"not_null": true},
       "quantidade":  {"min": 1},
       "valor_total": {"type": "numeric", "min": 0}},
     "rows": {"min": 1},
     "volume": {"min_pct": 50, "max_pct": 200}},
    {"table": "varejo.dim_cliente_type2", "role": "consumer",
     "columns": {
       "cliente_sk": {"not_null": true, "unique": true},
       "cliente_id": {"not_null": true}},
     "unique": ["cliente_id", "versao"],
     "expressions": [{"name": "vigencia_ordenada", "sql": "data_fim IS NULL OR data_fim >= data_inicio"}]}
    ]
}', 'Chunking hash 4x em acumular_atividade por cliente_id');

-- O diff da nova versão: a task deu lugar aos chunks
SELECT * FROM pgflow.diff_versions('varejo_vendas');

-- Refaz o último dia com as novas versões: limpar a run do orquestrador limpa
-- também as runs filhas que ele disparou, e a nova run dispara todas de novo.
CALL pgflow.clear_run('varejo_diario', '2024-07-04');
CALL pgflow.run('varejo_diario', '2024-07-04');

-- Os chunks rodam em paralelo: início relativo e duração de cada um na nova run
SELECT dag_name, task_name, start_offset_ms, duration_ms, rows_processed
FROM pgflow.run_profile('varejo_diario', '2024-07-04')
WHERE task_name LIKE '%\_chunk\_%'
ORDER BY start_offset_ms;

-- Wall time por versão: antes vs depois do chunking
SELECT * FROM pgflow.version_performance('varejo_vendas');
