-- ==============================================================================
-- Domínio varejo — tour/05_chunking
-- ==============================================================================
-- Redeploy com chunking hash 4x no critical path, nova run e comparação
-- de wall time entre versões.
--
-- Pré-requisito: tour/04_proactive_alerts.sql (os passos são cumulativos)
-- ==============================================================================

-- ==============================================================================
-- Redeploy com chunking do critical path
-- snapshot_clientes (varejo_dimensoes) e acumular_atividade (varejo_vendas) são
-- particionadas em 4 chunks paralelos por hash de cliente_id. A task original é
-- substituída pelos chunks: bump MAJOR calculado pelo motor.
-- ==============================================================================
CALL pgflow.deploy('{
    "name": "varejo_dimensoes",
    "description": "Dimensões de clientes (SCD1/SCD2) e produtos (SCD3) do varejo",
    "allow_disconnected": true,
    "tasks": [
    {"task_name": "snapshot_clientes", "call_fn": "varejo.proc_snapshot_clientes",
     "call_args": ["$1", "$chunk_filter"], "medallion_layer": "BRONZE",
     "chunk_config": {"column": "cliente_id", "buckets": 4, "method": "hash"}},
    {"task_name": "upsert_clientes_scd1", "call_fn": "varejo.proc_upsert_clientes_scd1",
     "call_args": [], "medallion_layer": "BRONZE"},
    {"task_name": "upsert_clientes_scd2", "call_fn": "varejo.proc_upsert_clientes_scd2",
     "medallion_layer": "SILVER"},
    {"task_name": "reconciliar_scd2", "call_fn": "varejo.proc_reconciliar_scd2",
     "medallion_layer": "SILVER", "dependencies": ["snapshot_clientes", "upsert_clientes_scd2"]},
    {"task_name": "upsert_produtos_scd3", "call_fn": "varejo.proc_upsert_produtos_scd3",
     "medallion_layer": "SILVER"}
    ]
}', 'Chunking hash 4x em snapshot_clientes por cliente_id');

CALL pgflow.deploy('{
    "name": "varejo_vendas",
    "description": "Fato de vendas point-in-time, acumuladas e métricas diárias (OBT)",
    "tasks": [
    {"task_name": "ingestao_fato_vendas", "call_fn": "varejo.proc_ingestao_fato_vendas",
     "medallion_layer": "SILVER", "max_retries": 1, "retry_delay_seconds": 10},
    {"task_name": "acumular_atividade", "call_fn": "varejo.proc_acumular_atividade",
     "call_args": ["($1::DATE - 1)", "$1", "$chunk_filter"], "medallion_layer": "SILVER",
     "dependencies": ["ingestao_fato_vendas"],
     "chunk_config": {"column": "cliente_id", "buckets": 4, "method": "hash"}},
    {"task_name": "acumular_vendas_mes", "call_fn": "varejo.proc_acumular_vendas_mensal",
     "medallion_layer": "SILVER", "dependencies": ["acumular_atividade"]},
    {"task_name": "ingestao_gold_diaria", "call_fn": "varejo.proc_ingestao_gold_diaria",
     "medallion_layer": "GOLD", "dependencies": ["acumular_vendas_mes"]},
    {"task_name": "envio_relatorio", "call_fn": "dag_engine.proc_noop",
     "medallion_layer": "ORCHESTRATION", "dependencies": ["ingestao_gold_diaria"]}
    ]
}', 'Chunking hash 4x em acumular_atividade por cliente_id');

-- Confirma as sub-tasks geradas pelo chunking
SELECT task_name, topological_layer, dependencies
FROM dag_engine.vw_topological_sort
WHERE dag_name IN ('varejo_dimensoes', 'varejo_vendas')
ORDER BY dag_name, topological_layer, task_name;

-- Refaz o último dia com as novas versões: limpar a run do orquestrador limpa
-- também as runs filhas que ele disparou, e a nova run dispara todas de novo.
CALL pgflow.clear_run('varejo_diario', '2024-07-04');
CALL pgflow.run('varejo_diario', '2024-07-04');

-- Validação: paralelismo real na nova run
SELECT
    MAX(concurrent_running)  AS peak_parallelism,
    MIN(pct_queued)          AS min_pct_queued,
    MAX(blocked_by_deps)     AS max_blocked_by_deps
FROM dag_engine.v_queue_depth_timeline
WHERE run_id = (SELECT run_id FROM dag_engine.dag_runs
                WHERE dag_name = 'varejo_vendas' AND run_date = '2024-07-04');

-- Chunks instanciados e suas durações
SELECT task_name, status, start_ts, end_ts, duration_ms
FROM dag_engine.task_instances
WHERE run_id = (SELECT run_id FROM dag_engine.dag_runs
                WHERE dag_name = 'varejo_vendas' AND run_date = '2024-07-04')
  AND task_name LIKE '%chunk%'
ORDER BY start_ts;

-- Wall time por versão: antes vs depois do chunking
SELECT
    dr.run_date,
    dv.version_tag,
    ROUND(EXTRACT(EPOCH FROM (dr.end_ts - dr.start_ts)) * 1000, 2) AS wall_ms
FROM dag_engine.dag_runs dr
JOIN dag_engine.dag_versions dv ON dv.version_id = dr.version_id
WHERE dr.dag_name = 'varejo_vendas'
  AND dr.status   = 'SUCCESS'
ORDER BY dr.run_date DESC;
