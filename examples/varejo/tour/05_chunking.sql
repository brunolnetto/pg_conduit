-- ==============================================================================
-- Exemplo varejo_dw — tour/05_chunking
-- ==============================================================================
-- Redeploy com chunking hash 4x no critical path, nova run e comparação
-- de wall time entre versões.
--
-- Pré-requisito: tour/04_proactive_alerts.sql (os passos são cumulativos)
-- ==============================================================================

-- ==============================================================================
-- 7.9. AÇÃO 2 — Redeploy com Chunking do Critical Path
-- 1_snapshot_clientes (35%) e 6_acumular_atividade (35%) particionadas em 4 chunks
-- paralelos. Bump automático para v3.0.0 (MAJOR: tasks removidas e substituídas).
-- ==============================================================================
CALL dag_engine.proc_deploy_dag('{
    "name": "daily_varejo_dw",
    "description": "Carga D-1 completa das Fatos e Dimensões do Varejo",
    "schedule": "0 2 * * *",
    "tasks": [
    {
        "task_name": "1_snapshot_clientes",
        "call_fn": "varejo.proc_snapshot_clientes",
        "call_args": ["$1", "$chunk_filter"],
        "medallion_layer": "BRONZE",
        "dependencies": [],
        "chunk_config": {"column": "cliente_id", "buckets": 4, "method": "hash"}
    },
    {
        "task_name": "2_upsert_clientes_scd1",
        "call_fn": "varejo.proc_upsert_clientes_scd1",
        "call_args": [],
        "medallion_layer": "BRONZE",
        "dependencies": []
    },
    {
        "task_name": "3_upsert_clientes_scd2",
        "call_fn": "varejo.proc_upsert_clientes_scd2",
        "call_args": ["$1"],
        "medallion_layer": "SILVER",
        "dependencies": ["1_snapshot_clientes", "2_upsert_clientes_scd1"]
    },
    {
        "task_name": "4_upsert_produtos_scd3",
        "call_fn": "varejo.proc_upsert_produtos_scd3",
        "call_args": ["$1"],
        "medallion_layer": "SILVER",
        "dependencies": []
    },
    {
        "task_name": "5_ingestao_fato_vendas",
        "call_fn": "varejo.proc_ingestao_fato_vendas",
        "call_args": ["$1"],
        "medallion_layer": "SILVER",
        "dependencies": ["3_upsert_clientes_scd2", "4_upsert_produtos_scd3"],
        "max_retries": 1,
        "retry_delay_seconds": 10
    },
    {
        "task_name": "6_acumular_atividade",
        "call_fn": "varejo.proc_acumular_atividade",
        "call_args": ["($1::DATE - 1)", "$1", "$chunk_filter"],
        "medallion_layer": "SILVER",
        "dependencies": ["5_ingestao_fato_vendas"],
        "chunk_config": {"column": "cliente_id", "method": "hash", "buckets": 4}
    },
    {
        "task_name": "7_acumular_vendas_mes",
        "call_fn": "varejo.proc_acumular_vendas_mensal",
        "call_args": ["$1"],
        "medallion_layer": "SILVER",
        "dependencies": ["6_acumular_atividade"]
    },
    {
        "task_name": "8_ingestao_gold_diaria",
        "call_fn": "varejo.proc_ingestao_gold_diaria",
        "call_args": ["$1"],
        "medallion_layer": "GOLD",
        "dependencies": ["7_acumular_vendas_mes"]
    },
    {
        "task_name": "9_envio_relatorio",
        "call_fn": "dag_engine.proc_noop",
        "call_args": ["$1"],
        "medallion_layer": "ORCHESTRATION",
        "dependencies": ["8_ingestao_gold_diaria"]
    }
    ]
}'::JSONB,
'v3: chunking hash 4x em 1_snapshot_clientes e 6_acumular_atividade por cliente_id (critical path 70%)'
);

-- Confirma as sub-tasks geradas pelo chunking
SELECT task_name, topological_layer, dependencies
FROM dag_engine.vw_topological_sort
WHERE dag_name = 'daily_varejo_dw'
ORDER BY topological_layer, task_name;

-- Roda um dia com o novo motor e spec v3
CALL dag_engine.proc_clear_run('daily_varejo_dw', '2024-07-04');
CALL dag_engine.proc_run_dag('daily_varejo_dw', '2024-07-04');

-- Validação: paralelismo real na nova run
SELECT
    MAX(concurrent_running)  AS peak_parallelism,
    MIN(pct_queued)          AS min_pct_queued,
    MAX(blocked_by_deps)     AS max_blocked_by_deps
FROM dag_engine.v_queue_depth_timeline
WHERE run_id = (SELECT MAX(run_id) FROM dag_engine.dag_runs);

-- Chunks instanciados e suas durações
SELECT task_name, status, start_ts, end_ts, duration_ms
FROM dag_engine.task_instances
WHERE run_id = (SELECT MAX(run_id) FROM dag_engine.dag_runs)
  AND task_name LIKE '%chunk%'
ORDER BY start_ts;

-- Wall time por versão: antes vs depois do chunking
SELECT
    dr.run_date,
    dv.version_tag,
    ROUND(EXTRACT(EPOCH FROM (dr.end_ts - dr.start_ts)) * 1000, 2) AS wall_ms
FROM dag_engine.dag_runs dr
JOIN dag_engine.dag_versions dv ON dv.version_id = dr.version_id
WHERE dr.dag_name = 'daily_varejo_dw'
  AND dr.status   = 'SUCCESS'
ORDER BY dr.run_date DESC;
