-- ==============================================================================
-- Exemplo varejo_dw — tour/02_versioning
-- ==============================================================================
-- Histórico de versões, redeploy com nova task (bump semver automático),
-- fn_diff_versions, performance por versão e diagramas Mermaid.
--
-- Pré-requisito: tour/01_observability.sql (os passos são cumulativos)
-- ==============================================================================

-- ==============================================================================
-- 7.6. BACKLOG DEMO: VERSIONAMENTO
-- ==============================================================================

-- Árvore genealógica do pipeline: geração, quando deployou, o que mudou, quantas runs acumulou
SELECT dag_name, version_tree, deployed_at, change_summary, total_runs
FROM dag_engine.vw_version_lineage;

-- Inspecionar a versão ativa e o histórico de deploys (visão tabular detalhada)
SELECT version_id, dag_name, version_tag, description, schedule, deployed_at, change_summary, is_active, spec_hash
FROM dag_engine.dag_versions
ORDER BY dag_name, deployed_at;

-- Simula um redeploy com mudança: adiciona task de envio de email pós-gold
-- (Em produção: altere o JSONB real do pipeline)
CALL dag_engine.proc_deploy_dag('{
    "name": "daily_varejo_dw",
    "description": "Carga D-1 completa das Fatos e Dimensões do Varejo",
    "schedule": "0 2 * * *",
    "tasks": [
    {"task_name": "1_snapshot_clientes", "call_fn": "varejo.proc_snapshot_clientes", "call_args": ["$1"], "medallion_layer": "BRONZE", "dependencies": []},
    {"task_name": "2_upsert_clientes_scd1", "call_fn": "varejo.proc_upsert_clientes_scd1", "call_args": [], "medallion_layer": "BRONZE", "dependencies": []},
    {"task_name": "3_upsert_clientes_scd2", "call_fn": "varejo.proc_upsert_clientes_scd2", "call_args": ["$1"], "medallion_layer": "SILVER", "dependencies": ["1_snapshot_clientes", "2_upsert_clientes_scd1"]},
    {"task_name": "4_upsert_produtos_scd3", "call_fn": "varejo.proc_upsert_produtos_scd3", "call_args": ["$1"], "medallion_layer": "SILVER", "dependencies": []},
    {"task_name": "5_ingestao_fato_vendas", "call_fn": "varejo.proc_ingestao_fato_vendas", "call_args": ["$1"], "medallion_layer": "SILVER", "dependencies": ["3_upsert_clientes_scd2", "4_upsert_produtos_scd3"], "max_retries": 1, "retry_delay_seconds": 10},
    {"task_name": "6_acumular_atividade", "call_fn": "varejo.proc_acumular_atividade", "call_args": ["($1::DATE - 1)", "$1"], "medallion_layer": "SILVER", "dependencies": ["5_ingestao_fato_vendas"]},
    {"task_name": "7_acumular_vendas_mes", "call_fn": "varejo.proc_acumular_vendas_mensal", "call_args": ["$1"], "medallion_layer": "SILVER", "dependencies": ["6_acumular_atividade"]},
    {"task_name": "8_ingestao_gold_diaria", "call_fn": "varejo.proc_ingestao_gold_diaria", "call_args": ["$1"], "medallion_layer": "GOLD", "dependencies": ["7_acumular_vendas_mes"]},
    {"task_name": "9_envio_relatorio", "call_fn": "dag_engine.proc_noop", "call_args": ["$1"], "medallion_layer": "ORCHESTRATION", "dependencies": ["8_ingestao_gold_diaria"]}
    ]
}'::JSONB,
'Adicionada task 9_envio_relatorio no downstream do gold'
);

-- Inspeciona o diff entre a penúltima e a última versão ativa do DAG
-- (subquery dinâmica: funciona em qualquer ambiente, sem hardcode de IDs)
SELECT * FROM dag_engine.fn_diff_versions(
    (SELECT version_id FROM dag_engine.dag_versions
     WHERE dag_name = 'daily_varejo_dw' ORDER BY deployed_at DESC LIMIT 1 OFFSET 1),
    (SELECT version_id FROM dag_engine.dag_versions
     WHERE dag_name = 'daily_varejo_dw' ORDER BY deployed_at DESC LIMIT 1)
);

-- Confirma que runs estão carimbadas com version_id
SELECT dr.run_date, dr.status, dv.version_tag, dv.change_summary
FROM dag_engine.dag_runs dr
LEFT JOIN dag_engine.dag_versions dv ON dv.version_id = dr.version_id
ORDER BY dr.run_date DESC
LIMIT 10;

-- Análise de performance por versão (rastreabilidade: separar variáveis de estrutura de variáveis de volume)
SELECT dv.version_tag, f.task_name, ROUND(AVG(f.duration_ms), 2) AS avg_ms
FROM dag_medallion.fato_task_exec f
JOIN dag_engine.dag_runs dr ON dr.run_id = f.run_id
LEFT JOIN dag_engine.dag_versions dv ON dv.version_id = dr.version_id
GROUP BY dv.version_tag, f.task_name
ORDER BY f.task_name, dv.version_tag;

-- Diagrama Mermaid da topologia ativa (com health overlay)
-- Copie a saída e cole em https://mermaid.live para visualizar interativamente
SELECT dag_engine.fn_dag_to_mermaid('daily_varejo_dw'::TEXT);

-- Diagrama da topologia pura (sem health overlay — só estrutura e waves)
SELECT dag_engine.fn_dag_to_mermaid('daily_varejo_dw'::TEXT, NULL::INT, FALSE);

-- Diagrama da v1.0.0 a partir do snapshot histórico frozen (antes da task 9_envio_relatorio)
SELECT dag_engine.fn_dag_to_mermaid(
    'daily_varejo_dw'::TEXT,
    (SELECT version_id FROM dag_engine.dag_versions
     WHERE dag_name = 'daily_varejo_dw' ORDER BY deployed_at ASC LIMIT 1)::INT
);

-- Topologia com lineage sobreposto (arestas pontilhadas com rótulo r/w)
-- Copie a saída e cole em https://mermaid.live para visualizar interativamente
SELECT dag_engine.fn_dag_to_mermaid('daily_varejo_dw', NULL, TRUE, FALSE, TRUE);
