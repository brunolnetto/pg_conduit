-- ==============================================================================
-- Domínio varejo — tour/02_versioning
-- ==============================================================================
-- Histórico de versões, redeploy com nova task (bump semver automático),
-- fn_diff_versions, performance por versão e diagramas Mermaid.
--
-- Pré-requisito: tour/01_observability.sql (os passos são cumulativos)
-- ==============================================================================

-- ==============================================================================
-- VERSIONAMENTO
-- ==============================================================================

-- Árvore genealógica do pipeline: geração, quando deployou, o que mudou, quantas runs acumulou
SELECT dag_name, version_tree, deployed_at, change_summary, total_runs
FROM dag_engine.vw_version_lineage;

-- Inspecionar a versão ativa e o histórico de deploys (visão tabular detalhada)
SELECT version_id, dag_name, version_tag, description, schedule, deployed_at, change_summary, is_active, spec_hash
FROM dag_engine.dag_versions
ORDER BY dag_name, deployed_at;

-- Redeploy com mudança: adiciona uma task de envio de relatório depois do gold.
-- Tasks novas no fim do grafo = MINOR (v1.1.0), calculado pelo motor.
CALL pgflow.deploy('{
    "name": "varejo_vendas",
    "description": "Fato de vendas point-in-time, acumuladas e métricas diárias (OBT)",
    "tasks": [
    {"task_name": "ingestao_fato_vendas", "call_fn": "varejo.proc_ingestao_fato_vendas",
     "medallion_layer": "SILVER", "max_retries": 1, "retry_delay_seconds": 10},
    {"task_name": "acumular_atividade", "call_fn": "varejo.proc_acumular_atividade",
     "call_args": ["($1::DATE - 1)", "$1"], "medallion_layer": "SILVER",
     "dependencies": ["ingestao_fato_vendas"]},
    {"task_name": "acumular_vendas_mes", "call_fn": "varejo.proc_acumular_vendas_mensal",
     "medallion_layer": "SILVER", "dependencies": ["acumular_atividade"]},
    {"task_name": "ingestao_gold_diaria", "call_fn": "varejo.proc_ingestao_gold_diaria",
     "medallion_layer": "GOLD", "dependencies": ["acumular_vendas_mes"]},
    {"task_name": "envio_relatorio", "call_fn": "dag_engine.proc_noop",
     "medallion_layer": "ORCHESTRATION", "dependencies": ["ingestao_gold_diaria"]}
    ]
}', 'Adicionada task envio_relatorio no downstream do gold');

-- Inspeciona o diff entre a penúltima e a última versão ativa do DAG
-- (subquery dinâmica: funciona em qualquer ambiente, sem hardcode de IDs)
SELECT * FROM dag_engine.fn_diff_versions(
    (SELECT version_id FROM dag_engine.dag_versions
     WHERE dag_name = 'varejo_vendas' ORDER BY deployed_at DESC LIMIT 1 OFFSET 1),
    (SELECT version_id FROM dag_engine.dag_versions
     WHERE dag_name = 'varejo_vendas' ORDER BY deployed_at DESC LIMIT 1)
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
SELECT dag_engine.fn_dag_to_mermaid('varejo_vendas'::TEXT);

-- Diagrama da topologia pura (sem health overlay — só estrutura e waves)
SELECT dag_engine.fn_dag_to_mermaid('varejo_vendas'::TEXT, NULL::INT, FALSE);

-- Diagrama da v1.0.0 a partir do snapshot histórico frozen (antes da task envio_relatorio)
SELECT dag_engine.fn_dag_to_mermaid(
    'varejo_vendas'::TEXT,
    (SELECT version_id FROM dag_engine.dag_versions
     WHERE dag_name = 'varejo_vendas' ORDER BY deployed_at ASC LIMIT 1)::INT
);

-- Topologia com lineage sobreposto (arestas pontilhadas com rótulo r/w)
-- Copie a saída e cole em https://mermaid.live para visualizar interativamente
SELECT dag_engine.fn_dag_to_mermaid('varejo_vendas', NULL, TRUE, FALSE, TRUE);
