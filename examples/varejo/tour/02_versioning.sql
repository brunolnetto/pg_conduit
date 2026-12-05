-- ==============================================================================
-- Domínio varejo — tour/02_versioning
-- ==============================================================================
-- Histórico de versões, redeploy com nova task (bump semver automático), diff da
-- última versão, performance por versão e diagramas Mermaid, pela API pública.
--
-- Pré-requisito: tour/01_observability.sql (os passos são cumulativos)
-- ==============================================================================

-- ==============================================================================
-- VERSIONAMENTO
-- ==============================================================================

-- Árvore genealógica do pipeline: geração, quando deployou, o que mudou, quantas runs acumulou
SELECT dag_name, version_tree, deployed_at, change_summary, total_runs
FROM dag_engine.vw_version_lineage;

-- Versões publicadas (o spec de cada uma fica em pgflow.versions.spec)
SELECT dag_name, version, is_active, deployed_at, schedule, change_summary
FROM pgflow.versions
ORDER BY dag_name, version_id;

-- Redeploy com mudança: adiciona uma task de envio de relatório depois do gold.
-- Tasks novas no fim do grafo = MINOR (v1.1.0), calculado pelo motor.
CALL pgflow.deploy('{
    "name": "varejo_vendas",
    "description": "Fato de vendas point-in-time, acumuladas e métricas diárias (OBT)",
    "tasks": [
    {"task_name": "ingestao_fato_vendas", "call_fn": "varejo.proc_ingestao_fato_vendas",
     "max_retries": 1, "retry_delay_seconds": 10},
    {"task_name": "acumular_atividade", "call_fn": "varejo.proc_acumular_atividade",
     "dependencies": ["ingestao_fato_vendas"]},
    {"task_name": "acumular_vendas_mes", "call_fn": "varejo.proc_acumular_vendas_mensal",
     "dependencies": ["acumular_atividade"]},
    {"task_name": "ingestao_gold_diaria", "call_fn": "varejo.proc_ingestao_gold_diaria",
     "dependencies": ["acumular_vendas_mes"]},
    {"task_name": "envio_relatorio", "call_fn": "dag_engine.proc_noop",
     "dependencies": ["ingestao_gold_diaria"]}
    ]
}', 'Adicionada task envio_relatorio no downstream do gold');

-- O que mudou na última versão (diff entre as duas últimas, sem IDs)
SELECT * FROM pgflow.diff_versions('varejo_vendas');

-- Runs por versão: quantas, sucesso e wall time (separa estrutura de volume)
SELECT * FROM pgflow.version_performance('varejo_vendas');

-- Diagrama Mermaid da topologia ativa (com health overlay)
-- Copie a saída e cole em https://mermaid.live para visualizar interativamente
SELECT pgflow.mermaid('varejo_vendas');

-- Diagrama da primeira versão a partir do snapshot histórico (antes da task envio_relatorio)
SELECT pgflow.mermaid('varejo_vendas',
    (SELECT min(version_id) FROM pgflow.versions WHERE dag_name = 'varejo_vendas'));
