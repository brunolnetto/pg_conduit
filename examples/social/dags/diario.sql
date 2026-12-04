-- ==============================================================================
-- Domínio social — dags/diario.sql
-- ==============================================================================
-- DAG de DAGs: disparar_grafo → disparar_recomendacoes
-- ==============================================================================

CALL pgflow.deploy('{
    "name": "social_diario",
    "description": "Orquestra o grafo de leitores e as recomendações derivadas dele",
    "schedule": "0 5 * * *",
    "tasks": [
    {"task_name": "disparar_grafo", "trigger": "social_grafo"},
    {"task_name": "disparar_recomendacoes", "trigger": "social_recomendacoes", "dependencies": ["disparar_grafo"]}
    ]
}', 'Spec inicial — orquestrador social');
