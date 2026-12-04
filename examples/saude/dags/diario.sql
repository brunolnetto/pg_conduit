-- ==============================================================================
-- Domínio saúde — dags/diario.sql
-- ==============================================================================
-- DAG de DAGs: as duas modelagens em paralelo e uma task de qualidade que exige
-- resultados iguais e sem inflar o valor da fato
--     disparar_alocacao_bridge ─┐
--     disparar_alocacao_array ──┴→ reconciliar_alocacao
-- ==============================================================================

CALL pgflow.deploy('{
    "name": "saude_diario",
    "description": "Orquestra as duas alocações do dia e reconcilia os resultados",
    "schedule": "0 4 * * *",
    "tasks": [
    {"task_name": "disparar_alocacao_bridge", "trigger": "saude_alocacao_bridge"},
    {"task_name": "disparar_alocacao_array", "trigger": "saude_alocacao_array"},
    {"task_name": "reconciliar_alocacao", "call_fn": "saude.proc_reconciliar_alocacao",
     "medallion_layer": "GOLD", "dependencies": ["disparar_alocacao_bridge", "disparar_alocacao_array"]}
    ]
}', 'Spec inicial — orquestrador da saúde');
