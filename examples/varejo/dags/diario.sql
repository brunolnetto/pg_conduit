-- ==============================================================================
-- Domínio varejo — dags/diario.sql
-- ==============================================================================
-- DAG de DAGs:
--     disparar_dimensoes → disparar_vendas ──┐
--     disparar_engajamento ──────────────────┴→ reconciliar_clientes_ativos
--
-- Requer os DAGs filhos: o deploy recusa "trigger" para um DAG que não existe.
-- ==============================================================================

-- DAG de DAGs: cada task dispara um DAG filho na mesma data e falha se ele falhar.
-- Só o orquestrador tem schedule: os filhos rodam quando ele os dispara.
CALL pgflow.deploy('{
    "name": "varejo_diario",
    "description": "Orquestra o dia do varejo: dimensões → vendas, engajamento e reconciliação",
    "schedule": "0 2 * * *",
    "tasks": [
    {"task_name": "disparar_dimensoes", "trigger": "varejo_dimensoes"},
    {"task_name": "disparar_vendas", "trigger": "varejo_vendas", "dependencies": ["disparar_dimensoes"]},
    {"task_name": "disparar_engajamento", "trigger": "varejo_engajamento"},
    {"task_name": "reconciliar_clientes_ativos", "call_fn": "varejo.proc_reconciliar_clientes_ativos",
     "medallion_layer": "GOLD", "dependencies": ["disparar_vendas", "disparar_engajamento"]}
    ]
}', 'Spec inicial — orquestrador do varejo');
