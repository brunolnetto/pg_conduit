-- ==============================================================================
-- Domínio saúde — dags.sql: deploy dos DAGs
-- ==============================================================================
--   saude_alocacao_bridge   validar_pesos_bridge → alocar_valor_bridge
--   saude_alocacao_array    derivar_fato_array → alocar_valor_array
--
--   saude_diario (DAG de DAGs): as duas modelagens em paralelo e uma task de
--   qualidade que exige resultados iguais e sem inflar o valor da fato
--       disparar_alocacao_bridge ─┐
--       disparar_alocacao_array ──┴→ reconciliar_alocacao
--
-- Pré-requisitos: pgflow_engine.sql, setup.sql, procedures.sql
-- ==============================================================================

CALL pgflow.reset_dag('saude_diario');
CALL pgflow.reset_dag('saude_alocacao_bridge');
CALL pgflow.reset_dag('saude_alocacao_array');

CALL pgflow.deploy('{
    "name": "saude_alocacao_bridge",
    "description": "Alocação do valor das consultas por diagnóstico via bridge com pesos (Kimball)",
    "tasks": [
    {"task_name": "validar_pesos_bridge", "call_fn": "saude.proc_validar_pesos_bridge",
     "medallion_layer": "SILVER"},
    {"task_name": "alocar_valor_bridge", "call_fn": "saude.proc_alocar_valor_bridge",
     "medallion_layer": "GOLD", "dependencies": ["validar_pesos_bridge"]}
    ]
}', 'Spec inicial — alocação via bridge');

CALL pgflow.deploy('{
    "name": "saude_alocacao_array",
    "description": "Alocação do valor das consultas por diagnóstico via arrays na fato (Big Data)",
    "tasks": [
    {"task_name": "derivar_fato_array", "call_fn": "saude.proc_derivar_fato_array",
     "medallion_layer": "SILVER"},
    {"task_name": "alocar_valor_array", "call_fn": "saude.proc_alocar_valor_array",
     "medallion_layer": "GOLD", "dependencies": ["derivar_fato_array"]}
    ]
}', 'Spec inicial — alocação via arrays');

CALL pgflow.deploy('{
    "name": "saude_diario",
    "description": "Orquestra as duas alocações do dia e reconcilia os resultados",
    "schedule": "0 4 * * *",
    "tasks": [
    {"task_name": "disparar_alocacao_bridge", "call_fn": "pgflow.trigger_dag",
     "call_args": [{"literal": "saude_alocacao_bridge"}, "$1"]},
    {"task_name": "disparar_alocacao_array", "call_fn": "pgflow.trigger_dag",
     "call_args": [{"literal": "saude_alocacao_array"}, "$1"]},
    {"task_name": "reconciliar_alocacao", "call_fn": "saude.proc_reconciliar_alocacao",
     "medallion_layer": "GOLD", "dependencies": ["disparar_alocacao_bridge", "disparar_alocacao_array"]}
    ]
}', 'Spec inicial — orquestrador da saúde');
