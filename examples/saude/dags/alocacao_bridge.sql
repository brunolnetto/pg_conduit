-- ==============================================================================
-- Domínio saúde — dags/alocacao_bridge.sql
-- ==============================================================================
-- validar_pesos_bridge → alocar_valor_bridge
-- ==============================================================================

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
