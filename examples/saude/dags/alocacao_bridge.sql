-- ==============================================================================
-- Domínio saúde — dags/alocacao_bridge.sql
-- ==============================================================================
-- validar_pesos_bridge → alocar_valor_bridge
-- ==============================================================================

CALL pgflow.deploy('{
    "name": "saude_alocacao_bridge",
    "description": "Alocação do valor das consultas por diagnóstico via bridge com pesos (Kimball)",
    "tasks": [
    {"task_name": "validar_pesos_bridge", "call_fn": "saude.proc_validar_pesos_bridge"},
    {"task_name": "alocar_valor_bridge", "call_fn": "saude.proc_alocar_valor_bridge",
     "dependencies": ["validar_pesos_bridge"]}
    ],
    "contracts": [
    {"table": "saude.alocacao_bridge", "partition": "data_consulta",
     "columns": {
       "codigo_cid":    {"not_null": true, "matches": "^[A-Z][0-9]{2}"},
       "valor_alocado": {"not_null": true, "min": 0}},
     "unique": ["data_consulta", "codigo_cid"],
     "rows": {"min": 1}}
    ]
}', 'Spec inicial — alocação via bridge');
