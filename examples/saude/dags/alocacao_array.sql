-- ==============================================================================
-- Domínio saúde — dags/alocacao_array.sql
-- ==============================================================================
-- derivar_fato_array → alocar_valor_array
-- ==============================================================================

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
