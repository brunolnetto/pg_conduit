-- ==============================================================================
-- Domínio varejo — dags/vendas.sql
-- ==============================================================================
-- ingestao_fato_vendas → acumular_atividade → acumular_vendas_mes → ingestao_gold_diaria
-- ==============================================================================

-- Vendas: fato point-in-time (usa as dimensões do mesmo dia), acumuladas e gold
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
     "medallion_layer": "GOLD", "dependencies": ["acumular_vendas_mes"]}
    ]
}', 'Spec inicial — vendas do varejo');
