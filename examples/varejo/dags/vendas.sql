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
     "max_retries": 1, "retry_delay_seconds": 10},
    {"task_name": "acumular_atividade", "call_fn": "varejo.proc_acumular_atividade",
     "dependencies": ["ingestao_fato_vendas"]},
    {"task_name": "acumular_vendas_mes", "call_fn": "varejo.proc_acumular_vendas_mensal",
     "dependencies": ["acumular_atividade"]},
    {"task_name": "ingestao_gold_diaria", "call_fn": "varejo.proc_ingestao_gold_diaria",
     "dependencies": ["acumular_vendas_mes"]}
    ],
    "contracts": [
    {"table": "varejo.fato_vendas", "partition": "data_venda",
     "columns": {
       "venda_id":    {"type": "integer", "not_null": true, "unique": true},
       "cliente_sk":  {"not_null": true,
                       "references": {"table": "varejo.dim_cliente_type2", "column": "cliente_sk"}},
       "produto_id":  {"not_null": true},
       "quantidade":  {"min": 1},
       "valor_total": {"type": "numeric", "min": 0}},
     "rows": {"min": 1},
     "volume": {"min_pct": 50, "max_pct": 200}},
    {"table": "varejo.dim_cliente_type2", "role": "consumer",
     "columns": {
       "cliente_sk": {"not_null": true, "unique": true},
       "cliente_id": {"not_null": true}},
     "unique": ["cliente_id", "versao"],
     "expressions": [{"name": "vigencia_ordenada", "sql": "data_fim IS NULL OR data_fim >= data_inicio"}]}
    ]
}', 'Spec inicial — vendas do varejo');
