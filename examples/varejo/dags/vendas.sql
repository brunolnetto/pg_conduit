-- ==============================================================================
-- Domínio varejo — dags/vendas.sql
-- ==============================================================================
-- ingestao_fato_vendas → acumular_atividade → acumular_vendas_mes → ingestao_gold_diaria
-- ==============================================================================

-- Vendas: fato point-in-time (usa as dimensões do mesmo dia), acumuladas e gold
CALL conduit.deploy(conduit.dag('varejo_vendas',
    description => 'Fato de vendas point-in-time, acumuladas e métricas diárias (OBT)',
    tasks => ARRAY[
        conduit.task('ingestao_fato_vendas', 'varejo.proc_ingestao_fato_vendas',
            retries => 1,
            retry_delay_seconds => 10),
        conduit.task('acumular_atividade', 'varejo.proc_acumular_atividade',
            depends_on => '{ingestao_fato_vendas}'),
        conduit.task('acumular_vendas_mes', 'varejo.proc_acumular_vendas_mensal',
            depends_on => '{acumular_atividade}'),
        conduit.task('ingestao_gold_diaria', 'varejo.proc_ingestao_gold_diaria',
            depends_on => '{acumular_vendas_mes}')],
    contracts => ARRAY[
        conduit.contract('varejo.fato_vendas',
            partition => 'data_venda',
            columns => '{
                "venda_id": {"type": "integer", "not_null": true, "unique": true},
                "cliente_sk": {"not_null": true, "references": {"table": "varejo.dim_cliente_type2", "column": "cliente_sk"}},
                "produto_id": {"not_null": true},
                "quantidade": {"min": 1},
                "valor_total": {"type": "numeric", "min": 0}}',
            rows => '{"min": 1}',
            volume => '{"min_pct": 50, "max_pct": 200}'),
        conduit.contract('varejo.dim_cliente_type2',
            role => 'consumer',
            columns => '{
                "cliente_sk": {"not_null": true, "unique": true},
                "cliente_id": {"not_null": true}}',
            unique_key => '{cliente_id,versao}',
            expressions => '[{"name": "vigencia_ordenada", "sql": "data_fim IS NULL OR data_fim >= data_inicio"}]')]),
    'Spec inicial — vendas do varejo');
