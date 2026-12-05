-- ==============================================================================
-- Domínio varejo — tour/05_chunking
-- ==============================================================================
-- Redeploy com chunking hash 4x no critical path, nova run e comparação
-- entre versões, pela API pública.
--
-- Pré-requisito: tour/04_proactive_alerts.sql (os passos são cumulativos)
-- ==============================================================================

-- ==============================================================================
-- Redeploy com chunking do critical path
-- snapshot_clientes (varejo_dimensoes) e acumular_atividade (varejo_vendas) são
-- particionadas em 4 chunks paralelos por hash de cliente_id. A task original é
-- substituída pelos chunks: bump MAJOR calculado pelo motor. As procedures não mudam:
-- já filtram com conduit.in_chunk(cliente_id), então o manifest só declara chunk_config.
-- ==============================================================================
CALL conduit.deploy(conduit.dag('varejo_dimensoes',
    description => 'Dimensões de clientes (SCD1/SCD2) e produtos (SCD3) do varejo',
    allow_disconnected => true,
    tasks => ARRAY[
        conduit.task('snapshot_clientes', 'varejo.proc_snapshot_clientes',
            chunk_config => '{"buckets": 4, "method": "hash"}'),
        conduit.task('upsert_clientes_scd1', 'varejo.proc_upsert_clientes_scd1'),
        conduit.task('upsert_clientes_scd2', 'varejo.proc_upsert_clientes_scd2'),
        conduit.task('reconciliar_scd2', 'varejo.proc_reconciliar_scd2',
            depends_on => '{snapshot_clientes,upsert_clientes_scd2}'),
        conduit.task('upsert_produtos_scd3', 'varejo.proc_upsert_produtos_scd3')]),
    'Chunking hash 4x em snapshot_clientes por cliente_id');

CALL conduit.deploy(conduit.dag('varejo_vendas',
    description => 'Fato de vendas point-in-time, acumuladas e métricas diárias (OBT)',
    tasks => ARRAY[
        conduit.task('ingestao_fato_vendas', 'varejo.proc_ingestao_fato_vendas',
            retries => 1,
            retry_delay_seconds => 10),
        conduit.task('acumular_atividade', 'varejo.proc_acumular_atividade',
            depends_on => '{ingestao_fato_vendas}',
            chunk_config => '{"buckets": 4, "method": "hash"}'),
        conduit.task('acumular_vendas_mes', 'varejo.proc_acumular_vendas_mensal',
            depends_on => '{acumular_atividade}'),
        conduit.task('ingestao_gold_diaria', 'varejo.proc_ingestao_gold_diaria',
            depends_on => '{acumular_vendas_mes}'),
        conduit.task('envio_relatorio', 'dag_engine.proc_noop',
            depends_on => '{ingestao_gold_diaria}')],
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
    'Chunking hash 4x em acumular_atividade por cliente_id');

-- O diff da nova versão: a task deu lugar aos chunks
SELECT * FROM conduit.diff_versions('varejo_vendas');

-- Refaz o último dia com as novas versões: limpar a run do orquestrador limpa
-- também as runs filhas que ele disparou, e a nova run dispara todas de novo.
CALL conduit.clear_run('varejo_diario', '2024-06-04');
CALL conduit.run('varejo_diario', '2024-06-04');

-- Os chunks rodam em paralelo: início relativo e duração de cada um na nova run
SELECT dag_name, task_name, start_offset_ms, duration_ms, rows_processed
FROM conduit.run_profile('varejo_diario', '2024-06-04')
WHERE task_name LIKE '%\_chunk\_%'
ORDER BY start_offset_ms;

-- Wall time por versão: antes vs depois do chunking
SELECT * FROM conduit.version_performance('varejo_vendas');
