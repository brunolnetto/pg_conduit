-- ==============================================================================
-- Domínio varejo — tour/05_chunking
-- ==============================================================================
-- Chunking do caminho crítico, medido com justiça: o mesmo dia reprocessado antes e
-- depois, nas mesmas condições, pela API pública.
--
-- Leia wall e trabalho separados:
--   wall     = do primeiro início ao último fim dos chunks (o que a run espera);
--   trabalho = soma das durações dos chunks.
-- O chunking compensa quando cada chunk faz ~1/N do trabalho e a task é pesada o bastante
-- para pagar a conexão de cada chunk. As tasks deste exemplo levam ~100 ms: o wall muda
-- pouco (para mais ou para menos) e o trabalho total dobra ou triplica, e o deploy avisa.
--
-- Pré-requisito: tour/04_proactive_alerts.sql (os passos são cumulativos)
-- ==============================================================================

-- Linha de base: reprocessa o último dia sem chunking. Limpar a run do orquestrador
-- limpa também as runs filhas que ele disparou, e a nova run dispara todas de novo.
CALL conduit.clear_run('varejo_diario', '2024-06-04');
CALL conduit.run('varejo_diario', '2024-06-04');

DROP TABLE IF EXISTS pg_temp.chunking_medida;
CREATE TEMP TABLE chunking_medida AS
SELECT 'antes'::TEXT AS cenario,
       regexp_replace(task_name, '_chunk_[0-9]+$', '') AS task,
       count(*) AS pedacos,
       max(start_offset_ms + duration_ms) - min(start_offset_ms) AS wall_ms,
       sum(duration_ms) AS trabalho_ms
FROM conduit.run_profile('varejo_diario', '2024-06-04')
WHERE task_name ~ '^(snapshot_clientes|acumular_atividade)(_chunk_[0-9]+)?$'
GROUP BY 1, 2;

-- ==============================================================================
-- Redeploy com chunking: snapshot_clientes (varejo_dimensoes) e acumular_atividade
-- (varejo_vendas) em 4 chunks paralelos por hash de cliente_id. Mudar chunk_config é
-- bump MINOR. As procedures não mudam: já filtram com conduit.in_chunk(cliente_id).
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

-- O diff da nova versão
SELECT * FROM conduit.diff_versions('varejo_vendas');

-- O mesmo dia, agora com chunking
CALL conduit.clear_run('varejo_diario', '2024-06-04');
CALL conduit.run('varejo_diario', '2024-06-04');

INSERT INTO chunking_medida
SELECT 'depois', regexp_replace(task_name, '_chunk_[0-9]+$', ''), count(*),
       max(start_offset_ms + duration_ms) - min(start_offset_ms), sum(duration_ms)
FROM conduit.run_profile('varejo_diario', '2024-06-04')
WHERE task_name ~ '^(snapshot_clientes|acumular_atividade)(_chunk_[0-9]+)?$'
GROUP BY 1, 2;

-- 2024-06-04 antes e depois: wall (o que a run espera) e trabalho total
SELECT task, cenario, pedacos, wall_ms, trabalho_ms
FROM chunking_medida ORDER BY task, cenario;

-- Os chunks rodando em paralelo: início relativo à run do orquestrador
SELECT dag_name, task_name, start_offset_ms, duration_ms, rows_processed
FROM conduit.run_profile('varejo_diario', '2024-06-04')
WHERE task_name LIKE '%\_chunk\_%'
ORDER BY start_offset_ms;

-- Histórico por task e versão, com os chunks somados na task lógica
SELECT * FROM conduit.task_performance('varejo_vendas')
WHERE task_name = 'acumular_atividade';
