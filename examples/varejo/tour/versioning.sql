-- ==============================================================================
-- Domínio varejo — tour/versioning
-- ==============================================================================
-- Histórico de versões, redeploy com nova task (bump semver automático), diff da
-- última versão, performance por versão e diagramas Mermaid, pela API pública.
--
-- Pré-requisito: executar.sql (os passos são cumulativos)
-- ==============================================================================

-- ==============================================================================
-- VERSIONAMENTO
-- ==============================================================================

-- Versões publicadas: geração na árvore, versão pai, o que mudou e quantas runs cada uma
-- executou (o spec de cada uma fica em conduit.versions.spec)
SELECT dag_name, version, generation, parent_version, is_active, deployed_at, total_runs, change_summary
FROM conduit.versions WHERE dag_name LIKE 'varejo\_%'
ORDER BY dag_name, version_id;

-- Redeploy com mudança: adiciona uma task de envio de relatório depois do gold.
-- Tasks novas no fim do grafo = MINOR (v1.1.0), calculado pelo motor.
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
    'Adicionada task envio_relatorio no downstream do gold');

-- O que mudou na última versão (diff entre as duas últimas, sem IDs)
SELECT * FROM conduit.diff_versions('varejo_vendas');

-- Runs por versão: quantas, sucesso e wall time (separa estrutura de volume)
SELECT * FROM conduit.version_performance('varejo_vendas');

-- Impacto da versão nova sobre cada task, contra a anterior (só runs INCREMENTAL;
-- com uma run por versão o sinal é indicativo)
SELECT dag_name, task_name, version, prev_version, executions, success_rate_delta,
       wall_ms, wall_ms_delta, p95_ms_delta, signal
FROM conduit.version_impact('varejo_vendas') WHERE prev_version IS NOT NULL;

-- Diagrama Mermaid da topologia ativa (com health overlay)
-- Copie a saída e cole em https://mermaid.live para visualizar interativamente
SELECT conduit.mermaid('varejo_vendas');

-- Diagrama da primeira versão a partir do snapshot histórico (antes da task envio_relatorio)
SELECT conduit.mermaid('varejo_vendas',
    (SELECT min(version_id) FROM conduit.versions WHERE dag_name = 'varejo_vendas'));
