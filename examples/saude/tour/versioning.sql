-- ==============================================================================
-- Domínio saude — tour/versioning
-- ==============================================================================
-- Redeploy de saude_alocacao_array com um data contract novo sobre a alocação via
-- arrays (o mesmo nível de garantia que a bridge já tem). Contrato novo = mais
-- restrito: bump MINOR e um WARNING no deploy, porque dados que passavam podem
-- falhar o portão. O último dia é refeito na versão nova e comparado com as anteriores.
--
-- Pré-requisito: executar.sql (os passos são cumulativos)
-- ==============================================================================

SELECT max(data_consulta) AS ultimo_dia FROM saude.fato_consulta \gset

CALL conduit.deploy(conduit.dag('saude_alocacao_array',
    description => 'Alocação do valor das consultas por diagnóstico via arrays na fato (Big Data)',
    tasks => ARRAY[
        conduit.task('derivar_fato_array', 'saude.proc_derivar_fato_array'),
        conduit.task('alocar_valor_array', 'saude.proc_alocar_valor_array',
            depends_on => '{derivar_fato_array}')],
    contracts => ARRAY[
        conduit.contract('saude.alocacao_array',
            partition => 'data_consulta',
            columns => '{
                "codigo_cid": {"not_null": true, "matches": "^[A-Z][0-9]{2}"},
                "valor_alocado": {"not_null": true, "min": 0}}',
            unique_key => '{data_consulta,codigo_cid}',
            rows => '{"min": 1}')]),
    'Data contract na alocação via arrays');

-- O que mudou: a task-portão do contrato e as dependências que ela cria
SELECT * FROM conduit.diff_versions('saude_alocacao_array');

-- Refaz o último dia: limpar o orquestrador limpa também as runs filhas
CALL conduit.clear_run('saude_diario', :'ultimo_dia');
CALL conduit.run('saude_diario', :'ultimo_dia');

-- O contrato avaliado na run nova
SELECT dag_name, table_name, check_name, column_name, status, failing_rows, detail
FROM conduit.contract_results
WHERE dag_name = 'saude_alocacao_array' AND run_date = :'ultimo_dia'
ORDER BY status DESC, check_name;

-- Versões e runs de cada uma
SELECT dag_name, version, generation, parent_version, is_active, total_runs, change_summary
FROM conduit.versions WHERE dag_name LIKE 'saude\_%' ORDER BY dag_name, version_id;
SELECT * FROM conduit.version_performance('saude_alocacao_array');

-- Impacto da versão nova sobre cada task, contra a anterior (só runs INCREMENTAL;
-- com uma run por versão o sinal é indicativo)
SELECT dag_name, task_name, version, prev_version, executions, success_rate_delta,
       wall_ms, wall_ms_delta, p95_ms_delta, signal
FROM conduit.version_impact('saude_alocacao_array') WHERE prev_version IS NOT NULL;

-- Topologia ativa (com a task-portão) e a da primeira versão, do snapshot histórico
SELECT conduit.mermaid('saude_alocacao_array');
SELECT conduit.mermaid('saude_alocacao_array',
    (SELECT min(version_id) FROM conduit.versions WHERE dag_name = 'saude_alocacao_array'));
