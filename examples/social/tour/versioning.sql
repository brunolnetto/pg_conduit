-- ==============================================================================
-- Domínio social — tour/versioning
-- ==============================================================================
-- Redeploy de social_grafo que muda dependências: arestas_interesse passa a esperar
-- arestas_leu. As duas apagam e regravam linhas de social.grafo_arestas; em série, não
-- disputam a tabela. Mudar as dependências de uma task existente é bump MAJOR (a
-- ordem de execução muda). O grafo é refeito na versão nova e comparado.
--
-- Pré-requisito: executar.sql (os passos são cumulativos)
-- ==============================================================================

CALL conduit.deploy(conduit.dag('social_grafo',
    description => 'ETL do OLTP da rede social de leitores para um modelo de grafo',
    tasks => ARRAY[
        conduit.task('vertices_leitores', 'social.proc_vertices_leitores'),
        conduit.task('vertices_livros', 'social.proc_vertices_livros'),
        conduit.task('vertices_generos', 'social.proc_vertices_generos'),
        conduit.task('arestas_segue', 'social.proc_arestas_segue',
            depends_on => '{vertices_leitores}'),
        conduit.task('arestas_recomendou', 'social.proc_arestas_recomendou',
            depends_on => '{vertices_leitores,vertices_livros}'),
        conduit.task('arestas_leu', 'social.proc_arestas_leu',
            depends_on => '{vertices_leitores,vertices_livros}'),
        conduit.task('arestas_pertence_genero', 'social.proc_arestas_pertence_genero',
            depends_on => '{vertices_livros,vertices_generos}'),
        conduit.task('arestas_interesse', 'social.proc_arestas_interesse',
            depends_on => '{vertices_leitores,vertices_generos,arestas_leu}'),
        conduit.task('validar_grafo', 'social.proc_validar_grafo',
            depends_on => '{arestas_segue,arestas_recomendou,arestas_leu,arestas_pertence_genero,arestas_interesse}')],
    contracts => ARRAY[
        conduit.contract('social.grafo_arestas',
            columns => '{
                "origem_id": {"not_null": true, "references": {"table": "social.grafo_vertices", "column": "vertice_id"}},
                "destino_id": {"not_null": true, "references": {"table": "social.grafo_vertices", "column": "vertice_id"}},
                "tipo_relacao": {"accepted_values": ["SEGUE", "RECOMENDOU", "LEU", "PERTENCE_AO_GENERO", "INTERESSE_EM"]},
                "peso": {"min": 0, "max": 1}}',
            expressions => '[{"name": "sem_laco", "sql": "origem_id <> destino_id"}]')]),
    'arestas_interesse depois de arestas_leu (escritas em série em grafo_arestas)');

-- O que mudou: DEPS_CHANGED, por isso MAJOR
SELECT * FROM conduit.diff_versions('social_grafo');

-- Refaz o grafo: limpar o orquestrador limpa também as runs filhas
CALL conduit.clear_run('social_diario', CURRENT_DATE);
CALL conduit.run('social_diario', CURRENT_DATE);

-- Na versão nova, arestas_interesse começa depois do fim de arestas_leu
SELECT task_name, start_offset_ms, duration_ms
FROM conduit.run_profile('social_diario')
WHERE task_name IN ('arestas_leu', 'arestas_interesse') ORDER BY start_offset_ms;

-- Versões e runs de cada uma
SELECT dag_name, version, generation, parent_version, is_active, total_runs, change_summary
FROM conduit.versions WHERE dag_name LIKE 'social\_%' ORDER BY dag_name, version_id;
SELECT * FROM conduit.version_performance('social_grafo');

-- Impacto da versão nova sobre cada task, contra a anterior (só runs INCREMENTAL;
-- com uma run por versão o sinal é indicativo)
SELECT dag_name, task_name, version, prev_version, executions, success_rate_delta,
       wall_ms, wall_ms_delta, p95_ms_delta, signal
FROM conduit.version_impact('social_grafo') WHERE prev_version IS NOT NULL;

-- Topologia ativa e a da primeira versão, do snapshot histórico
SELECT conduit.mermaid('social_grafo');
SELECT conduit.mermaid('social_grafo',
    (SELECT min(version_id) FROM conduit.versions WHERE dag_name = 'social_grafo'));
