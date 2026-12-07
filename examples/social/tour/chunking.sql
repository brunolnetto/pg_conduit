-- ==============================================================================
-- Domínio social — tour/chunking
-- ==============================================================================
-- arestas_leu em 4 chunks por hash do leitor: cada chunk apaga e regrava só as arestas
-- LEU dos seus leitores (a procedure filtra com conduit.in_chunk, que sem chunking é
-- sempre verdadeiro). O grafo é refeito antes e depois, nas mesmas condições.
--
-- Leia wall e trabalho separados: wall = do primeiro início ao último fim dos chunks
-- (o que a run espera); trabalho = soma das durações. O seed tem poucas leituras e a
-- task leva ~10 ms: os chunks só acrescentam custo (conexões e despacho). O deploy
-- avisa disso quando a task tem histórico (3+ execuções); aqui ela tem uma.
--
-- Pré-requisito: tour/versioning.sql (os passos são cumulativos)
-- ==============================================================================

-- Linha de base: o grafo sem chunking
CALL conduit.clear_run('social_diario', CURRENT_DATE);
CALL conduit.run('social_diario', CURRENT_DATE);

DROP TABLE IF EXISTS pg_temp.chunking_medida;
CREATE TEMP TABLE chunking_medida AS
SELECT 'antes'::TEXT AS cenario, count(*) AS pedacos,
       max(start_offset_ms + duration_ms) - min(start_offset_ms) AS wall_ms,
       sum(duration_ms) AS trabalho_ms
FROM conduit.run_profile('social_diario')
WHERE task_name ~ '^arestas_leu(_chunk_[0-9]+)?$';

-- Mudar chunk_config é bump MINOR; as dependências do tour/versioning continuam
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
            depends_on => '{vertices_leitores,vertices_livros}',
            chunk_config => '{"buckets": 4, "method": "hash"}'),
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
    'Chunking hash 4x em arestas_leu por leitor');

CALL conduit.clear_run('social_diario', CURRENT_DATE);
CALL conduit.run('social_diario', CURRENT_DATE);

INSERT INTO chunking_medida
SELECT 'depois', count(*), max(start_offset_ms + duration_ms) - min(start_offset_ms), sum(duration_ms)
FROM conduit.run_profile('social_diario')
WHERE task_name ~ '^arestas_leu(_chunk_[0-9]+)?$';

\echo '► arestas_leu no mesmo dia, antes e depois: wall e trabalho total'
SELECT cenario, pedacos, wall_ms, trabalho_ms FROM chunking_medida ORDER BY cenario;

-- Cada leitura exatamente uma aresta: os chunks gravaram partes disjuntas
SELECT count(*) AS arestas_leu, (SELECT count(*) FROM social.leitura) AS leituras_no_raw
FROM social.grafo_arestas WHERE tipo_relacao = 'LEU';

\echo '► Histórico por versão, chunks somados na task lógica (conduit.task_performance)'
SELECT * FROM conduit.task_performance('social_grafo') WHERE task_name = 'arestas_leu';
