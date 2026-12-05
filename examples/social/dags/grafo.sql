-- ==============================================================================
-- Domínio social — dags/grafo.sql
-- ==============================================================================
--   vertices_leitores ─┬→ arestas_segue ─────────────┐
--                      ├→ arestas_recomendou ────────┤
--   vertices_livros  ──┼→ arestas_leu ───────────────┼→ validar_grafo
--                      ├→ arestas_pertence_genero ───┤
--   vertices_generos ──┴→ arestas_interesse ─────────┘
--   Wave 0: 3 tipos de vértice em paralelo. Wave 1: 5 tipos de aresta em paralelo,
--   cada uma depende só dos vértices que liga. Wave 2: validação contra o raw.
-- ==============================================================================

CALL pgflow.deploy(pgflow.dag('social_grafo',
    description => 'ETL do OLTP da rede social de leitores para um modelo de grafo',
    tasks => ARRAY[
        pgflow.task('vertices_leitores', 'social.proc_vertices_leitores'),
        pgflow.task('vertices_livros', 'social.proc_vertices_livros'),
        pgflow.task('vertices_generos', 'social.proc_vertices_generos'),
        pgflow.task('arestas_segue', 'social.proc_arestas_segue',
            depends_on => '{vertices_leitores}'),
        pgflow.task('arestas_recomendou', 'social.proc_arestas_recomendou',
            depends_on => '{vertices_leitores,vertices_livros}'),
        pgflow.task('arestas_leu', 'social.proc_arestas_leu',
            depends_on => '{vertices_leitores,vertices_livros}'),
        pgflow.task('arestas_pertence_genero', 'social.proc_arestas_pertence_genero',
            depends_on => '{vertices_livros,vertices_generos}'),
        pgflow.task('arestas_interesse', 'social.proc_arestas_interesse',
            depends_on => '{vertices_leitores,vertices_generos}'),
        pgflow.task('validar_grafo', 'social.proc_validar_grafo',
            depends_on => '{arestas_segue,arestas_recomendou,arestas_leu,arestas_pertence_genero,arestas_interesse}')],
    contracts => ARRAY[
        pgflow.contract('social.grafo_arestas',
            columns => '{
                "origem_id": {"not_null": true, "references": {"table": "social.grafo_vertices", "column": "vertice_id"}},
                "destino_id": {"not_null": true, "references": {"table": "social.grafo_vertices", "column": "vertice_id"}},
                "tipo_relacao": {"accepted_values": ["SEGUE", "RECOMENDOU", "LEU", "PERTENCE_AO_GENERO", "INTERESSE_EM"]},
                "peso": {"min": 0, "max": 1}}',
            expressions => '[{"name": "sem_laco", "sql": "origem_id <> destino_id"}]')]),
    'Spec inicial — grafo de leitores');
