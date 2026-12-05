-- ==============================================================================
-- Domínio social — dags/_all.sql: deploy dos DAGs
-- ==============================================================================
--   social_grafo
--     vertices_leitores ─┬→ arestas_segue ─────────────┐
--                        ├→ arestas_recomendou ────────┤
--     vertices_livros  ──┼→ arestas_leu ───────────────┼→ validar_grafo
--                        ├→ arestas_pertence_genero ───┤
--     vertices_generos ──┴→ arestas_interesse ─────────┘
--     Wave 0: 3 tipos de vértice em paralelo. Wave 1: 5 tipos de aresta em paralelo,
--     cada uma depende só dos vértices que liga. Wave 2: validação contra o raw.
--
--   social_recomendacoes (lê o grafo)
--     influenciadores ──────┐
--     recomendacoes_amigos ─┼→ validar_recomendacoes
--     sugestoes_conexao ────┘
--
--   social_diario (DAG de DAGs): disparar_grafo → disparar_recomendacoes
--
-- Pré-requisitos: pgflow_engine.sql, setup.sql, procedures/_all.sql
-- ==============================================================================

CALL pgflow.reset_dag('social_diario');
CALL pgflow.reset_dag('social_grafo');
CALL pgflow.reset_dag('social_recomendacoes');

\ir grafo.sql
\ir recomendacoes.sql
\ir diario.sql

INSERT INTO dag_engine.table_layer_registry VALUES
    ('social', 'grafo_vertices',       'Silver'),
    ('social', 'grafo_arestas',        'Silver'),
    ('social', 'influenciadores',      'Gold'),
    ('social', 'recomendacoes_amigos', 'Gold'),
    ('social', 'sugestoes_conexao',    'Gold')
ON CONFLICT DO NOTHING;
