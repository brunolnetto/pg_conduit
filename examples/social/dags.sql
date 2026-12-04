-- ==============================================================================
-- Domínio social — dags.sql: deploy dos DAGs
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
-- Pré-requisitos: pgflow_engine.sql, setup.sql, procedures*.sql
-- ==============================================================================

CALL pgflow.reset_dag('social_diario');
CALL pgflow.reset_dag('social_grafo');
CALL pgflow.reset_dag('social_recomendacoes');

CALL pgflow.deploy('{
    "name": "social_grafo",
    "description": "ETL do OLTP da rede social de leitores para um modelo de grafo",
    "tasks": [
    {"task_name": "vertices_leitores", "call_fn": "social.proc_vertices_leitores", "medallion_layer": "SILVER"},
    {"task_name": "vertices_livros",   "call_fn": "social.proc_vertices_livros",   "medallion_layer": "SILVER"},
    {"task_name": "vertices_generos",  "call_fn": "social.proc_vertices_generos",  "medallion_layer": "SILVER"},

    {"task_name": "arestas_segue", "call_fn": "social.proc_arestas_segue", "medallion_layer": "SILVER",
     "dependencies": ["vertices_leitores"]},
    {"task_name": "arestas_recomendou", "call_fn": "social.proc_arestas_recomendou", "medallion_layer": "GOLD",
     "dependencies": ["vertices_leitores", "vertices_livros"]},
    {"task_name": "arestas_leu", "call_fn": "social.proc_arestas_leu", "medallion_layer": "SILVER",
     "dependencies": ["vertices_leitores", "vertices_livros"]},
    {"task_name": "arestas_pertence_genero", "call_fn": "social.proc_arestas_pertence_genero", "medallion_layer": "SILVER",
     "dependencies": ["vertices_livros", "vertices_generos"]},
    {"task_name": "arestas_interesse", "call_fn": "social.proc_arestas_interesse", "medallion_layer": "SILVER",
     "dependencies": ["vertices_leitores", "vertices_generos"]},

    {"task_name": "validar_grafo", "call_fn": "social.proc_validar_grafo", "medallion_layer": "GOLD",
     "dependencies": ["arestas_segue", "arestas_recomendou", "arestas_leu",
                      "arestas_pertence_genero", "arestas_interesse"]}
    ]
}', 'Spec inicial — grafo de leitores');

CALL pgflow.deploy('{
    "name": "social_recomendacoes",
    "description": "Influenciadores, recomendações de livros e sugestões de conexão derivadas do grafo",
    "tasks": [
    {"task_name": "influenciadores", "call_fn": "social.proc_influenciadores", "medallion_layer": "GOLD"},
    {"task_name": "recomendacoes_amigos", "call_fn": "social.proc_recomendacoes_amigos", "medallion_layer": "GOLD"},
    {"task_name": "sugestoes_conexao", "call_fn": "social.proc_sugestoes_conexao", "medallion_layer": "GOLD"},
    {"task_name": "validar_recomendacoes", "call_fn": "social.proc_validar_recomendacoes", "medallion_layer": "GOLD",
     "dependencies": ["influenciadores", "recomendacoes_amigos", "sugestoes_conexao"]}
    ]
}', 'Spec inicial — recomendações');

CALL pgflow.deploy('{
    "name": "social_diario",
    "description": "Orquestra o grafo de leitores e as recomendações derivadas dele",
    "schedule": "0 5 * * *",
    "tasks": [
    {"task_name": "disparar_grafo", "call_fn": "pgflow.trigger_dag",
     "call_args": [{"literal": "social_grafo"}, "$1"]},
    {"task_name": "disparar_recomendacoes", "call_fn": "pgflow.trigger_dag",
     "call_args": [{"literal": "social_recomendacoes"}, "$1"], "dependencies": ["disparar_grafo"]}
    ]
}', 'Spec inicial — orquestrador social');

INSERT INTO dag_engine.table_layer_registry VALUES
    ('social', 'grafo_vertices',       'Silver'),
    ('social', 'grafo_arestas',        'Silver'),
    ('social', 'influenciadores',      'Gold'),
    ('social', 'recomendacoes_amigos', 'Gold'),
    ('social', 'sugestoes_conexao',    'Gold')
ON CONFLICT DO NOTHING;
