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
