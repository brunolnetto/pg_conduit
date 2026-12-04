-- ==============================================================================
-- Exemplo grafo_social (Aula 09) — dag.sql
-- ==============================================================================
--   vertices_leitores ─┬→ arestas_segue ─────────────┐
--                      ├→ arestas_recomendou ────────┤
--   vertices_livros  ──┼→ arestas_leu ───────────────┼→ validar_grafo
--                      ├→ arestas_pertence_genero ───┤
--   vertices_generos ──┴→ arestas_interesse ─────────┘
--
-- Wave 0: 3 tipos de vértice em paralelo. Wave 1: 5 tipos de aresta em paralelo,
-- cada uma depende só dos vértices que liga. Wave 2: assertions da aula.
--
-- Pré-requisitos: pgflow_engine.sql, setup.sql, procedures.sql
-- ==============================================================================

CALL dag_engine.proc_reset_dag('grafo_social');

CALL dag_engine.proc_deploy_dag('{
    "name": "grafo_social",
    "description": "Aula 09: ETL do OLTP da rede social de leitores para modelo de grafo",
    "schedule": "0 5 * * *",
    "tasks": [
    {"task_name": "vertices_leitores", "call_fn": "rede_social.proc_vertices_leitores",
     "call_args": ["$1"], "medallion_layer": "SILVER", "dependencies": []},
    {"task_name": "vertices_livros",   "call_fn": "rede_social.proc_vertices_livros",
     "call_args": ["$1"], "medallion_layer": "SILVER", "dependencies": []},
    {"task_name": "vertices_generos",  "call_fn": "rede_social.proc_vertices_generos",
     "call_args": ["$1"], "medallion_layer": "SILVER", "dependencies": []},

    {"task_name": "arestas_segue", "call_fn": "rede_social.proc_arestas_segue",
     "call_args": ["$1"], "medallion_layer": "SILVER",
     "dependencies": ["vertices_leitores"]},
    {"task_name": "arestas_recomendou", "call_fn": "rede_social.proc_arestas_recomendou",
     "call_args": ["$1"], "medallion_layer": "GOLD",
     "dependencies": ["vertices_leitores", "vertices_livros"]},
    {"task_name": "arestas_leu", "call_fn": "rede_social.proc_arestas_leu",
     "call_args": ["$1"], "medallion_layer": "SILVER",
     "dependencies": ["vertices_leitores", "vertices_livros"]},
    {"task_name": "arestas_pertence_genero", "call_fn": "rede_social.proc_arestas_pertence_genero",
     "call_args": ["$1"], "medallion_layer": "SILVER",
     "dependencies": ["vertices_livros", "vertices_generos"]},
    {"task_name": "arestas_interesse", "call_fn": "rede_social.proc_arestas_interesse",
     "call_args": ["$1"], "medallion_layer": "SILVER",
     "dependencies": ["vertices_leitores", "vertices_generos"]},

    {"task_name": "validar_grafo", "call_fn": "rede_social.proc_validar_grafo",
     "call_args": ["$1"], "medallion_layer": "GOLD",
     "dependencies": ["arestas_segue", "arestas_recomendou", "arestas_leu",
                      "arestas_pertence_genero", "arestas_interesse"]}
    ]
}'::JSONB,
'Aula 09: grafo de leitores derivado do OLTP');

-- O grafo é um snapshot completo: uma run por dia de processamento basta.
CALL dag_engine.proc_run_dag('grafo_social', CURRENT_DATE);
