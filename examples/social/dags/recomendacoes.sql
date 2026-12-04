-- ==============================================================================
-- Domínio social — dags/recomendacoes.sql
-- ==============================================================================
-- Lê o grafo:
--   influenciadores ──────┐
--   recomendacoes_amigos ─┼→ validar_recomendacoes
--   sugestoes_conexao ────┘
-- ==============================================================================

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
