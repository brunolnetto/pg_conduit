-- ==============================================================================
-- Domínio varejo — dags/engajamento.sql
-- ==============================================================================
-- derivar_usuarios_dim ───────────────────────────────┐
-- derivar_atividade_fato → acumular_atividade_usuario ┴→ engajamento_por_segmento
-- ==============================================================================

-- Engajamento: fato de atividade e tabela cumulativa (Yesterday + Today)
CALL pgflow.deploy('{
    "name": "varejo_engajamento",
    "description": "Fato de atividade de clientes e tabela cumulativa de engajamento",
    "tasks": [
    {"task_name": "derivar_usuarios_dim", "call_fn": "engajamento.proc_derivar_usuarios_dim",
     "call_args": [], "medallion_layer": "SILVER"},
    {"task_name": "derivar_atividade_fato", "call_fn": "engajamento.proc_derivar_atividade_fato",
     "medallion_layer": "SILVER"},
    {"task_name": "acumular_atividade_usuario", "call_fn": "engajamento.proc_acumular_atividade",
     "call_args": ["($1::DATE - 1)", "$1"], "medallion_layer": "SILVER",
     "dependencies": ["derivar_atividade_fato"]},
    {"task_name": "engajamento_por_segmento", "call_fn": "engajamento.proc_engajamento_por_segmento",
     "medallion_layer": "GOLD", "dependencies": ["derivar_usuarios_dim", "acumular_atividade_usuario"]}
    ]
}', 'Spec inicial — engajamento do varejo');
