-- ==============================================================================
-- Domínio varejo — dags/engajamento.sql
-- ==============================================================================
-- derivar_usuarios_dim ───────────────────────────────┐
-- derivar_atividade_fato → acumular_atividade_usuario ┴→ engajamento_por_segmento
-- ==============================================================================

-- Engajamento: fato de atividade e tabela cumulativa (Yesterday + Today)
CALL conduit.deploy(conduit.dag('varejo_engajamento',
    description => 'Fato de atividade de clientes e tabela cumulativa de engajamento',
    tasks => ARRAY[
        conduit.task('derivar_usuarios_dim', 'engajamento.proc_derivar_usuarios_dim'),
        conduit.task('derivar_atividade_fato', 'engajamento.proc_derivar_atividade_fato'),
        conduit.task('acumular_atividade_usuario', 'engajamento.proc_acumular_atividade',
            depends_on => '{derivar_atividade_fato}'),
        conduit.task('engajamento_por_segmento', 'engajamento.proc_engajamento_por_segmento',
            depends_on => '{derivar_usuarios_dim,acumular_atividade_usuario}')]),
    'Spec inicial — engajamento do varejo');
