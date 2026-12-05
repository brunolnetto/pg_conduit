-- ==============================================================================
-- Domínio varejo — dags/engajamento.sql
-- ==============================================================================
-- derivar_usuarios_dim ───────────────────────────────┐
-- derivar_atividade_fato → acumular_atividade_usuario ┴→ engajamento_por_segmento
-- ==============================================================================

-- Engajamento: fato de atividade e tabela cumulativa (Yesterday + Today)
CALL pgflow.deploy(pgflow.dag('varejo_engajamento',
    description => 'Fato de atividade de clientes e tabela cumulativa de engajamento',
    tasks => ARRAY[
        pgflow.task('derivar_usuarios_dim', 'engajamento.proc_derivar_usuarios_dim'),
        pgflow.task('derivar_atividade_fato', 'engajamento.proc_derivar_atividade_fato'),
        pgflow.task('acumular_atividade_usuario', 'engajamento.proc_acumular_atividade',
            depends_on => '{derivar_atividade_fato}'),
        pgflow.task('engajamento_por_segmento', 'engajamento.proc_engajamento_por_segmento',
            depends_on => '{derivar_usuarios_dim,acumular_atividade_usuario}')]),
    'Spec inicial — engajamento do varejo');
