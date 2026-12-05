-- ==============================================================================
-- Domínio social — dags/recomendacoes.sql
-- ==============================================================================
-- Lê o grafo:
--   influenciadores ──────┐
--   recomendacoes_amigos ─┼→ validar_recomendacoes
--   sugestoes_conexao ────┘
-- ==============================================================================

CALL conduit.deploy(conduit.dag('social_recomendacoes',
    description => 'Influenciadores, recomendações de livros e sugestões de conexão derivadas do grafo',
    tasks => ARRAY[
        conduit.task('influenciadores', 'social.proc_influenciadores'),
        conduit.task('recomendacoes_amigos', 'social.proc_recomendacoes_amigos'),
        conduit.task('sugestoes_conexao', 'social.proc_sugestoes_conexao'),
        conduit.task('validar_recomendacoes', 'social.proc_validar_recomendacoes',
            depends_on => '{influenciadores,recomendacoes_amigos,sugestoes_conexao}')]),
    'Spec inicial — recomendações');
