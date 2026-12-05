-- ==============================================================================
-- Domínio social — analise/recomendacoes.sql (social_recomendacoes)
-- ==============================================================================
-- Consultas, só leitura: os traversals materializados pelo DAG.
-- Pré-requisito: executar.sql
-- ==============================================================================

-- Q3 materializado: ranking de influenciadores
SELECT posicao, nome, seguidores FROM social.influenciadores ORDER BY posicao, nome;

-- Q2 materializado para todos os leitores (exemplo: Ana)
SELECT titulo, recomendado_por, forca
FROM social.recomendacoes_amigos WHERE leitor_id = 1 ORDER BY forca DESC, titulo;

-- Q6 materializado para todos os leitores (exemplo: Ana)
SELECT nome_sugerido, generos_em_comum
FROM social.sugestoes_conexao WHERE leitor_id = 1 ORDER BY nome_sugerido;
