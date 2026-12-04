-- ==============================================================================
-- Exemplo grafo_social (Aula 09) — analise.sql
-- ==============================================================================
-- Traversals da aula (Q1–Q6) sobre o grafo derivado pelo DAG grafo_social,
-- seguidos das assertions originais da aula (contagens do seed do curso).
-- Pré-requisito: dag.sql
-- ==============================================================================

-- Visualizar todos os leitores
SELECT
    vertice_id,
    propriedades ->> 'nome' AS nome,
    propriedades ->> 'idade' AS idade
FROM rede_social.grafo_vertices
WHERE tipo = 'Leitor'
ORDER BY vertice_id;

-- Visualizar todos os livros
SELECT
    vertice_id,
    (propriedades ->> 'ano')::INTEGER AS ano,
    propriedades ->> 'titulo' AS titulo,
    propriedades ->> 'autor' AS autor
FROM rede_social.grafo_vertices
WHERE tipo = 'Livro'
ORDER BY vertice_id;

-- ==============================================================================
-- 4. QUERIES DE GRAFO (Traversals)
-- ==============================================================================

-- Q1: "Quem segue quem?" (Rede Social Básica)
SELECT
    a.peso AS forca_relacao,
    v_origem.propriedades ->> 'nome' AS seguidor,
    v_destino.propriedades ->> 'nome' AS seguido
FROM rede_social.grafo_arestas AS a
INNER JOIN rede_social.grafo_vertices AS v_origem ON a.origem_id = v_origem.vertice_id
INNER JOIN rede_social.grafo_vertices AS v_destino ON a.destino_id = v_destino.vertice_id
WHERE a.tipo_relacao = 'SEGUE'
ORDER BY a.peso DESC;

-- Q2: "Quais livros foram recomendados por leitores que eu sigo?" (1 Grau)
-- Exemplo: Recomendações para Ana (vertice_id = 1)
SELECT DISTINCT
    v_livro.propriedades ->> 'titulo' AS livro_recomendado,
    v_livro.propriedades ->> 'autor' AS autor,
    v_recomendador.propriedades ->> 'nome' AS recomendado_por
FROM rede_social.grafo_arestas AS a_segue
INNER JOIN rede_social.grafo_vertices AS v_seguido ON a_segue.destino_id = v_seguido.vertice_id
INNER JOIN rede_social.grafo_arestas AS a_recomenda ON v_seguido.vertice_id = a_recomenda.origem_id
INNER JOIN rede_social.grafo_vertices AS v_livro ON a_recomenda.destino_id = v_livro.vertice_id
INNER JOIN rede_social.grafo_vertices AS v_recomendador ON a_recomenda.origem_id = v_recomendador.vertice_id
WHERE
    a_segue.origem_id = 1  -- Ana
    AND a_segue.tipo_relacao = 'SEGUE'
    AND a_recomenda.tipo_relacao = 'RECOMENDOU'
    AND v_livro.tipo = 'Livro';

-- Q3: "Influenciadores" - Quem tem mais seguidores? (Agregação)
SELECT
    v.propriedades ->> 'nome' AS nome,
    COUNT(*) AS num_seguidores
FROM rede_social.grafo_arestas AS a
INNER JOIN rede_social.grafo_vertices AS v ON a.destino_id = v.vertice_id
WHERE a.tipo_relacao = 'SEGUE'
GROUP BY v.vertice_id, v.propriedades
ORDER BY num_seguidores DESC;

-- Q4: Busca Recursiva - "Rede Estendida" (Amigos de Amigos até 3 graus)
WITH RECURSIVE rede_estendida AS (
    -- Caso Base: Quem Ana segue diretamente (1º grau)
    SELECT
        destino_id AS pessoa_id,
        1 AS grau_separacao,
        ARRAY[origem_id, destino_id] AS caminho
    FROM rede_social.grafo_arestas
    WHERE origem_id = 1 AND tipo_relacao = 'SEGUE'

    UNION ALL

    -- Recursão: Amigos dos amigos (2º, 3º grau...)
    SELECT
        a.destino_id AS pessoa_id,
        r.grau_separacao + 1 AS grau_separacao,
        r.caminho || a.destino_id AS caminho
    FROM rede_social.grafo_arestas AS a
    INNER JOIN rede_estendida AS r ON a.origem_id = r.pessoa_id
    WHERE
        a.tipo_relacao = 'SEGUE'
        AND NOT (a.destino_id = ANY(r.caminho)) -- Evita ciclos
)

SELECT
    r.grau_separacao,
    v.propriedades ->> 'nome' AS nome
FROM rede_estendida AS r
INNER JOIN rede_social.grafo_vertices AS v ON r.pessoa_id = v.vertice_id
ORDER BY r.grau_separacao, nome;

-- Q5: Recomendação de 2º Grau (Amigos de Amigos)
-- "Quais livros pessoas que meus amigos seguem estão recomendando?"
select *
FROM rede_social.grafo_vertices
where vertice_id = 1;

WITH amigos_de_amigos AS (
    SELECT distinct a2.destino_id AS pessoa_id
    FROM rede_social.grafo_arestas a1
    JOIN rede_social.grafo_arestas a2 ON a1.destino_id = a2.origem_id
    WHERE a1.origem_id = 1 -- Ana
      AND a1.tipo_relacao = 'SEGUE'
      AND a2.tipo_relacao = 'SEGUE'
      AND a2.destino_id != 1  -- Não recomendar para si mesma
)

SELECT
    v_amigo.propriedades ->> 'nome' AS lido_por,
    json_agg(distinct v_livro.propriedades ->> 'titulo') AS titulo
FROM amigos_de_amigos aa
JOIN rede_social.grafo_arestas a_rec ON aa.pessoa_id = a_rec.origem_id
JOIN rede_social.grafo_vertices v_livro ON a_rec.destino_id = v_livro.vertice_id
JOIN rede_social.grafo_vertices v_amigo ON aa.pessoa_id = v_amigo.vertice_id
WHERE a_rec.tipo_relacao = 'RECOMENDOU'
group by 1;

-- Q6: "Conexão Ponte" - Afinidade por Gênero
-- "Encontrar pessoas que não sigo, mas que se interessam pelos mesmos gêneros que eu"
-- Aqui o Gênero atua como o 'Bridge' ou 'Ponte' entre dois Leitores.
SELECT 
    v_eu.propriedades ->> 'nome' AS meu_nome,
    v_genero.propriedades ->> 'nome' AS genero_em_comum,
    v_outro.propriedades ->> 'nome' AS pessoa_com_mesmo_interesse
FROM rede_social.grafo_vertices v_eu
-- Eu -> Gênero
JOIN rede_social.grafo_arestas a1 ON v_eu.vertice_id = a1.origem_id AND a1.tipo_relacao = 'INTERESSE_EM'
JOIN rede_social.grafo_vertices v_genero ON a1.destino_id = v_genero.vertice_id
-- Gênero -> Outra Pessoa
JOIN rede_social.grafo_arestas a2 ON v_genero.vertice_id = a2.destino_id AND a2.tipo_relacao = 'INTERESSE_EM'
JOIN rede_social.grafo_vertices v_outro ON a2.origem_id = v_outro.vertice_id
-- Filtros
WHERE v_eu.vertice_id = 1 -- Ana
  AND v_outro.vertice_id != 1
  -- Opcional: Filtra quem eu JÁ sigo para focar em NOVAS conexões
  AND NOT EXISTS (
      SELECT 1 FROM rede_social.grafo_arestas a_segue 
      WHERE a_segue.origem_id = v_eu.vertice_id 
        AND a_segue.destino_id = v_outro.vertice_id 
        AND a_segue.tipo_relacao = 'SEGUE'
  );

-- ==============================================================================
-- 5. QUANDO USAR GRAFOS?
-- ==============================================================================
-- Use Grafos quando:
-- 1. O relacionamento é tão importante quanto os dados (Rede Social).
-- 2. Queries envolvem múltiplos níveis de conexão (amigos de amigos).
-- 3. Recomendações baseadas em conexões sociais.
-- 4. Detecção de comunidades/clusters (quem interage mais com quem).

-- Ferramentas Especializadas: Neo4j, Amazon Neptune, TigerGraph.
-- No Big Data: Spark GraphX para processar bilhões de conexões.

-- ==============================================
-- ASSERTIONS (VALIDAÇÃO DE RESULTADOS)
-- ==============================================
DO $$
BEGIN
   -- Validação 1: Contagem de Vértices (10 leitores + 8 livros + 7 gêneros)
   IF (SELECT COUNT(*) FROM rede_social.grafo_vertices) != 25 THEN
      RAISE EXCEPTION 'Erro: Esperado 25 vértices, encontrado %', (SELECT COUNT(*) FROM rede_social.grafo_vertices);
   END IF;

   -- Validação 2: Contagem de Arestas (16 SEGUE + 13 RECOMENDOU + 15 LEU + 11 PERTENCE + 13 INTERESSE = 68)
   -- Correção: a aula original esperava 71 (13 PERTENCE + 14 INTERESSE), mas o seed
   -- do curso tem 11 linhas em livro_genero e 13 em pessoa_preferencia.
   IF (SELECT COUNT(*) FROM rede_social.grafo_arestas) != 68 THEN
      RAISE EXCEPTION 'Erro: Esperado 68 arestas, encontrado %', (SELECT COUNT(*) FROM rede_social.grafo_arestas);
   END IF;

   -- Validação 3: Teste de Traversal (Ana segue Bruno)
   IF NOT EXISTS (
       SELECT 1 FROM rede_social.grafo_arestas
       WHERE origem_id = 1 AND destino_id = 2 AND tipo_relacao = 'SEGUE'
   ) THEN
      RAISE EXCEPTION 'Erro: Relacionamento Ana→Bruno não encontrado';
   END IF;
   
   -- Validação 4: Verificar relação derivada RECOMENDOU
   IF NOT EXISTS (
       SELECT 1 FROM rede_social.grafo_arestas
       WHERE tipo_relacao = 'RECOMENDOU'
   ) THEN
      RAISE EXCEPTION 'Erro: Relações RECOMENDOU não foram derivadas corretamente';
   END IF;

   RAISE NOTICE 'VALIDAÇÃO AULA 09: SUCESSO! ✅';
END $$;
