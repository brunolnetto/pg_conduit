-- ==============================================================================
-- Domínio social — procedures/recomendacoes.sql (DAG social_recomendacoes)
-- ==============================================================================
-- Produtos derivados do GRAFO (não do OLTP): materializa os traversals mais usados
-- para todos os leitores de uma vez.
--
--   influenciadores        → social.proc_influenciadores(date)        seguidores por leitor
--   recomendacoes_amigos   → social.proc_recomendacoes_amigos(date)   livros que quem eu sigo recomendou
--   sugestoes_conexao      → social.proc_sugestoes_conexao(date)      quem tem meus interesses e eu não sigo
--   validar_recomendacoes  → social.proc_validar_recomendacoes(date)
--
-- Refresh completo e idempotente (o grafo é um snapshot). p_data é aceito por
-- uniformidade com o motor.
-- Requer: procedures/grafo.sql (grafo_vertices, grafo_arestas).
-- ==============================================================================

-- As procedures LANGUAGE sql chamam conduit.report_rows, e o Docker carrega este arquivo
-- antes do motor: o corpo é validado na primeira execução, não no CREATE.
SET check_function_bodies = off;

CREATE TABLE IF NOT EXISTS social.influenciadores (
    leitor_id  INTEGER PRIMARY KEY,
    nome       TEXT,
    seguidores INTEGER NOT NULL,
    posicao    INTEGER NOT NULL      -- 1 = mais seguido (empates dividem a posição)
);

CREATE TABLE IF NOT EXISTS social.recomendacoes_amigos (
    leitor_id       INTEGER,
    livro_id        INTEGER,         -- vértice do livro
    titulo          TEXT,
    recomendado_por TEXT[],          -- quem eu sigo e recomendou (nota >= 4)
    forca           DECIMAL(6, 2),   -- soma de (força da conexão × peso da recomendação)
    PRIMARY KEY (leitor_id, livro_id)
);

CREATE TABLE IF NOT EXISTS social.sugestoes_conexao (
    leitor_id        INTEGER,
    sugerido_id      INTEGER,
    nome_sugerido    TEXT,
    generos_em_comum TEXT[],
    PRIMARY KEY (leitor_id, sugerido_id)
);

-- Influenciadores: grau de entrada das arestas SEGUE
CREATE OR REPLACE PROCEDURE social.proc_influenciadores(p_data DATE DEFAULT NULL)
LANGUAGE sql AS $$
    TRUNCATE social.influenciadores;
    WITH ins AS (
        INSERT INTO social.influenciadores (leitor_id, nome, seguidores, posicao)
        SELECT v.vertice_id, v.propriedades ->> 'nome', COUNT(a.aresta_id),
               RANK() OVER (ORDER BY COUNT(a.aresta_id) DESC)
        FROM social.grafo_vertices v
        LEFT JOIN social.grafo_arestas a ON a.destino_id = v.vertice_id AND a.tipo_relacao = 'SEGUE'
        WHERE v.tipo = 'Leitor'
        GROUP BY v.vertice_id, v.propriedades
        RETURNING 1
    )
    SELECT conduit.report_rows(count(*)) FROM ins;
$$;

-- Recomendações de 1º grau: SEGUE → RECOMENDOU, sem livros que o leitor já leu
CREATE OR REPLACE PROCEDURE social.proc_recomendacoes_amigos(p_data DATE DEFAULT NULL)
LANGUAGE sql AS $$
    TRUNCATE social.recomendacoes_amigos;
    WITH ins AS (
        INSERT INTO social.recomendacoes_amigos (leitor_id, livro_id, titulo, recomendado_por, forca)
        SELECT s.origem_id,
               r.destino_id,
               l.propriedades ->> 'titulo',
               ARRAY_AGG(DISTINCT p.propriedades ->> 'nome' ORDER BY p.propriedades ->> 'nome'),
               SUM(s.peso * r.peso)
        FROM social.grafo_arestas s
        JOIN social.grafo_arestas r   ON r.origem_id = s.destino_id AND r.tipo_relacao = 'RECOMENDOU'
        JOIN social.grafo_vertices l  ON l.vertice_id = r.destino_id
        JOIN social.grafo_vertices p  ON p.vertice_id = s.destino_id
        WHERE s.tipo_relacao = 'SEGUE'
          AND NOT EXISTS (SELECT 1 FROM social.grafo_arestas lido
                          WHERE lido.tipo_relacao = 'LEU'
                            AND lido.origem_id = s.origem_id AND lido.destino_id = r.destino_id)
        GROUP BY s.origem_id, r.destino_id, l.propriedades
        RETURNING 1
    )
    SELECT conduit.report_rows(count(*)) FROM ins;
$$;

-- Sugestões de conexão: o gênero como ponte entre dois leitores (INTERESSE_EM ← → INTERESSE_EM)
CREATE OR REPLACE PROCEDURE social.proc_sugestoes_conexao(p_data DATE DEFAULT NULL)
LANGUAGE sql AS $$
    TRUNCATE social.sugestoes_conexao;
    WITH ins AS (
        INSERT INTO social.sugestoes_conexao (leitor_id, sugerido_id, nome_sugerido, generos_em_comum)
        SELECT eu.origem_id,
               outro.origem_id,
               vo.propriedades ->> 'nome',
               ARRAY_AGG(vg.propriedades ->> 'nome' ORDER BY vg.propriedades ->> 'nome')
        FROM social.grafo_arestas eu
        JOIN social.grafo_arestas outro ON outro.destino_id = eu.destino_id
                                       AND outro.tipo_relacao = 'INTERESSE_EM'
                                       AND outro.origem_id <> eu.origem_id
        JOIN social.grafo_vertices vg ON vg.vertice_id = eu.destino_id
        JOIN social.grafo_vertices vo ON vo.vertice_id = outro.origem_id
        WHERE eu.tipo_relacao = 'INTERESSE_EM'
          AND NOT EXISTS (SELECT 1 FROM social.grafo_arestas segue
                          WHERE segue.tipo_relacao = 'SEGUE'
                            AND segue.origem_id = eu.origem_id AND segue.destino_id = outro.origem_id)
        GROUP BY eu.origem_id, outro.origem_id, vo.propriedades
        RETURNING 1
    )
    SELECT conduit.report_rows(count(*)) FROM ins;
$$;

-- Qualidade: invariantes das três tabelas, conferidas contra o grafo
CREATE OR REPLACE PROCEDURE social.proc_validar_recomendacoes(p_data DATE DEFAULT NULL)
LANGUAGE plpgsql AS $$
DECLARE
    v_n INT;
BEGIN
    IF (SELECT COALESCE(SUM(seguidores), 0) FROM social.influenciadores)
       <> (SELECT COUNT(*) FROM social.grafo_arestas WHERE tipo_relacao = 'SEGUE') THEN
        RAISE EXCEPTION 'influenciadores: soma de seguidores difere do número de arestas SEGUE';
    END IF;

    SELECT COUNT(*) INTO v_n
    FROM social.recomendacoes_amigos r
    JOIN social.grafo_arestas a ON a.tipo_relacao = 'LEU'
                               AND a.origem_id = r.leitor_id AND a.destino_id = r.livro_id;
    IF v_n > 0 THEN
        RAISE EXCEPTION 'recomendacoes_amigos: % recomendação(ões) de livro já lido', v_n;
    END IF;

    SELECT COUNT(*) INTO v_n
    FROM social.sugestoes_conexao s
    WHERE s.sugerido_id = s.leitor_id
       OR EXISTS (SELECT 1 FROM social.grafo_arestas a
                  WHERE a.tipo_relacao = 'SEGUE' AND a.origem_id = s.leitor_id AND a.destino_id = s.sugerido_id);
    IF v_n > 0 THEN
        RAISE EXCEPTION 'sugestoes_conexao: % sugestão(ões) de si mesmo ou de quem já é seguido', v_n;
    END IF;
END;
$$;
