-- ==============================================================================
-- Domínio social — procedures/grafo.sql (DAG social_grafo)
-- ==============================================================================
-- ETL OLTP → Grafo (vértices + arestas), uma task por tipo de entidade/relação.
-- Refresh completo e idempotente: vértices via UPSERT; arestas via
-- DELETE do tipo + INSERT (cada task é dona de um tipo_relacao).
--
--   vertices_leitores       → social.proc_vertices_leitores(date)
--   vertices_livros         → social.proc_vertices_livros(date)
--   vertices_generos        → social.proc_vertices_generos(date)
--   arestas_segue           → social.proc_arestas_segue(date)
--   arestas_recomendou      → social.proc_arestas_recomendou(date)   (DERIVADA: nota >= 4)
--   arestas_leu             → social.proc_arestas_leu(date)
--   arestas_pertence_genero → social.proc_arestas_pertence_genero(date)
--   arestas_interesse       → social.proc_arestas_interesse(date)
--   validar_grafo           → social.proc_validar_grafo(date)
--
-- p_data é aceito por uniformidade com o motor; o grafo é um snapshot completo.
-- ==============================================================================

-- As procedures LANGUAGE sql chamam conduit.report_rows, e o Docker carrega este arquivo
-- antes do motor: o corpo é validado na primeira execução, não no CREATE.
SET check_function_bodies = off;

CREATE TABLE IF NOT EXISTS social.grafo_vertices (
    vertice_id SERIAL PRIMARY KEY,
    tipo VARCHAR(50),       -- 'Leitor', 'Livro', 'Genero'
    propriedades JSONB      -- Flexibilidade para atributos variados
);

CREATE TABLE IF NOT EXISTS social.grafo_arestas (
    aresta_id SERIAL PRIMARY KEY,
    origem_id INTEGER REFERENCES social.grafo_vertices (vertice_id),
    destino_id INTEGER REFERENCES social.grafo_vertices (vertice_id),
    tipo_relacao VARCHAR(50), -- 'SEGUE', 'RECOMENDOU', 'LEU', ...
    peso DECIMAL(5, 2),       -- Força da relação (0-1)
    propriedades JSONB,
    data_criacao DATE DEFAULT CURRENT_DATE
);

-- Índices para navegação rápida (Traversal)
CREATE INDEX IF NOT EXISTS idx_grafo_origem  ON social.grafo_arestas (origem_id);
CREATE INDEX IF NOT EXISTS idx_grafo_destino ON social.grafo_arestas (destino_id);
CREATE INDEX IF NOT EXISTS idx_grafo_tipo    ON social.grafo_arestas (tipo_relacao);

-- ── Vértices ────────────────────────────────────────────────────────────────

-- PESSOAS → vértices 'Leitor' (id = pessoa_id)
CREATE OR REPLACE PROCEDURE social.proc_vertices_leitores(p_data DATE DEFAULT NULL)
LANGUAGE sql AS $$
    WITH ins AS (
        INSERT INTO social.grafo_vertices (vertice_id, tipo, propriedades)
        SELECT pessoa_id, 'Leitor', JSONB_BUILD_OBJECT('nome', nome, 'idade', idade)
        FROM social.pessoa
        ON CONFLICT (vertice_id) DO UPDATE
            SET tipo = EXCLUDED.tipo, propriedades = EXCLUDED.propriedades
        RETURNING 1
    )
    SELECT conduit.report_rows(count(*)) FROM ins;
$$;

-- LIVROS → vértices 'Livro' (offset +1000 para evitar conflito de IDs)
CREATE OR REPLACE PROCEDURE social.proc_vertices_livros(p_data DATE DEFAULT NULL)
LANGUAGE sql AS $$
    WITH ins AS (
        INSERT INTO social.grafo_vertices (vertice_id, tipo, propriedades)
        SELECT 1000 + livro_id, 'Livro',
               JSONB_BUILD_OBJECT('titulo', titulo, 'autor', autor, 'ano', ano_publicacao)
        FROM social.livro
        ON CONFLICT (vertice_id) DO UPDATE
            SET tipo = EXCLUDED.tipo, propriedades = EXCLUDED.propriedades
        RETURNING 1
    )
    SELECT conduit.report_rows(count(*)) FROM ins;
$$;

-- GÊNEROS → vértices 'Genero' (offset +2000)
CREATE OR REPLACE PROCEDURE social.proc_vertices_generos(p_data DATE DEFAULT NULL)
LANGUAGE sql AS $$
    WITH ins AS (
        INSERT INTO social.grafo_vertices (vertice_id, tipo, propriedades)
        SELECT 2000 + genero_id, 'Genero', JSONB_BUILD_OBJECT('nome', nome)
        FROM social.genero
        ON CONFLICT (vertice_id) DO UPDATE
            SET tipo = EXCLUDED.tipo, propriedades = EXCLUDED.propriedades
        RETURNING 1
    )
    SELECT conduit.report_rows(count(*)) FROM ins;
$$;

-- ── Arestas ─────────────────────────────────────────────────────────────────

-- CONEXAO_SOCIAL → SEGUE (pessoa → pessoa)
CREATE OR REPLACE PROCEDURE social.proc_arestas_segue(p_data DATE DEFAULT NULL)
LANGUAGE sql AS $$
    DELETE FROM social.grafo_arestas WHERE tipo_relacao = 'SEGUE';
    WITH ins AS (
        INSERT INTO social.grafo_arestas (origem_id, destino_id, tipo_relacao, peso, propriedades)
        SELECT seguidor_id, seguido_id, 'SEGUE', forca_conexao,
               JSONB_BUILD_OBJECT('data_conexao', data_conexao)
        FROM social.conexao_social
        RETURNING 1
    )
    SELECT conduit.report_rows(count(*)) FROM ins;
$$;

-- RECOMENDOU: relação que NÃO existe no OLTP — derivada de leituras com nota >= 4.0
CREATE OR REPLACE PROCEDURE social.proc_arestas_recomendou(p_data DATE DEFAULT NULL)
LANGUAGE sql AS $$
    DELETE FROM social.grafo_arestas WHERE tipo_relacao = 'RECOMENDOU';
    WITH ins AS (
        INSERT INTO social.grafo_arestas (origem_id, destino_id, tipo_relacao, peso, propriedades)
        SELECT pessoa_id, 1000 + livro_id, 'RECOMENDOU',
               nota / 5.0,  -- Normaliza nota para peso 0-1
               JSONB_BUILD_OBJECT('nota', nota, 'data_leitura', data_leitura)
        FROM social.leitura
        WHERE nota >= 4.0  -- Critério: só recomenda se gostou
        RETURNING 1
    )
    SELECT conduit.report_rows(count(*)) FROM ins;
$$;

-- LEITURA → LEU (todas, inclusive as não recomendadas)
CREATE OR REPLACE PROCEDURE social.proc_arestas_leu(p_data DATE DEFAULT NULL)
LANGUAGE sql AS $$
    -- conduit.in_chunk(leitor): com chunk_config hash, cada chunk refaz só as arestas dos
    -- seus leitores (linhas disjuntas); sem chunking é sempre verdadeiro
    DELETE FROM social.grafo_arestas WHERE tipo_relacao = 'LEU' AND conduit.in_chunk(origem_id);
    WITH ins AS (
        INSERT INTO social.grafo_arestas (origem_id, destino_id, tipo_relacao, peso, propriedades)
        SELECT pessoa_id, 1000 + livro_id, 'LEU', nota / 5.0,
               JSONB_BUILD_OBJECT('nota', nota, 'data_leitura', data_leitura)
        FROM social.leitura
        WHERE conduit.in_chunk(pessoa_id)
        RETURNING 1
    )
    SELECT conduit.report_rows(count(*)) FROM ins;
$$;

-- LIVRO_GENERO → PERTENCE_AO_GENERO (livro → gênero)
CREATE OR REPLACE PROCEDURE social.proc_arestas_pertence_genero(p_data DATE DEFAULT NULL)
LANGUAGE sql AS $$
    DELETE FROM social.grafo_arestas WHERE tipo_relacao = 'PERTENCE_AO_GENERO';
    WITH ins AS (
        INSERT INTO social.grafo_arestas (origem_id, destino_id, tipo_relacao, peso)
        SELECT 1000 + livro_id, 2000 + genero_id, 'PERTENCE_AO_GENERO', 1.0
        FROM social.livro_genero
        RETURNING 1
    )
    SELECT conduit.report_rows(count(*)) FROM ins;
$$;

-- PESSOA_PREFERENCIA → INTERESSE_EM (pessoa → gênero)
CREATE OR REPLACE PROCEDURE social.proc_arestas_interesse(p_data DATE DEFAULT NULL)
LANGUAGE sql AS $$
    DELETE FROM social.grafo_arestas WHERE tipo_relacao = 'INTERESSE_EM';
    WITH ins AS (
        INSERT INTO social.grafo_arestas (origem_id, destino_id, tipo_relacao, peso)
        SELECT pessoa_id, 2000 + genero_id, 'INTERESSE_EM', 1.0
        FROM social.pessoa_preferencia
        RETURNING 1
    )
    SELECT conduit.report_rows(count(*)) FROM ins;
$$;

-- ── Qualidade ───────────────────────────────────────────────────────────────
-- Assertions com os valores esperados DERIVADOS do raw (não fixos):
-- vértices = pessoas + livros + gêneros; arestas = soma de cada regra de ETL.
CREATE OR REPLACE PROCEDURE social.proc_validar_grafo(p_data DATE DEFAULT NULL)
LANGUAGE plpgsql AS $$
DECLARE
    v_esp_vertices INT;
    v_esp_arestas  INT;
    v_vertices     INT;
    v_arestas      INT;
BEGIN
    SELECT (SELECT COUNT(*) FROM social.pessoa)
         + (SELECT COUNT(*) FROM social.livro)
         + (SELECT COUNT(*) FROM social.genero)
      INTO v_esp_vertices;
    SELECT (SELECT COUNT(*) FROM social.conexao_social)
         + (SELECT COUNT(*) FROM social.leitura WHERE nota >= 4.0)
         + (SELECT COUNT(*) FROM social.leitura)
         + (SELECT COUNT(*) FROM social.livro_genero)
         + (SELECT COUNT(*) FROM social.pessoa_preferencia)
      INTO v_esp_arestas;

    SELECT COUNT(*) INTO v_vertices FROM social.grafo_vertices;
    SELECT COUNT(*) INTO v_arestas  FROM social.grafo_arestas;

    IF v_vertices <> v_esp_vertices THEN
        RAISE EXCEPTION 'Esperado % vértices, encontrado %', v_esp_vertices, v_vertices;
    END IF;
    IF v_arestas <> v_esp_arestas THEN
        RAISE EXCEPTION 'Esperado % arestas, encontrado %', v_esp_arestas, v_arestas;
    END IF;
    -- Toda conexão social do OLTP precisa existir como aresta SEGUE (ex.: Ana → Bruno)
    IF EXISTS (
        SELECT 1 FROM social.conexao_social c
        WHERE NOT EXISTS (
            SELECT 1 FROM social.grafo_arestas a
            WHERE a.tipo_relacao = 'SEGUE'
              AND a.origem_id = c.seguidor_id AND a.destino_id = c.seguido_id)
    ) THEN
        RAISE EXCEPTION 'Há conexões sociais sem aresta SEGUE correspondente';
    END IF;
END;
$$;
