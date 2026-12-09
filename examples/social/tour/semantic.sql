-- ==============================================================================
-- Domínio social — tour/semantic
-- ==============================================================================
-- Camada semântica sobre o grafo e as recomendações que os DAGs do domínio produzem:
--   leituras, recomendações, notas  ← social.grafo_arestas (social_grafo): arestas LEU e
--                                     RECOMENDOU, com a nota e a data da leitura
--   interesse e catálogo por gênero ← as arestas INTERESSE_EM (leitor → gênero) e
--                                     PERTENCE_AO_GENERO (livro → gênero)
--   recomendações a fazer           ← social.recomendacoes_amigos (social_recomendacoes)
-- Os vértices (social.grafo_vertices) entram duas vezes, como origem e como destino das
-- arestas: cada papel é uma entidade, e o nome do leitor, o título do livro e o nome do
-- gênero chegam às arestas por elas.
--
-- Gênero de uma leitura: um livro pode ter vários gêneros (1984 é ficção científica e
-- distopia), então "leituras por gênero" multiplicaria as leituras (fanout), e o motor
-- recusa esse join. As métricas por gênero são as que têm um gênero por linha: os
-- leitores interessados (INTERESSE_EM) e os livros do catálogo (PERTENCE_AO_GENERO);
-- leituras e recomendações ficam por livro e por leitor.
--
-- Pré-requisito: executar.sql (os passos são cumulativos)
-- ==============================================================================

-- ==============================================================================
-- 1. DEPLOY SEMÂNTICO
-- ==============================================================================
CALL conduit.deploy_semantic(jsonb_build_array(
    conduit.semantic_model('social_arestas', source => 'social.grafo_arestas',
        entities   => '{"aresta": {"type": "primary", "expr": "aresta_id"},
                        "vertice_origem": {"type": "foreign", "expr": "origem_id"},
                        "vertice_destino": {"type": "foreign", "expr": "destino_id"}}',
        dimensions => '{"tipo_relacao": {"expr": "tipo_relacao::TEXT"},
                        "data_leitura": {"type": "time", "grain": "day",
                                         "expr": "(propriedades->>''data_leitura'')::DATE"}}',
        measures   => '{"arestas_do_grafo": {"agg": "count"},
                        "leituras_no_grafo": {"agg": "sum_boolean", "expr": "tipo_relacao = ''LEU''"},
                        "nota_da_aresta": {"agg": "avg", "expr": "(propriedades->>''nota'')::NUMERIC"}}',
        description => 'Arestas do grafo social; LEU e RECOMENDOU trazem a nota e a data da leitura.'),
    conduit.semantic_model('social_origens', source => 'social.grafo_vertices',
        entities   => '{"vertice_origem": {"type": "primary", "expr": "vertice_id"}}',
        dimensions => '{"leitor": {"expr": "CASE WHEN tipo = ''Leitor'' THEN propriedades->>''nome'' END"}}',
        description => 'Vértice de origem de uma aresta (o leitor, em LEU, RECOMENDOU e INTERESSE_EM).'),
    conduit.semantic_model('social_destinos', source => 'social.grafo_vertices',
        entities   => '{"vertice_destino": {"type": "primary", "expr": "vertice_id"}}',
        dimensions => '{"livro": {"expr": "CASE WHEN tipo = ''Livro'' THEN propriedades->>''titulo'' END"},
                        "genero": {"expr": "CASE WHEN tipo = ''Genero'' THEN propriedades->>''nome'' END"}}',
        description => 'Vértice de destino de uma aresta (o livro lido ou o gênero).'),
    conduit.semantic_model('social_recomendacoes', source => 'social.recomendacoes_amigos',
        entities   => '{"vertice_origem": {"type": "foreign", "expr": "leitor_id"}}',
        measures   => '{"livros_a_recomendar": {"agg": "count"},
                        "forca_das_recomendacoes": {"agg": "sum", "expr": "forca"}}',
        description => 'Livros recomendados por quem o leitor segue, que ele ainda não leu.'),

    conduit.metric('leituras', measure => 'arestas_do_grafo', filter => 'tipo_relacao = ''LEU''',
        description => 'Leituras (arestas LEU).'),
    conduit.metric('recomendacoes', measure => 'arestas_do_grafo', filter => 'tipo_relacao = ''RECOMENDOU''',
        description => 'Recomendações: leituras com nota >= 4 (arestas RECOMENDOU).'),
    conduit.metric('nota_media', measure => 'nota_da_aresta', filter => 'tipo_relacao = ''LEU''',
        description => 'Nota média das leituras.'),
    conduit.metric('taxa_recomendacao', type => 'derived', expr => '100.0 * recomendacoes / nullif(leituras, 0)',
        metrics => '["recomendacoes", "leituras"]', description => 'Leituras que viraram recomendação, em %.'),
    conduit.metric('leituras_acumuladas', type => 'cumulative', measure => 'leituras_no_grafo',
        description => 'Leituras desde o início, ao fim de cada período.'),
    conduit.metric('leitores_interessados', measure => 'arestas_do_grafo', filter => 'tipo_relacao = ''INTERESSE_EM''',
        description => 'Leitores com interesse no gênero (arestas INTERESSE_EM).'),
    conduit.metric('livros_do_genero', measure => 'arestas_do_grafo', filter => 'tipo_relacao = ''PERTENCE_AO_GENERO''',
        description => 'Livros do catálogo no gênero (arestas PERTENCE_AO_GENERO).'),
    conduit.metric('livros_a_recomendar', measure => 'livros_a_recomendar',
        description => 'Livros a recomendar ao leitor (recomendados por quem ele segue, não lidos).'),
    conduit.metric('forca_das_recomendacoes', measure => 'forca_das_recomendacoes',
        description => 'Soma de força da conexão × peso da recomendação.')),
    'Modelo semântico da rede social');

SELECT kind, name, version, change_summary
FROM conduit.semantic_versions
WHERE name LIKE 'social\_%' OR name IN ('leituras', 'recomendacoes', 'nota_media', 'taxa_recomendacao',
      'leituras_acumuladas', 'leitores_interessados', 'livros_do_genero', 'livros_a_recomendar',
      'forca_das_recomendacoes')
ORDER BY kind, name, version_id;

-- ==============================================================================
-- 2. CONSULTAS
-- ==============================================================================

-- Por gênero: interesse dos leitores e tamanho do catálogo (JSONB). O nome do gênero
-- vem do vértice de destino, alcançado pela entidade vertice_destino.
SELECT jsonb_pretty(conduit.metrics(ARRAY['leitores_interessados', 'livros_do_genero'],
    ARRAY['genero'], "where" => 'genero IS NOT NULL'));

-- Por livro: leituras, recomendações, nota média e a taxa de recomendação
SELECT * FROM conduit.metrics_rows(ARRAY['leituras', 'recomendacoes', 'nota_media', 'taxa_recomendacao'],
    ARRAY['livro'], "where" => 'livro IS NOT NULL')
    AS r(livro text, leituras numeric, recomendacoes numeric, nota_media numeric, taxa_recomendacao numeric);

-- Por mês da leitura (a data vem das propriedades da aresta; as arestas que não são
-- leitura não têm data), com o acumulado
SELECT * FROM conduit.metrics_rows(ARRAY['leituras', 'recomendacoes', 'leituras_acumuladas'],
    ARRAY['metric_time'], "where" => 'metric_time IS NOT NULL', grain => 'month')
    AS r(mes date, leituras numeric, recomendacoes numeric, leituras_acumuladas numeric);

-- Por leitor: o que leu, o que recomendou e quantos livros há para recomendar a ele
-- (métricas de dois modelos, juntadas pelo nome do leitor)
SELECT * FROM conduit.metrics_rows(ARRAY['leituras', 'recomendacoes', 'livros_a_recomendar', 'forca_das_recomendacoes'],
    ARRAY['leitor'], "where" => 'leitor IS NOT NULL')
    AS r(leitor text, leituras numeric, recomendacoes numeric, livros_a_recomendar numeric, forca numeric);

-- O SQL gerado: o filtro de cada métrica e os joins até os vértices
SELECT conduit.explain_metrics(ARRAY['leituras', 'livros_a_recomendar'], ARRAY['leitor']);

-- Por que não há "leituras por gênero": declarado o livro como entidade das leituras e dos
-- pares livro → gênero (arestas PERTENCE_AO_GENERO, várias por livro), o motor recusa a
-- consulta, porque cada leitura seria contada uma vez por gênero do livro. O deploy de
-- demonstração é desfeito junto com o bloco.
DO $$
BEGIN
    CALL conduit.deploy_semantic(jsonb_build_array(
        conduit.semantic_model('social_demo_generos_dos_livros', source => 'social.grafo_arestas',
            entities   => '{"livro": {"type": "foreign",
                                      "expr": "CASE WHEN tipo_relacao = ''PERTENCE_AO_GENERO'' THEN origem_id END"}}',
            dimensions => '{"genero_do_livro": {"expr": "CASE WHEN tipo_relacao = ''PERTENCE_AO_GENERO'' THEN destino_id END"}}'),
        conduit.semantic_model('social_demo_leituras', source => 'social.grafo_arestas',
            entities   => '{"livro": {"type": "foreign", "expr": "CASE WHEN tipo_relacao = ''LEU'' THEN destino_id END"}}',
            measures   => '{"social_demo_leituras": {"agg": "count"}}'),
        conduit.metric('social_demo_leituras', measure => 'social_demo_leituras')));
    PERFORM conduit.metrics(ARRAY['social_demo_leituras'], ARRAY['genero_do_livro']);
    RAISE EXCEPTION 'a consulta deveria ter sido recusada';
EXCEPTION WHEN OTHERS THEN
    IF SQLERRM NOT LIKE '%fanout%' THEN
        RAISE;
    END IF;
    RAISE NOTICE 'recusada: %', SQLERRM;
END $$;

-- ==============================================================================
-- 3. CONSULTA SALVA MATERIALIZADA
-- ==============================================================================
CALL conduit.deploy_semantic(conduit.saved_query('social_interesse_por_genero',
    metrics => ARRAY['leitores_interessados', 'livros_do_genero'], group_by => ARRAY['genero'],
    "where" => 'genero IS NOT NULL', materialize => true,
    description => 'Leitores interessados e livros do catálogo por gênero.'));

SELECT name, version, materialized_table, status, row_count FROM conduit.semantic_saved_queries
WHERE name = 'social_interesse_por_genero';
SELECT * FROM dag_medallion.gold_sq_social_interesse_por_genero ORDER BY 1;
-- Servida pela tabela Gold; o where é comparado na forma canônica (caixa e espaços não importam)
SELECT conduit.explain_metrics(ARRAY['livros_do_genero', 'leitores_interessados'], ARRAY['genero'],
    "where" => 'GENERO is not null');

-- ==============================================================================
-- 4. CONFERÊNCIAS
-- ==============================================================================
-- As métricas batem com o raw (o OLTP da rede social) e a consulta salva é servida
-- pela tabela Gold.
DO $$
DECLARE
    v_n   BIGINT;
    v_sql TEXT;
BEGIN
    SELECT count(*) INTO v_n
    FROM conduit.metrics_rows(ARRAY['leitores_interessados', 'livros_do_genero'], ARRAY['genero'],
                              "where" => 'genero IS NOT NULL') AS r(genero text, interessados numeric, livros numeric)
    FULL JOIN (SELECT g.nome::TEXT AS genero,
                      (SELECT count(*) FROM social.pessoa_preferencia p WHERE p.genero_id = g.genero_id) AS interessados,
                      (SELECT count(*) FROM social.livro_genero l WHERE l.genero_id = g.genero_id) AS livros
               FROM social.genero g) e USING (genero)
    WHERE coalesce(r.interessados, 0) <> e.interessados OR coalesce(r.livros, 0) <> e.livros;
    IF v_n > 0 THEN
        RAISE EXCEPTION 'semantic: interesse/catálogo por gênero difere do raw em % gênero(s)', v_n;
    END IF;

    SELECT count(*) INTO v_n
    FROM conduit.metrics_rows(ARRAY['leituras', 'recomendacoes'], ARRAY['livro'], "where" => 'livro IS NOT NULL')
         AS r(livro text, leituras numeric, recomendacoes numeric)
    FULL JOIN (SELECT l.titulo::TEXT AS livro, count(*) AS leituras, count(*) FILTER (WHERE le.nota >= 4) AS recomendacoes
               FROM social.leitura le JOIN social.livro l USING (livro_id) GROUP BY 1) e USING (livro)
    WHERE r.leituras IS DISTINCT FROM e.leituras OR coalesce(r.recomendacoes, 0) <> e.recomendacoes;
    IF v_n > 0 THEN
        RAISE EXCEPTION 'semantic: leituras/recomendações por livro diferem do raw em % livro(s)', v_n;
    END IF;

    IF (SELECT sum(livros_a_recomendar) FROM conduit.metrics_rows(ARRAY['livros_a_recomendar'], ARRAY['leitor'])
            AS r(leitor text, livros_a_recomendar numeric))
       IS DISTINCT FROM (SELECT count(*)::NUMERIC FROM social.recomendacoes_amigos) THEN
        RAISE EXCEPTION 'semantic: livros_a_recomendar por leitor não soma as linhas de social.recomendacoes_amigos';
    END IF;

    SELECT count(*) INTO v_n FROM dag_medallion.gold_sq_social_interesse_por_genero;
    IF v_n = 0 THEN
        RAISE EXCEPTION 'semantic: a consulta salva social_interesse_por_genero não foi materializada';
    END IF;
    v_sql := conduit.explain_metrics(ARRAY['livros_do_genero', 'leitores_interessados'], ARRAY['genero'],
                                     "where" => 'GENERO is not null');
    IF v_sql NOT LIKE '-- materialização: consulta salva "social_interesse_por_genero"%' THEN
        RAISE EXCEPTION 'semantic: a consulta não foi servida pela materialização: %', left(v_sql, 200);
    END IF;
    RAISE NOTICE 'social: camada semântica conferida';
END $$;
