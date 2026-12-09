-- ==============================================================================
-- Domínio saude — tour/semantic
-- ==============================================================================
-- Camada semântica sobre as duas alocações que os DAGs do domínio produzem:
--   valor alocado via bridge  ← saude.alocacao_bridge (saude_alocacao_bridge)
--   valor alocado via arrays  ← saude.alocacao_array  (saude_alocacao_array)
--   valor das consultas       ← saude.fato_consulta_bigdata (saude_alocacao_array)
-- O diagnóstico é uma entidade: as duas alocações chegam à descrição dele pelo modelo
-- da dimensão (saude.dim_diagnostico, o cadastro do raw). A comparação bridge × array,
-- que a task reconciliar_alocacao faz em SQL à mão, vira uma métrica derivada; uma
-- consulta salva materializa a comparação por diagnóstico numa tabela Gold.
--
-- Pré-requisito: executar.sql (os passos são cumulativos)
-- ==============================================================================

-- ==============================================================================
-- 1. DEPLOY SEMÂNTICO
-- ==============================================================================
CALL conduit.deploy_semantic(jsonb_build_array(
    conduit.semantic_model('saude_diagnosticos', source => 'saude.dim_diagnostico',
        entities   => '{"diagnostico": {"type": "primary", "expr": "codigo_cid::TEXT"}}',
        dimensions => '{"descricao": {"expr": "descricao::TEXT"}}',
        description => 'Diagnósticos (CID) e a sua descrição.'),
    conduit.semantic_model('saude_alocacao_bridge', source => 'saude.alocacao_bridge',
        entities   => '{"diagnostico": {"type": "foreign", "expr": "codigo_cid::TEXT"}}',
        dimensions => '{"data_consulta": {"type": "time", "grain": "day"}}',
        measures   => '{"valor_alocado_bridge": {"agg": "sum", "expr": "valor_alocado"}}',
        description => 'Valor das consultas alocado por diagnóstico via bridge com pesos (Kimball).'),
    conduit.semantic_model('saude_alocacao_array', source => 'saude.alocacao_array',
        entities   => '{"diagnostico": {"type": "foreign", "expr": "codigo_cid::TEXT"}}',
        dimensions => '{"data_consulta": {"type": "time", "grain": "day"}}',
        measures   => '{"valor_alocado_array": {"agg": "sum", "expr": "valor_alocado"}}',
        description => 'Valor das consultas alocado por diagnóstico via arrays na fato (UNNEST).'),
    conduit.semantic_model('saude_consultas', source => 'saude.fato_consulta_bigdata',
        entities   => '{"consulta": {"type": "primary", "expr": "consulta_id"}}',
        dimensions => '{"data_consulta": {"type": "time", "grain": "day"}}',
        measures   => '{"valor_das_consultas": {"agg": "sum", "expr": "valor_consulta"},
                        "consultas_realizadas": {"agg": "count"},
                        "diagnosticos_por_consulta": {"agg": "avg", "expr": "cardinality(diagnosticos_cid)"}}',
        description => 'Consultas, uma linha por consulta, com os diagnósticos e pesos em arrays.'),

    conduit.metric('valor_alocado_bridge', measure => 'valor_alocado_bridge',
        description => 'Valor alocado via bridge (R$).'),
    conduit.metric('valor_alocado_array', measure => 'valor_alocado_array',
        description => 'Valor alocado via arrays (R$).'),
    conduit.metric('diferenca_bridge_array', type => 'derived',
        expr => 'valor_alocado_bridge - valor_alocado_array',
        metrics => '["valor_alocado_bridge", "valor_alocado_array"]',
        description => 'Diferença entre as duas alocações: zero quando concordam.'),
    conduit.metric('valor_consultas', measure => 'valor_das_consultas',
        description => 'Valor das consultas (R$), sem alocação.'),
    conduit.metric('consultas', measure => 'consultas_realizadas', description => 'Número de consultas.'),
    conduit.metric('diagnosticos_por_consulta', measure => 'diagnosticos_por_consulta',
        description => 'Diagnósticos por consulta, em média.'),
    -- A alocação não pode inflar o valor: alocado ÷ valor das consultas = 1
    conduit.metric('fator_alocacao_bridge', type => 'ratio', numerator => 'valor_alocado_bridge',
        denominator => 'valor_das_consultas', description => 'Valor alocado via bridge ÷ valor das consultas.')),
    'Modelo semântico da saúde');

SELECT kind, name, version, change_summary
FROM conduit.semantic_versions
WHERE name LIKE 'saude\_%' OR name IN ('valor_alocado_bridge', 'valor_alocado_array', 'diferenca_bridge_array',
      'valor_consultas', 'consultas', 'diagnosticos_por_consulta', 'fator_alocacao_bridge')
ORDER BY kind, name, version_id;

-- ==============================================================================
-- 2. CONSULTAS
-- ==============================================================================

-- Valor alocado por diagnóstico, bridge × array (JSONB). A descrição vem do modelo de
-- diagnósticos, alcançado pela entidade diagnostico a partir de cada alocação.
SELECT jsonb_pretty(conduit.metrics(
    ARRAY['valor_alocado_bridge', 'valor_alocado_array', 'diferenca_bridge_array'],
    ARRAY['diagnostico', 'descricao']));

-- Em linhas, por mês, com o valor das consultas: a alocação não infla nem perde valor
SELECT * FROM conduit.metrics_rows(
    ARRAY['consultas', 'diagnosticos_por_consulta', 'valor_consultas', 'valor_alocado_bridge',
          'valor_alocado_array', 'fator_alocacao_bridge'],
    ARRAY['metric_time'], grain => 'month')
    AS r(mes date, consultas numeric, diagnosticos_por_consulta numeric, valor_consultas numeric,
         valor_alocado_bridge numeric, valor_alocado_array numeric, fator_alocacao_bridge numeric);

-- Filtro por uma dimensão do modelo alcançado por entidade
SELECT * FROM conduit.metrics_rows(ARRAY['valor_alocado_bridge', 'valor_alocado_array'],
    ARRAY['descricao'], "where" => 'descricao LIKE ''%aguda''')
    AS r(descricao text, bridge numeric, "array" numeric);

-- O SQL gerado: cada alocação agregada no seu modelo, com o join até a dimensão, e a
-- métrica derivada calculada sobre as duas
SELECT conduit.explain_metrics(ARRAY['diferenca_bridge_array'], ARRAY['descricao']);

-- ==============================================================================
-- 3. CONSULTA SALVA MATERIALIZADA
-- ==============================================================================
CALL conduit.deploy_semantic(conduit.saved_query('saude_alocacao_por_diagnostico',
    metrics => ARRAY['valor_alocado_bridge', 'valor_alocado_array', 'diferenca_bridge_array'],
    group_by => ARRAY['diagnostico', 'descricao'], materialize => true,
    description => 'Comparação bridge × array por diagnóstico.'));

SELECT name, version, materialized_table, status, row_count FROM conduit.semantic_saved_queries
WHERE name = 'saude_alocacao_por_diagnostico';
SELECT * FROM dag_medallion.gold_sq_saude_alocacao_por_diagnostico ORDER BY 1;
-- Servida pela tabela Gold (o comentário inicial do SQL diz qual materialização foi usada)
SELECT conduit.explain_metrics(ARRAY['valor_alocado_bridge', 'valor_alocado_array', 'diferenca_bridge_array'],
    ARRAY['diagnostico', 'descricao']);

-- ==============================================================================
-- 4. CONFERÊNCIAS
-- ==============================================================================
DO $$
DECLARE
    v_n   BIGINT;
    v_sql TEXT;
BEGIN
    -- Bridge e array concordam em cada diagnóstico, e batem com as tabelas Gold
    SELECT count(*) INTO v_n
    FROM conduit.metrics_rows(ARRAY['valor_alocado_bridge', 'valor_alocado_array', 'diferenca_bridge_array'],
                              ARRAY['diagnostico']) AS r(cid text, bridge numeric, arr numeric, dif numeric)
    FULL JOIN (SELECT codigo_cid::TEXT AS cid, sum(valor_alocado) AS v FROM saude.alocacao_bridge GROUP BY 1) b
        USING (cid)
    WHERE r.dif IS DISTINCT FROM 0 OR r.bridge IS DISTINCT FROM b.v OR r.arr IS DISTINCT FROM r.bridge;
    IF v_n > 0 THEN
        RAISE EXCEPTION 'semantic: bridge e array divergem em % diagnóstico(s)', v_n;
    END IF;

    -- A alocação preserva o valor das consultas do raw
    SELECT count(*) INTO v_n
    FROM conduit.metrics_rows(ARRAY['valor_consultas', 'fator_alocacao_bridge'], ARRAY['metric_time'])
         AS r(dia date, valor numeric, fator numeric)
    WHERE r.fator IS DISTINCT FROM 1
       OR r.valor IS DISTINCT FROM (SELECT sum(valor_consulta) FROM saude.fato_consulta WHERE data_consulta = r.dia);
    IF v_n > 0 THEN
        RAISE EXCEPTION 'semantic: a alocação não preserva o valor das consultas em % dia(s)', v_n;
    END IF;

    SELECT count(*) INTO v_n FROM dag_medallion.gold_sq_saude_alocacao_por_diagnostico;
    IF v_n = 0 THEN
        RAISE EXCEPTION 'semantic: a consulta salva saude_alocacao_por_diagnostico não foi materializada';
    END IF;
    v_sql := conduit.explain_metrics(ARRAY['valor_alocado_bridge', 'valor_alocado_array', 'diferenca_bridge_array'],
                                     ARRAY['diagnostico', 'descricao']);
    IF v_sql NOT LIKE '-- materialização: consulta salva "saude_alocacao_por_diagnostico"%' THEN
        RAISE EXCEPTION 'semantic: a consulta não foi servida pela materialização: %', left(v_sql, 200);
    END IF;
    RAISE NOTICE 'saude: camada semântica conferida';
END $$;
