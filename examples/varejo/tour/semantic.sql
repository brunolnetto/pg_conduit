-- ==============================================================================
-- Domínio varejo — tour/semantic
-- ==============================================================================
-- Camada semântica sobre o que os DAGs do domínio produziram: as métricas são
-- declaradas uma vez (modelos semânticos + métricas) e o SQL é gerado pelo motor.
--   receita, vendas e ticket médio  ← varejo.fato_vendas (varejo_vendas), com o segmento
--                                      do cliente no dia da venda pela SK da SCD2
--                                      (varejo.dim_cliente_type2, varejo_dimensoes)
--   clientes ativos                 ← engajamento.usuarios_atividade_fato (cliente × dia
--                                      com compra) e engajamento.usuarios_dim
--                                      (varejo_engajamento)
-- Mostra o deploy semântico versionado, conduit.metrics (JSONB) e metrics_rows (linhas),
-- joins por entidades, uma métrica cumulativa, explain_metrics, uma consulta salva
-- materializada numa tabela Gold e, no fim, a telemetria dos DAGs do domínio pelas
-- métricas engine_* do motor: o mesmo conduit.metrics para negócio e operação.
--
-- Pré-requisito: executar.sql (os passos são cumulativos)
-- ==============================================================================

-- ==============================================================================
-- 1. DEPLOY SEMÂNTICO
-- ==============================================================================
-- Modelos, depois métricas, depois consultas salvas, num array só. Cada item tem o seu
-- histórico semver (conduit.semantic_versions), independente do deploy dos DAGs:
-- reexecutar este arquivo com as mesmas definições não cria versão nova.
CALL conduit.deploy_semantic(jsonb_build_array(
    conduit.semantic_model('varejo_vendas', source => 'varejo.fato_vendas',
        entities   => '{"venda": {"type": "primary", "expr": "venda_id"},
                        "cliente_versao": {"type": "foreign", "expr": "cliente_sk"},
                        "produto": {"type": "foreign", "expr": "produto_id"}}',
        dimensions => '{"data_venda": {"type": "time", "grain": "day"}}',
        measures   => '{"receita_bruta": {"agg": "sum", "expr": "valor_total"},
                        "vendas_realizadas": {"agg": "count"},
                        "itens_vendidos": {"agg": "sum", "expr": "quantidade"}}',
        description => 'Fato de vendas (uma linha por venda), com a SK do cliente resolvida point-in-time.'),
    -- A SCD2: cada versão do cliente é uma linha, e a venda aponta para a versão vigente
    -- no dia. O segmento por esta via é o do dia da venda, não o de hoje.
    conduit.semantic_model('varejo_clientes_versao', source => 'varejo.dim_cliente_type2',
        entities   => '{"cliente_versao": {"type": "primary", "expr": "cliente_sk"}}',
        dimensions => '{"segmento": {"expr": "properties->>''segmento''"},
                        "estado": {"expr": "properties->>''estado''"}}',
        description => 'Versões do cliente (SCD2): segmento e estado vigentes em cada intervalo.'),
    conduit.semantic_model('varejo_produtos', source => 'varejo.dim_produto_type3',
        entities   => '{"produto": {"type": "primary", "expr": "produto_id"}}',
        dimensions => '{"categoria": {"expr": "categoria_atual::TEXT"}}',
        description => 'Produtos (SCD3): categoria atual.'),
    conduit.semantic_model('varejo_atividade', source => 'engajamento.usuarios_atividade_fato',
        entities   => '{"cliente": {"type": "foreign", "expr": "usuario_id"}}',
        dimensions => '{"data_evento": {"type": "time", "grain": "day"}}',
        measures   => '{"clientes_distintos": {"agg": "count_distinct", "expr": "usuario_id"}}',
        description => 'Atividade de compra: uma linha por cliente × dia com compra.'),
    conduit.semantic_model('varejo_clientes', source => 'engajamento.usuarios_dim',
        entities   => '{"cliente": {"type": "primary", "expr": "usuario_id"}}',
        dimensions => '{"segmento": {"expr": "segmento::TEXT"}}',
        description => 'Clientes (SCD1 derivada do OLTP): segmento atual.'),

    conduit.metric('receita', measure => 'receita_bruta', description => 'Receita das vendas (R$).'),
    conduit.metric('vendas', measure => 'vendas_realizadas', description => 'Número de vendas.'),
    conduit.metric('ticket_medio', type => 'ratio', numerator => 'receita_bruta',
        denominator => 'vendas_realizadas', description => 'Receita por venda (R$).'),
    conduit.metric('clientes_ativos', measure => 'clientes_distintos',
        description => 'Clientes distintos com ao menos uma compra no período.'),
    -- Métricas de dois modelos: cada uma é agregada no seu e o resultado é juntado
    conduit.metric('receita_por_cliente_ativo', type => 'derived',
        expr => 'receita / nullif(clientes_ativos, 0)', metrics => '["receita", "clientes_ativos"]',
        description => 'Receita por cliente ativo (R$).'),
    -- Filtro por uma dimensão de outro modelo, alcançado pela entidade produto
    conduit.metric('receita_informatica', measure => 'receita_bruta',
        filter => 'categoria = ''Informática''', description => 'Receita de produtos de informática.'),
    conduit.metric('receita_mes_ate_a_data', type => 'cumulative', measure => 'receita_bruta',
        grain_to_date => 'month', description => 'Receita acumulada desde o início do mês.')),
    'Modelo semântico do varejo');

-- O que foi publicado: cada modelo e cada métrica com a sua versão
SELECT kind, name, version, change_summary
FROM conduit.semantic_versions
WHERE name LIKE 'varejo\_%' OR name IN ('receita', 'vendas', 'ticket_medio', 'clientes_ativos',
      'receita_por_cliente_ativo', 'receita_informatica', 'receita_mes_ate_a_data')
ORDER BY kind, name, version_id;
SELECT name, type, description FROM conduit.semantic_metrics
WHERE name IN ('receita', 'vendas', 'ticket_medio', 'clientes_ativos',
               'receita_por_cliente_ativo', 'receita_informatica', 'receita_mes_ate_a_data')
ORDER BY name;

-- ==============================================================================
-- 2. CONSULTAS
-- ==============================================================================

-- Receita, ticket médio e clientes ativos por segmento e semana (JSONB). O segmento da
-- receita vem da versão SCD2 do cliente no dia da venda; o dos clientes ativos, da
-- dimensão de clientes. Os dois são o segmento do OLTP (Ouro, Prata, Bronze).
SELECT jsonb_pretty(conduit.metrics(
    ARRAY['receita', 'ticket_medio', 'clientes_ativos'],
    ARRAY['metric_time', 'segmento'], grain => 'week'));

-- Em linhas, por mês: a semana do exemplo vira o mês (maio → junho)
SELECT * FROM conduit.metrics_rows(
    ARRAY['receita', 'vendas', 'ticket_medio', 'clientes_ativos', 'receita_por_cliente_ativo'],
    ARRAY['metric_time', 'segmento'], grain => 'month')
    AS r(mes date, segmento text, receita numeric, vendas numeric, ticket_medio numeric,
         clientes_ativos numeric, receita_por_cliente_ativo numeric);

-- Filtro de consulta e métrica filtrada por um modelo alcançado por entidade
SELECT * FROM conduit.metrics_rows(ARRAY['receita', 'receita_informatica'],
    ARRAY['categoria'], "where" => 'segmento IN (''Ouro'', ''Prata'')')
    AS r(categoria text, receita numeric, receita_informatica numeric);

-- Receita do mês até a data, dia a dia (recomeça em 1º de junho)
SELECT * FROM conduit.metrics_rows(ARRAY['receita', 'receita_mes_ate_a_data'], ARRAY['metric_time'])
    AS r(dia date, receita numeric, receita_mes_ate_a_data numeric);

-- O SQL gerado: os joins por entidades e a agregação de cada modelo
SELECT conduit.explain_metrics(ARRAY['receita', 'clientes_ativos'], ARRAY['segmento']);

-- ==============================================================================
-- 3. CONSULTA SALVA MATERIALIZADA
-- ==============================================================================
-- A consulta por segmento e semana vira uma tabela Gold (dag_medallion.gold_sq_<nome>),
-- recalculada a cada run (refresh da telemetria), a cada deploy semântico que a afete
-- ou à mão (conduit.refresh_saved_query). Uma consulta igual é servida pela tabela.
CALL conduit.deploy_semantic(conduit.saved_query('varejo_receita_semanal',
    metrics => ARRAY['receita', 'ticket_medio', 'clientes_ativos'],
    group_by => ARRAY['metric_time', 'segmento'], grain => 'week', materialize => true,
    description => 'Receita, ticket médio e clientes ativos por segmento e semana.'));

SELECT name, version, materialized_table, status FROM conduit.semantic_saved_queries
WHERE name = 'varejo_receita_semanal';
SELECT * FROM dag_medallion.gold_sq_varejo_receita_semanal ORDER BY 1, 2;
-- A mesma consulta, em outra ordem de group_by: o comentário inicial diz que a tabela foi usada
SELECT conduit.explain_metrics(ARRAY['clientes_ativos', 'receita', 'ticket_medio'],
    ARRAY['segmento', 'metric_time'], grain => 'week');
SELECT jsonb_pretty(conduit.saved_query_metrics('varejo_receita_semanal'));

-- ==============================================================================
-- 4. TELEMETRIA DOS DAGs DO DOMÍNIO, PELA MESMA API
-- ==============================================================================
-- O motor publica a sua telemetria como modelos engine_*: runs, execuções, filas,
-- qualidade. As mesmas chamadas, agora sobre os DAGs do varejo.
SELECT * FROM conduit.metrics_rows(
    ARRAY['engine_run_count', 'engine_run_success_rate', 'engine_executions', 'engine_execution_p95_ms'],
    ARRAY['dag_name'],
    "where" => 'dag_name IN (''varejo_diario'', ''varejo_dimensoes'', ''varejo_vendas'', ''varejo_engajamento'')')
    AS r(dag_name text, runs numeric, taxa_sucesso_runs numeric, execucoes numeric, p95_ms numeric);

-- Uma métrica do usuário sobre uma medida do motor (o prefixo engine_ é reservado só aos
-- nomes que o motor publica): runs do orquestrador do domínio, lado a lado com a receita
-- do dia numa única chamada. O "where" em metric_time vale para as duas métricas: a
-- data da venda numa, a data da run na outra (outros domínios rodam em outras datas).
CALL conduit.deploy_semantic(conduit.metric('varejo_runs_orquestrador', measure => 'engine_run_log_runs',
    filter => 'dag_name = ''varejo_diario''', description => 'Runs do orquestrador varejo_diario.'));
SELECT min(data_venda) AS primeiro_dia, max(data_venda) AS ultimo_dia FROM varejo.origem_venda \gset
SELECT * FROM conduit.metrics_rows(ARRAY['receita', 'varejo_runs_orquestrador'], ARRAY['metric_time'],
    "where" => format('metric_time BETWEEN %L AND %L', :'primeiro_dia', :'ultimo_dia'))
    AS r(dia date, receita numeric, runs_orquestrador numeric);

-- ==============================================================================
-- 5. CONFERÊNCIAS
-- ==============================================================================
-- As métricas batem com o raw (a fonte de verdade do domínio) e a consulta salva é
-- servida pela tabela Gold.
DO $$
DECLARE
    v_receita  NUMERIC;
    v_esperada NUMERIC;
    v_n        BIGINT;
    v_sql      TEXT;
BEGIN
    SELECT sum((m->>'receita')::numeric) INTO v_receita
    FROM jsonb_array_elements(conduit.metrics(ARRAY['receita'], ARRAY['segmento'])) m;
    SELECT sum(valor_total) INTO v_esperada FROM varejo.origem_venda;
    IF v_receita IS DISTINCT FROM v_esperada THEN
        RAISE EXCEPTION 'semantic: receita por segmento soma %, o raw soma %', v_receita, v_esperada;
    END IF;

    -- Clientes ativos por semana = clientes distintos com venda na semana, do raw
    SELECT count(*) INTO v_n
    FROM conduit.metrics_rows(ARRAY['clientes_ativos'], ARRAY['metric_time'], grain => 'week')
         AS r(semana date, clientes_ativos numeric)
    FULL JOIN (SELECT date_trunc('week', data_venda)::date AS semana, count(DISTINCT cliente_id) AS n
               FROM varejo.origem_venda GROUP BY 1) e USING (semana)
    WHERE r.clientes_ativos IS DISTINCT FROM e.n;
    IF v_n > 0 THEN
        RAISE EXCEPTION 'semantic: clientes_ativos difere do raw em % semana(s)', v_n;
    END IF;

    -- O acumulado do mês no último dia de maio e no último dia do exemplo
    SELECT count(*) INTO v_n
    FROM conduit.metrics_rows(ARRAY['receita_mes_ate_a_data'], ARRAY['metric_time'])
         AS r(dia date, acumulado numeric)
    WHERE r.acumulado IS DISTINCT FROM (SELECT sum(valor_total) FROM varejo.origem_venda
                                        WHERE data_venda <= r.dia
                                          AND date_trunc('month', data_venda) = date_trunc('month', r.dia));
    IF v_n > 0 THEN
        RAISE EXCEPTION 'semantic: receita_mes_ate_a_data difere do raw em % dia(s)', v_n;
    END IF;

    SELECT count(*) INTO v_n FROM dag_medallion.gold_sq_varejo_receita_semanal;
    IF v_n = 0 THEN
        RAISE EXCEPTION 'semantic: a consulta salva varejo_receita_semanal não foi materializada';
    END IF;
    v_sql := conduit.explain_metrics(ARRAY['clientes_ativos', 'receita', 'ticket_medio'],
                                     ARRAY['segmento', 'metric_time'], grain => 'week');
    IF v_sql NOT LIKE '-- materialização: consulta salva "varejo_receita_semanal"%' THEN
        RAISE EXCEPTION 'semantic: a consulta não foi servida pela materialização: %', left(v_sql, 200);
    END IF;

    -- Telemetria: uma run do orquestrador por dia com vendas, todas em SUCCESS
    SELECT count(*) INTO v_n
    FROM conduit.metrics_rows(ARRAY['engine_run_count', 'engine_run_success_rate'], ARRAY['dag_name'],
                              "where" => 'dag_name = ''varejo_diario''') AS r(dag_name text, runs numeric, taxa numeric)
    WHERE r.runs >= (SELECT count(DISTINCT data_venda) FROM varejo.origem_venda) AND r.taxa = 100;
    IF v_n <> 1 THEN
        RAISE EXCEPTION 'semantic: engine_run_count/engine_run_success_rate de varejo_diario inesperados';
    END IF;
    -- Negócio e operação na mesma chamada: uma run do orquestrador em cada dia com receita
    SELECT count(*) INTO v_n
    FROM conduit.metrics_rows(ARRAY['receita', 'varejo_runs_orquestrador'], ARRAY['metric_time'],
             "where" => (SELECT format('metric_time BETWEEN %L AND %L', min(data_venda), max(data_venda))
                         FROM varejo.origem_venda))
         AS r(dia date, receita numeric, runs numeric)
    WHERE r.receita IS NULL OR r.runs IS DISTINCT FROM 1;
    IF v_n > 0 THEN
        RAISE EXCEPTION 'semantic: % dia(s) sem receita ou sem exatamente uma run de varejo_diario', v_n;
    END IF;
    RAISE NOTICE 'varejo: camada semântica conferida';
END $$;
