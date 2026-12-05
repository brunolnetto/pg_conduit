-- ==============================================================================
-- Domínio varejo — dags/_all.sql: deploy dos DAGs
-- ==============================================================================
--   varejo_dimensoes    snapshot_clientes ────┐
--                       upsert_clientes_scd2 ─┴→ reconciliar_scd2
--                       upsert_clientes_scd1
--                       upsert_produtos_scd3
--   varejo_vendas       ingestao_fato_vendas → acumular_atividade
--                       → acumular_vendas_mes → ingestao_gold_diaria
--   varejo_engajamento  derivar_usuarios_dim ───────────────────────────────┐
--                       derivar_atividade_fato → acumular_atividade_usuario ┴→ engajamento_por_segmento
--
--   varejo_diario (DAG de DAGs)
--       disparar_dimensoes → disparar_vendas ──┐
--       disparar_engajamento ──────────────────┴→ reconciliar_clientes_ativos
--
-- Os DAGs filhos são deployados antes do orquestrador: o deploy recusa
-- "trigger" apontando para um DAG que não existe.
--
-- Pré-requisitos: pg_conduit.sql, setup.sql, procedures/_all.sql
-- ==============================================================================

-- Reset do estado DESTES DAGs: a primeira versão carimba as runs iniciais e o tour de
-- versionamento parte de v1.0.0. Outros DAGs do banco não são afetados.
CALL conduit.reset_dag('varejo_diario');
CALL conduit.reset_dag('varejo_dimensoes');
CALL conduit.reset_dag('varejo_vendas');
CALL conduit.reset_dag('varejo_engajamento');

\ir dimensoes.sql
\ir vendas.sql
\ir engajamento.sql
\ir diario.sql

-- Camada de cada tabela (linhagem e diagramas Mermaid)
INSERT INTO dag_engine.table_layer_registry VALUES
    ('varejo', 'origem_cliente',              'Bronze'),
    ('varejo', 'origem_produto',              'Bronze'),
    ('varejo', 'origem_venda',                'Bronze'),
    ('varejo', 'cliente_snapshot_diario',     'Silver'),
    ('varejo', 'dim_cliente_type1',           'Silver'),
    ('varejo', 'dim_cliente_type2',           'Silver'),
    ('varejo', 'dim_produto_type3',           'Silver'),
    ('varejo', 'fato_vendas',                 'Silver'),
    ('varejo', 'fct_atividade_acum',          'Silver'),
    ('varejo', 'fct_vendas_mensal_array',     'Silver'),
    ('varejo', 'fct_metricas_diarias',        'Gold'),
    ('engajamento', 'usuarios_dim',                 'Silver'),
    ('engajamento', 'usuarios_atividade_fato',      'Silver'),
    ('engajamento', 'usuarios_atividade_acumulada', 'Silver'),
    ('engajamento', 'engajamento_diario',           'Gold'),
    ('dag_semantic', 'rpt_oncall_handoff',       'Semantic'),
    ('dag_semantic', 'rpt_weekly_reliability',   'Semantic'),
    ('dag_semantic', 'rpt_monthly_sla_delivery', 'Semantic'),
    ('dag_semantic', 'rpt_version_impact',       'Semantic')
ON CONFLICT DO NOTHING;
