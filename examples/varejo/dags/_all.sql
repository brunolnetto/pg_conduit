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
SELECT conduit.set_layer('Bronze',
    'varejo.origem_cliente',
    'varejo.origem_produto',
    'varejo.origem_venda');
SELECT conduit.set_layer('Silver',
    'varejo.cliente_snapshot_diario',
    'varejo.dim_cliente_type1',
    'varejo.dim_cliente_type2',
    'varejo.dim_produto_type3',
    'varejo.fato_vendas',
    'varejo.fct_atividade_acum',
    'varejo.fct_vendas_mensal_array',
    'engajamento.usuarios_dim',
    'engajamento.usuarios_atividade_fato',
    'engajamento.usuarios_atividade_acumulada');
SELECT conduit.set_layer('Gold',
    'varejo.fct_metricas_diarias',
    'engajamento.engajamento_diario');
SELECT conduit.set_layer('Semantic',
    'dag_semantic.rpt_oncall_handoff',
    'dag_semantic.rpt_weekly_reliability',
    'dag_semantic.rpt_monthly_sla_delivery',
    'dag_semantic.rpt_version_impact');
