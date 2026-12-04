-- ==============================================================================
-- Domínio varejo — dags.sql: deploy dos DAGs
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
-- pgflow.trigger_dag apontando para um DAG que não existe.
--
-- Pré-requisitos: pgflow_engine.sql, setup.sql, procedures*.sql
-- ==============================================================================

-- Reset do estado DESTES DAGs: a primeira versão carimba as runs iniciais e o tour de
-- versionamento parte de v1.0.0. Outros DAGs do banco não são afetados.
CALL pgflow.reset_dag('varejo_diario');
CALL pgflow.reset_dag('varejo_dimensoes');
CALL pgflow.reset_dag('varejo_vendas');
CALL pgflow.reset_dag('varejo_engajamento');

-- Dimensões: SCD1 e SCD2 a partir do OLTP, snapshot diário e SCD3. A SCD2 tem duas
-- derivações: incremental do OLTP (dim_cliente_type2) e gap-and-island dos snapshots
-- (view_reconstrucao_scd2); reconciliar_scd2 exige que concordem na data da run.
-- As tasks independentes não têm dependência entre si (allow_disconnected): só a
-- reconciliação espera o snapshot e a SCD2.
CALL pgflow.deploy('{
    "name": "varejo_dimensoes",
    "description": "Dimensões de clientes (SCD1/SCD2) e produtos (SCD3) do varejo",
    "allow_disconnected": true,
    "tasks": [
    {"task_name": "snapshot_clientes", "call_fn": "varejo.proc_snapshot_clientes",
     "call_args": ["$1"], "medallion_layer": "BRONZE"},
    {"task_name": "upsert_clientes_scd1", "call_fn": "varejo.proc_upsert_clientes_scd1",
     "call_args": [], "medallion_layer": "BRONZE"},
    {"task_name": "upsert_clientes_scd2", "call_fn": "varejo.proc_upsert_clientes_scd2",
     "medallion_layer": "SILVER"},
    {"task_name": "reconciliar_scd2", "call_fn": "varejo.proc_reconciliar_scd2",
     "medallion_layer": "SILVER", "dependencies": ["snapshot_clientes", "upsert_clientes_scd2"]},
    {"task_name": "upsert_produtos_scd3", "call_fn": "varejo.proc_upsert_produtos_scd3",
     "medallion_layer": "SILVER"}
    ]
}', 'Spec inicial — dimensões do varejo');

-- Vendas: fato point-in-time (usa as dimensões do mesmo dia), acumuladas e gold
CALL pgflow.deploy('{
    "name": "varejo_vendas",
    "description": "Fato de vendas point-in-time, acumuladas e métricas diárias (OBT)",
    "tasks": [
    {"task_name": "ingestao_fato_vendas", "call_fn": "varejo.proc_ingestao_fato_vendas",
     "medallion_layer": "SILVER", "max_retries": 1, "retry_delay_seconds": 10},
    {"task_name": "acumular_atividade", "call_fn": "varejo.proc_acumular_atividade",
     "call_args": ["($1::DATE - 1)", "$1"], "medallion_layer": "SILVER",
     "dependencies": ["ingestao_fato_vendas"]},
    {"task_name": "acumular_vendas_mes", "call_fn": "varejo.proc_acumular_vendas_mensal",
     "medallion_layer": "SILVER", "dependencies": ["acumular_atividade"]},
    {"task_name": "ingestao_gold_diaria", "call_fn": "varejo.proc_ingestao_gold_diaria",
     "medallion_layer": "GOLD", "dependencies": ["acumular_vendas_mes"]}
    ]
}', 'Spec inicial — vendas do varejo');

-- Engajamento: fato de atividade e tabela cumulativa (Yesterday + Today)
CALL pgflow.deploy('{
    "name": "varejo_engajamento",
    "description": "Fato de atividade de clientes e tabela cumulativa de engajamento",
    "tasks": [
    {"task_name": "derivar_usuarios_dim", "call_fn": "engajamento.proc_derivar_usuarios_dim",
     "call_args": [], "medallion_layer": "SILVER"},
    {"task_name": "derivar_atividade_fato", "call_fn": "engajamento.proc_derivar_atividade_fato",
     "medallion_layer": "SILVER"},
    {"task_name": "acumular_atividade_usuario", "call_fn": "engajamento.proc_acumular_atividade",
     "call_args": ["($1::DATE - 1)", "$1"], "medallion_layer": "SILVER",
     "dependencies": ["derivar_atividade_fato"]},
    {"task_name": "engajamento_por_segmento", "call_fn": "engajamento.proc_engajamento_por_segmento",
     "medallion_layer": "GOLD", "dependencies": ["derivar_usuarios_dim", "acumular_atividade_usuario"]}
    ]
}', 'Spec inicial — engajamento do varejo');

-- DAG de DAGs: cada task dispara um DAG filho na mesma data e falha se ele falhar.
-- Só o orquestrador tem schedule: os filhos rodam quando ele os dispara.
CALL pgflow.deploy('{
    "name": "varejo_diario",
    "description": "Orquestra o dia do varejo: dimensões → vendas, engajamento e reconciliação",
    "schedule": "0 2 * * *",
    "tasks": [
    {"task_name": "disparar_dimensoes", "call_fn": "pgflow.trigger_dag",
     "call_args": [{"literal": "varejo_dimensoes"}, "$1"]},
    {"task_name": "disparar_vendas", "call_fn": "pgflow.trigger_dag",
     "call_args": [{"literal": "varejo_vendas"}, "$1"], "dependencies": ["disparar_dimensoes"]},
    {"task_name": "disparar_engajamento", "call_fn": "pgflow.trigger_dag",
     "call_args": [{"literal": "varejo_engajamento"}, "$1"]},
    {"task_name": "reconciliar_clientes_ativos", "call_fn": "varejo.proc_reconciliar_clientes_ativos",
     "medallion_layer": "GOLD", "dependencies": ["disparar_vendas", "disparar_engajamento"]}
    ]
}', 'Spec inicial — orquestrador do varejo');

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
