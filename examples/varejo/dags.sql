-- ==============================================================================
-- Exemplo varejo_dw (Aula 08) — dag.sql
-- ==============================================================================
-- Deploy declarativo do DAG daily_varejo_dw (8 tasks) e execução:
--   2024-05-04 (carga inicial) → mudança no OLTP (SCD) → 2024-05-05 →
--   backfill 2024-05-06..2024-07-04 via proc_catchup.
-- Substitui o orquestrador manual da aula (proc_executar_pipeline_diario +
-- proc_run_fast_forward): ordem, paralelismo, retries e telemetria vêm do motor.
--
-- Pré-requisitos: pgflow_engine.sql, setup.sql, procedures.sql
-- Execute fora de transação (proc_run_dag faz COMMIT interno).
-- ==============================================================================

-- ==============================================================================
-- 6. DAG INITIALIZATION (Definição do Pipeline no Motor via JSON)
-- ==============================================================================
-- Transformamos a inserção crua num formato declarativo JSONB. 
-- Imagine ler isso tudo diretamente de um arquivo yaml ou json externo no backend!

-- Reset do estado DESTE DAG antes do deploy inicial: a primeira versão carimba as
-- runs iniciais e a demo de rastreabilidade (tour/02_versioning.sql) funciona.
-- Outros DAGs do banco não são afetados.
CALL dag_engine.proc_reset_dag('daily_varejo_dw');

CALL dag_engine.proc_deploy_dag('{
    "name": "daily_varejo_dw",
    "description": "Carga D-1 completa das Fatos e Dimensões do Varejo",
    "schedule": "0 2 * * *",
    "tasks": [
    {
        "task_name": "1_snapshot_clientes",
        "call_fn": "varejo.proc_snapshot_clientes",
        "call_args": ["$1"],
        "medallion_layer": "BRONZE",
        "dependencies": [],
        "max_retries": 0,
        "retry_delay_seconds": 5
    },
    {
        "task_name": "2_upsert_clientes_scd1",
        "call_fn": "varejo.proc_upsert_clientes_scd1",
        "call_args": [],
        "medallion_layer": "BRONZE",
        "dependencies": [],
        "max_retries": 0,
        "retry_delay_seconds": 5
    },
    {
        "task_name": "3_upsert_clientes_scd2",
        "call_fn": "varejo.proc_upsert_clientes_scd2",
        "call_args": ["$1"],
        "medallion_layer": "SILVER",
        "dependencies": ["1_snapshot_clientes", "2_upsert_clientes_scd1"],
        "max_retries": 0,
        "retry_delay_seconds": 5
    },
    {
        "task_name": "4_upsert_produtos_scd3",
        "call_fn": "varejo.proc_upsert_produtos_scd3",
        "call_args": ["$1"],
        "medallion_layer": "SILVER",
        "dependencies": [],
        "max_retries": 0,
        "retry_delay_seconds": 5
    },
    {
        "task_name": "5_ingestao_fato_vendas",
        "call_fn": "varejo.proc_ingestao_fato_vendas",
        "call_args": ["$1"],
        "medallion_layer": "SILVER",
        "dependencies": ["3_upsert_clientes_scd2", "4_upsert_produtos_scd3"],
        "max_retries": 1,
        "retry_delay_seconds": 10
    },
    {
        "task_name": "6_acumular_atividade",
        "call_fn": "varejo.proc_acumular_atividade",
        "call_args": ["($1::DATE - 1)", "$1"],
        "medallion_layer": "SILVER",
        "dependencies": ["5_ingestao_fato_vendas"],
        "max_retries": 0,
        "retry_delay_seconds": 5
    },
    {
        "task_name": "7_acumular_vendas_mes",
        "call_fn": "varejo.proc_acumular_vendas_mensal",
        "call_args": ["$1"],
        "medallion_layer": "SILVER",
        "dependencies": ["6_acumular_atividade"],
        "max_retries": 0,
        "retry_delay_seconds": 5
    },
    {
        "task_name": "8_ingestao_gold_diaria",
        "call_fn": "varejo.proc_ingestao_gold_diaria",
        "call_args": ["$1"],
        "medallion_layer": "GOLD",
        "dependencies": ["7_acumular_vendas_mes"],
        "max_retries": 0,
        "retry_delay_seconds": 5
    }
    ]
}'::JSONB,
'Spec inicial — 8 tasks do pipeline varejo');

-- Seed do registry para o pipeline de exemplo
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
    ('dag_semantic', 'rpt_oncall_handoff',       'Semantic'),
    ('dag_semantic', 'rpt_weekly_reliability',   'Semantic'),
    ('dag_semantic', 'rpt_monthly_sla_delivery', 'Semantic'),
    ('dag_semantic', 'rpt_version_impact',       'Semantic')
ON CONFLICT DO NOTHING;

-- ==============================================================================
-- 7. ÁREA DE TESTES E INTERAÇÃO (Hands-on Standalone Demonstração)
-- ==============================================================================
-- Aqui nós fundimos toda a lógica de negócio do "apresentacao.sql" sendo orquestrada
-- de verdade e nativamente apenas por este motor, sem precisar de for loops improvisados!

-- 7.0 Tuning da Sessão Local e Reset Completo do DW
SET synchronous_commit = off;       
SET work_mem = '256MB';            
SET maintenance_work_mem = '256MB'; 

DO $$ BEGIN RAISE NOTICE '🔄 Resetando o estado do OLTP e limpando o DW...'; END $$;

-- Cria Índices pro Engine voar baixo processando 2 meses de dados na CPU local
CREATE INDEX IF NOT EXISTS idx_fato_data ON varejo.fato_vendas(data_venda);
CREATE INDEX IF NOT EXISTS idx_ativ_acum_data ON varejo.fct_atividade_acum(data_snapshot);
CREATE INDEX IF NOT EXISTS idx_vendas_arr_mes ON varejo.fct_vendas_mensal_array(mes_referencia);
CREATE INDEX IF NOT EXISTS idx_snap_diario_data ON varejo.cliente_snapshot_diario(data_snapshot);
CREATE INDEX IF NOT EXISTS idx_origem_venda_data ON varejo.origem_venda(data_venda);
CREATE INDEX IF NOT EXISTS idx_dim_cli2_ativo ON varejo.dim_cliente_type2(cliente_id) WHERE ativo = TRUE;

-- Estado OLTP do Início do Curso
UPDATE varejo.origem_cliente SET estado = 'SP' WHERE cliente_id = 101;
UPDATE varejo.origem_produto SET categoria = 'Informática' WHERE produto_id = 'PROD001';

-- Reset das tabelas de negócio (o engine já foi resetado na seção 6)
TRUNCATE varejo.dim_cliente_type1 CASCADE;
TRUNCATE varejo.dim_cliente_type2 RESTART IDENTITY CASCADE;
TRUNCATE varejo.dim_produto_type3 CASCADE;
TRUNCATE varejo.fato_vendas RESTART IDENTITY CASCADE;
TRUNCATE varejo.fct_atividade_acum CASCADE;
TRUNCATE varejo.fct_vendas_mensal_array CASCADE;
TRUNCATE varejo.cliente_snapshot_diario CASCADE;
TRUNCATE varejo.fct_metricas_diarias CASCADE;

-- 7.1. Carga ETL Inicial (Primeiro dia da camada crua para ODS/SCDs)
DO $$ BEGIN RAISE NOTICE '📥 1. Executando Carga Inicial do DW via DAG Engine (D-0, 2024-05-04)...'; END $$;
CALL dag_engine.proc_run_dag('daily_varejo_dw', '2024-05-04');

-- 7.2. Mudança OLTP Simples (Para observar as chaves substitutas em ação amanhã)
UPDATE varejo.origem_cliente SET estado = 'PR' WHERE cliente_id = 101;
UPDATE varejo.origem_produto SET categoria = 'Gamer' WHERE produto_id = 'PROD001';

-- 7.3. Carga Incremental Seguindo Alterações Temporais
DO $$ BEGIN RAISE NOTICE '📥 2. Executando Carga Incremental via DAG (D-1, 2024-05-05)...'; END $$;
CALL dag_engine.proc_run_dag('daily_varejo_dw', '2024-05-05');

-- 7.4. Fast-Forward Temporário Robusto
-- Com 2 meses de backfill rodando massivamente com tolerância a deadlock na arquitetura
DO $$ 
DECLARE
    ts_start TIMESTAMP := clock_timestamp();
    dur_backfill INTERVAL;
BEGIN 
    RAISE NOTICE '🚀 3. Iniciando MLOps Fast-Forward de 2 meses contínuos...'; 
    CALL dag_engine.proc_catchup('daily_varejo_dw', '2024-05-06'::DATE, '2024-07-04'::DATE);
    
    dur_backfill := clock_timestamp() - ts_start;
    RAISE NOTICE '✅ Fast-Forward concluído com sucesso via Motor Nativo em %!', dur_backfill;
END $$;
