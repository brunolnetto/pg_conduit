-- ==============================================================================
-- Domínio varejo — executar.sql
-- ==============================================================================
-- Tudo passa pelo orquestrador varejo_diario, que dispara os DAGs filhos:
--   2024-05-29 (carga inicial) → mudança no OLTP (SCD) → 2024-05-30 →
--   backfill 2024-05-31..2024-06-04 via conduit.catchup (uma semana, virando o mês).
-- Ordem, paralelismo, retries e telemetria vêm do motor.
--
-- Pré-requisito: dags/_all.sql. Execute fora de transação (conduit.run faz COMMIT interno).
-- ==============================================================================

SET synchronous_commit = off;
SET work_mem = '256MB';

-- Índices para o backfill
CREATE INDEX IF NOT EXISTS idx_fato_data ON varejo.fato_vendas(data_venda);
CREATE INDEX IF NOT EXISTS idx_ativ_acum_data ON varejo.fct_atividade_acum(data_snapshot);
CREATE INDEX IF NOT EXISTS idx_vendas_arr_mes ON varejo.fct_vendas_mensal_array(mes_referencia);
CREATE INDEX IF NOT EXISTS idx_snap_diario_data ON varejo.cliente_snapshot_diario(data_snapshot);
CREATE INDEX IF NOT EXISTS idx_origem_venda_data ON varejo.origem_venda(data_venda);
CREATE INDEX IF NOT EXISTS idx_dim_cli2_ativo ON varejo.dim_cliente_type2(cliente_id) WHERE ativo = TRUE;

-- Estado inicial do OLTP e DW vazio (reexecutar este arquivo recomeça do zero)
UPDATE varejo.origem_cliente SET estado = 'SP' WHERE cliente_id = 101;
UPDATE varejo.origem_produto SET categoria = 'Informática' WHERE produto_id = 'PROD001';
TRUNCATE varejo.dim_cliente_type1 CASCADE;
TRUNCATE varejo.dim_cliente_type2 RESTART IDENTITY CASCADE;
TRUNCATE varejo.dim_produto_type3 CASCADE;
TRUNCATE varejo.fato_vendas RESTART IDENTITY CASCADE;
TRUNCATE varejo.fct_atividade_acum CASCADE;
TRUNCATE varejo.fct_vendas_mensal_array CASCADE;
TRUNCATE varejo.cliente_snapshot_diario CASCADE;
TRUNCATE varejo.fct_metricas_diarias CASCADE;

\echo '📥 1. Carga inicial (2024-05-29)'
CALL conduit.run('varejo_diario', '2024-05-29');

-- Mudança no OLTP: o cliente 101 muda de estado e o produto PROD001 de categoria.
-- A run seguinte gera nova versão SCD2 do cliente e preenche a coluna anterior da SCD3.
UPDATE varejo.origem_cliente SET estado = 'PR' WHERE cliente_id = 101;
UPDATE varejo.origem_produto SET categoria = 'Gamer' WHERE produto_id = 'PROD001';

\echo '📥 2. Carga incremental após a mudança no OLTP (2024-05-30)'
CALL conduit.run('varejo_diario', '2024-05-30');

\echo '🚀 3. Backfill até o fim da semana, virando o mês (2024-05-31 → 2024-06-04)'
CALL conduit.catchup('varejo_diario', '2024-05-31', '2024-06-04');

-- Uma run por DAG e por dia; as runs filhas apontam para a run do orquestrador
SELECT dag_name, COUNT(*) AS runs, MIN(run_date) AS de, MAX(run_date) AS ate,
       COUNT(*) FILTER (WHERE status = 'SUCCESS') AS sucesso,
       COUNT(parent_run_id) AS disparadas_pelo_orquestrador
FROM conduit.runs
WHERE dag_name LIKE 'varejo_%'
GROUP BY dag_name ORDER BY dag_name;
