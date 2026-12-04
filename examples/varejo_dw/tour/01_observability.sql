-- ==============================================================================
-- Exemplo varejo_dw — tour/01_observability
-- ==============================================================================
-- Percentis por task e views Gold: pipeline health, critical path, timelapse.
--
-- Pré-requisito: dag.sql (os passos são cumulativos)
-- ==============================================================================

-- 7.5. Observabilidade - Métrica Estatística de Saúde e Meta-Medallion no PostgreSQL
DO $$ BEGIN RAISE NOTICE '========================================================='; END $$;
DO $$ BEGIN RAISE NOTICE '📊 RESULTADO FINAL DA ENGINE DE AUTOMAÇÃO DE DAG NO BANCO'; END $$;
DO $$ BEGIN RAISE NOTICE '========================================================='; END $$;

SELECT * FROM dag_engine.v_task_percentiles ORDER BY p99_ms DESC;

-- Use the Medallion Output Analytics Dashboards here:
SELECT * 
FROM dag_medallion.gold_pipeline_health;

SELECT * 
FROM dag_medallion.gold_critical_path 
ORDER BY topological_layer ASC, pct_pipeline_time DESC;

SELECT * 
FROM dag_medallion.gold_performance_timelapse 
WHERE task_name = '7_acumular_vendas_mes' ORDER BY run_date DESC;
