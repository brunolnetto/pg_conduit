-- ==============================================================================
-- Domínio varejo — tour/01_observability
-- ==============================================================================
-- Percentis por task e views Gold: pipeline health, critical path, timelapse.
--
-- Pré-requisito: executar.sql (os passos são cumulativos)
-- ==============================================================================

DO $$ BEGIN RAISE NOTICE '========================================================='; END $$;
DO $$ BEGIN RAISE NOTICE '📊 Observabilidade dos DAGs do varejo'; END $$;
DO $$ BEGIN RAISE NOTICE '========================================================='; END $$;

SELECT * FROM dag_engine.v_task_percentiles ORDER BY p99_ms DESC;

-- Use the Medallion Output Analytics Dashboards here:
SELECT * 
FROM dag_medallion.gold_pipeline_health;

SELECT * 
FROM dag_medallion.gold_critical_path 
WHERE dag_name LIKE 'varejo%'
ORDER BY dag_name, topological_layer ASC, pct_pipeline_time DESC;

SELECT * 
FROM dag_medallion.gold_performance_timelapse 
WHERE task_name = 'acumular_vendas_mes' ORDER BY run_date DESC;
