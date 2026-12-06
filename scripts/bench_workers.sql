-- ==============================================================================
-- Benchmark do despacho de workers (#54): o custo fixo por task, sem trabalho útil.
--   psql -f scripts/bench_workers.sql
-- Dois DAGs de tasks de 5 ms (pg_sleep), 10 runs cada:
--   bench_wide:  1 raiz + 8 tasks em paralelo + 1 fim (ondas largas)
--   bench_chain: 10 tasks em série (uma por onda)
-- Imprime, por DAG, o wall time médio e mediano da run e o overhead por task
-- (wall da run − soma do trabalho útil do caminho crítico, dividido pelas tasks).
-- Apaga os DAGs e o schema bench no fim.
-- ==============================================================================
\set ON_ERROR_STOP on
SET client_min_messages = warning;

DROP SCHEMA IF EXISTS bench CASCADE;
CREATE SCHEMA bench;
CREATE PROCEDURE bench.work(p DATE) LANGUAGE sql AS $$ SELECT pg_sleep(0.005) $$;

CALL conduit.reset_dag('bench_wide');
CALL conduit.reset_dag('bench_chain');

SELECT jsonb_build_object(
    'name', 'bench_wide', 'lineage_check', 'off',
    'tasks', (SELECT jsonb_agg(t) FROM (
        SELECT jsonb_build_object('task_name', 'bw_root', 'call_fn', 'bench.work') AS t
        UNION ALL
        SELECT jsonb_build_object('task_name', 'bw_' || i, 'call_fn', 'bench.work',
                                  'dependencies', jsonb_build_array('bw_root'))
        FROM generate_series(1, 8) i
        UNION ALL
        SELECT jsonb_build_object('task_name', 'bw_end', 'call_fn', 'bench.work',
                                  'dependencies', (SELECT jsonb_agg('bw_' || i) FROM generate_series(1, 8) i))
    ) s)) AS spec \gset
CALL conduit.deploy(:'spec');

SELECT jsonb_build_object(
    'name', 'bench_chain', 'lineage_check', 'off',
    'tasks', (SELECT jsonb_agg(jsonb_build_object(
                  'task_name', 'bc_' || i, 'call_fn', 'bench.work',
                  'dependencies', CASE WHEN i > 1 THEN jsonb_build_array('bc_' || (i - 1)) ELSE '[]' END)
              ORDER BY i) FROM generate_series(1, 10) i)) AS spec \gset
CALL conduit.deploy(:'spec');

-- Uma run de aquecimento por DAG (catálogo, JIT, cache), fora da medição
CALL conduit.run('bench_wide',  '2000-01-01');
CALL conduit.run('bench_chain', '2000-01-01');
CALL conduit.catchup('bench_wide',  '2000-01-02', '2000-01-11');
CALL conduit.catchup('bench_chain', '2000-01-02', '2000-01-11');

\echo '== Despacho de workers: 10 runs por DAG (tasks de 5 ms)'
SELECT r.dag_name,
       count(DISTINCT r.run_id)                                              AS runs,
       round(avg(r.duration_ms)::NUMERIC, 1)                                 AS avg_run_ms,
       round((percentile_cont(0.5) WITHIN GROUP (ORDER BY r.duration_ms))::NUMERIC, 1) AS median_run_ms,
       -- caminho crítico: 3 tasks (wide) ou 10 (chain) de 5 ms; as duas têm 10 tasks
       round(((avg(r.duration_ms) - CASE r.dag_name WHEN 'bench_wide' THEN 15 ELSE 50 END) / 10)::NUMERIC, 1)
                                                                             AS overhead_per_task_ms,
       -- conexões distintas por run: com o pool, até o paralelismo máximo da run
       round(count(DISTINCT ti.worker_conn)::NUMERIC / count(DISTINCT r.run_id), 1) AS conns_per_run
FROM conduit.runs r
LEFT JOIN dag_engine.task_instances ti ON ti.run_id = r.run_id
WHERE r.dag_name IN ('bench_wide', 'bench_chain') AND r.run_date > '2000-01-01'
GROUP BY r.dag_name ORDER BY r.dag_name;

CALL conduit.reset_dag('bench_wide');
CALL conduit.reset_dag('bench_chain');
DROP SCHEMA bench CASCADE;
