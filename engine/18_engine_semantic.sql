-- ==============================================================================
-- pg_conduit engine — 18_engine_semantic
-- ==============================================================================
-- Telemetria do motor declarada na camada semântica (#98, parte da #71): os cubos e
-- as fontes das funções por DAG viram modelos semânticos, e sucesso, retry, p50/p95,
-- wall, paralelismo, aprovação de contratos e DORA passam a ter uma definição única,
-- como métricas. conduit.task_performance, version_impact, reliability, dora e health
-- (#125) consultam essas métricas (dag_semantic.fn_engine_metrics) em vez de views escritas à
-- mão: redefinir uma métrica muda o resultado de todas as funções que a usam.
--
-- Nomes: modelos, métricas, medidas e entidades do motor começam por engine_, prefixo
-- reservado (dag_semantic.fn_assert_user_semantic, engine/16): conduit.deploy_semantic
-- recusa criar ou redefinir um deles. O usuário os consulta com conduit.metrics e pode
-- ligar um modelo seu a eles por uma entidade engine_* foreign (ex.: engine_run).
--
-- Instalação: um deploy semântico na carga do motor (pg_conduit.sql, CREATE/ALTER
-- EXTENSION), só das definições que mudaram: reaplicar o motor sem mudança não cria
-- versão. As versões do motor têm version_id negativo (engine/16), fora do pg_dump da
-- extensão: o restore as recria.
--
-- Ciclo de vida (#127): a carga desativa o item engine_* que saiu do spec (o histórico
-- fica) e as métricas e consultas salvas do usuário que deixam de compilar (WARNING e
-- alerta SEMANTIC_DEACTIVATED, sem falhar a carga), e refaz as materializações cujo SQL
-- mudou. Uma definição que mude o tipo de uma coluna declarada por uma função por DAG é
-- recusada na compilação (engine_queries.types), e o deploy inteiro é desfeito.
--
-- Fontes (#126). Cada cubo é um modelo (engine_executions, engine_runs, engine_quality,
-- engine_occupancy, engine_changes, engine_incidents), e os cubos são a fonte canônica
-- das funções por DAG: duráveis (LOGGED: sobrevivem a failover com o estado transitório
-- UNLOGGED, que chega vazio ao primário novo) e completos (o histórico de antes deles
-- entra na carga do motor, dag_medallion.proc_load_missing_cubes). A fonte viva só entra
-- onde a função mostra o estado atual e o cubo ainda não tem a run:
--   engine_task_runs       run × task lógica: do cubo de execução se a run já está nele,
--                          de task_instances se não (is_open). A única fonte do wall da
--                          task: task_performance vê as duas, version_impact só as fechadas.
--   engine_executions      sucesso, p95, fila e chunks de version_impact; execuções,
--                          sucesso, retry, p50, p95 e desvio padrão de health (#125)
--   engine_runs            runs e taxa de sucesso de reliability: só as runs terminadas
--                          (uma run em andamento não é uma run sem sucesso)
--   engine_run_log         dag_engine.dag_runs (todas as runs, inclusive em andamento)
--   engine_task_executions, engine_task_run_execs: execução final e run × task lógica, do
--                          cubo de execução; mantidos por compatibilidade (#98)
-- ==============================================================================

-- ------------------------------------------------------------------------------
-- Fontes dos modelos que não são cubos
-- ------------------------------------------------------------------------------
-- Run × task lógica (chunks somados): wall = primeiro início → último fim dos pedaços;
-- trabalho = soma das durações; succeeded = todos em SUCCESS. A run já carregada no cubo
-- de execução vem das execuções finais dele; a que ainda não está nele (em andamento, ou
-- terminada e à espera da carga) vem de task_instances, com is_open (#126). Para a mesma
-- run as duas dão o mesmo valor: a execução final do cubo é a linha de task_instances.
-- A parte do cubo é uma view própria (#133): numa réplica com o estado transitório
-- UNLOGGED, as consultas do motor leem só ela (dag_semantic.fn_engine_durable_sql).
CREATE OR REPLACE VIEW dag_semantic.vw_engine_task_runs_closed AS
SELECT c.run_id, c.dag_name::TEXT AS dag_name, c.version_id, c.run_date, c.run_type::TEXT AS run_type,
       c.logical_task_name::TEXT                                     AS task_name,
       count(*)::INT                                                 AS pieces,
       bool_and(c.outcome = 'SUCCESS')                               AS succeeded,
       extract(epoch FROM (max(c.end_ts) - min(c.start_ts))) * 1000  AS wall_ms,
       sum(c.duration_ms)                                            AS work_ms,
       FALSE                                                         AS is_open
FROM dag_medallion.gold_execution_cube c
WHERE c.is_final_attempt
GROUP BY c.run_id, c.dag_name, c.version_id, c.run_date, c.run_type, c.logical_task_name;

CREATE OR REPLACE VIEW dag_semantic.vw_engine_task_runs AS
SELECT * FROM dag_semantic.vw_engine_task_runs_closed
UNION ALL
SELECT r.run_id, r.dag_name::TEXT AS dag_name, r.version_id, r.run_date, r.run_type::TEXT AS run_type,
       COALESCE(ti.parent_task, ti.task_name)::TEXT                    AS task_name,
       count(*)::INT                                                  AS pieces,
       bool_and(ti.status = 'SUCCESS')                                AS succeeded,
       extract(epoch FROM (max(ti.end_ts) - min(ti.start_ts))) * 1000 AS wall_ms,
       sum(ti.duration_ms)                                            AS work_ms,
       TRUE                                                           AS is_open
FROM dag_engine.dag_runs r
JOIN dag_engine.task_instances ti ON ti.run_id = r.run_id
WHERE NOT EXISTS (SELECT 1 FROM dag_medallion.gold_execution_cube c WHERE c.run_id = r.run_id)
GROUP BY r.run_id, r.dag_name, r.version_id, r.run_date, r.run_type, COALESCE(ti.parent_task, ti.task_name);

-- Execução final de cada task em cada run, do cubo de execução (#126; era o fato com
-- dag_runs), com o DAG e a versão da run
CREATE OR REPLACE VIEW dag_semantic.vw_engine_task_executions AS
SELECT c.run_id, c.dag_name::TEXT AS dag_name, c.version_id, c.run_date, c.run_type::TEXT AS run_type,
       c.task_name::TEXT AS task_name, c.logical_task_name::TEXT AS logical_task_name,
       c.outcome::TEXT AS final_status, c.had_retry, c.duration_ms, c.queue_wait_ms, c.start_ts, c.end_ts
FROM dag_medallion.gold_execution_cube c
WHERE c.is_final_attempt;

-- Run × task lógica das execuções finais (cubo): wall, trabalho e succeeded (#62)
CREATE OR REPLACE VIEW dag_semantic.vw_engine_task_run_execs AS
SELECT run_id, dag_name, version_id, run_date, run_type, logical_task_name,
       bool_and(final_status = 'SUCCESS')                             AS succeeded,
       EXTRACT(EPOCH FROM (max(end_ts) - min(start_ts))) * 1000       AS wall_ms,
       sum(duration_ms)                                               AS work_ms
FROM dag_semantic.vw_engine_task_executions
GROUP BY run_id, dag_name, version_id, run_date, run_type, logical_task_name;

-- ------------------------------------------------------------------------------
-- Definições: modelos e métricas do motor
-- ------------------------------------------------------------------------------
-- Taxas em %, sem arredondar (as funções arredondam na saída). Durações em ms.
CREATE OR REPLACE FUNCTION dag_semantic.fn_engine_semantic_spec()
RETURNS JSONB LANGUAGE plpgsql IMMUTABLE AS $$
BEGIN
    RETURN jsonb_build_array(
    -- Cubo de execução (#90): run × task × tentativa
    conduit.semantic_model('engine_executions', 'dag_medallion.gold_execution_cube',
        entities   => '{"engine_run": {"type": "foreign", "expr": "run_id"}}',
        dimensions => '{"dag_name": {"expr": "dag_name::TEXT"}, "task_name": {"expr": "task_name::TEXT"},
                        "logical_task_name": {"expr": "logical_task_name::TEXT"}, "version": {"expr": "version_tag::TEXT"},
                        "run_type": {"expr": "run_type::TEXT"}, "outcome": {"expr": "outcome::TEXT"},
                        "error_class": {"expr": "error_class::TEXT"}, "attempt": {}, "is_final_attempt": {}, "had_retry": {},
                        "is_chunk": {}, "topological_layer": {}, "version_id": {}, "run_date": {"type": "time"}}',
        measures   => '{"engine_exec_final": {"agg": "sum_boolean", "expr": "is_final_attempt"},
                        "engine_exec_final_ok": {"agg": "sum_boolean", "expr": "is_final_attempt AND outcome = ''SUCCESS''"},
                        "engine_exec_final_retried": {"agg": "sum_boolean", "expr": "is_final_attempt AND had_retry"},
                        "engine_exec_ok_p50": {"agg": "percentile", "p": 0.5,
                                               "expr": "CASE WHEN is_final_attempt AND outcome = ''SUCCESS'' THEN duration_ms END"},
                        "engine_exec_ok_p95": {"agg": "percentile", "p": 0.95,
                                               "expr": "CASE WHEN is_final_attempt AND outcome = ''SUCCESS'' THEN duration_ms END"},
                        "engine_exec_rows": {"agg": "sum", "expr": "rows_processed"},
                        "engine_exec_final_tasks": {"agg": "count_distinct", "expr": "CASE WHEN is_final_attempt THEN task_name END"},
                        "engine_exec_ok_queue_avg": {"agg": "avg",
                                                     "expr": "CASE WHEN is_final_attempt AND outcome = ''SUCCESS'' THEN queue_wait_ms END"},
                        "engine_exec_final_p50": {"agg": "percentile", "p": 0.5,
                                                  "expr": "CASE WHEN is_final_attempt THEN duration_ms END"},
                        "engine_exec_final_p95": {"agg": "percentile", "p": 0.95,
                                                  "expr": "CASE WHEN is_final_attempt THEN duration_ms END"},
                        "engine_exec_final_stddev": {"agg": "stddev",
                                                     "expr": "CASE WHEN is_final_attempt THEN duration_ms END"}}',
        description => 'Telemetria do motor: cubo de execução (dag_medallion.gold_execution_cube), uma linha por run × task × tentativa.'),
    conduit.metric('engine_executions', measure => 'engine_exec_final',
        description => 'Execuções (tentativa final de cada task em cada run).'),
    conduit.metric('engine_execution_success_rate', type => 'derived', expr => '100.0 * ok / nullif(n, 0)',
        metrics => '[{"name": "engine_execution_ok", "alias": "ok"}, {"name": "engine_executions", "alias": "n"}]',
        description => 'Taxa de sucesso das execuções, em %.'),
    conduit.metric('engine_execution_ok', measure => 'engine_exec_final_ok',
        description => 'Execuções que terminaram em SUCCESS.'),
    conduit.metric('engine_execution_retry_rate', type => 'derived', expr => '100.0 * retried / nullif(n, 0)',
        metrics => '[{"name": "engine_execution_retried", "alias": "retried"}, {"name": "engine_executions", "alias": "n"}]',
        description => 'Taxa de execuções com retry, em %.'),
    conduit.metric('engine_execution_retried', measure => 'engine_exec_final_retried',
        description => 'Execuções que precisaram de mais de uma tentativa.'),
    conduit.metric('engine_execution_p50_ms', measure => 'engine_exec_ok_p50',
        description => 'Mediana da duração das execuções bem-sucedidas (ms).'),
    conduit.metric('engine_execution_p95_ms', measure => 'engine_exec_ok_p95',
        description => 'p95 da duração das execuções bem-sucedidas (ms).'),
    conduit.metric('engine_rows_processed', measure => 'engine_exec_rows',
        description => 'Linhas processadas (conduit.report_rows).'),
    conduit.metric('engine_execution_tasks', measure => 'engine_exec_final_tasks',
        description => 'Tasks físicas (chunks) distintas executadas.'),
    conduit.metric('engine_execution_queue_wait_ms', measure => 'engine_exec_ok_queue_avg',
        description => 'Espera média na fila das execuções bem-sucedidas (ms).'),
    -- Duração de todas as execuções finais, inclusive as que falharam (conduit.health, #125)
    conduit.metric('engine_execution_duration_p50_ms', measure => 'engine_exec_final_p50',
        description => 'Mediana da duração das execuções, inclusive as que falharam (ms).'),
    conduit.metric('engine_execution_duration_p95_ms', measure => 'engine_exec_final_p95',
        description => 'p95 da duração das execuções, inclusive as que falharam (ms).'),
    conduit.metric('engine_execution_duration_stddev_ms', measure => 'engine_exec_final_stddev',
        description => 'Desvio padrão amostral (stddev) da duração das execuções, inclusive as que falharam (ms); NULL com menos de duas.'),

    -- Cubo de run (#91)
    conduit.semantic_model('engine_runs', 'dag_medallion.gold_run_cube',
        entities   => '{"engine_run": {"type": "primary", "expr": "run_id"},
                        "engine_version": {"type": "foreign", "expr": "version_id"}}',
        dimensions => '{"dag_name": {"expr": "dag_name::TEXT"}, "version": {"expr": "version_tag::TEXT"},
                        "run_type": {"expr": "run_type::TEXT"}, "run_status": {"expr": "run_status::TEXT"},
                        "origin": {"expr": "origin::TEXT"}, "trigger_source": {"expr": "trigger_source::TEXT"},
                        "run_date": {"type": "time"}}',
        measures   => '{"engine_run_wall_avg": {"agg": "avg", "expr": "wall_ms"},
                        "engine_run_wall_p95": {"agg": "percentile", "p": 0.95, "expr": "wall_ms"},
                        "engine_run_parallelism_avg": {"agg": "avg", "expr": "avg_parallelism"},
                        "engine_run_critical_path_avg": {"agg": "avg", "expr": "critical_path_ms"},
                        "engine_run_queue_avg": {"agg": "avg", "expr": "queue_ms"},
                        "engine_run_n": {"agg": "count"},
                        "engine_run_ok": {"agg": "sum_boolean", "expr": "run_status = ''SUCCESS''"}}',
        description => 'Telemetria do motor: cubo de run (dag_medallion.gold_run_cube), uma linha por run processada.'),
    conduit.metric('engine_run_wall_ms', measure => 'engine_run_wall_avg',
        description => 'Wall médio da run, da criação ao fim (ms).'),
    conduit.metric('engine_run_wall_p95_ms', measure => 'engine_run_wall_p95',
        description => 'p95 do wall da run (ms).'),
    conduit.metric('engine_run_parallelism', measure => 'engine_run_parallelism_avg',
        description => 'Paralelismo médio da run (trabalho ÷ wall das tasks).'),
    conduit.metric('engine_run_critical_path_ms', measure => 'engine_run_critical_path_avg',
        description => 'Caminho crítico médio da run (ms).'),
    conduit.metric('engine_run_queue_ms', measure => 'engine_run_queue_avg',
        description => 'Fila média por run: soma das esperas das execuções finais (ms).'),

    -- Runs (dag_engine.dag_runs): todas, inclusive as em andamento. As métricas de runs
    -- (conduit.reliability) leem o cubo de run: só as terminadas (#126)
    conduit.semantic_model('engine_run_log', 'dag_engine.dag_runs',
        entities   => '{"engine_run": {"type": "foreign", "expr": "run_id"}}',
        dimensions => '{"dag_name": {"expr": "dag_name::TEXT"}, "run_type": {"expr": "run_type::TEXT"},
                        "status": {"expr": "status::TEXT"}, "run_date": {"type": "time"}}',
        measures   => '{"engine_run_log_runs": {"agg": "count"},
                        "engine_run_log_ok": {"agg": "sum_boolean", "expr": "status = ''SUCCESS''"}}',
        description => 'Telemetria do motor: runs (dag_engine.dag_runs), inclusive as em andamento.'),
    conduit.metric('engine_run_count', measure => 'engine_run_n',
        description => 'Runs terminadas (cubo de run: a run entra nele quando termina).'),
    conduit.metric('engine_run_ok_count', measure => 'engine_run_ok', description => 'Runs que terminaram em SUCCESS.'),
    conduit.metric('engine_run_success_rate', type => 'derived', expr => '100.0 * ok / nullif(n, 0)',
        metrics => '[{"name": "engine_run_ok_count", "alias": "ok"}, {"name": "engine_run_count", "alias": "n"}]',
        description => 'Taxa de sucesso das runs terminadas, em % (conduit.reliability).'),

    -- Run × task lógica: do cubo de execução, ou de task_instances se a run ainda não está
    -- nele (is_open) (conduit.task_performance e o wall de conduit.version_impact)
    conduit.semantic_model('engine_task_runs', 'dag_semantic.vw_engine_task_runs',
        entities   => '{"engine_run": {"type": "foreign", "expr": "run_id"}}',
        dimensions => '{"dag_name": {}, "task_name": {}, "version_id": {}, "run_type": {}, "succeeded": {},
                        "is_open": {}, "run_date": {"type": "time"}}',
        measures   => '{"engine_task_runs_ok": {"agg": "sum_boolean", "expr": "succeeded"},
                        "engine_task_pieces_max": {"agg": "max", "expr": "pieces"},
                        "engine_task_wall_avg": {"agg": "avg", "expr": "wall_ms"},
                        "engine_task_wall_p50": {"agg": "percentile", "p": 0.5, "expr": "wall_ms"},
                        "engine_task_work_avg": {"agg": "avg", "expr": "work_ms"}}',
        description => 'Telemetria do motor: run × task lógica (chunks somados), do cubo de execução; a run que ainda não está nele vem de task_instances (is_open).'),
    conduit.metric('engine_task_chunks', measure => 'engine_task_pieces_max',
        description => 'Pedaços (chunks) da task lógica numa run.'),
    conduit.metric('engine_task_ok_runs', measure => 'engine_task_runs_ok',
        description => 'Runs em que todos os pedaços da task terminaram em SUCCESS.'),
    conduit.metric('engine_task_wall_ms', measure => 'engine_task_wall_avg', filter => 'succeeded = TRUE',
        description => 'Wall médio da task lógica (primeiro início → último fim dos pedaços), nas runs bem-sucedidas (ms).'),
    conduit.metric('engine_task_wall_median_ms', measure => 'engine_task_wall_p50', filter => 'succeeded = TRUE',
        description => 'Wall mediano da task lógica, nas runs bem-sucedidas (ms).'),
    conduit.metric('engine_task_work_ms', measure => 'engine_task_work_avg', filter => 'succeeded = TRUE',
        description => 'Trabalho médio da task lógica (soma das durações dos pedaços), nas runs bem-sucedidas (ms).'),

    -- Execução final, do cubo de execução (compatibilidade: version_impact usa engine_executions)
    conduit.semantic_model('engine_task_executions', 'dag_semantic.vw_engine_task_executions',
        entities   => '{"engine_run": {"type": "foreign", "expr": "run_id"}}',
        dimensions => '{"dag_name": {}, "task_name": {}, "logical_task_name": {}, "version_id": {}, "run_type": {},
                        "final_status": {}, "run_date": {"type": "time"}}',
        measures   => '{"engine_texec_n": {"agg": "count"},
                        "engine_texec_ok": {"agg": "sum_boolean", "expr": "final_status = ''SUCCESS''"},
                        "engine_texec_chunks": {"agg": "count_distinct", "expr": "task_name"},
                        "engine_texec_p95": {"agg": "percentile", "p": 0.95, "expr": "duration_ms"},
                        "engine_texec_queue_avg": {"agg": "avg", "expr": "queue_wait_ms"}}',
        description => 'Telemetria do motor: execução final de cada task em cada run, do cubo de execução (dag_medallion.gold_execution_cube).'),
    conduit.metric('engine_task_executions', measure => 'engine_texec_n', description => 'Execuções finais.'),
    conduit.metric('engine_task_ok_executions', measure => 'engine_texec_ok', description => 'Execuções finais em SUCCESS.'),
    conduit.metric('engine_task_success_rate', type => 'derived', expr => '100.0 * ok / nullif(n, 0)',
        metrics => '[{"name": "engine_task_ok_executions", "alias": "ok"}, {"name": "engine_task_executions", "alias": "n"}]',
        description => 'Taxa de sucesso das execuções finais, em %.'),
    conduit.metric('engine_task_chunk_count', measure => 'engine_texec_chunks',
        description => 'Tasks físicas (chunks) distintas.'),
    conduit.metric('engine_task_p95_ms', measure => 'engine_texec_p95', filter => 'final_status = ''SUCCESS''',
        description => 'p95 da duração das execuções bem-sucedidas (ms).'),
    conduit.metric('engine_task_queue_wait_ms', measure => 'engine_texec_queue_avg', filter => 'final_status = ''SUCCESS''',
        description => 'Espera média na fila das execuções bem-sucedidas (ms).'),

    -- Run × task lógica das execuções finais, do cubo de execução (compatibilidade: o wall de
    -- version_impact é engine_task_wall_ms)
    conduit.semantic_model('engine_task_run_execs', 'dag_semantic.vw_engine_task_run_execs',
        entities   => '{"engine_run": {"type": "foreign", "expr": "run_id"}}',
        dimensions => '{"dag_name": {}, "logical_task_name": {}, "version_id": {}, "run_type": {}, "succeeded": {},
                        "run_date": {"type": "time"}}',
        measures   => '{"engine_trexec_wall_avg": {"agg": "avg", "expr": "wall_ms"},
                        "engine_trexec_work_avg": {"agg": "avg", "expr": "work_ms"}}',
        description => 'Telemetria do motor: run × task lógica das execuções finais, do cubo de execução (dag_medallion.gold_execution_cube).'),
    conduit.metric('engine_task_exec_wall_ms', measure => 'engine_trexec_wall_avg', filter => 'succeeded = TRUE',
        description => 'Wall médio da task lógica nas runs bem-sucedidas, das execuções finais (ms).'),
    conduit.metric('engine_task_exec_work_ms', measure => 'engine_trexec_work_avg', filter => 'succeeded = TRUE',
        description => 'Trabalho médio da task lógica nas runs bem-sucedidas, das execuções finais (ms).'),

    -- Cubo de qualidade (#92): aprovação de contratos
    conduit.semantic_model('engine_quality', 'dag_medallion.gold_quality_cube',
        entities   => '{"engine_run": {"type": "foreign", "expr": "run_id"}}',
        dimensions => '{"dag_name": {"expr": "dag_name::TEXT"}, "version": {"expr": "version_tag::TEXT"},
                        "run_type": {"expr": "run_type::TEXT"}, "table_name": {}, "layer": {}, "check_name": {},
                        "column_name": {}, "severity": {}, "status": {}, "is_final_attempt": {},
                        "run_date": {"type": "time"}}',
        measures   => '{"engine_quality_checks": {"agg": "count"},
                        "engine_quality_passed": {"agg": "sum_boolean", "expr": "status = ''PASS''"},
                        "engine_quality_failing_rows": {"agg": "sum", "expr": "failing_rows"}}',
        description => 'Telemetria do motor: cubo de qualidade (dag_medallion.gold_quality_cube), uma linha por checagem de contrato.'),
    conduit.metric('engine_contract_checks', measure => 'engine_quality_checks', description => 'Checagens de contrato.'),
    conduit.metric('engine_contract_passed', measure => 'engine_quality_passed', description => 'Checagens aprovadas (PASS).'),
    conduit.metric('engine_contract_pass_rate', type => 'derived', expr => '100.0 * passed / nullif(n, 0)',
        metrics => '[{"name": "engine_contract_passed", "alias": "passed"}, {"name": "engine_contract_checks", "alias": "n"}]',
        description => 'Taxa de aprovação dos contratos, em %.'),
    conduit.metric('engine_contract_failing_rows', measure => 'engine_quality_failing_rows',
        description => 'Linhas reprovadas pelos contratos.'),

    -- Cubo de ocupação (#94)
    conduit.semantic_model('engine_occupancy', 'dag_medallion.gold_occupancy_cube',
        dimensions => '{"dag_name": {"expr": "dag_name::TEXT"}, "bucket_start": {"type": "time"}}',
        measures   => '{"engine_occ_running_seconds": {"agg": "sum", "expr": "running_task_seconds"},
                        "engine_occ_queued_seconds": {"agg": "sum", "expr": "queued_task_seconds"},
                        "engine_occ_saturated_seconds": {"agg": "sum", "expr": "saturated_seconds"},
                        "engine_occ_running_peak": {"agg": "max", "expr": "running_peak"}}',
        description => 'Telemetria do motor: cubo de ocupação (dag_medallion.gold_occupancy_cube), uma linha por minuto × DAG com atividade.'),
    conduit.metric('engine_running_task_seconds', measure => 'engine_occ_running_seconds',
        description => 'Segundos-task rodando.'),
    conduit.metric('engine_queued_task_seconds', measure => 'engine_occ_queued_seconds',
        description => 'Segundos-task na fila, prontas para despachar.'),
    conduit.metric('engine_saturated_seconds', measure => 'engine_occ_saturated_seconds',
        description => 'Segundos com fila e sem slot livre (NULL sem dag_engine.worker_slots).'),
    conduit.metric('engine_running_peak', measure => 'engine_occ_running_peak',
        description => 'Pico de tasks rodando num minuto.'),

    -- Mudanças (#93): o cubo de mudança com lead time e falha nas primeiras runs
    conduit.semantic_model('engine_changes', 'dag_semantic.vw_engine_changes',
        entities   => '{"engine_version": {"type": "primary", "expr": "version_id"}}',
        dimensions => '{"dag_name": {}, "version": {}, "bump": {}, "deployed_by": {}, "deployed_at": {"type": "time"}}',
        measures   => '{"engine_chg_deploys": {"agg": "count"},
                        "engine_chg_lead_p50": {"agg": "percentile", "p": 0.5, "expr": "lead_time_ms"},
                        "engine_chg_lead_avg": {"agg": "avg", "expr": "lead_time_ms"},
                        "engine_chg_evaluated": {"agg": "sum_boolean", "expr": "change_failed IS NOT NULL"},
                        "engine_chg_failed": {"agg": "sum_boolean", "expr": "change_failed"}}',
        description => 'Telemetria do motor: cubo de mudança (dag_medallion.gold_change_cube) com lead time e falha nas N primeiras runs (dag_semantic.vw_engine_changes).'),
    conduit.metric('engine_deployments', measure => 'engine_chg_deploys', description => 'DORA: versões publicadas.'),
    conduit.metric('engine_lead_time_median_ms', measure => 'engine_chg_lead_p50',
        description => 'DORA: lead time mediano, deploy → fim da primeira run bem-sucedida (ms).'),
    conduit.metric('engine_lead_time_avg_ms', measure => 'engine_chg_lead_avg', description => 'DORA: lead time médio (ms).'),
    conduit.metric('engine_changes_evaluated', measure => 'engine_chg_evaluated',
        description => 'DORA: versões com alguma das N primeiras runs terminada.'),
    conduit.metric('engine_changes_failed', measure => 'engine_chg_failed',
        description => 'DORA: versões com alguma das N primeiras runs falha.'),
    conduit.metric('engine_change_failure_rate', type => 'derived', expr => '100.0 * failed / nullif(evaluated, 0)',
        metrics => '[{"name": "engine_changes_failed", "alias": "failed"}, {"name": "engine_changes_evaluated", "alias": "evaluated"}]',
        description => 'DORA: taxa de falha por mudança, em %.'),

    -- Cubo de incidentes (#93)
    conduit.semantic_model('engine_incidents', 'dag_medallion.gold_incident_cube',
        entities   => '{"engine_incident": {"type": "primary", "expr": "incident_id"},
                        "engine_version": {"type": "foreign", "expr": "version_id"}}',
        dimensions => '{"dag_name": {"expr": "dag_name::TEXT"}, "task_name": {"expr": "task_name::TEXT"},
                        "alert_type": {"expr": "alert_type::TEXT"}, "is_open": {}, "opened_at": {"type": "time"}}',
        measures   => '{"engine_inc_n": {"agg": "count"},
                        "engine_inc_recovered": {"agg": "sum_boolean", "expr": "NOT is_open"},
                        "engine_inc_open": {"agg": "sum_boolean", "expr": "is_open"},
                        "engine_inc_ttr_p50": {"agg": "percentile", "p": 0.5, "expr": "time_to_recover_ms"},
                        "engine_inc_ttr_avg": {"agg": "avg", "expr": "time_to_recover_ms"}}',
        description => 'Telemetria do motor: cubo de incidentes (dag_medallion.gold_incident_cube).'),
    conduit.metric('engine_incidents', measure => 'engine_inc_n', description => 'DORA: incidentes abertos.'),
    conduit.metric('engine_incidents_recovered', measure => 'engine_inc_recovered', description => 'DORA: incidentes recuperados.'),
    conduit.metric('engine_incidents_open', measure => 'engine_inc_open', description => 'DORA: incidentes ainda abertos.'),
    conduit.metric('engine_time_to_restore_median_ms', measure => 'engine_inc_ttr_p50',
        description => 'DORA: tempo mediano até a recuperação (ms).'),
    conduit.metric('engine_time_to_restore_avg_ms', measure => 'engine_inc_ttr_avg',
        description => 'DORA: tempo médio até a recuperação (ms).'));
END;
$$;

-- Carga do motor (#98, #127), só no nó de controle (multi-primário: os demais recebem as
-- linhas pela replicação). Idempotente: sem mudança, não cria versão nem revalida nada.
-- Com mudança:
--   1. as métricas e consultas salvas do usuário que deixam de compilar com as definições
--      novas do motor são desativadas, com WARNING e alerta (fn_retire_user_semantic): a
--      carga não falha por causa de dado do usuário;
--   2. os itens engine_* ativos que saíram do spec são desativados (o histórico fica);
--   3. as definições que mudaram (ou são novas) são publicadas num deploy só, que
--      recompila as consultas das funções por DAG e verifica os tipos declarados;
--   4. as materializações das consultas salvas cujo SQL mudou são refeitas
--      (fn_refresh_engine_materializations).
-- Devolve quantas definições publicou ou desativou do motor.
CREATE OR REPLACE FUNCTION dag_semantic.fn_install_engine_semantic()
RETURNS INT LANGUAGE plpgsql AS $$
DECLARE
    v_spec    JSONB;
    v_changed JSONB;
    v_removed INT;
    r         RECORD;
BEGIN
    IF NOT dag_engine.fn_is_control_node() THEN
        RETURN 0;
    END IF;
    v_spec := dag_semantic.fn_engine_semantic_spec();
    SELECT jsonb_agg(e.spec ORDER BY e.n) INTO v_changed
    FROM jsonb_array_elements(v_spec) WITH ORDINALITY e(spec, n)
    WHERE NOT EXISTS (SELECT 1 FROM dag_semantic.semantic_versions sv
                      WHERE sv.kind = e.spec->>'kind' AND sv.name = e.spec->>'name' AND sv.is_active
                        AND sv.spec_hash = md5(dag_semantic.fn_normalize_semantic(e.spec)::TEXT));
    IF v_changed IS NULL AND NOT EXISTS (
        SELECT 1 FROM dag_semantic.semantic_versions sv
        WHERE sv.is_active AND sv.kind IN ('semantic_model', 'metric') AND dag_semantic.fn_is_engine_name(sv.name)
          AND NOT EXISTS (SELECT 1 FROM jsonb_array_elements(v_spec) e WHERE e->>'kind' = sv.kind AND e->>'name' = sv.name)) THEN
        RETURN 0;
    END IF;

    PERFORM dag_semantic.fn_retire_user_semantic(v_spec);

    v_removed := 0;
    FOR r IN
        UPDATE dag_semantic.semantic_versions sv SET is_active = FALSE
        WHERE sv.is_active AND sv.kind IN ('semantic_model', 'metric') AND dag_semantic.fn_is_engine_name(sv.name)
          AND NOT EXISTS (SELECT 1 FROM jsonb_array_elements(v_spec) e WHERE e->>'kind' = sv.kind AND e->>'name' = sv.name)
        RETURNING sv.kind, sv.name, sv.version_tag
    LOOP
        RAISE NOTICE '🗑️  telemetria do motor: % "%" (%) saiu do motor e foi desativado(a); o histórico fica',
            CASE r.kind WHEN 'metric' THEN 'métrica' ELSE 'modelo' END, r.name, r.version_tag;
        v_removed := v_removed + 1;
    END LOOP;

    IF v_changed IS NOT NULL THEN
        PERFORM dag_semantic.fn_deploy_semantic(v_changed, 'telemetria do motor (pg_conduit)', FALSE);
    ELSE
        PERFORM dag_semantic.fn_compile_engine_queries();
    END IF;
    PERFORM dag_semantic.fn_refresh_engine_materializations();
    RETURN COALESCE(jsonb_array_length(v_changed), 0) + v_removed;
END;
$$;

-- Itens do usuário que deixam de compilar com as definições do motor p_engine (o spec,
-- antes de normalizar): métricas (simple, ratio, derived, cumulative) e consultas salvas
-- validadas contra o catálogo que a carga vai criar (os modelos e métricas ativos do
-- usuário e as definições do motor de p_engine); só as que dependem de uma definição do
-- motor que muda ou sai (fn_sem_affected, #128). Uma métrica que cai tira do catálogo as
-- que dependem dela. Cada item que cai é desativado (o histórico fica; a materialização
-- da consulta salva é apagada), com WARNING e um alerta SEMANTIC_DEACTIVATED (alert_log
-- e pg_notify em dag_alerts) com o motivo. Para voltar, o usuário publica uma versão
-- que compile. Devolve quantos desativou.
CREATE OR REPLACE FUNCTION dag_semantic.fn_retire_user_semantic(p_engine JSONB)
RETURNS INT LANGUAGE plpgsql AS $$
DECLARE
    v_cat     JSONB;
    v_out     JSONB := '[]';
    v_more    BOOLEAN := TRUE;
    v_payload JSONB;
    v_changes JSONB;
    r         RECORD;
BEGIN
    -- O que muda no motor (#128): só os itens do usuário que dependem disso são revalidados
    WITH n AS (SELECT dag_semantic.fn_normalize_semantic(e) AS spec FROM jsonb_array_elements(p_engine) e)
    SELECT COALESCE(jsonb_agg(x), '[]') INTO v_changes FROM (
        SELECT jsonb_build_object('kind', n.spec->>'kind', 'name', n.spec->>'name', 'old', sv.spec, 'new', n.spec) AS x
        FROM n LEFT JOIN dag_semantic.semantic_versions sv
               ON sv.is_active AND sv.kind = n.spec->>'kind' AND sv.name = n.spec->>'name'
        WHERE sv.spec IS DISTINCT FROM n.spec
        UNION ALL
        SELECT jsonb_build_object('kind', sv.kind, 'name', sv.name, 'old', sv.spec, 'new', NULL)
        FROM dag_semantic.semantic_versions sv
        WHERE sv.is_active AND sv.kind IN ('semantic_model', 'metric') AND dag_semantic.fn_is_engine_name(sv.name)
          AND NOT EXISTS (SELECT 1 FROM n WHERE n.spec->>'kind' = sv.kind AND n.spec->>'name' = sv.name)) c;

    SELECT jsonb_build_object(
        'models',  COALESCE(jsonb_object_agg(d.name, d.spec) FILTER (WHERE d.kind = 'semantic_model'), '{}'),
        'metrics', COALESCE(jsonb_object_agg(d.name, d.spec) FILTER (WHERE d.kind = 'metric'), '{}'))
    INTO v_cat
    FROM (SELECT sv.kind, sv.name, sv.spec FROM dag_semantic.semantic_versions sv
          WHERE sv.is_active AND sv.kind IN ('semantic_model', 'metric') AND NOT dag_semantic.fn_is_engine_name(sv.name)
          UNION ALL
          SELECT n->>'kind', n->>'name', n
          FROM (SELECT dag_semantic.fn_normalize_semantic(e) AS n FROM jsonb_array_elements(p_engine) e) x) d;

    WHILE v_more LOOP
        v_more := FALSE;
        FOR r IN SELECT sv.name, sv.version_tag, sv.spec FROM dag_semantic.semantic_versions sv
                 WHERE sv.is_active AND sv.kind = 'metric' AND NOT dag_semantic.fn_is_engine_name(sv.name)
                   AND v_cat->'metrics' ? sv.name
                   AND dag_semantic.fn_sem_affected(v_cat, dag_semantic.fn_sem_deps(v_cat, ARRAY[sv.name], NULL, NULL), v_changes)
                 ORDER BY (sv.spec->>'type' = 'derived'), sv.name LOOP
            BEGIN
                PERFORM dag_semantic.fn_validate_metric(r.spec, v_cat);
            EXCEPTION WHEN OTHERS THEN
                v_cat  := v_cat #- ARRAY['metrics', r.name];
                v_out  := v_out || jsonb_build_object('kind', 'metric', 'name', r.name, 'version', r.version_tag, 'reason', SQLERRM);
                v_more := TRUE;
            END;
        END LOOP;
    END LOOP;
    FOR r IN SELECT sv.name, sv.version_tag, sv.spec FROM dag_semantic.semantic_versions sv
             WHERE sv.is_active AND sv.kind = 'saved_query' ORDER BY sv.name LOOP
        CONTINUE WHEN NOT dag_semantic.fn_sem_affected(v_cat, dag_semantic.fn_sem_deps(v_cat,
            dag_semantic.fn_sq_names(r.spec->'metrics'), dag_semantic.fn_sq_names(r.spec->'group_by'), r.spec->>'where'), v_changes);
        BEGIN
            PERFORM dag_semantic.fn_metrics_sql_cat(v_cat,
                dag_semantic.fn_sq_names(r.spec->'metrics'), dag_semantic.fn_sq_names(r.spec->'group_by'),
                r.spec->>'where', r.spec->>'grain', (r.spec->>'fill_gaps')::BOOLEAN);
        EXCEPTION WHEN OTHERS THEN
            v_out := v_out || jsonb_build_object('kind', 'saved_query', 'name', r.name, 'version', r.version_tag, 'reason', SQLERRM);
        END;
    END LOOP;

    FOR r IN SELECT x.value AS item FROM jsonb_array_elements(v_out) x LOOP
        UPDATE dag_semantic.semantic_versions sv SET is_active = FALSE
        WHERE sv.kind = r.item->>'kind' AND sv.name = r.item->>'name' AND sv.is_active;
        IF r.item->>'kind' = 'saved_query' THEN
            PERFORM dag_semantic.fn_drop_materialization(r.item->>'name');
        END IF;
        RAISE WARNING '⚠️  % "%" (%) desativada: não compila com a telemetria do motor desta instalação: %',
            CASE r.item->>'kind' WHEN 'metric' THEN 'métrica' ELSE 'consulta salva' END,
            r.item->>'name', r.item->>'version', r.item->>'reason'
            USING HINT = 'O histórico fica em dag_semantic.semantic_versions; publique uma versão que compile (conduit.deploy_semantic).';
        v_payload := jsonb_build_object('alert_type', 'SEMANTIC_DEACTIVATED', 'ts', clock_timestamp()) || r.item;
        INSERT INTO dag_engine.alert_log (alert_type, payload) VALUES ('SEMANTIC_DEACTIVATED', v_payload);
        PERFORM pg_notify('dag_alerts', v_payload::TEXT);
    END LOOP;
    RETURN jsonb_array_length(v_out);
END;
$$;

-- Materializações de consultas salvas desatualizadas pela carga do motor (versão ou SQL
-- diferentes dos de hoje: uma métrica engine_* mudou), refeitas cada uma na sua
-- subtransação: uma falha fica em last_error, com WARNING, como no refresh depois das runs.
-- Na extensão (CREATE/ALTER EXTENSION) a tabela recriada viraria membro da extensão: lá
-- elas só ficam desatualizadas (status stale; conduit.metrics calcula na hora) até o
-- próximo refresh (depois de uma run ou conduit.refresh_saved_query()). Devolve quantas refez.
CREATE OR REPLACE FUNCTION dag_semantic.fn_refresh_engine_materializations()
RETURNS INT LANGUAGE plpgsql AS $$
DECLARE
    v_ext     BOOLEAN := EXISTS (
        SELECT 1 FROM pg_depend d
        WHERE d.classid = 'pg_proc'::REGCLASS AND d.objid = 'dag_semantic.fn_install_engine_semantic()'::REGPROCEDURE
          AND d.refclassid = 'pg_extension'::REGCLASS AND d.deptype = 'e');
    v_n       INT := 0;
    v_pending INT := 0;
    r         RECORD;
BEGIN
    FOR r IN SELECT m.name, m.version_id, m.sql_hash, m.table_name, v.version_id AS active_id, v.spec
             FROM dag_semantic.saved_query_materializations m
             JOIN dag_semantic.semantic_versions v ON v.kind = 'saved_query' AND v.name = m.name AND v.is_active
             WHERE (v.spec->>'materialize')::BOOLEAN
             ORDER BY m.name LOOP
        BEGIN
            IF r.version_id IS DISTINCT FROM r.active_id
               OR r.sql_hash IS DISTINCT FROM md5(dag_semantic.fn_saved_query_sql(r.spec))
               OR to_regclass(format('dag_medallion.%I', r.table_name)) IS NULL THEN
                IF v_ext THEN
                    v_pending := v_pending + 1;
                ELSE
                    PERFORM dag_semantic.fn_refresh_materialization(r.name);
                    v_n := v_n + 1;
                END IF;
            END IF;
        EXCEPTION WHEN OTHERS THEN
            UPDATE dag_semantic.saved_query_materializations m
            SET last_error = SQLERRM, last_error_at = clock_timestamp()
            WHERE m.name = r.name;
            RAISE WARNING '⚠️  consulta salva "%": refresh da materialização falhou: %', r.name, SQLERRM;
        END;
    END LOOP;
    IF v_pending > 0 THEN
        RAISE NOTICE 'telemetria do motor: % materialização(ões) de consulta salva desatualizada(s); refeitas no próximo refresh '
                     '(depois de uma run ou com conduit.refresh_saved_query())', v_pending;
    END IF;
    RETURN v_n;
END;
$$;

-- ------------------------------------------------------------------------------
-- Consultas das funções por DAG
-- ------------------------------------------------------------------------------
-- Cada consulta de métricas que uma função por DAG faz tem um nome e é compilada uma vez,
-- no deploy semântico (não a cada chamada): o SQL gerado fica aqui, marcado com o
-- conjunto de versões ativas para o qual foi gerado. O filtro por DAG é um marcador
-- (dag_name IN ('{{dags}}')) que chega a cada ramo da consulta gerada: o filtro vem
-- antes da agregação. Outros marcadores '{{nome}}' do where são trocados por literais.
-- Fora do pg_dump da extensão (o script a recria e recompila).
CREATE TABLE IF NOT EXISTS dag_semantic.engine_queries (
    name          TEXT PRIMARY KEY,
    metrics       TEXT[] NOT NULL,
    group_by      TEXT[] NOT NULL,
    "where"       TEXT,
    grain         TEXT NOT NULL DEFAULT 'day',
    catalog_state TEXT,
    sql           TEXT,
    compiled_at   TIMESTAMP
);
COMMENT ON TABLE dag_semantic.engine_queries IS
    'Consultas de métricas das funções por DAG (#98), com o SQL gerado pela camada semântica para o conjunto de versões ativas (catalog_state).';
-- A função pública que lê a consulta e o tipo que ela declara para cada coluna (group_by
-- e depois as métricas, na ordem): a compilação recusa uma definição que mude um deles (#127)
ALTER TABLE dag_semantic.engine_queries ADD COLUMN IF NOT EXISTS consumer TEXT;
ALTER TABLE dag_semantic.engine_queries ADD COLUMN IF NOT EXISTS types TEXT[];

INSERT INTO dag_semantic.engine_queries AS q (name, metrics, group_by, "where", grain, consumer, types) VALUES
    ('task_performance',
     ARRAY['engine_task_chunks', 'engine_task_ok_runs', 'engine_task_wall_ms', 'engine_task_wall_median_ms', 'engine_task_work_ms'],
     ARRAY['dag_name', 'task_name', 'version_id'], NULL, 'day',
     'conduit.task_performance', ARRAY['TEXT', 'TEXT', 'INT', 'INT', 'NUMERIC', 'NUMERIC', 'NUMERIC', 'NUMERIC']),
    ('version_impact',
     ARRAY['engine_execution_tasks', 'engine_executions', 'engine_execution_success_rate'],
     ARRAY['dag_name', 'logical_task_name', 'version_id'], 'run_type = ''INCREMENTAL''', 'day',
     'conduit.version_impact', ARRAY['TEXT', 'TEXT', 'INT', 'NUMERIC', 'NUMERIC', 'NUMERIC']),
    ('version_impact_chunks',
     ARRAY['engine_execution_p95_ms', 'engine_execution_queue_wait_ms'],
     ARRAY['dag_name', 'logical_task_name', 'version_id', 'task_name'], 'run_type = ''INCREMENTAL''', 'day',
     'conduit.version_impact', ARRAY['TEXT', 'TEXT', 'INT', 'TEXT', 'NUMERIC', 'NUMERIC']),
    ('version_impact_wall',
     ARRAY['engine_task_wall_ms'],
     ARRAY['dag_name', 'task_name', 'version_id'], 'run_type = ''INCREMENTAL'' AND is_open = FALSE', 'day',
     'conduit.version_impact', ARRAY['TEXT', 'TEXT', 'INT', 'NUMERIC']),
    ('reliability_weekly',
     ARRAY['engine_run_count', 'engine_run_ok_count', 'engine_run_success_rate'],
     ARRAY['dag_name', 'metric_time'], 'run_type = ''INCREMENTAL'' AND run_date >= ''{{since}}''', 'week',
     'conduit.reliability', ARRAY['TEXT', 'DATE', 'NUMERIC', 'NUMERIC', 'NUMERIC']),
    ('reliability_monthly',
     ARRAY['engine_run_count', 'engine_run_ok_count', 'engine_run_success_rate'],
     ARRAY['dag_name', 'metric_time'], 'run_type = ''INCREMENTAL''', 'month',
     'conduit.reliability', ARRAY['TEXT', 'DATE', 'NUMERIC', 'NUMERIC', 'NUMERIC']),
    ('dora',
     ARRAY['engine_deployments', 'engine_lead_time_median_ms', 'engine_lead_time_avg_ms',
           'engine_changes_evaluated', 'engine_changes_failed', 'engine_change_failure_rate',
           'engine_incidents', 'engine_incidents_recovered', 'engine_incidents_open',
           'engine_time_to_restore_median_ms', 'engine_time_to_restore_avg_ms'],
     ARRAY['dag_name'], 'metric_time >= ''{{from}}'' AND metric_time < ''{{to}}''', 'day',
     'conduit.dora', ARRAY['TEXT'] || array_fill('NUMERIC'::TEXT, ARRAY[11])),
    ('health',
     ARRAY['engine_executions', 'engine_execution_success_rate', 'engine_execution_retry_rate',
           'engine_execution_duration_p50_ms', 'engine_execution_duration_p95_ms', 'engine_execution_duration_stddev_ms'],
     ARRAY['dag_name', 'task_name'], 'is_final_attempt = TRUE', 'day',
     'conduit.health', ARRAY['TEXT', 'TEXT'] || array_fill('NUMERIC'::TEXT, ARRAY[6]))
ON CONFLICT (name) DO UPDATE SET metrics = EXCLUDED.metrics, group_by = EXCLUDED.group_by, "where" = EXCLUDED."where",
                                 grain = EXCLUDED.grain, consumer = EXCLUDED.consumer, types = EXCLUDED.types,
                                 catalog_state = NULL, sql = NULL
WHERE (q.metrics, q.group_by, q."where", q.grain, q.consumer, q.types) IS DISTINCT FROM
      (EXCLUDED.metrics, EXCLUDED.group_by, EXCLUDED."where", EXCLUDED.grain, EXCLUDED.consumer, EXCLUDED.types);

-- Conjunto de versões ativas de modelos e métricas (muda a cada deploy semântico)
CREATE OR REPLACE FUNCTION dag_semantic.fn_semantic_state()
RETURNS TEXT LANGUAGE plpgsql STABLE AS $$
BEGIN
    RETURN (SELECT md5(COALESCE(string_agg(sv.version_id::TEXT, ',' ORDER BY sv.version_id), ''))
            FROM dag_semantic.semantic_versions sv WHERE sv.is_active AND sv.kind IN ('semantic_model', 'metric'));
END;
$$;

-- SQL de uma consulta do registro, com os marcadores
CREATE OR REPLACE FUNCTION dag_semantic.fn_engine_query_compile(p_query dag_semantic.engine_queries)
RETURNS TEXT LANGUAGE plpgsql STABLE AS $$
BEGIN
    RETURN dag_semantic.fn_metrics_sql(p_query.metrics, p_query.group_by,
        'dag_name IN (''{{dags}}'')' || COALESCE(' AND (' || p_query."where" || ')', ''), p_query.grain, FALSE);
END;
$$;

-- Tipo de saída do SQL gerado (#127): as funções por DAG declaram o tipo de cada coluna
-- (types), e RETURN QUERY falha se o resultado vier com outro. O tipo é o do plano, sem
-- ler dados (LIMIT 0; os marcadores viram NULL). Recusa com a métrica (ou dimensão), a
-- função, o tipo declarado e o obtido. Só as consultas do motor declaram tipos: as
-- métricas do usuário não passam por aqui.
CREATE OR REPLACE FUNCTION dag_semantic.fn_check_engine_query_types(p_query dag_semantic.engine_queries, p_sql TEXT)
RETURNS VOID LANGUAGE plpgsql AS $$
DECLARE
    v_cols TEXT[] := p_query.group_by || p_query.metrics;
    v_got  TEXT[];
    i      INT;
BEGIN
    IF p_query.types IS NULL THEN
        RETURN;
    END IF;
    EXECUTE format('SELECT ARRAY[%s] FROM (SELECT 1) d LEFT JOIN (SELECT * FROM (%s) q LIMIT 0) s ON TRUE',
                   (SELECT string_agg(format('pg_typeof(s.%I)::TEXT', c), ', ' ORDER BY n)
                    FROM unnest(v_cols) WITH ORDINALITY x(c, n)),
                   regexp_replace(p_sql, '''\{\{[a-z_]+\}\}''', 'NULL', 'g'))
    INTO v_got;
    FOR i IN 1 .. cardinality(v_cols) LOOP
        IF v_got[i]::REGTYPE IS DISTINCT FROM p_query.types[i]::REGTYPE THEN
            RAISE EXCEPTION 'Semantic Error: % "%" passaria a dar %, mas % a declara % (consulta do motor "%")',
                CASE WHEN i > cardinality(p_query.group_by) THEN 'métrica' ELSE 'dimensão' END, v_cols[i],
                v_got[i], p_query.consumer, p_query.types[i]::REGTYPE, p_query.name
                USING HINT = 'As funções por DAG declaram o tipo de cada coluna: mantenha o tipo na definição nova '
                             '(ex.: um cast na expr da medida) ou mude a função e os tipos de dag_semantic.engine_queries junto.';
        END IF;
    END LOOP;
END;
$$;

-- Réplica com o estado transitório UNLOGGED (#133): o PostgreSQL recusa já no planejamento
-- uma consulta que referencie tabela UNLOGGED durante a recuperação, mesmo que um filtro
-- (is_open = FALSE) descarte aquele ramo. Esta forma da consulta troca cada fonte que tem
-- uma parte viva pela parte durável dela, e o texto da consulta deixa de citar
-- task_instances: vw_engine_task_runs → vw_engine_task_runs_closed (só o cubo de execução).
-- A consulta com is_open = FALSE (version_impact) dá o mesmo resultado nas duas formas; a
-- que vê as runs abertas (task_performance) perde só as que ainda não estão no cubo.
CREATE OR REPLACE FUNCTION dag_semantic.fn_engine_durable_sql(p_sql TEXT)
RETURNS TEXT LANGUAGE plpgsql IMMUTABLE AS $$
BEGIN
    RETURN regexp_replace(p_sql, '\mdag_semantic\.vw_engine_task_runs\M(?!_)', 'dag_semantic.vw_engine_task_runs_closed', 'g');
END;
$$;

-- Recompila as consultas geradas para outro conjunto de versões, verificando o tipo de
-- cada coluna. Chamada no fim de todo deploy semântico (fn_engine_queries_after_deploy,
-- que antes marca em dia as não afetadas) e na instalação: uma definição que mude um
-- tipo declarado desfaz o deploy inteiro.
CREATE OR REPLACE FUNCTION dag_semantic.fn_compile_engine_queries()
RETURNS INT LANGUAGE plpgsql AS $$
DECLARE
    v_state TEXT := dag_semantic.fn_semantic_state();
    v_sql   TEXT;
    v_n     INT := 0;
    q       dag_semantic.engine_queries;
BEGIN
    FOR q IN SELECT * FROM dag_semantic.engine_queries e WHERE e.catalog_state IS DISTINCT FROM v_state ORDER BY e.name LOOP
        v_sql := dag_semantic.fn_engine_query_compile(q);
        PERFORM dag_semantic.fn_check_engine_query_types(q, v_sql);
        IF dag_semantic.fn_engine_durable_sql(v_sql) <> v_sql THEN   -- a forma da réplica UNLOGGED (#133)
            PERFORM dag_semantic.fn_check_engine_query_types(q, dag_semantic.fn_engine_durable_sql(v_sql));
        END IF;
        UPDATE dag_semantic.engine_queries e SET sql = v_sql, catalog_state = v_state, compiled_at = clock_timestamp()
        WHERE e.name = q.name;
        v_n := v_n + 1;
    END LOOP;
    RETURN v_n;
END;
$$;

-- Fim de todo deploy semântico (fn_deploy_semantic, engine/16; #128): só as consultas
-- afetadas pelas mudanças p_changes (fn_sem_affected) são recompiladas. As demais, que
-- estavam em dia com as versões ativas de antes do deploy (p_prev_state), geram o mesmo
-- SQL: só passam a valer para as versões de agora. Uma consulta que já estava
-- desatualizada (versões mudadas por fora do deploy) é recompilada. Devolve quantas.
CREATE OR REPLACE FUNCTION dag_semantic.fn_engine_queries_after_deploy(p_changes JSONB, p_prev_state TEXT)
RETURNS INT LANGUAGE plpgsql AS $$
DECLARE
    v_state TEXT  := dag_semantic.fn_semantic_state();
    v_cat   JSONB := dag_semantic.fn_sem_catalog();
BEGIN
    UPDATE dag_semantic.engine_queries q SET catalog_state = v_state
    WHERE q.catalog_state = p_prev_state AND q.sql IS NOT NULL
      AND NOT dag_semantic.fn_sem_affected(v_cat, dag_semantic.fn_sem_deps(v_cat, q.metrics, q.group_by,
              'dag_name IN (''{{dags}}'')' || COALESCE(' AND (' || q."where" || ')', '')), p_changes);
    RETURN dag_semantic.fn_compile_engine_queries();
END;
$$;

-- Instalação: as definições do motor que mudaram e as consultas (as consultas também
-- quando nada mudou, para um registro novo ou alterado)
SELECT dag_semantic.fn_install_engine_semantic();
SELECT dag_semantic.fn_compile_engine_queries();

-- SQL pronto da consulta p_name para os DAGs p_dags: o compilado (ou, se as versões
-- ativas mudaram sem deploy, gerado na hora), com os marcadores trocados por literais
CREATE OR REPLACE FUNCTION dag_semantic.fn_engine_metrics_sql(p_dags TEXT[], p_name TEXT, p_params JSONB DEFAULT '{}')
RETURNS TEXT LANGUAGE plpgsql STABLE AS $$
DECLARE
    v_q   dag_semantic.engine_queries;
    v_sql TEXT;
    p     RECORD;
BEGIN
    SELECT * INTO v_q FROM dag_semantic.engine_queries q WHERE q.name = p_name;
    IF NOT FOUND THEN
        RAISE EXCEPTION 'consulta do motor "%" não existe', p_name;
    END IF;
    v_sql := CASE WHEN v_q.catalog_state = dag_semantic.fn_semantic_state() THEN v_q.sql
                  ELSE dag_semantic.fn_engine_query_compile(v_q) END;
    IF NOT dag_engine.fn_live_state_readable() THEN   -- réplica com o estado UNLOGGED (#133)
        v_sql := dag_semantic.fn_engine_durable_sql(v_sql);
    END IF;
    v_sql := replace(v_sql, quote_literal('{{dags}}'), (SELECT string_agg(quote_literal(d), ', ') FROM unnest(p_dags) d));
    FOR p IN SELECT e.key, e.value FROM jsonb_each_text(p_params) e LOOP
        v_sql := replace(v_sql, quote_literal('{{' || p.key || '}}'), quote_nullable(p.value));
    END LOOP;
    RETURN v_sql;
END;
$$;

-- Executa a consulta p_name para o DAG (p_family: e os DAGs que ele dispara). As colunas,
-- que quem chama declara, são o group_by e depois as métricas, como em
-- conduit.metrics_rows. DAG inexistente: o erro de fn_dag_family.
CREATE OR REPLACE FUNCTION dag_semantic.fn_engine_metrics(p_dag TEXT, p_family BOOLEAN, p_name TEXT, p_params JSONB DEFAULT '{}')
RETURNS SETOF RECORD LANGUAGE plpgsql STABLE ROWS 20 AS $$
BEGIN
    RETURN QUERY EXECUTE dag_semantic.fn_engine_metrics_sql(
        ARRAY(SELECT f.dag_name FROM dag_engine.fn_dag_family(p_dag) f WHERE p_family OR f.depth = 0
              ORDER BY f.depth, f.dag_name),
        p_name, p_params);
END;
$$;

-- ------------------------------------------------------------------------------
-- Funções por DAG sobre as métricas (mesmas colunas, tipos, ordem e arredondamentos de
-- antes da #98)
-- ------------------------------------------------------------------------------
-- Desempenho por task e versão do próprio DAG, com os chunks de uma task somados na task
-- lógica (#55), todas as runs (as fechadas do cubo de execução e as em andamento de
-- task_instances, #126): wall (engine_task_wall_ms, engine_task_wall_median_ms) e
-- trabalho (engine_task_work_ms) das runs em que todos os pedaços terminaram em SUCCESS.
-- Numa réplica com o estado transitório UNLOGGED (#133), só as runs já carregadas no cubo
-- (a em andamento, ou terminada à espera da carga, fica de fora), com um NOTICE.
-- Mesmas colunas de antes; conduit.diagnose lista a seção em node.partial_sections.
CREATE OR REPLACE FUNCTION conduit.task_performance(dag_name TEXT)
RETURNS TABLE (dag_name TEXT, task_name TEXT, version TEXT, chunks INT, runs BIGINT,
               avg_wall_ms NUMERIC, median_wall_ms NUMERIC, avg_work_ms NUMERIC)
LANGUAGE sql STABLE AS $$
    SELECT dag_engine.fn_notice_cube_only('conduit.task_performance');
    SELECT m.dag_name, m.task_name, v.version_tag::TEXT, m.chunks, m.runs::BIGINT,
           round(m.wall, 1), round(m.wall_median, 1), round(m.work, 1)
    FROM dag_semantic.fn_engine_metrics(task_performance.dag_name, FALSE, 'task_performance')
         AS m(dag_name TEXT, task_name TEXT, version_id INT, chunks INT, runs NUMERIC, wall NUMERIC,
              wall_median NUMERIC, work NUMERIC)
    JOIN dag_engine.dag_versions v ON v.version_id = m.version_id
    ORDER BY m.task_name, v.version_id;
$$;

-- Impacto de cada versão sobre cada task lógica, contra a versão anterior, só runs
-- INCREMENTAL fechadas (cubo de execução, #126): sucesso (engine_execution_success_rate),
-- wall da task lógica (engine_task_wall_ms com is_open = FALSE, #62), p95
-- (engine_execution_p95_ms: o do chunk mais lento) e fila (engine_execution_queue_wait_ms:
-- média dos chunks).
CREATE OR REPLACE FUNCTION conduit.version_impact(dag_name TEXT)
RETURNS TABLE (dag_name TEXT, task_name TEXT, version TEXT, prev_version TEXT, deployed_at TIMESTAMP,
               chunk_count BIGINT, executions NUMERIC, success_rate NUMERIC, success_rate_delta NUMERIC,
               wall_ms NUMERIC, wall_ms_delta NUMERIC, p95_ms NUMERIC, p95_ms_delta NUMERIC,
               queue_wait_ms NUMERIC, queue_improvement_ms NUMERIC, signal TEXT)
LANGUAGE sql STABLE AS $$
    WITH logical AS (   -- task lógica × versão
        SELECT m.dag_name, m.task_name, m.version_id, m.chunks, m.n, round(m.success_rate, 2) AS success_rate
        FROM dag_semantic.fn_engine_metrics(version_impact.dag_name, TRUE, 'version_impact')
             AS m(dag_name TEXT, task_name TEXT, version_id INT, chunks NUMERIC, n NUMERIC, success_rate NUMERIC)
    ),
    physical AS (       -- chunk × versão: o p95 do mais lento e a média das filas
        SELECT m.dag_name, m.logical_task_name AS task_name, m.version_id,
               max(round(m.p95, 2)) AS p95_ms, round(avg(round(m.queue, 2)), 2) AS queue_ms
        FROM dag_semantic.fn_engine_metrics(version_impact.dag_name, TRUE, 'version_impact_chunks')
             AS m(dag_name TEXT, logical_task_name TEXT, version_id INT, task_name TEXT, p95 NUMERIC, queue NUMERIC)
        GROUP BY m.dag_name, m.logical_task_name, m.version_id
    ),
    wall AS (
        SELECT m.dag_name, m.logical_task_name AS task_name, m.version_id, round(m.wall, 2) AS wall_ms
        FROM dag_semantic.fn_engine_metrics(version_impact.dag_name, TRUE, 'version_impact_wall')
             AS m(dag_name TEXT, logical_task_name TEXT, version_id INT, wall NUMERIC)
    ),
    compared AS (
        SELECT l.dag_name, l.task_name, v.version_tag, v.deployed_at, l.chunks, l.n, l.success_rate,
               w.wall_ms, p.p95_ms, p.queue_ms,
               lag(l.success_rate) OVER x AS prev_success_rate, lag(w.wall_ms) OVER x AS prev_wall_ms,
               lag(p.p95_ms) OVER x AS prev_p95_ms, lag(p.queue_ms) OVER x AS prev_queue_ms,
               lag(v.version_tag) OVER x AS prev_version_tag
        FROM logical l
        JOIN dag_engine.dag_versions v ON v.version_id = l.version_id
        JOIN physical p ON p.dag_name = l.dag_name AND p.task_name = l.task_name AND p.version_id = l.version_id
        LEFT JOIN wall w ON w.dag_name = l.dag_name AND w.task_name = l.task_name AND w.version_id = l.version_id
        WINDOW x AS (PARTITION BY l.dag_name, l.task_name ORDER BY v.deployed_at)
    )
    SELECT c.dag_name, c.task_name, c.version_tag::TEXT, c.prev_version_tag::TEXT, c.deployed_at::TIMESTAMP,
           c.chunks::BIGINT, c.n, c.success_rate,
           round(c.success_rate - COALESCE(c.prev_success_rate, c.success_rate), 2),
           c.wall_ms, round(c.wall_ms - COALESCE(c.prev_wall_ms, c.wall_ms), 2),
           c.p95_ms, round(c.p95_ms - COALESCE(c.prev_p95_ms, c.p95_ms), 2),
           c.queue_ms, round(COALESCE(c.prev_queue_ms, c.queue_ms) - c.queue_ms, 2),
           CASE
               WHEN c.prev_wall_ms IS NULL                                                  THEN '🆕 Primeira Versão'
               WHEN c.success_rate < COALESCE(c.prev_success_rate, c.success_rate) - 5      THEN '🟠 Queda de Confiabilidade'
               WHEN c.wall_ms > COALESCE(c.prev_wall_ms, c.wall_ms) * 1.2                   THEN '🔴 Regressão de Performance'
               WHEN c.wall_ms < COALESCE(c.prev_wall_ms, c.wall_ms) * 0.8                   THEN '🟢 Melhoria Significativa'
               ELSE                                                                              '✅ Estável'
           END
    FROM compared c
    ORDER BY c.dag_name, c.task_name, c.deployed_at DESC;
$$;

-- Confiabilidade do DAG e dos que ele dispara, só runs INCREMENTAL terminadas (cubo de
-- run, #126) (engine_run_count, engine_run_ok_count, engine_run_success_rate):
--   por semana: as semanas desde 55 dias antes da última run_date (de qualquer DAG), com o
--     delta contra a média das 3 semanas anteriores;
--   por mês: × SLA e health score (dag_semantic.rpt_monthly_sla_delivery).
CREATE OR REPLACE FUNCTION conduit.reliability(dag_name TEXT)
RETURNS TABLE (dag_name TEXT, grain TEXT, period_start DATE, total_runs BIGINT, ok_runs BIGINT,
               success_rate NUMERIC, success_rate_delta NUMERIC, pct_tasks_within_sla NUMERIC,
               avg_health_score NUMERIC, signal TEXT)
LANGUAGE sql STABLE AS $$
    WITH weekly AS (
        SELECT m.dag_name, m.week_start, m.n, m.ok, round(m.success_rate, 2) AS success_rate
        FROM dag_semantic.fn_engine_metrics(reliability.dag_name, TRUE, 'reliability_weekly',
                 jsonb_build_object('since', (SELECT date_trunc('week', max(r.run_date) - INTERVAL '55 days')::DATE
                                              FROM dag_engine.dag_runs r)))
             AS m(dag_name TEXT, week_start DATE, n NUMERIC, ok NUMERIC, success_rate NUMERIC)
    ),
    trended AS (
        SELECT w.*, round(avg(w.success_rate) OVER (PARTITION BY w.dag_name ORDER BY w.week_start
                                                    ROWS BETWEEN 3 PRECEDING AND 1 PRECEDING), 2) AS prev
        FROM weekly w
    ),
    monthly AS (
        SELECT m.dag_name, m.month_start, m.n, m.ok, round(m.success_rate, 2) AS success_rate
        FROM dag_semantic.fn_engine_metrics(reliability.dag_name, TRUE, 'reliability_monthly')
             AS m(dag_name TEXT, month_start DATE, n NUMERIC, ok NUMERIC, success_rate NUMERIC)
    )
    SELECT * FROM (
        SELECT t.dag_name, 'week'::TEXT, t.week_start, t.n::BIGINT, t.ok::BIGINT, t.success_rate,
               round(t.success_rate - COALESCE(t.prev, t.success_rate), 2), NULL::NUMERIC, NULL::NUMERIC,
               CASE WHEN t.success_rate >= 99 THEN '🟢 Excelente'
                    WHEN t.success_rate >= 95 THEN '🟡 Aceitável'
                    WHEN t.success_rate >= 85 THEN '🟠 Atenção'
                    ELSE                           '🔴 Crítico' END
        FROM trended t
        UNION ALL
        SELECT mo.dag_name, 'month', mo.month_start, mo.n::BIGINT, mo.ok::BIGINT, mo.success_rate, NULL,
               s.pct_tasks_dentro_sla::NUMERIC, s.avg_health_score::NUMERIC,
               CASE WHEN mo.success_rate >= 99.5 AND COALESCE(s.pct_tasks_dentro_sla, 100) >= 95 THEN '✅ SLA Cumprido'
                    WHEN mo.success_rate >= 97   AND COALESCE(s.pct_tasks_dentro_sla, 100) >= 80 THEN '⚠️ SLA Parcial'
                    ELSE                                                                            '🔴 SLA Violado' END
        FROM monthly mo
        LEFT JOIN dag_semantic.rpt_monthly_sla_delivery s ON s.dag_name = mo.dag_name AND s.mes_referencia = mo.month_start
    ) x(dag_name, grain, period_start, total_runs, ok_runs, success_rate, success_rate_delta,
        pct_tasks_within_sla, avg_health_score, signal)
    ORDER BY x.dag_name, x.grain DESC, x.period_start DESC;
$$;

-- Métricas DORA do DAG e dos DAGs que ele dispara, uma linha por DAG, na janela
-- [from_ts, to_ts) (fn_dora_window), sobre os modelos engine_changes e engine_incidents
-- (metric_time = deployed_at e opened_at):
--   deployments / deploys_per_week: versões publicadas na janela (o primeiro deploy conta);
--   lead time (mediana e média): das versões publicadas na janela que já têm run bem-sucedida;
--   change_failure_rate: % das versões publicadas na janela, com alguma das N primeiras runs
--     terminada (changes_evaluated), em que alguma delas falhou (changes_failed);
--   incidentes abertos na janela; tempo de recuperação (mediana e média) dos já recuperados.
CREATE OR REPLACE FUNCTION conduit.dora(dag_name TEXT, from_ts TIMESTAMP DEFAULT NULL, to_ts TIMESTAMP DEFAULT NULL)
RETURNS TABLE (dag_name TEXT, from_ts TIMESTAMP, to_ts TIMESTAMP, deployments INT, deploys_per_week NUMERIC,
               lead_time_median_ms NUMERIC, lead_time_avg_ms NUMERIC,
               changes_evaluated INT, changes_failed INT, change_failure_rate NUMERIC, failure_window_runs INT,
               incidents INT, incidents_recovered INT, incidents_open INT,
               time_to_restore_median_ms NUMERIC, time_to_restore_avg_ms NUMERIC)
LANGUAGE sql STABLE AS $$
    -- LIMIT 1: a janela é uma linha só; sem ele o planejador estima 1000 × 1000 linhas
    -- (fam × w) e a consulta passa de jit_above_cost
    WITH w AS (SELECT x.from_ts AS f, x.to_ts AS t FROM dag_engine.fn_dora_window(dora.from_ts, dora.to_ts) x LIMIT 1),
    fam AS (SELECT f.dag_name, f.depth FROM dag_engine.fn_dag_family(dora.dag_name) f),
    m AS (
        SELECT m.* FROM dag_semantic.fn_engine_metrics(dora.dag_name, TRUE, 'dora',
                                                       (SELECT jsonb_build_object('from', w.f, 'to', w.t) FROM w))
             AS m(dag_name TEXT, deployments NUMERIC, lt_median NUMERIC, lt_avg NUMERIC, evaluated NUMERIC,
                  failed NUMERIC, failure_rate NUMERIC, incidents NUMERIC, recovered NUMERIC, open NUMERIC,
                  ttr_median NUMERIC, ttr_avg NUMERIC)
    )
    SELECT fam.dag_name::TEXT, w.f, w.t,
           COALESCE(m.deployments, 0)::INT,
           round(COALESCE(m.deployments, 0) * 7 * 86400 / EXTRACT(EPOCH FROM (w.t - w.f)), 2),
           round(m.lt_median), round(m.lt_avg),
           COALESCE(m.evaluated, 0)::INT, COALESCE(m.failed, 0)::INT,
           round(m.failure_rate, 2),
           dag_engine.fn_change_failure_runs(),
           COALESCE(m.incidents, 0)::INT, COALESCE(m.recovered, 0)::INT, COALESCE(m.open, 0)::INT,
           round(m.ttr_median), round(m.ttr_avg)
    FROM fam CROSS JOIN w
    LEFT JOIN m ON m.dag_name = fam.dag_name
    ORDER BY fam.depth, fam.dag_name;
$$;

-- Saúde por task física ativa do DAG e dos que ele dispara (#125; era a view
-- dag_medallion.gold_pipeline_health, que continua para os relatórios), das execuções
-- finais do cubo de execução: execuções (engine_executions), sucesso e retry
-- (engine_execution_success_rate, engine_execution_retry_rate), p50, p95 e desvio padrão
-- amostral da duração (engine_execution_duration_*_ms, todas as execuções finais). Os
-- arredondamentos (2 casas, antes do score), o score composto e o rótulo são os de antes:
--   score = (sucesso × 0,6 + (100 − retry) × 0,2 + estabilidade) × min(execuções / 10, 1)
--   estabilidade = 20 se o desvio ≤ p50/2 (ou NULL: uma execução só), senão
--                  20 / (1 + (desvio − p50/2) / p50)
CREATE OR REPLACE FUNCTION conduit.health(dag_name TEXT)
RETURNS TABLE (dag_name TEXT, task_name TEXT, total_runs BIGINT, success_rate NUMERIC, retry_rate NUMERIC,
               p50_ms NUMERIC, p95_ms NUMERIC, health_score NUMERIC, health_label TEXT)
LANGUAGE sql STABLE AS $$
    WITH m AS (
        SELECT m.dag_name, m.task_name, m.n::BIGINT AS total_runs, round(m.ok, 2) AS success_rate,
               round(m.retry, 2) AS retry_rate, round(m.p50, 2) AS p50_ms, round(m.p95, 2) AS p95_ms,
               round(m.sd, 2) AS stddev_ms
        FROM dag_semantic.fn_engine_metrics(health.dag_name, TRUE, 'health')
             AS m(dag_name TEXT, task_name TEXT, n NUMERIC, ok NUMERIC, retry NUMERIC, p50 NUMERIC, p95 NUMERIC, sd NUMERIC)
    ),
    scored AS (
        SELECT m.*,
               round(
                   ( (m.success_rate * 0.60)
                     + ((100 - m.retry_rate) * 0.20)
                     + CASE WHEN COALESCE(m.stddev_ms, 0) > (m.p50_ms * 0.5)
                            THEN (100 * 0.20 / (1 + (m.stddev_ms - (m.p50_ms * 0.5)) / NULLIF(m.p50_ms, 0)))
                            ELSE 20.00 END
                   ) * CASE WHEN m.total_runs < 10 THEN (m.total_runs::NUMERIC / 10) ELSE 1.0 END
               , 2) AS health_score
        FROM m
    )
    SELECT ft.dag_name, s.task_name, s.total_runs, s.success_rate, s.retry_rate, s.p50_ms, s.p95_ms, s.health_score,
           CASE WHEN s.total_runs < 10    THEN '🔵 CALIBRANDO'
                WHEN s.health_score >= 95 THEN '🟢 SAUDÁVEL'
                WHEN s.health_score >= 70 THEN '🟡 ATENÇÃO'
                ELSE                           '🔴 CRÍTICO' END
    FROM dag_engine.fn_dag_family_tasks(health.dag_name) ft
    JOIN scored s ON s.dag_name = ft.dag_name AND s.task_name = ft.task_name
    ORDER BY ft.dag_name, s.health_score, s.task_name;
$$;

COMMENT ON VIEW dag_semantic.vw_engine_task_runs IS
    'Run × task lógica (chunks somados): pedaços, todos em SUCCESS, wall e trabalho; do cubo de execução, ou de '
    'task_instances se a run ainda não está nele (is_open). Fonte do modelo engine_task_runs (#98, #126).';
COMMENT ON VIEW dag_semantic.vw_engine_task_runs_closed IS
    'Parte de vw_engine_task_runs que vem do cubo de execução (runs fechadas, is_open = FALSE); a única lida numa '
    'réplica com o estado transitório UNLOGGED (#133).';
COMMENT ON VIEW dag_semantic.vw_engine_task_executions IS
    'Execução final de cada task em cada run, do cubo de execução, com DAG e versão da run. Fonte do modelo engine_task_executions (#98, #126).';
COMMENT ON VIEW dag_semantic.vw_engine_task_run_execs IS
    'Run × task lógica das execuções finais (cubo de execução): wall, trabalho e todos em SUCCESS. Fonte do modelo engine_task_run_execs (#98).';
COMMENT ON FUNCTION conduit.task_performance(TEXT) IS
    'Por task e versão, chunks somados na task lógica: wall (primeiro início → último fim) e trabalho (soma das durações), '
    'das runs fechadas (cubo de execução) e das em andamento (task_instances). Métricas engine_task_* da camada semântica. '
    'Numa réplica com o estado transitório UNLOGGED, só as runs do cubo, com NOTICE (#133).';
COMMENT ON FUNCTION conduit.version_impact(TEXT) IS
    'Por task e versão, contra a anterior: sucesso, wall da task lógica, p95, fila e sinal de impacto (só runs INCREMENTAL '
    'fechadas). Métricas engine_execution_* e engine_task_wall_ms da camada semântica.';
COMMENT ON FUNCTION conduit.reliability(TEXT) IS
    'Confiabilidade por semana (contra as 3 anteriores) e por mês (× SLA), só runs INCREMENTAL terminadas (cubo de run). '
    'Métricas engine_run_* da camada semântica.';
COMMENT ON FUNCTION conduit.dora(TEXT, TIMESTAMP, TIMESTAMP) IS
    'Métricas DORA do DAG e dos DAGs que ele dispara (#93), uma linha por DAG na janela [from_ts, to_ts) (padrão: '
    'os últimos dag_engine.analytics_window_days dias): deploys e deploys por semana, lead time (mediana e média), '
    'taxa de falha por mudança (alguma das N primeiras runs da versão falhou; GUC dag_engine.change_failure_runs) '
    'e tempo de recuperação dos incidentes (mediana e média). Métricas engine_* da camada semântica.';
COMMENT ON FUNCTION conduit.health(TEXT) IS
    'Saúde por task ativa do DAG (e dos DAGs que ele dispara): execuções, taxa de sucesso e de retry, p50/p95 e '
    'health score (com o desvio padrão da duração) com rótulo, das execuções finais do cubo de execução. '
    'Métricas engine_execution_* da camada semântica (#125).';
COMMENT ON FUNCTION dag_semantic.fn_engine_semantic_spec() IS
    'Modelos e métricas engine_* da telemetria do motor (#98), na forma de conduit.deploy_semantic.';
COMMENT ON FUNCTION dag_semantic.fn_install_engine_semantic() IS
    'Carga do motor: publica as definições engine_* que mudaram (version_id negativo), desativa as que saíram do spec, '
    'os itens do usuário que deixam de compilar e refaz as materializações desatualizadas; só no nó de controle. '
    'Devolve quantas definições do motor publicou ou desativou (#98, #127).';
COMMENT ON FUNCTION dag_semantic.fn_retire_user_semantic(JSONB) IS
    'Carga do motor: desativa as métricas e consultas salvas do usuário que não compilam com as definições engine_* novas, '
    'com WARNING e alerta SEMANTIC_DEACTIVATED (#127).';
COMMENT ON FUNCTION dag_semantic.fn_refresh_engine_materializations() IS
    'Carga do motor: refaz as materializações de consultas salvas desatualizadas (na extensão, ficam para o próximo refresh) (#127).';
COMMENT ON FUNCTION dag_semantic.fn_check_engine_query_types(dag_semantic.engine_queries, TEXT) IS
    'Recusa o SQL de uma consulta de engine_queries cujas colunas não têm os tipos que a função por DAG declara (#127).';
COMMENT ON FUNCTION dag_semantic.fn_semantic_state() IS
    'Hash das versões ativas de modelos e métricas: muda a cada deploy semântico (marca o SQL de engine_queries).';
COMMENT ON FUNCTION dag_semantic.fn_engine_query_compile(dag_semantic.engine_queries) IS
    'SQL gerado pela camada semântica para uma consulta de engine_queries, com os marcadores {{dags}} e {{parâmetro}}.';
COMMENT ON FUNCTION dag_semantic.fn_compile_engine_queries() IS
    'Recompila as consultas de engine_queries geradas para outras versões ativas, verificando os tipos declarados; '
    'chamada no fim de todo deploy semântico.';
COMMENT ON FUNCTION dag_semantic.fn_engine_queries_after_deploy(JSONB, TEXT) IS
    'Fim do deploy semântico: recompila só as consultas de engine_queries afetadas pelas mudanças; as demais, em dia antes '
    'do deploy, passam a valer para as versões ativas de agora (#128).';
COMMENT ON FUNCTION dag_semantic.fn_engine_metrics_sql(TEXT[], TEXT, JSONB) IS
    'SQL pronto de uma consulta de engine_queries para os DAGs dados, com os parâmetros como literais; numa réplica '
    'com o estado transitório UNLOGGED, na forma durável (fn_engine_durable_sql).';
COMMENT ON FUNCTION dag_semantic.fn_engine_durable_sql(TEXT) IS
    'Forma de uma consulta do motor sem as fontes vivas (vw_engine_task_runs → vw_engine_task_runs_closed): a que uma '
    'réplica com o estado transitório UNLOGGED consegue planejar (#133).';
COMMENT ON FUNCTION dag_semantic.fn_engine_metrics(TEXT, BOOLEAN, TEXT, JSONB) IS
    'Executa uma consulta de engine_queries para o DAG (p_family: e os DAGs que ele dispara); colunas: group_by e métricas.';
