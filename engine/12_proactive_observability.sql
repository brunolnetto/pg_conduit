-- ==============================================================================
-- pg_conduit engine — 12_proactive_observability
-- ==============================================================================
-- v_queue_depth_timeline, v_throughput_metrics, alert_log,
-- fn_check_alerts (+ job pg_cron) e v_alert_log.
-- ==============================================================================

-- ==============================================================================
-- 10. BACKLOG: OBSERVABILIDADE PROATIVA (Queue Depth + Throughput + Alertas)
-- ==============================================================================
-- Três gaps que completam o ciclo de observabilidade passiva → ativa:
--   Gap 1 — Queue Depth Timeline: quantas tasks estavam PENDING/RUNNING em cada
--            instante de uma run? Identifica gargalos de paralelismo.
--   Gap 2 — Throughput Metrics: tasks/hora e runs/dia normalizados por janela
--            de tempo real — v_task_percentiles conta, mas não normaliza.
--   Gap 3 — Alertas Proativos: pg_cron + pg_notify dispara alertas quando
--            health_score < 70 ou SLA breach ocorre — a infraestrutura já
--            existia (extensões instaladas, canal dag_events ativo), faltava
--            o conector.
-- ==============================================================================

-- ============================================================
-- 10.1 GAP 1: Queue Depth Timeline
-- ============================================================
-- Reconstrói, evento a evento via state_transitions, quantas tasks estavam
-- PENDING (fila esperando slot) e RUNNING (consumindo paralelismo) em cada
-- instante de cada run. Cada linha representa um momento de mudança de estado.
--
-- Como ler: concurrent_running = 3 significa que naquele instante havia 3
-- workers ativos simultâneos. queued_pending = 5 significa 5 tasks prontas
-- para rodar mas sem deps bloqueando — puro gargalo de capacidade de workers.
-- Ação 3: reconstruída com snapshot de estado absoluto por transição, eliminando
-- o bug de acumulação de deltas que produzia pct_queued = 88% constante.
DROP VIEW IF EXISTS dag_engine.v_queue_depth_timeline CASCADE;
CREATE VIEW dag_engine.v_queue_depth_timeline AS
WITH snapshots AS (
    -- Para cada transição, reconstrói o estado atual de todas as tasks deste run
    -- no instante imediatamente após a mudança
    SELECT
        st.run_id,
        dr.run_date,
        st.task_name  AS trigger_task,
        st.transition_ts,
        -- "estava RUNNING em T" = iniciou antes/em T e terminou depois de T
        COUNT(*) FILTER (
            WHERE ti.start_ts IS NOT NULL
              AND ti.start_ts <= st.transition_ts
              AND (ti.end_ts IS NULL OR ti.end_ts > st.transition_ts)
        ) AS concurrent_running,
        -- "estava PENDING e elegível em T" = ainda não iniciou, sem deps ativas
        COUNT(*) FILTER (
            WHERE (ti.start_ts IS NULL OR ti.start_ts > st.transition_ts)
              AND (ti.retry_after_ts IS NULL OR ti.retry_after_ts <= st.transition_ts)
              -- dependências da topologia fixada na run (task_instances), não da versão ativa
              AND NOT EXISTS (
                  SELECT 1
                  FROM dag_engine.task_instances dep_ti
                  WHERE dep_ti.run_id = st.run_id
                    AND dep_ti.task_name = ANY(ti.dependencies)
                    AND (dep_ti.end_ts IS NULL OR dep_ti.end_ts > st.transition_ts)
              )
        ) AS queued_pending,
        -- total ainda não iniciado em T (inclui bloqueados por deps)
        COUNT(*) FILTER (
            WHERE ti.start_ts IS NULL OR ti.start_ts > st.transition_ts
        ) AS total_pending
    FROM dag_engine.state_transitions st
    JOIN dag_engine.dag_runs dr ON dr.run_id = st.run_id
    JOIN dag_engine.task_instances ti ON ti.run_id = st.run_id
    WHERE st.task_name IS NOT NULL
    GROUP BY st.run_id, dr.run_date, st.task_name, st.transition_ts
)
SELECT
    run_id,
    run_date,
    trigger_task,
    transition_ts,
    concurrent_running,
    queued_pending,
    total_pending,
    concurrent_running + queued_pending                             AS total_active,
    ROUND(
        100.0 * queued_pending
        / NULLIF(concurrent_running + queued_pending, 0)
    , 2)                                                           AS pct_queued,
    total_pending - queued_pending                                 AS blocked_by_deps
FROM snapshots
ORDER BY run_id, transition_ts;

-- ============================================================
-- 10.2 GAP 2: Throughput Metrics
-- ============================================================
-- Normaliza contagens por janela de tempo real de execução (wall time),
-- produzindo taxa de throughput comparável entre runs de tamanhos diferentes.
--
-- tasks_per_run_hour: tasks completadas por hora de pipeline wall time.
-- throughput_7d_avg: média móvel de 7 dias — tendência suave de capacidade.
-- throughput_dod_pct: variação percentual dia-a-dia — detecta degradação abrupta.
-- Grão: uma linha por run (dag_name, run_date). DAGs que rodam no mesmo dia não se
-- misturam, e média móvel e variação diária comparam runs do mesmo DAG.
-- dag_name entrou como 1ª coluna: CREATE OR REPLACE não reordena colunas.
DROP VIEW IF EXISTS dag_engine.v_throughput_metrics;
CREATE VIEW dag_engine.v_throughput_metrics AS
WITH per_run AS (
    SELECT
        r.dag_name,
        f.run_date,
        COUNT(*)                                                              AS tasks_total,
        COUNT(*) FILTER (WHERE f.final_status = 'SUCCESS')                   AS tasks_succeeded,
        COUNT(*) FILTER (WHERE f.final_status = 'FAILED')                    AS tasks_failed,
        COUNT(*) FILTER (WHERE f.final_status = 'UPSTREAM_FAILED')           AS tasks_upstream_failed,
        COUNT(*) FILTER (WHERE f.had_retry)                                   AS tasks_with_retry,
        -- CPU total consumido pelas tasks (soma de durações individuais)
        ROUND(SUM(f.duration_ms) / 60000.0, 4)                               AS total_task_cpu_min,
        -- Wall time real da run (do primeiro start ao último end)
        ROUND(EXTRACT(EPOCH FROM (MAX(f.end_ts) - MIN(f.start_ts))) / 60.0, 4) AS wall_min
    -- Sem filtro de timestamps: UPSTREAM_FAILED nunca começa, mas entra nas contagens.
    -- Somas/MIN/MAX de tempo ignoram NULL.
    FROM dag_medallion.fato_task_exec f
    JOIN dag_engine.dag_runs r ON r.run_id = f.run_id
    WHERE f.is_final_attempt
    GROUP BY r.dag_name, f.run_date
)
SELECT
    dag_name,
    run_date,
    tasks_total,
    tasks_succeeded,
    tasks_failed,
    tasks_upstream_failed,
    tasks_with_retry,
    ROUND(100.0 * tasks_succeeded / NULLIF(tasks_total, 0), 2)                AS success_rate_pct,
    total_task_cpu_min,
    wall_min,
    -- Paralelismo médio efetivo: CPU / wall — quanto do tempo paralelo foi aproveitado
    ROUND(total_task_cpu_min / NULLIF(wall_min, 0), 2)                        AS avg_parallelism,
    -- Throughput normalizado: tasks concluídas por hora de wall time
    ROUND(tasks_succeeded / NULLIF(wall_min / 60.0, 0), 2)                    AS tasks_per_run_hour,
    -- Tendência de throughput: média móvel 7 dias
    ROUND(AVG(tasks_succeeded / NULLIF(wall_min / 60.0, 0))
          OVER (PARTITION BY dag_name ORDER BY run_date::TIMESTAMP
                RANGE BETWEEN INTERVAL '6 days' PRECEDING AND CURRENT ROW), 2)       AS throughput_7d_avg,
    -- Variação diária de throughput (detecta regressões de capacidade)
    ROUND(
        (  (tasks_succeeded / NULLIF(wall_min / 60.0, 0))
         / NULLIF(LAG(tasks_succeeded / NULLIF(wall_min / 60.0, 0))
                  OVER (PARTITION BY dag_name ORDER BY run_date), 0) - 1
        ) * 100
    , 2)                                                                       AS throughput_dod_pct
FROM per_run
ORDER BY run_date DESC, dag_name;

-- ============================================================
-- 10.3 GAP 3: Alertas Proativos (pg_cron + pg_notify)
-- ============================================================
-- A infraestrutura já existia (pg_cron carregado, pg_notify no motor de
-- estado, saúde por task e gold_sla_breach no Medallion) — faltava
-- o elo de conexão entre observabilidade passiva e disparo ativo.
--
-- Canal pg_notify: 'dag_alerts' (separado de 'dag_events' que é infra)
-- Formato do payload: JSON com alert_type, task, métrica, ts
-- Clientes externos (Python, Node, etc.) fazem LISTEN 'dag_alerts' para
-- receber as notificações em tempo real sem polling.

-- Tabela de log de alertas: histórico auditável e deduplicação por cooldown
CREATE TABLE IF NOT EXISTS dag_engine.alert_log (
    alert_id   SERIAL PRIMARY KEY,
    alert_type VARCHAR(50) NOT NULL,   -- 'HEALTH_DEGRADED' | 'SLA_BREACH'
    task_name  VARCHAR(100),
    run_date   DATE,
    payload    JSONB NOT NULL,
    fired_at   TIMESTAMP DEFAULT clock_timestamp()
);

-- DAG da task do alerta (#28: task_name só é único dentro do DAG). Alertas antigos
-- recebem o DAG da task viva de mesmo nome (os nomes eram únicos no motor).
ALTER TABLE dag_engine.alert_log ADD COLUMN IF NOT EXISTS dag_name VARCHAR(100);
UPDATE dag_engine.alert_log a SET dag_name = t.dag_name
FROM (SELECT task_name, min(dag_name) AS dag_name FROM dag_engine.tasks
      GROUP BY task_name HAVING count(DISTINCT dag_name) = 1) t
WHERE a.dag_name IS NULL AND a.task_name = t.task_name;

-- Índice para consulta de cooldown: não re-disparar o mesmo alerta dentro de 1h
DROP INDEX IF EXISTS dag_engine.idx_alert_log_dedup;
CREATE INDEX IF NOT EXISTS idx_alert_log_dedup_dag
ON dag_engine.alert_log (alert_type, dag_name, task_name, fired_at);

-- fn_check_alerts: verifica condições de alerta e dispara pg_notify + log
-- Retorna o número de novos alertas disparados nesta invocação.
-- Deduplicação: ignora combinação (tipo, task) que já foi alertada na última hora.
CREATE OR REPLACE FUNCTION dag_engine.fn_check_alerts(
    p_health_threshold  NUMERIC DEFAULT 70,   -- dispara se health_score < threshold
    p_cooldown_minutes  INT     DEFAULT 60    -- não re-dispara o mesmo alerta neste intervalo
) RETURNS INT LANGUAGE plpgsql AS $$
DECLARE
    v_rec     RECORD;
    v_payload JSONB;
    v_count   INT := 0;
    v_cutoff  TIMESTAMP := clock_timestamp() - (p_cooldown_minutes * INTERVAL '1 minute');
BEGIN
    -- Uma verificação por vez: a deduplicação (NOT EXISTS no alert_log) só é segura se
    -- duas chamadas concorrentes (job pg_cron + chamada manual) não checarem antes de a
    -- outra gravar. Em READ COMMITTED, cada consulta depois do lock vê o que a anterior gravou.
    PERFORM pg_advisory_xact_lock(hashtext('dag_engine.fn_check_alerts'));

    -- Multi-primário (#102): o job dag_alert_check roda em todos os nós, mas só avalia
    -- no nó de controle (sem nó de controle definido, em qualquer um)
    IF NOT dag_engine.fn_is_control_node() THEN
        RETURN 0;
    END IF;

    -- --------------------------------------------------------
    -- CONDIÇÃO 1: Health Score abaixo do threshold
    -- --------------------------------------------------------
    -- Saúde por task de todos os DAGs com execução no cubo (fn_engine_health, #142; a view
    -- antiga vinha na ordem da camada topológica, agora por DAG e task)
    FOR v_rec IN
        SELECT h.dag_name, h.task_name, h.health_score, h.health_label, h.total_runs, h.success_rate, h.retry_rate
        FROM dag_semantic.fn_engine_health(
                 ARRAY(SELECT DISTINCT c.dag_name::TEXT FROM dag_medallion.gold_execution_cube c)) h
        WHERE h.health_score < p_health_threshold
          AND h.health_label != '🔵 CALIBRANDO'  -- NOVO: ignora tasks ainda sem histórico suficiente
        ORDER BY h.dag_name, h.task_name
    LOOP
        -- Deduplicação: só dispara se não houve alerta do mesmo tipo para esta task recentemente
        CONTINUE WHEN EXISTS (
            SELECT 1 FROM dag_engine.alert_log
            WHERE alert_type = 'HEALTH_DEGRADED'
              AND dag_name   IS NOT DISTINCT FROM v_rec.dag_name
              AND task_name  = v_rec.task_name
              AND fired_at   > v_cutoff
        );

        v_payload := jsonb_build_object(
            'alert_type',   'HEALTH_DEGRADED',
            'dag',          v_rec.dag_name,
            'task',         v_rec.task_name,
            'health_score', v_rec.health_score,
            'label',        v_rec.health_label,
            'success_rate', v_rec.success_rate,
            'retry_rate',   v_rec.retry_rate,
            'total_runs',   v_rec.total_runs,
            'ts',           clock_timestamp()
        );

        PERFORM pg_notify('dag_alerts', v_payload::TEXT);

        INSERT INTO dag_engine.alert_log (alert_type, dag_name, task_name, payload)
        VALUES ('HEALTH_DEGRADED', v_rec.dag_name, v_rec.task_name, v_payload);

        v_count := v_count + 1;
    END LOOP;

    -- --------------------------------------------------------
    -- CONDIÇÃO 2: SLA Breach nas últimas 24h
    -- --------------------------------------------------------
    FOR v_rec IN
        SELECT run_date, dag_name, task_name, sla_status, actual_ms, sla_target_ms, breach_pct
        FROM dag_medallion.gold_sla_breach
        WHERE run_date >= CURRENT_DATE - 1
          AND sla_status NOT LIKE '%DENTRO%'   -- qualquer nível de breach
        ORDER BY breach_pct DESC
    LOOP
        CONTINUE WHEN EXISTS (
            SELECT 1 FROM dag_engine.alert_log
            WHERE alert_type = 'SLA_BREACH'
              AND dag_name   IS NOT DISTINCT FROM v_rec.dag_name
              AND task_name  = v_rec.task_name
              AND run_date   = v_rec.run_date   -- um alerta por (run, task), não por hora
        );

        v_payload := jsonb_build_object(
            'alert_type', 'SLA_BREACH',
            'run_date',   v_rec.run_date,
            'dag',        v_rec.dag_name,
            'task',       v_rec.task_name,
            'status',     v_rec.sla_status,
            'actual_ms',  v_rec.actual_ms,
            'sla_target_ms', v_rec.sla_target_ms,
            'breach_pct', v_rec.breach_pct,
            'ts',         clock_timestamp()
        );

        PERFORM pg_notify('dag_alerts', v_payload::TEXT);

        INSERT INTO dag_engine.alert_log (alert_type, dag_name, task_name, run_date, payload)
        VALUES ('SLA_BREACH', v_rec.dag_name, v_rec.task_name, v_rec.run_date, v_payload);

        v_count := v_count + 1;
    END LOOP;

    -- ──────────────────────────────────────────────────────────────────────────────
    -- CONDIÇÃO 3: Degradação contínua por N dias (não detectável por cooldown)
    -- ──────────────────────────────────────────────────────────────────────────────
    FOR v_rec IN
        SELECT s.task_name, s.version_id, s.streak_days, s.streak_start, v.dag_name
        FROM dag_medallion.gold_degradation_streaks s
        JOIN dag_engine.dag_versions v ON v.version_id = s.version_id
        WHERE health_state = 'DEGRADADO'
          AND is_current   = TRUE
          AND streak_days  >= 3
          -- Correlaciona version_id com a versão mais recente do DAG que rodou esta task
          AND s.version_id = (
              SELECT dr.version_id
              FROM dag_engine.dag_runs dr
              JOIN dag_engine.task_instances ti ON ti.run_id = dr.run_id
              WHERE dr.dag_name   = v.dag_name
                AND ti.task_name  = s.task_name
                AND dr.version_id IS NOT NULL
              ORDER BY dr.run_date DESC
              LIMIT 1
          )
    LOOP
        CONTINUE WHEN EXISTS (
            SELECT 1 FROM dag_engine.alert_log
            WHERE alert_type = 'DEGRADATION_STREAK'
              AND dag_name   IS NOT DISTINCT FROM v_rec.dag_name
              AND task_name  = v_rec.task_name
              AND fired_at   > v_cutoff
        );

        v_payload := jsonb_build_object(
            'alert_type',   'DEGRADATION_STREAK',
            'dag',          v_rec.dag_name,
            'task',         v_rec.task_name,
            'version_id',   v_rec.version_id,
            'streak_days',  v_rec.streak_days,
            'streak_start', v_rec.streak_start,
            'ts',           clock_timestamp()
        );

        PERFORM pg_notify('dag_alerts', v_payload::TEXT);

        INSERT INTO dag_engine.alert_log (alert_type, dag_name, task_name, payload)
        VALUES ('DEGRADATION_STREAK', v_rec.dag_name, v_rec.task_name, v_payload);

        v_count := v_count + 1;
    END LOOP;


    RETURN v_count;
END;
$$;

-- Agendamento via pg_cron: verifica alertas a cada 5 minutos
-- (Requer pg_cron no shared_preload_libraries — habilitado se disponível na seção 1)
DO $$
BEGIN
    IF EXISTS (SELECT 1 FROM pg_catalog.pg_extension WHERE extname = 'pg_cron') THEN
        -- Idempotente: remove job anterior se existir, depois re-registra
        BEGIN PERFORM cron.unschedule('dag_alert_check'); EXCEPTION WHEN OTHERS THEN NULL; END;
        PERFORM cron.schedule('dag_alert_check', '*/5 * * * *', 'SELECT dag_engine.fn_check_alerts()');
        RAISE NOTICE '✅ pg_cron job "dag_alert_check" registrado (a cada 5 min).';
    ELSE
        RAISE NOTICE '⚠️  pg_cron não disponível — job "dag_alert_check" não agendado. Chame SELECT dag_engine.fn_check_alerts() manualmente.';
    END IF;
END $$;

-- View de inspeção do log de alertas — últimos alertas disparados
CREATE OR REPLACE VIEW dag_engine.v_alert_log AS
SELECT
    alert_id,
    alert_type,
    task_name,
    run_date,
    payload->>'label'       AS health_label,
    (payload->>'health_score')::NUMERIC AS health_score,
    (payload->>'breach_pct')::NUMERIC   AS breach_pct,
    payload->>'status'      AS sla_status,
    fired_at,
    -- Agrupamento temporal para contagem de frequência (alertas/hora)
    date_trunc('hour', fired_at) AS fired_hour,
    dag_name
FROM dag_engine.alert_log
ORDER BY fired_at DESC;
