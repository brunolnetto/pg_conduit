-- ==============================================================================
-- pgflow engine — 09_catchup
-- ==============================================================================
-- proc_catchup: backfill de um intervalo, com replay opcional de versão histórica.
-- ==============================================================================

-- 8.6 proc_catchup: extende com p_version opcional para replay fiel de topologia histórica
-- NULL = current HEAD (comportamento original); INT = congela motor na versão antiga e restaura no fim
DROP PROCEDURE IF EXISTS dag_engine.proc_catchup(DATE, DATE);
DROP PROCEDURE IF EXISTS dag_engine.proc_catchup(DATE, DATE, BOOLEAN);
-- Remove a versão 4.1 (TEXT, DATE, DATE) para evitar ambiguidade com a versão estendida abaixo
DROP PROCEDURE IF EXISTS dag_engine.proc_catchup(TEXT, DATE, DATE, BOOLEAN);
CREATE OR REPLACE PROCEDURE dag_engine.proc_catchup(
    p_dag_name TEXT,
    p_from     DATE,
    p_to       DATE,
    p_verbose  BOOLEAN DEFAULT TRUE,
    p_version  INT     DEFAULT NULL
)
LANGUAGE plpgsql AS $$
DECLARE
    v_date   DATE := p_from;
    v_spec   JSONB;
    v_status VARCHAR(20);
BEGIN
    IF p_version IS NOT NULL THEN
        SELECT spec INTO v_spec FROM dag_engine.dag_versions
        WHERE version_id = p_version AND dag_name = p_dag_name;
        IF NOT FOUND THEN
            RAISE EXCEPTION 'Versão % não encontrada para o DAG "%" em dag_versions.', p_version, p_dag_name;
        END IF;
        RAISE NOTICE '📌 Catchup histórico de "%" fixado na versão %', p_dag_name, p_version;
        CALL dag_engine.proc_load_dag_spec(v_spec);
    END IF;

    WHILE v_date <= p_to LOOP
        v_status := NULL;
        SELECT status INTO v_status FROM dag_engine.dag_runs
        WHERE dag_name = p_dag_name AND run_date = v_date;

        IF v_status = 'SUCCESS' THEN
            IF p_verbose THEN RAISE NOTICE '⏭️ Pulando % — já processado com sucesso.', v_date; END IF;
        ELSIF v_status = 'RUNNING' THEN
            RAISE WARNING '⚠️ Run de % está RUNNING (fantasma). Catchup interrompido — resolva manualmente.', v_date;
            EXIT;
        ELSE
            IF v_status IS NOT NULL THEN CALL dag_engine.proc_clear_run(p_dag_name, v_date, p_verbose); END IF;
            IF p_verbose THEN RAISE NOTICE '📅 Catch-up: rodando % (Regime BACKFILL)', v_date; END IF;
            COMMIT;
            CALL dag_engine.proc_run_dag(p_dag_name, v_date, p_verbose, 'BACKFILL');
        END IF;

        v_date := v_date + 1;
        COMMIT;
    END LOOP;

    IF p_version IS NOT NULL THEN
        SELECT spec INTO v_spec FROM dag_engine.dag_versions
        WHERE dag_name = p_dag_name AND is_active = TRUE;
        IF FOUND THEN
            CALL dag_engine.proc_load_dag_spec(v_spec);
            RAISE NOTICE '🔄 Versão ativa de "%" restaurada após catchup histórico.', p_dag_name;
        END IF;
    END IF;
END;
$$;
