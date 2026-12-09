-- ==============================================================================
-- pg_conduit engine — 09_catchup
-- ==============================================================================
-- proc_catchup: backfill de um intervalo, com replay opcional de versão histórica.
-- ==============================================================================

-- 8.6 proc_catchup: backfill com p_version opcional para replay fiel de topologia histórica
-- NULL = versão ativa; INT = cada run do intervalo executa o spec dessa versão e fica
-- carimbada com ela. A tabela viva dag_engine.tasks não é tocada: um catchup interrompido
-- não deixa a topologia histórica ativa, e runs concorrentes usam a versão ativa.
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
    v_date    DATE := p_from;
    v_status  VARCHAR(20);
    v_falhas  TEXT[] := '{}';
    v_parou   TEXT;
    v_outro   TEXT;
BEGIN
    PERFORM dag_engine.fn_assert_not_in_transaction('proc_catchup');

    IF p_from IS NULL OR p_to IS NULL OR p_from > p_to THEN
        RAISE EXCEPTION 'Intervalo de catchup inválido: % → %.', p_from, p_to
            USING HINT = 'p_from deve ser <= p_to (ambos inclusivos).';
    END IF;
    IF NOT EXISTS (SELECT 1 FROM dag_engine.dag_versions WHERE dag_name = p_dag_name AND is_active) THEN
        RAISE EXCEPTION 'DAG "%" não encontrado: nenhuma task deployada com esse nome.', p_dag_name;
    END IF;

    IF p_version IS NOT NULL THEN
        IF NOT EXISTS (SELECT 1 FROM dag_engine.dag_versions
                       WHERE version_id = p_version AND dag_name = p_dag_name) THEN
            RAISE EXCEPTION 'Versão % não encontrada para o DAG "%" em dag_versions.', p_version, p_dag_name;
        END IF;
        RAISE NOTICE '📌 Catchup histórico de "%" fixado na versão %', p_dag_name, p_version;
    END IF;

    WHILE v_date <= p_to LOOP
        v_status := NULL;
        SELECT status INTO v_status FROM dag_engine.dag_runs
        WHERE dag_name = p_dag_name AND run_date = v_date;

        IF v_status = 'SUCCESS' THEN
            IF p_verbose THEN RAISE NOTICE '⏭️ Pulando % — já processado com sucesso.', v_date; END IF;
        ELSIF v_status = 'RUNNING' THEN
            v_parou := format('run de %s está RUNNING (fantasma); resolva com proc_clear_run', v_date);
            EXIT;
        ELSE
            -- Data reivindicada por outro nó (multi-primário, #103): é dele; não é limpa
            -- nem refeita aqui, e conta como falha do intervalo
            v_outro := dag_engine.fn_claim_conflict(p_dag_name, v_date);
            IF v_outro IS NOT NULL THEN
                v_falhas := v_falhas || format('%s (%s)', v_date, v_outro);
            ELSE
                IF v_status IS NOT NULL THEN CALL dag_engine.proc_clear_run(p_dag_name, v_date, p_verbose); END IF;
                IF p_verbose THEN RAISE NOTICE '📅 Catch-up: rodando % (Regime BACKFILL)', v_date; END IF;
                COMMIT;
                PERFORM set_config('conduit.trigger_source', 'catchup', true);   -- origem da run (#91)
                CALL dag_engine.proc_run_dag(p_dag_name, v_date, p_verbose, 'BACKFILL', FALSE, p_version);

                SELECT status INTO v_status FROM dag_engine.dag_runs
                WHERE dag_name = p_dag_name AND run_date = v_date;
                IF v_status <> 'SUCCESS' THEN
                    v_falhas := v_falhas || format('%s (%s)', v_date, v_status);
                END IF;
            END IF;
        END IF;

        v_date := v_date + 1;
        COMMIT;
    END LOOP;

    -- Runs BACKFILL não refazem a telemetria global a cada dia: uma vez, aqui, cobre
    -- também as runs filhas disparadas via conduit.trigger_dag (que herdam BACKFILL).
    CALL dag_medallion.proc_refresh_global_telemetry();
    COMMIT;

    -- Falhas são agregadas (o intervalo inteiro é processado) e reportadas como ERROR
    IF v_parou IS NOT NULL OR cardinality(v_falhas) > 0 THEN
        RAISE EXCEPTION 'Catchup de "%" (% → %) não concluiu: %',
            p_dag_name, p_from, p_to,
            concat_ws('; ',
                CASE WHEN cardinality(v_falhas) > 0
                     THEN cardinality(v_falhas) || ' dia(s) com falha: ' || array_to_string(v_falhas, ', ') END,
                v_parou)
            USING HINT = 'Corrija a causa e rode o catchup de novo: dias com SUCCESS são pulados.';
    END IF;
END;
$$;
