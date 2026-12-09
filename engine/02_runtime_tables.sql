-- ==============================================================================
-- pg_conduit engine — 02_runtime_tables
-- ==============================================================================
-- dag_runs, task_instances, state_transitions (+ triggers de auditoria),
-- dag_versions e o carimbo de versão em dag_runs.
-- ==============================================================================

-- 3. TABELAS DE METADADOS E TELEMETRIA DE EXECUÇÃO
CREATE TABLE IF NOT EXISTS dag_engine.dag_runs (
    run_id   SERIAL PRIMARY KEY,
    dag_name VARCHAR(100),           -- nome do DAG que gerou esta run
    run_date DATE NOT NULL,
    status   VARCHAR(20) DEFAULT 'RUNNING',
    run_type VARCHAR(20) DEFAULT 'INCREMENTAL', -- NOVO: Diferencia BACKFILL de rotina diária
    start_ts TIMESTAMP DEFAULT clock_timestamp(),
    end_ts   TIMESTAMP,
    UNIQUE(dag_name, run_date)        -- permite múltiplos DAGs rodarem na mesma data
);
-- Migração: garante dag_name e atualiza constraint UNIQUE em tabelas pré-existentes
ALTER TABLE dag_engine.dag_runs ADD COLUMN IF NOT EXISTS dag_name VARCHAR(100);
-- DAG de DAGs: run do orquestrador que disparou esta run (conduit.trigger_dag)
ALTER TABLE dag_engine.dag_runs ADD COLUMN IF NOT EXISTS parent_run_id INT;
-- Identidade de quem executa (#73): nó, timeline, endereço e pid do coordenador que
-- criou (ou retomou) a run. Distingue uma run viva de uma que ficou de um primário
-- anterior (dag_engine.fn_orphaned_runs).
ALTER TABLE dag_engine.dag_runs
    ADD COLUMN IF NOT EXISTS coordinator_system_identifier BIGINT,
    ADD COLUMN IF NOT EXISTS coordinator_timeline          INT,
    ADD COLUMN IF NOT EXISTS coordinator_addr              INET,
    ADD COLUMN IF NOT EXISTS coordinator_pid               INT;
-- Origem da run (#91): quem a criou. Gravada por proc_run_dag a partir do GUC de sessão
-- conduit.trigger_source (dag_engine.fn_trigger_source): manual (conduit.run), cron (job
-- do pg_cron), catchup (conduit.catchup), orchestrator (conduit.trigger_dag, local ou
-- remoto) e recovery (run órfã retomada: conduit.recover_runs, ou conduit.run no dia).
-- Runs anteriores a esta coluna ficam NULL: a origem delas não foi registrada.
ALTER TABLE dag_engine.dag_runs ADD COLUMN IF NOT EXISTS trigger_source VARCHAR(20);
DO $$ BEGIN
    ALTER TABLE dag_engine.dag_runs ADD CONSTRAINT dag_runs_trigger_source_check
        CHECK (trigger_source IN ('manual', 'cron', 'catchup', 'orchestrator', 'recovery'));
EXCEPTION WHEN duplicate_object THEN NULL; END $$;
DO $$ BEGIN
    ALTER TABLE dag_engine.dag_runs DROP CONSTRAINT IF EXISTS dag_runs_run_date_key;
EXCEPTION WHEN OTHERS THEN NULL; END $$;
DO $$ BEGIN
    ALTER TABLE dag_engine.dag_runs
        ADD CONSTRAINT dag_runs_dag_name_run_date_key UNIQUE(dag_name, run_date);
EXCEPTION WHEN duplicate_table THEN NULL; END $$;

-- Lease de coordenador (#75): a run pertence a um coordenador (nó, timeline e pid da
-- sessão que executa proc_run_dag) até expires_at. O loop do coordenador renova o
-- prazo e só avança a run enquanto o lease for dele; quem perde o lease, ou vê a
-- timeline do nó mudar (promoção), aborta. LOGGED de propósito: replicada, ela chega
-- ao primário novo num failover e mostra quem coordenava cada run.
CREATE TABLE IF NOT EXISTS dag_engine.coordinator_lease (
    run_id            INT PRIMARY KEY REFERENCES dag_engine.dag_runs(run_id) ON DELETE CASCADE,
    system_identifier BIGINT,     -- pg_control_system(): identifica o cluster (nó físico)
    timeline          INT,        -- timeline do nó quando o lease foi adquirido
    pid               INT NOT NULL,
    acquired_at       TIMESTAMP NOT NULL DEFAULT clock_timestamp(),
    renewed_at        TIMESTAMP NOT NULL DEFAULT clock_timestamp(),
    expires_at        TIMESTAMP NOT NULL
);

-- Reivindicação de run por chave natural (#103, multi-primário #76): a data de um DAG
-- é do nó que a reivindicou. proc_run_dag grava a reivindicação antes de criar a run:
-- entre primários, o lock e o lease não se cruzam e os run_id intercalados (#101) não
-- colidem, então é ela que impede duas runs do mesmo (DAG, data). LOGGED de propósito:
-- replicada. Sem FK para dag_runs: a reivindicação vem antes da run (e a run de outro
-- nó chega depois dela).
-- Cada nó grava a sua linha, (DAG, data, nó), e a dona da data é a de menor
-- (claimed_at, system_identifier) (fn_claim_owner, #104): duas reivindicações
-- simultâneas não conflitam na replicação, e todo nó chega ao mesmo vencedor sem
-- depender da resolução de conflitos (o Spock 5 só tem last_update_wins, que daria a
-- data à reivindicação mais nova; a replicação nativa para no conflito).
CREATE TABLE IF NOT EXISTS dag_engine.run_claims (
    dag_name          TEXT      NOT NULL,
    run_date          DATE      NOT NULL,
    system_identifier BIGINT    NOT NULL DEFAULT 0,   -- nó (fn_claim_node); 0 sem acesso ao pg_control
    claimed_at        TIMESTAMP NOT NULL DEFAULT clock_timestamp(),
    PRIMARY KEY (dag_name, run_date, system_identifier)
);
-- Migração (#104): a chave era (dag_name, run_date), uma linha por data, e o nó
-- desconhecido era NULL
DO $$
BEGIN
    IF (SELECT array_length(k.conkey, 1) FROM pg_constraint k
        WHERE k.conrelid = 'dag_engine.run_claims'::REGCLASS AND k.contype = 'p') = 2 THEN
        UPDATE dag_engine.run_claims SET system_identifier = 0 WHERE system_identifier IS NULL;
        ALTER TABLE dag_engine.run_claims
            ALTER COLUMN system_identifier SET DEFAULT 0,
            ALTER COLUMN system_identifier SET NOT NULL,
            DROP CONSTRAINT run_claims_pkey,
            ADD CONSTRAINT run_claims_pkey PRIMARY KEY (dag_name, run_date, system_identifier);
    END IF;
END $$;

CREATE TABLE IF NOT EXISTS dag_engine.task_instances (
    instance_id SERIAL PRIMARY KEY,
    run_id INT REFERENCES dag_engine.dag_runs(run_id),
    task_name VARCHAR(100),  -- sem FK: task_name só é único dentro do DAG (#28)
    status VARCHAR(20) DEFAULT 'PENDING' CHECK (status IN ('PENDING', 'RUNNING', 'SUCCESS', 'FAILED', 'UPSTREAM_FAILED', 'SKIPPED')),
    attempt INT DEFAULT 1,
    start_ts TIMESTAMP,
    end_ts TIMESTAMP,
    retry_after_ts TIMESTAMP,
    duration_ms NUMERIC,
    rows_processed BIGINT DEFAULT NULL,       -- NOVO: Telemetria de volume (row-level)
    error_text TEXT,
    UNIQUE(run_id, task_name)
);

CREATE INDEX IF NOT EXISTS idx_task_instances_run_status 
ON dag_engine.task_instances (run_id, status);

-- Topologia da run, fixada quando ela começa: vem do spec da versão carimbada na run
-- (dag_runs.version_id, via fn_spec_task_rows), não da tabela viva dag_engine.tasks.
-- O despacho, os retries e a propagação de UPSTREAM_FAILED leem estas colunas, então
-- um deploy (ou um catchup com versão fixada) não muda uma run em andamento.
ALTER TABLE dag_engine.task_instances
    ADD COLUMN IF NOT EXISTS call_fn             TEXT,
    ADD COLUMN IF NOT EXISTS call_args           JSONB,
    ADD COLUMN IF NOT EXISTS dependencies        VARCHAR(100)[],
    ADD COLUMN IF NOT EXISTS chunk_config        JSONB,
    ADD COLUMN IF NOT EXISTS max_retries         INT,
    ADD COLUMN IF NOT EXISTS retry_delay_seconds INT,
    ADD COLUMN IF NOT EXISTS task_order          INT,
    ADD COLUMN IF NOT EXISTS executor            TEXT;   -- executor remoto (#77)

-- ==============================================================================
-- NOVO: STATE MACHINE TRACKING (AUDIT TRAIL LOGGING)
-- ==============================================================================
-- Uma máquina de estados real precisa de histórico de transições para MLOps e Observabilidade.
CREATE TABLE IF NOT EXISTS dag_engine.state_transitions (
    transition_id SERIAL PRIMARY KEY,
    run_id INT REFERENCES dag_engine.dag_runs(run_id),
    task_name VARCHAR(100), -- NULL if indicating a DAG-level transition
    old_state VARCHAR(20),
    new_state VARCHAR(20),
    transition_ts TIMESTAMP DEFAULT clock_timestamp()
);
-- Tentativas (#67): a tentativa a que a transição se refere e, na saída de RUNNING para
-- PENDING (retry) ou FAILED, o erro daquela tentativa. Antes o erro de uma tentativa
-- intermediária se perdia: a seguinte sobrescrevia task_instances.error_text.
ALTER TABLE dag_engine.state_transitions
    ADD COLUMN IF NOT EXISTS attempt    INT,
    ADD COLUMN IF NOT EXISTS error_text TEXT;
CREATE INDEX IF NOT EXISTS idx_state_transitions_run_task
    ON dag_engine.state_transitions (run_id, task_name, transition_ts);

-- Trigger Function para registrar qualquer mudança de STATE das tarefas
CREATE OR REPLACE FUNCTION dag_engine.log_task_state_transition()
RETURNS TRIGGER AS $$
BEGIN
    IF (TG_OP = 'INSERT') OR (NEW.status IS DISTINCT FROM OLD.status) THEN
        -- Ao sair de RUNNING, a tentativa é a que terminou (no retry, NEW.attempt já é a
        -- próxima); o erro perde o prefixo que o retry põe em task_instances.error_text.
        INSERT INTO dag_engine.state_transitions (run_id, task_name, old_state, new_state, attempt, error_text)
        VALUES (
            NEW.run_id,
            NEW.task_name,
            CASE WHEN TG_OP = 'INSERT' THEN 'NONE' ELSE OLD.status END,
            NEW.status,
            CASE WHEN TG_OP = 'UPDATE' AND OLD.status = 'RUNNING' THEN OLD.attempt ELSE NEW.attempt END,
            CASE WHEN TG_OP = 'UPDATE' AND OLD.status = 'RUNNING' AND NEW.status IN ('PENDING', 'FAILED')
                 THEN regexp_replace(NEW.error_text, '^Retry \| Último erro: ', '') END
        );
        
        -- Canal existente: eventos MLOps assíncronos em tempo real
        PERFORM pg_notify(
            'dag_events',
            json_build_object(
                'run_id',    NEW.run_id,
                'task',      NEW.task_name,
                'old_state', CASE WHEN TG_OP = 'INSERT' THEN 'NONE' ELSE OLD.status END,
                'new_state', NEW.status,
                'ts',        clock_timestamp()
            )::text
        );

        -- NOVO: canal de wake-up para o loop do motor (Melhoria 2: LISTEN/NOTIFY)
        IF NEW.status IN ('SUCCESS', 'FAILED', 'UPSTREAM_FAILED') THEN
            PERFORM pg_notify(
                'dag_task_done',
                json_build_object('run_id', NEW.run_id, 'task', NEW.task_name)::text
            );
        END IF;
    END IF;
    RETURN NEW;
END;
$$ LANGUAGE plpgsql;

-- Trigger Function para registrar mudanças do STATE da DAG
CREATE OR REPLACE FUNCTION dag_engine.log_dag_state_transition()
RETURNS TRIGGER AS $$
BEGIN
    IF (TG_OP = 'INSERT') OR (NEW.status IS DISTINCT FROM OLD.status) THEN
        INSERT INTO dag_engine.state_transitions (run_id, task_name, old_state, new_state)
        VALUES (
            NEW.run_id,
            NULL, -- DAG level tem task_name NULL
            CASE WHEN TG_OP = 'INSERT' THEN 'NONE' ELSE OLD.status END,
            NEW.status
        );
        
        -- BROADCAST DE EVENTOS DA DAG EM REAL-TIME
        PERFORM pg_notify(
            'dag_events',
            json_build_object(
                'run_id',    NEW.run_id,
                'task',      NULL,
                'old_state', CASE WHEN TG_OP = 'INSERT' THEN 'NONE' ELSE OLD.status END,
                'new_state', NEW.status,
                'ts',        clock_timestamp()
            )::text
        );
    END IF;
    RETURN NEW;
END;
$$ LANGUAGE plpgsql;

-- Anexa as Triggers nas Tabelas Centrais!
DROP TRIGGER IF EXISTS trg_task_status_change ON dag_engine.task_instances;
CREATE TRIGGER trg_task_status_change
AFTER INSERT OR UPDATE OF status ON dag_engine.task_instances
FOR EACH ROW EXECUTE PROCEDURE dag_engine.log_task_state_transition();

DROP TRIGGER IF EXISTS trg_dag_status_change ON dag_engine.dag_runs;
CREATE TRIGGER trg_dag_status_change
AFTER INSERT OR UPDATE OF status ON dag_engine.dag_runs
FOR EACH ROW EXECUTE PROCEDURE dag_engine.log_dag_state_transition();

-- 8.1 Tabela de versões do spec (snapshot imutável de cada deploy)
CREATE TABLE IF NOT EXISTS dag_engine.dag_versions (
    version_id      SERIAL PRIMARY KEY,
    dag_name        VARCHAR(100) NOT NULL,   -- extraído do campo "name" do manifest
    description     TEXT,                    -- extraído do campo "description" do manifest
    schedule        TEXT,                    -- extraído do campo "schedule" do manifest (cron expr)
    version_tag     VARCHAR(50) NOT NULL,
    spec            JSONB NOT NULL,          -- o manifest completo (inclui "tasks")
    spec_hash       TEXT GENERATED ALWAYS AS (md5(spec::text)) STORED,
    deployed_at     TIMESTAMP DEFAULT clock_timestamp(),
    deployed_by     TEXT DEFAULT current_user,
    is_active       BOOLEAN DEFAULT FALSE,
    change_summary  TEXT,
    parent_version  INT REFERENCES dag_engine.dag_versions(version_id)
);

-- Uma versão ativa por DAG (índice parcial por dag_name — suporta múltiplos DAGs)
-- Migração: garante novas colunas e recria índice com a assinatura correta
ALTER TABLE dag_engine.dag_versions ADD COLUMN IF NOT EXISTS dag_name    VARCHAR(100);
ALTER TABLE dag_engine.dag_versions ADD COLUMN IF NOT EXISTS description TEXT;
ALTER TABLE dag_engine.dag_versions ADD COLUMN IF NOT EXISTS schedule    TEXT;
DROP INDEX IF EXISTS idx_dag_one_active;
CREATE UNIQUE INDEX IF NOT EXISTS idx_dag_one_active
ON dag_engine.dag_versions(dag_name, is_active)
WHERE is_active = TRUE;

-- 8.2 Carimba cada run com a versão que a gerou (rastreabilidade de proveniência)
ALTER TABLE dag_engine.dag_runs
    ADD COLUMN IF NOT EXISTS version_id INT REFERENCES dag_engine.dag_versions(version_id);
