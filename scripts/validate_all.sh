#!/bin/bash
# ==============================================================================
# Validação ponta a ponta do pg_conduit
# ==============================================================================
#   1. Reseta o banco (scripts/setup_database.sql + remove schemas do motor)
#   2. Aplica pg_conduit.sql (duas vezes: valida idempotência)
#   3. Executa cada exemplo a partir do raw (examples/*/run_all.sql)
#   4. conduit.diagnose (Markdown no log) no orquestrador de cada domínio
#   5. Checa invariantes (runs, tasks, workers, versões, camadas derivadas, consultas salvas)
#   6. Suíte de testes do motor com cobertura (tests/run.sh, banco próprio)
#
# Por padrão fala com o container do docker-compose. Para outro servidor:
#   PSQL="psql -h localhost -p 5432 -U conduit -d conduit" ./scripts/validate_all.sh
# ==============================================================================
set -euo pipefail

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
PROJECT_ROOT="$(dirname "$SCRIPT_DIR")"
EXAMPLES_DIR="$PROJECT_ROOT/examples"
# Um diretório por domínio; cada um tem vários DAGs e um orquestrador (DAG de DAGs)
EXAMPLES=(varejo saude social)

CONTAINER_NAME="${CONTAINER_NAME:-conduit_postgres}"
PSQL="${PSQL:-docker exec -i $CONTAINER_NAME psql -U conduit -d conduit}"
# shellcheck source=psql_cmd.sh
source "$SCRIPT_DIR/psql_cmd.sh"
PSQL=$(direct_psql "$PSQL")
LOG_FILE="${LOG_FILE:-$PROJECT_ROOT/validation_log.txt}"

# shellcheck source=expand_sql.sh
source "$SCRIPT_DIR/expand_sql.sh"

run_sql() {
    # Lê SQL do stdin; aborta no primeiro erro
    $PSQL -X -q -v ON_ERROR_STOP=1 >> "$LOG_FILE" 2>&1
}

step() {
    local label=$1; shift
    local t0=$SECONDS
    if "$@"; then
        echo "  ✅ $label ($((SECONDS - t0))s)"
    else
        echo "  ❌ $label — veja $LOG_FILE"
        tail -n 20 "$LOG_FILE" | grep -E "ERROR|FATAL|❌" || true
        exit 1
    fi
}

reset_database() {
    {
        echo "DROP SCHEMA IF EXISTS conduit, dag_semantic, dag_medallion, dag_engine CASCADE;"
        expand_sql "$SCRIPT_DIR/setup_database.sql"
    } | run_sql
}

load_engine()  { expand_sql "$PROJECT_ROOT/pg_conduit.sql" | run_sql; }
run_example()  { expand_sql "$EXAMPLES_DIR/$1/run_all.sql" | run_sql; }
# conduit.diagnose sobre o orquestrador do domínio: o Markdown vai para o log, e a última
# run tem de aparecer no resumo de plantão
run_diagnostico() {
    $PSQL -X -q -At -v ON_ERROR_STOP=1 >> "$LOG_FILE" 2>&1 <<SQL
SELECT conduit.diagnose('$1', 'markdown');
DO \$\$ BEGIN
    IF jsonb_array_length(conduit.diagnose('$1')->'report') = 0 THEN
        RAISE EXCEPTION 'conduit.diagnose(%): resumo de plantão vazio', '$1';
    END IF;
END \$\$;
SQL
}

# Falha cedo, com orientação, se o banco não responde.
check_connection() {
    local out
    if out=$(echo "SELECT 1" | $PSQL -X -q -At 2>&1); then return 0; fi
    echo "  ❌ Sem conexão com o banco: $PSQL"
    echo "$out" | head -3 | sed 's/^/     │ /'
    if grep -qiE 'docker API|docker daemon|response from daemon|Cannot connect' <<<"$out"; then
        echo "     → O Docker não está rodando. Inicie-o ou aponte PSQL para outro servidor."
    else
        echo "     → Suba o banco (docker compose up -d --build) ou aponte PSQL para outro servidor."
    fi
    return 1
}

run_engine_tests() { PSQL="$PSQL" "$PROJECT_ROOT/tests/run.sh" >> "$LOG_FILE" 2>&1; }

check_invariants() {
    run_sql <<'SQL'
DO $$
DECLARE
    r           RECORD;
    v_bad_runs  INT;
    v_bad_tasks INT;
    v_orphans   INT;
    v_check     TEXT;
    v_has       BOOLEAN;
BEGIN
    -- Runs esperadas por DAG (derivadas do raw: 1 por dia com dados). Toda run de
    -- um DAG filho foi disparada pelo orquestrador do domínio (parent_run_id).
    FOR r IN
        SELECT e.dag_name, e.min_runs, e.orquestrador, COUNT(dr.run_id) AS runs,
               COUNT(*) FILTER (WHERE p.dag_name = e.orquestrador) AS disparadas
        FROM (VALUES ('varejo_diario',          7, NULL),
                     ('varejo_dimensoes',       7, 'varejo_diario'),
                     ('varejo_vendas',          7, 'varejo_diario'),
                     ('varejo_engajamento',     7, 'varejo_diario'),
                     ('saude_diario',           1, NULL),
                     ('saude_alocacao_bridge',  1, 'saude_diario'),
                     ('saude_alocacao_array',   1, 'saude_diario'),
                     ('social_diario',          1, NULL),
                     ('social_grafo',           1, 'social_diario'),
                     ('social_recomendacoes',   1, 'social_diario')) e(dag_name, min_runs, orquestrador)
        LEFT JOIN dag_engine.dag_runs dr ON dr.dag_name = e.dag_name
        LEFT JOIN dag_engine.dag_runs p  ON p.run_id = dr.parent_run_id
        GROUP BY e.dag_name, e.min_runs, e.orquestrador
    LOOP
        RAISE NOTICE 'dag=% runs=%', r.dag_name, r.runs;
        IF r.runs < r.min_runs THEN
            RAISE EXCEPTION 'DAG %: esperava >= % runs, encontrei %', r.dag_name, r.min_runs, r.runs;
        END IF;
        IF r.orquestrador IS NOT NULL AND r.disparadas <> r.runs THEN
            RAISE EXCEPTION 'DAG %: % de % runs não foram disparadas por %',
                r.dag_name, r.runs - r.disparadas, r.runs, r.orquestrador;
        END IF;
    END LOOP;

    SELECT COUNT(*) INTO v_bad_runs  FROM dag_engine.dag_runs WHERE status <> 'SUCCESS';
    SELECT COUNT(*) INTO v_bad_tasks FROM dag_engine.task_instances WHERE status <> 'SUCCESS';
    SELECT COUNT(*) INTO v_orphans   FROM dag_engine.async_workers;
    IF v_bad_runs  > 0 THEN RAISE EXCEPTION '% run(s) não terminaram em SUCCESS', v_bad_runs; END IF;
    IF v_bad_tasks > 0 THEN RAISE EXCEPTION '% task instance(s) não terminaram em SUCCESS', v_bad_tasks; END IF;
    IF v_orphans   > 0 THEN RAISE EXCEPTION '% worker(s) dblink órfão(s)', v_orphans; END IF;

    IF (SELECT COUNT(*) FROM dag_engine.dag_versions
        WHERE dag_name = 'varejo_vendas') < 3 THEN
        RAISE EXCEPTION 'varejo_vendas: esperava >= 3 versões (deploy + 2 redeploys do tour)';
    END IF;
    IF EXISTS (SELECT dag_name FROM dag_engine.dag_versions WHERE is_active
               GROUP BY dag_name HAVING COUNT(*) > 1) THEN
        RAISE EXCEPTION 'Há DAG com mais de uma versão ativa';
    END IF;

    -- Volume informado pela task (conduit.report_rows) = linhas da fato no dia
    SELECT COUNT(*) INTO v_bad_runs
    FROM dag_engine.task_instances ti
    JOIN dag_engine.dag_runs dr ON dr.run_id = ti.run_id
    WHERE ti.task_name = 'ingestao_fato_vendas'
      AND ti.rows_processed IS DISTINCT FROM
          (SELECT COUNT(*) FROM varejo.fato_vendas f WHERE f.data_venda = dr.run_date);
    IF v_bad_runs > 0 THEN
        RAISE EXCEPTION 'ingestao_fato_vendas: % run(s) com rows_processed diferente das linhas da fato', v_bad_runs;
    END IF;

    -- Camadas derivadas não podem estar vazias
    FOR v_check IN SELECT unnest(ARRAY[
        'varejo.fato_vendas', 'varejo.fct_metricas_diarias',
        'engajamento.usuarios_atividade_fato', 'engajamento.usuarios_atividade_acumulada',
        'engajamento.engajamento_diario',
        'saude.fato_consulta_bigdata', 'saude.alocacao_bridge', 'saude.alocacao_array',
        'social.grafo_vertices', 'social.grafo_arestas', 'social.influenciadores',
        'social.recomendacoes_amigos', 'social.sugestoes_conexao',
        'dag_medallion.fato_task_exec'])
    LOOP
        EXECUTE format('SELECT EXISTS (SELECT 1 FROM %s)', v_check) INTO v_has;
        IF NOT v_has THEN
            RAISE EXCEPTION 'Camada derivada vazia: %', v_check;
        END IF;
    END LOOP;

    -- Camada semântica (tour/semantic.sql de cada domínio): a consulta salva de cada um
    -- está materializada e em dia depois das runs dos três domínios
    FOR v_check IN SELECT unnest(ARRAY[
        'varejo_receita_semanal', 'saude_alocacao_por_diagnostico', 'social_interesse_por_genero'])
    LOOP
        SELECT EXISTS (SELECT 1 FROM conduit.semantic_saved_queries
                       WHERE name = v_check AND status = 'fresh' AND row_count > 0) INTO v_has;
        IF NOT v_has THEN
            RAISE EXCEPTION 'Consulta salva % não materializada ou desatualizada', v_check;
        END IF;
    END LOOP;
    RAISE NOTICE 'invariantes OK';
END $$;
SQL
}

echo "==============================================="
echo "   VALIDAÇÃO PG_CONDUIT (logs em $LOG_FILE)"
echo "==============================================="
echo "=== INÍCIO DA VALIDAÇÃO: $(date) ===" > "$LOG_FILE"

check_connection || exit 1
step "Reset do banco + setup dos domínios"   reset_database
step "Engine (1ª aplicação)"                  load_engine
step "Engine (reaplicação — idempotência)"   load_engine
for ex in "${EXAMPLES[@]}"; do
    step "Domínio $ex (raw → DAGs → análise)" run_example "$ex"
done
for ex in "${EXAMPLES[@]}"; do
    step "Diagnóstico de ${ex}_diario (conduit.diagnose)" run_diagnostico "${ex}_diario"
done
step "Invariantes"                            check_invariants
step "Testes do motor + cobertura"           run_engine_tests

grep -E "NOTICE:  dag=" "$LOG_FILE" | sed 's/.*NOTICE:  /  📊 /'
echo ""
echo "✅ SUCESSO! pg_conduit validado."
