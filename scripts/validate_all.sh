#!/bin/bash
# ==============================================================================
# Validação ponta a ponta do pgflow
# ==============================================================================
#   1. Reseta o banco (scripts/setup_database.sql + remove schemas do motor)
#   2. Aplica pgflow_engine.sql (duas vezes: valida idempotência)
#   3. Executa cada exemplo a partir do raw (examples/*/run_all.sql)
#   4. Checa invariantes (runs, tasks, workers, versões, camadas derivadas)
#   5. Testes de contrato da API (tests/api_contract.sh)
#
# Por padrão fala com o container do docker-compose. Para outro servidor:
#   PSQL="psql -h localhost -p 5432 -U aluno -d curso_modelagem" ./scripts/validate_all.sh
# ==============================================================================
set -euo pipefail

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
PROJECT_ROOT="$(dirname "$SCRIPT_DIR")"
EXAMPLES_DIR="$PROJECT_ROOT/examples"
# Ordem importa: atividade_acumulada deriva do raw do varejo
EXAMPLES=(varejo_dw atividade_acumulada tabelas_ponte grafo_social)

CONTAINER_NAME="${CONTAINER_NAME:-curso_modelagem_postgres}"
PSQL="${PSQL:-docker exec -i $CONTAINER_NAME psql -U aluno -d curso_modelagem}"
LOG_FILE="${LOG_FILE:-$PROJECT_ROOT/validation_log.txt}"

# Expande \ir/\i recursivamente (caminhos relativos ao arquivo que inclui).
# Assim o SQL pode ser enviado via stdin para psql local ou dentro do container.
expand_sql() {
    local file=$1 dir line target
    dir="$(cd "$(dirname "$file")" && pwd)"
    while IFS= read -r line || [[ -n "$line" ]]; do
        line=${line%$'\r'}
        if [[ "$line" =~ ^\\ir[[:space:]]+(.+)$ ]]; then
            expand_sql "$dir/${BASH_REMATCH[1]}"
        else
            printf '%s\n' "$line"
        fi
    done < "$file"
}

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
        echo "DROP SCHEMA IF EXISTS pgflow, dag_semantic, dag_medallion, dag_engine CASCADE;"
        expand_sql "$SCRIPT_DIR/setup_database.sql"
    } | run_sql
}

load_engine()  { expand_sql "$PROJECT_ROOT/pgflow_engine.sql" | run_sql; }
run_example()  { expand_sql "$EXAMPLES_DIR/$1/run_all.sql" | run_sql; }

run_api_contract() { PSQL="$PSQL" "$PROJECT_ROOT/tests/api_contract.sh" >> "$LOG_FILE" 2>&1; }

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
    -- Runs esperadas por DAG (derivadas do raw: 1 por dia com dados)
    FOR r IN
        SELECT e.dag_name, e.min_runs, COUNT(dr.run_id) AS runs
        FROM (VALUES ('daily_varejo_dw', 62),
                     ('atividade_acumulada_diaria', 62),
                     ('tabelas_ponte_diaria', 1),
                     ('grafo_social', 1)) e(dag_name, min_runs)
        LEFT JOIN dag_engine.dag_runs dr ON dr.dag_name = e.dag_name
        GROUP BY e.dag_name, e.min_runs
    LOOP
        RAISE NOTICE 'dag=% runs=%', r.dag_name, r.runs;
        IF r.runs < r.min_runs THEN
            RAISE EXCEPTION 'DAG %: esperava >= % runs, encontrei %', r.dag_name, r.min_runs, r.runs;
        END IF;
    END LOOP;

    SELECT COUNT(*) INTO v_bad_runs  FROM dag_engine.dag_runs WHERE status <> 'SUCCESS';
    SELECT COUNT(*) INTO v_bad_tasks FROM dag_engine.task_instances WHERE status <> 'SUCCESS';
    SELECT COUNT(*) INTO v_orphans   FROM dag_engine.async_workers;
    IF v_bad_runs  > 0 THEN RAISE EXCEPTION '% run(s) não terminaram em SUCCESS', v_bad_runs; END IF;
    IF v_bad_tasks > 0 THEN RAISE EXCEPTION '% task instance(s) não terminaram em SUCCESS', v_bad_tasks; END IF;
    IF v_orphans   > 0 THEN RAISE EXCEPTION '% worker(s) dblink órfão(s)', v_orphans; END IF;

    IF (SELECT COUNT(*) FROM dag_engine.dag_versions
        WHERE dag_name = 'daily_varejo_dw') < 3 THEN
        RAISE EXCEPTION 'daily_varejo_dw: esperava >= 3 versões (deploy + 2 redeploys)';
    END IF;
    IF EXISTS (SELECT dag_name FROM dag_engine.dag_versions WHERE is_active
               GROUP BY dag_name HAVING COUNT(*) > 1) THEN
        RAISE EXCEPTION 'Há DAG com mais de uma versão ativa';
    END IF;

    -- Camadas derivadas não podem estar vazias
    FOR v_check IN SELECT unnest(ARRAY[
        'varejo.fato_vendas', 'varejo.fct_metricas_diarias',
        'atividade.usuarios_atividade_fato', 'atividade.usuarios_atividade_acumulada',
        'atividade.engajamento_diario',
        'ponte.fato_consulta_bigdata', 'ponte.alocacao_bridge', 'ponte.alocacao_array',
        'rede_social.grafo_vertices', 'rede_social.grafo_arestas',
        'dag_medallion.fato_task_exec'])
    LOOP
        EXECUTE format('SELECT EXISTS (SELECT 1 FROM %s)', v_check) INTO v_has;
        IF NOT v_has THEN
            RAISE EXCEPTION 'Camada derivada vazia: %', v_check;
        END IF;
    END LOOP;
    RAISE NOTICE 'invariantes OK';
END $$;
SQL
}

echo "==============================================="
echo "   VALIDAÇÃO PGFLOW (logs em $LOG_FILE)"
echo "==============================================="
echo "=== INÍCIO DA VALIDAÇÃO: $(date) ===" > "$LOG_FILE"

step "Reset do banco + setup dos domínios"   reset_database
step "Engine (1ª aplicação)"                  load_engine
step "Engine (reaplicação — idempotência)"   load_engine
for ex in "${EXAMPLES[@]}"; do
    step "Exemplo $ex (raw → DAG → análise)" run_example "$ex"
done
step "Invariantes"                            check_invariants
step "Contrato da API"                        run_api_contract

grep -E "NOTICE:  dag=" "$LOG_FILE" | sed 's/.*NOTICE:  /  📊 /'
echo ""
echo "✅ SUCESSO! pgflow validado."
