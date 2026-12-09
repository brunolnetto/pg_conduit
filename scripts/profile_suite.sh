#!/bin/bash
# ==============================================================================
# Profiling da suíte de testes (#119)
# ==============================================================================
# Roda tests/run.sh (a suíte inteira ou os arquivos passados) num banco próprio com a
# instrumentação ligada só nele (ALTER DATABASE ... SET, via TEST_DB_SETUP_SQL):
#   - track_functions = all (a suíte já liga): tempo próprio por rotina
#   - pg_stat_statements, com pg_stat_statements.track = all (consultas aninhadas nas
#     funções), se estiver em shared_preload_libraries; filtrado pelo dbid do banco e
#     zerado (só desse dbid) depois da carga do motor, para contar só os testes
#   - auto_explain (session_preload_libraries), com log_analyze, log_nested_statements,
#     log_verbose (Query Identifier, para casar o plano com pg_stat_statements) e
#     log_format = json, para consultas acima de AUTO_EXPLAIN_MIN_MS
# e gera um relatório Markdown (PROFILE_REPORT) com os arquivos de teste mais lentos,
# as consultas por tempo total, as rotinas por tempo próprio e os planos capturados.
#
#   PSQL="psql -h localhost -p 5432 -U conduit -d conduit" scripts/profile_suite.sh
#   scripts/profile_suite.sh tests/test_diagnostics.sh      # só alguns arquivos
#
# Variáveis: PSQL, CONTAINER_NAME (como em tests/run.sh), TEST_DB (conduit_profile),
#   TOP_N (20), AUTO_EXPLAIN_MIN_MS (50), PROFILE_REPORT (profile_report.md na raiz),
#   KEEP_DB=1 (mantém o banco), SERVER_LOG_CMD (comando que imprime o log do servidor).
#
# Os planos do auto_explain vão para o log do servidor. O script tenta, nesta ordem:
#   1. SERVER_LOG_CMD, se definido (ex.: "docker logs --since 10m meu_container");
#   2. o arquivo do logging_collector, lido com pg_read_file a partir do ponto em que
#      estava no início (requer superusuário e log_destination stderr);
#   3. `docker logs` do container CONTAINER_NAME, desde o início do profiling.
# Só sessões do banco de profiling carregam o auto_explain, então os planos do log no
# intervalo são dele. Sem log acessível, o relatório diz por quê e segue sem planos.
# Sem pg_stat_statements/auto_explain (ou sem superusuário), usa só pg_stat_user_functions.
# A instrumentação (log_analyze) deixa a suíte mais lenta: compare tempos entre si,
# não com o CI.
# ==============================================================================
set -uo pipefail

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
PROJECT_ROOT="$(dirname "$SCRIPT_DIR")"
CONTAINER_NAME="${CONTAINER_NAME:-conduit_postgres}"
# shellcheck source=psql_cmd.sh
source "$SCRIPT_DIR/psql_cmd.sh"
BASE_PSQL=$(direct_psql "${PSQL:-docker exec -i $CONTAINER_NAME psql -U conduit -d conduit}")
TEST_DB="${TEST_DB:-conduit_profile}"
TOP_N="${TOP_N:-20}"
AUTO_EXPLAIN_MIN_MS="${AUTO_EXPLAIN_MIN_MS:-50}"
PROFILE_REPORT="${PROFILE_REPORT:-$PROJECT_ROOT/profile_report.md}"
ENGINE_SCHEMAS="'conduit','dag_engine','dag_medallion','dag_semantic'"

admin() { $BASE_PSQL -X -q -At -v ON_ERROR_STOP=1 "$@"; }
pdb()   { $BASE_PSQL -d "$TEST_DB" -X -q -At -v ON_ERROR_STOP=1 "$@"; }

WORK=$(mktemp -d)
trap 'rm -rf "$WORK"' EXIT
NOTES=()   # avisos que vão para o relatório

IS_SUPER=$(admin -c "SELECT rolsuper FROM pg_roles WHERE rolname = current_user") || {
    echo "❌ sem conexão: $BASE_PSQL"; exit 1; }
PGSS=0; AE=0
if [[ "$IS_SUPER" != "t" ]]; then
    NOTES+=("sem superusuário: pg_stat_statements.track, auto_explain e track_functions não podem ser ligados; pg_stat_statements indisponível")
else
    if [[ "$(admin -c "SELECT current_setting('shared_preload_libraries') ~ 'pg_stat_statements'
                       AND EXISTS (SELECT 1 FROM pg_available_extensions WHERE name = 'pg_stat_statements')")" == "t" ]]; then
        PGSS=1
    else
        NOTES+=("pg_stat_statements indisponível (precisa estar em shared_preload_libraries): sem a seção de consultas")
    fi
    if admin -c "LOAD 'auto_explain'" >/dev/null 2>&1; then AE=1
    else NOTES+=("auto_explain indisponível no servidor: sem planos"); fi
fi

SETUP=""; READY=""
if [[ $PGSS -eq 1 ]]; then
    SETUP+="ALTER DATABASE $TEST_DB SET pg_stat_statements.track = 'all';"
    # Depois da carga do motor e das fixtures: o relatório fica só com os testes
    READY="CREATE EXTENSION IF NOT EXISTS pg_stat_statements;
           SELECT pg_stat_statements_reset(0, oid, 0) FROM pg_database WHERE datname = current_database();"
fi
if [[ $AE -eq 1 ]]; then
    SETUP+="LOAD 'auto_explain';"
    for kv in "session_preload_libraries='auto_explain'" "auto_explain.log_min_duration=$AUTO_EXPLAIN_MIN_MS" \
              "auto_explain.log_analyze=on" "auto_explain.log_nested_statements=on" \
              "auto_explain.log_verbose=on" "auto_explain.log_format='json'"; do
        SETUP+="ALTER DATABASE $TEST_DB SET ${kv%%=*} = ${kv#*=};"
    done
fi

# Posição do log no início (para ler só o que o profiling gerou)
LOG_FILE=""; LOG_OFFSET=0; T_START=$(date -u +%Y-%m-%dT%H:%M:%SZ)
if [[ $AE -eq 1 && -z "${SERVER_LOG_CMD:-}" ]]; then
    LOG_FILE=$(admin -c "SELECT pg_current_logfile('stderr')" 2>/dev/null || true)
    [[ -n "$LOG_FILE" ]] && LOG_OFFSET=$(admin -c "SELECT (pg_stat_file(pg_current_logfile('stderr'))).size")
fi

echo "==============================================="
echo "   PROFILING DA SUÍTE (banco: $TEST_DB)"
echo "   pg_stat_statements: $([[ $PGSS -eq 1 ]] && echo sim || echo não)   auto_explain: $([[ $AE -eq 1 ]] && echo "sim (>= ${AUTO_EXPLAIN_MIN_MS} ms)" || echo não)"
echo "==============================================="
TEST_DB_SETUP_SQL="$SETUP" TEST_DB_READY_SQL="$READY" KEEP_DB=1 TEST_DB="$TEST_DB" TIMINGS_JSON="$WORK/timings.json" \
    PSQL="$BASE_PSQL" "$PROJECT_ROOT/tests/run.sh" "$@"
SUITE_RC=$?
[[ $SUITE_RC -ne 0 ]] && NOTES+=("a suíte terminou com falhas (código $SUITE_RC): os números valem só para o que rodou")
sleep 1   # estatísticas das sessões encerradas

if [[ "$(admin -c "SELECT count(*) FROM pg_database WHERE datname = '$TEST_DB'")" != "1" ]]; then
    echo "❌ o banco $TEST_DB não existe depois da suíte"; exit 1
fi

# Rotinas por tempo próprio (todas as rotinas de usuário; as do motor primeiro no gráfico)
pdb -c "SELECT COALESCE(json_agg(r), '[]') FROM (
          SELECT schemaname || '.' || funcname AS routine, calls,
                 round(self_time::numeric, 1) AS self_ms, round(total_time::numeric, 1) AS total_ms,
                 round((self_time / NULLIF(calls, 0))::numeric, 2) AS mean_self_ms,
                 schemaname IN ($ENGINE_SCHEMAS) AS engine
          FROM pg_stat_user_functions ORDER BY self_time DESC LIMIT $TOP_N) r" > "$WORK/routines.json"

# Consultas por tempo total, com a rotina do motor de onde vêm: o trecho mais longo do
# texto normalizado (sem os $n) procurado no corpo das rotinas
echo "[]" > "$WORK/statements.json"
if [[ $PGSS -eq 1 ]]; then
    pdb > "$WORK/statements.json" <<SQL
WITH s AS (
    SELECT queryid, bool_and(toplevel) AS toplevel, bool_or(toplevel) AS some_toplevel, min(query) AS query, sum(calls) AS calls,
           sum(total_exec_time) AS total_ms, max(max_exec_time) AS max_ms, sum(rows) AS rows
    FROM pg_stat_statements
    WHERE dbid = (SELECT oid FROM pg_database WHERE datname = current_database())
    GROUP BY queryid
    ORDER BY total_ms DESC LIMIT $TOP_N
), src AS (
    SELECT n.nspname || '.' || p.proname AS routine,
           lower(regexp_replace(p.prosrc, '\s+', ' ', 'g')) AS body
    FROM pg_proc p JOIN pg_namespace n ON n.oid = p.pronamespace
    WHERE n.nspname IN ($ENGINE_SCHEMAS)
)
SELECT COALESCE(json_agg(x ORDER BY x.total_ms DESC), '[]') FROM (
    SELECT s.queryid::text AS queryid, s.toplevel, s.some_toplevel, s.query, s.calls,
           round(s.total_ms::numeric, 1) AS total_ms,
           round((s.total_ms / NULLIF(s.calls, 0))::numeric, 2) AS mean_ms,
           round(s.max_ms::numeric, 1) AS max_ms, s.rows,
           (SELECT string_agg(src.routine, ', ' ORDER BY src.routine)
            FROM src WHERE length(f.frag) >= 15 AND position(f.frag IN src.body) > 0) AS origin
    FROM s
    CROSS JOIN LATERAL (
        SELECT btrim(c) AS frag
        FROM regexp_split_to_table(lower(regexp_replace(s.query, '\s+', ' ', 'g')), '\\\$[0-9]+') c
        ORDER BY length(btrim(c)) DESC LIMIT 1) f
) x
SQL
fi

# Log do servidor (planos do auto_explain)
: > "$WORK/server.log"
LOG_SOURCE=""
if [[ $AE -eq 1 ]]; then
    if [[ -n "${SERVER_LOG_CMD:-}" ]]; then
        bash -c "$SERVER_LOG_CMD" > "$WORK/server.log" 2>&1 && LOG_SOURCE="SERVER_LOG_CMD"
    elif [[ -n "$LOG_FILE" ]]; then
        admin -c "SELECT pg_read_file('$LOG_FILE', $LOG_OFFSET,
                    (pg_stat_file('$LOG_FILE')).size - $LOG_OFFSET)" > "$WORK/server.log" 2>/dev/null \
            && LOG_SOURCE="arquivo $LOG_FILE (logging_collector)"
    elif command -v docker >/dev/null 2>&1 && docker inspect "$CONTAINER_NAME" >/dev/null 2>&1; then
        docker logs --since "$T_START" "$CONTAINER_NAME" > "$WORK/server.log" 2>&1 \
            && LOG_SOURCE="docker logs $CONTAINER_NAME"
    fi
    [[ -z "$LOG_SOURCE" ]] && NOTES+=("log do servidor inacessível (sem logging_collector e sem o container $CONTAINER_NAME): defina SERVER_LOG_CMD para coletar os planos")
fi

printf '%s\n' "${NOTES[@]+"${NOTES[@]}"}" > "$WORK/notes.txt"
python3 "$SCRIPT_DIR/profile_report.py" \
    --timings "$WORK/timings.json" --routines "$WORK/routines.json" \
    --statements "$WORK/statements.json" --log "$WORK/server.log" --notes "$WORK/notes.txt" \
    --top "$TOP_N" --pgss "$PGSS" --auto-explain "$AE" --log-source "$LOG_SOURCE" \
    --min-ms "$AUTO_EXPLAIN_MIN_MS" --db "$TEST_DB" > "$PROFILE_REPORT"
REPORT_RC=$?

[[ "${KEEP_DB:-0}" == "1" ]] || admin -c "DROP DATABASE IF EXISTS $TEST_DB WITH (FORCE)" >/dev/null 2>&1
if [[ $REPORT_RC -ne 0 ]]; then echo "❌ falha ao gerar o relatório"; exit 1; fi
echo "📄 relatório: $PROFILE_REPORT"
for n in "${NOTES[@]+"${NOTES[@]}"}"; do echo "   ⚠️  $n"; done
exit "$SUITE_RC"   # o relatório sai mesmo com falhas na suíte; o código delas é repassado
