#!/bin/bash
# ==============================================================================
# Suíte de testes do motor pg_conduit
# ==============================================================================
#   1. Cria um banco de teste limpo (TEST_DB, padrão conduit_test) com track_functions=all
#      e aplica TEST_DB_SETUP_SQL, se houver (ex.: ALTER DATABASE ... SET, usado por
#      scripts/profile_suite.sh)
#   2. Instala o motor (INSTALL=script: pg_conduit.sql; INSTALL=extension: CREATE
#      EXTENSION pg_conduit, que exige `make install` antes; INSTALL=none: banco vazio,
#      para testes da própria infraestrutura), carrega tests/fixtures.sql e aplica
#      TEST_DB_READY_SQL, se houver (profile_suite.sh zera ali o pg_stat_statements)
#   3. Executa cada tests/test_*.sh (ou os passados como argumento) e grava o tempo de
#      cada arquivo em TIMINGS_JSON (padrão test_timings.json na raiz; vazio desliga).
#      O CI compara com o do main via scripts/compare_timings.py
#   4. Mede a cobertura: toda rotina dos schemas do motor precisa ter sido executada
#      e toda view precisa ser verificada por algum teste (exceções justificadas em
#      tests/coverage_exclusions.txt)
#
#   PSQL="psql -h localhost -U conduit -d conduit" tests/run.sh
#   tests/run.sh tests/test_execution.sh        # um arquivo (sem gate de cobertura)
#   KEEP_DB=1 tests/run.sh                      # mantém o banco para inspeção
#   INSTALL=extension tests/run.sh              # contra a extensão instalada; no fim,
#                                               # DROP EXTENSION tem de remover tudo
#   TIMINGS_JSON=/tmp/t.json tests/run.sh       # onde gravar o tempo por arquivo
#
# Requer um papel com CREATEDB; a medição de cobertura requer superusuário.
# ==============================================================================
set -uo pipefail

TESTS_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
PROJECT_ROOT="$(dirname "$TESTS_DIR")"
# shellcheck source=../scripts/expand_sql.sh
source "$PROJECT_ROOT/scripts/expand_sql.sh"

CONTAINER_NAME="${CONTAINER_NAME:-conduit_postgres}"
# shellcheck source=../scripts/psql_cmd.sh
source "$PROJECT_ROOT/scripts/psql_cmd.sh"
BASE_PSQL=$(direct_psql "${PSQL:-docker exec -i $CONTAINER_NAME psql -U conduit -d conduit}")
TEST_DB="${TEST_DB:-conduit_test}"
# Valem só para esta execução: os testes (que podem rodar tests/run.sh aninhado) não herdam
KEEP_TEST_DB="${KEEP_DB:-0}"; TEST_DB_SETUP_SQL="${TEST_DB_SETUP_SQL:-}"; TEST_DB_READY_SQL="${TEST_DB_READY_SQL:-}"
export -n KEEP_DB TEST_DB_SETUP_SQL TEST_DB_READY_SQL
TIMINGS_JSON="${TIMINGS_JSON-$PROJECT_ROOT/test_timings.json}"
# Relógio em microssegundos (EPOCHREALTIME, bash >= 5; o separador decimal segue o locale)
now_us() {
    if [[ -n "${EPOCHREALTIME:-}" ]]; then echo "${EPOCHREALTIME//[.,]/}"
    else date +%s%6N; fi
}
secs() { printf '%d.%03d' $(($1 / 1000000)) $(($1 % 1000000 / 1000)); }
RUN_T0=$(now_us)
ENGINE_SCHEMAS="'conduit','dag_engine','dag_medallion','dag_semantic'"

admin() { $BASE_PSQL -X -q -v ON_ERROR_STOP=1 "$@"; }
export PSQL="$BASE_PSQL -d $TEST_DB"
tdb() { $PSQL -X -q -v ON_ERROR_STOP=1 "$@"; }

echo "==============================================="
echo "   TESTES PG_CONDUIT (banco: $TEST_DB)"
echo "==============================================="

admin -c "DROP DATABASE IF EXISTS $TEST_DB WITH (FORCE)" >/dev/null 2>&1
admin -c "CREATE DATABASE $TEST_DB" >/dev/null || { echo "❌ não foi possível criar $TEST_DB"; exit 1; }

IS_SUPER=$(tdb -At -c "SELECT rolsuper FROM pg_roles WHERE rolname = current_user")
if [[ "$IS_SUPER" == "t" ]]; then
    tdb -c "ALTER DATABASE $TEST_DB SET track_functions = 'all'" >/dev/null
fi
if [[ -n "$TEST_DB_SETUP_SQL" ]]; then
    tdb -c "$TEST_DB_SETUP_SQL" >/dev/null || { echo "❌ falha em TEST_DB_SETUP_SQL"; exit 1; }
fi

export INSTALL="${INSTALL:-script}"   # os testes de remotos (#79) instalam o motor num 2º banco
case "$INSTALL" in
    script)    load_engine() { expand_sql "$PROJECT_ROOT/pg_conduit.sql" | tdb; } ;;
    extension) load_engine() { tdb -c "CREATE EXTENSION pg_conduit CASCADE"; } ;;
    none)      load_engine() { :; } ;;
    *) echo "❌ INSTALL deve ser script, extension ou none (veio: $INSTALL)"; exit 1 ;;
esac
echo "   instalação: $INSTALL"
if ! load_engine >/dev/null 2>"$TESTS_DIR/.engine_load.log"; then
    echo "❌ falha ao carregar o motor:"; grep -E "ERROR|LINE" "$TESTS_DIR/.engine_load.log" | head; exit 1
fi
rm -f "$TESTS_DIR/.engine_load.log"
if [[ "$INSTALL" != none ]]; then
    tdb < "$TESTS_DIR/fixtures.sql" >/dev/null 2>&1 || { echo "❌ falha ao carregar fixtures"; exit 1; }
fi
if [[ -n "$TEST_DB_READY_SQL" ]]; then
    tdb -c "$TEST_DB_READY_SQL" >/dev/null || { echo "❌ falha em TEST_DB_READY_SQL"; exit 1; }
fi

if [[ $# -gt 0 ]]; then FILES=("$@"); FULL_RUN=0
else mapfile -t FILES < <(ls "$TESTS_DIR"/test_*.sh | sort); FULL_RUN=1; fi

FAILED_FILES=()
TIMINGS=()   # entradas JSON: "arquivo": {"seconds": s, "ok": bool}
for f in "${FILES[@]}"; do
    name=$(basename "$f")
    echo "◆ $name"
    t0=$(now_us); ok=true
    if ! bash "$f"; then FAILED_FILES+=("$name"); ok=false; fi
    dt=$(( $(now_us) - t0 ))
    echo "    ($((dt / 1000000))s)"
    TIMINGS+=("    \"$name\": {\"seconds\": $(secs "$dt"), \"ok\": $ok}")
done

# ------------------------------------------------------------------------------
# Cobertura
# ------------------------------------------------------------------------------
COVERAGE_OK=1
if [[ $FULL_RUN -eq 1 ]]; then
    echo "◆ cobertura"
    EXCLUSIONS="$TESTS_DIR/coverage_exclusions.txt"
    excluded() { [[ -f "$EXCLUSIONS" ]] && grep -qE "^$1([[:space:]]|$)" "$EXCLUSIONS"; }

    if [[ "$IS_SUPER" != "t" ]]; then
        echo "    ⚠️  sem superusuário: cobertura de execução não medida"
    else
        sleep 1   # estatísticas das sessões encerradas
        mapfile -t ROUTINES < <(tdb -At -F'|' -c "
            SELECT n.nspname || '.' || p.proname, l.lanname, COALESCE(s.calls, 0)
            FROM pg_proc p
            JOIN pg_namespace n ON n.oid = p.pronamespace
            JOIN pg_language  l ON l.oid = p.prolang
            LEFT JOIN pg_stat_user_functions s ON s.funcid = p.oid
            WHERE n.nspname IN ($ENGINE_SCHEMAS)
            ORDER BY 1")
        total=0; covered=0; missing=()
        for r in "${ROUTINES[@]}"; do
            IFS='|' read -r name lang calls <<<"$r"
            total=$((total + 1))
            if [[ "$calls" -gt 0 ]]; then covered=$((covered + 1))
            # Funções SQL simples são inlined pelo planner e não aparecem nas estatísticas:
            # contam como cobertas se algum teste as chama diretamente.
            elif [[ "$lang" == "sql" ]] && grep -qwF "$name" "$TESTS_DIR"/test_*.sh; then covered=$((covered + 1))
            elif excluded "$name"; then covered=$((covered + 1))
            else missing+=("$name"); fi
        done
        echo "    rotinas executadas: $covered/$total"
        if [[ ${#missing[@]} -gt 0 ]]; then
            COVERAGE_OK=0; printf '      ❌ nunca executada: %s\n' "${missing[@]}"
        fi
    fi

    mapfile -t VIEWS < <(tdb -At -c "
        SELECT schemaname || '.' || viewname FROM pg_views WHERE schemaname IN ($ENGINE_SCHEMAS)
        UNION ALL
        SELECT schemaname || '.' || matviewname FROM pg_matviews WHERE schemaname IN ($ENGINE_SCHEMAS)
        ORDER BY 1")
    vtotal=0; vcovered=0; vmissing=()
    for v in "${VIEWS[@]}"; do
        vtotal=$((vtotal + 1))
        if grep -qwF "$v" "$TESTS_DIR"/test_*.sh || excluded "$v"; then vcovered=$((vcovered + 1))
        else vmissing+=("$v"); fi
    done
    echo "    views verificadas: $vcovered/$vtotal"
    if [[ ${#vmissing[@]} -gt 0 ]]; then
        COVERAGE_OK=0; printf '      ❌ sem teste: %s\n' "${vmissing[@]}"
    fi
fi

# DROP EXTENSION remove tudo o que a extensão criou (schemas e objetos do motor)
DROP_OK=1
if [[ $FULL_RUN -eq 1 && "$INSTALL" == extension ]]; then
    echo "◆ DROP EXTENSION"
    if ! out=$(tdb -c "DROP EXTENSION pg_conduit CASCADE" 2>&1); then
        DROP_OK=0; echo "    ❌ DROP EXTENSION falhou"; echo "$out" | head -5 | sed 's/^/       │ /'
    else
        left=$(tdb -At -c "SELECT COALESCE(string_agg(nspname, ', '), '') FROM pg_namespace WHERE nspname IN ($ENGINE_SCHEMAS)")
        if [[ -n "$left" ]]; then DROP_OK=0; echo "    ❌ schemas que ficaram: $left"
        else echo "    ✅ schemas do motor removidos"; fi
    fi
fi

SERVER_VERSION=$(admin -At -c "SHOW server_version" 2>/dev/null | cut -d' ' -f1)
[[ "$KEEP_TEST_DB" == "1" ]] || admin -c "DROP DATABASE IF EXISTS $TEST_DB WITH (FORCE)" >/dev/null 2>&1

# Tempo por arquivo (orçamento de tempo no CI: scripts/compare_timings.py)
if [[ -n "$TIMINGS_JSON" ]]; then
    {
        echo "{"
        echo "  \"version\": 1,"
        echo "  \"full_run\": $([[ $FULL_RUN -eq 1 ]] && echo true || echo false),"
        echo "  \"install\": \"$INSTALL\","
        echo "  \"server_version\": \"$SERVER_VERSION\","
        echo "  \"total_seconds\": $(secs $(( $(now_us) - RUN_T0 ))),"
        echo "  \"files\": {"
        last=$(( ${#TIMINGS[@]} - 1 ))
        for i in "${!TIMINGS[@]}"; do
            if [[ $i -lt $last ]]; then echo "${TIMINGS[$i]},"; else echo "${TIMINGS[$i]}"; fi
        done
        echo "  }"
        echo "}"
    } > "$TIMINGS_JSON" || echo "⚠️  não foi possível gravar $TIMINGS_JSON"
fi

echo "-----------------------------------------------"
if [[ ${#FAILED_FILES[@]} -gt 0 ]]; then
    echo "❌ falhas em: ${FAILED_FILES[*]}"; exit 1
fi
if [[ $COVERAGE_OK -eq 0 ]]; then
    echo "❌ cobertura incompleta"; exit 1
fi
if [[ $DROP_OK -eq 0 ]]; then
    echo "❌ DROP EXTENSION deixou objetos para trás"; exit 1
fi
echo "✅ todos os testes passaram"
