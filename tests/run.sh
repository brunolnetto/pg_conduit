#!/bin/bash
# ==============================================================================
# Suíte de testes do motor pg_conduit
# ==============================================================================
#   1. Cria um banco de teste limpo (TEST_DB, padrão conduit_test) com track_functions=all
#   2. Instala o motor (INSTALL=script: pg_conduit.sql; INSTALL=extension: CREATE
#      EXTENSION pg_conduit, que exige `make install` antes) e carrega tests/fixtures.sql
#   3. Executa cada tests/test_*.sh (ou os passados como argumento)
#   4. Mede a cobertura: toda rotina dos schemas do motor precisa ter sido executada
#      e toda view precisa ser verificada por algum teste (exceções justificadas em
#      tests/coverage_exclusions.txt)
#
#   PSQL="psql -h localhost -U conduit -d conduit" tests/run.sh
#   tests/run.sh tests/test_execution.sh        # um arquivo (sem gate de cobertura)
#   KEEP_DB=1 tests/run.sh                      # mantém o banco para inspeção
#   INSTALL=extension tests/run.sh              # contra a extensão instalada; no fim,
#                                               # DROP EXTENSION tem de remover tudo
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

export INSTALL="${INSTALL:-script}"   # os testes de remotos (#79) instalam o motor num 2º banco
case "$INSTALL" in
    script)    load_engine() { expand_sql "$PROJECT_ROOT/pg_conduit.sql" | tdb; } ;;
    extension) load_engine() { tdb -c "CREATE EXTENSION pg_conduit CASCADE"; } ;;
    *) echo "❌ INSTALL deve ser script ou extension (veio: $INSTALL)"; exit 1 ;;
esac
echo "   instalação: $INSTALL"
if ! load_engine >/dev/null 2>"$TESTS_DIR/.engine_load.log"; then
    echo "❌ falha ao carregar o motor:"; grep -E "ERROR|LINE" "$TESTS_DIR/.engine_load.log" | head; exit 1
fi
rm -f "$TESTS_DIR/.engine_load.log"
tdb < "$TESTS_DIR/fixtures.sql" >/dev/null 2>&1 || { echo "❌ falha ao carregar fixtures"; exit 1; }

if [[ $# -gt 0 ]]; then FILES=("$@"); FULL_RUN=0
else mapfile -t FILES < <(ls "$TESTS_DIR"/test_*.sh | sort); FULL_RUN=1; fi

FAILED_FILES=()
for f in "${FILES[@]}"; do
    echo "◆ $(basename "$f")"
    t0=$SECONDS
    if ! bash "$f"; then FAILED_FILES+=("$(basename "$f")"); fi
    echo "    ($((SECONDS - t0))s)"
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

[[ "${KEEP_DB:-0}" == "1" ]] || admin -c "DROP DATABASE IF EXISTS $TEST_DB WITH (FORCE)" >/dev/null 2>&1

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
