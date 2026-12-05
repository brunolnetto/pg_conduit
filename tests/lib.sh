#!/bin/bash
# ==============================================================================
# Biblioteca dos testes do pg_conduit — carregada por cada tests/test_*.sh
# ==============================================================================
# Cada chamada abre uma sessão psql nova (um comando por sessão), como um usuário
# faria: assim procedures com COMMIT interno rodam fora de bloco de transação.
#
# Variáveis: PSQL (comando psql já apontando para o banco de teste).
# ==============================================================================
set -uo pipefail

: "${PSQL:?defina PSQL (ex.: psql -h localhost -U conduit -d conduit_test)}"
TESTS_PASSED=0
TESTS_FAILED=0
FAILED_NAMES=()

sql()   { $PSQL -X -q -v ON_ERROR_STOP=1 -c "$1" 2>&1; }
value() { $PSQL -X -q -At -v ON_ERROR_STOP=1 -c "$1" 2>&1; }
# Executa SQL de várias linhas (stdin) numa única sessão; aborta no primeiro erro
sql_script() { $PSQL -X -q -v ON_ERROR_STOP=1 2>&1; }

section() { echo "  ▶ $1"; }
pass()    { TESTS_PASSED=$((TESTS_PASSED + 1)); echo "    ✅ $1"; }
fail() {
    TESTS_FAILED=$((TESTS_FAILED + 1)); FAILED_NAMES+=("$1")
    echo "    ❌ $1"
    [[ -n "${2:-}" ]] && echo "$2" | head -10 | sed 's/^/       │ /'
    return 0
}

# expect_ok <nome> <sql>
expect_ok() {
    local out
    if out=$(sql "$2"); then pass "$1"; else fail "$1" "$out"; fi
}

# expect_error <nome> <regex esperado na saída (ERROR/HINT)> <sql>
expect_error() {
    local out rc
    out=$(sql "$3"); rc=$?
    if [[ $rc -eq 0 ]]; then fail "$1 (esperava erro; terminou com sucesso)" "$out"
    elif ! grep -qE -- "$2" <<<"$out"; then fail "$1 (erro diferente de /$2/)" "$out"
    else pass "$1"; fi
}

# expect_value <nome> <valor esperado> <sql que retorna um valor>
expect_value() {
    local got
    got=$(value "$3")
    if [[ "$got" == "$2" ]]; then pass "$1"
    else fail "$1" "esperado: $2"$'\n'"obtido:   $got"; fi
}

# expect_match <nome> <regex> <sql>: o resultado (texto) casa com o regex
expect_match() {
    local got
    got=$(value "$3")
    if grep -qE -- "$2" <<<"$got"; then pass "$1"
    else fail "$1 (resultado não casa com /$2/)" "$got"; fi
}

# expect_true <nome> <sql booleano>
expect_true() { expect_value "$1" "t" "$2"; }

# Manifest: spec <dag> <tasks-json> [chaves extras do manifest, ex.: '"schedule": "@daily"']
spec() {
    if [[ -n "${3:-}" ]]; then printf '{"name": "%s", %s, "tasks": %s}' "$1" "$3" "$2"
    else printf '{"name": "%s", "tasks": %s}' "$1" "$2"; fi
}
# deploy_sql <manifest-json> → texto do CALL (aspas simples do JSON são escapadas)
deploy_sql() { printf "CALL conduit.deploy('%s')" "${1//\'/\'\'}"; }
deploy()     { sql "$(deploy_sql "$1")" >/dev/null || { echo "deploy falhou: $1" >&2; sql "$(deploy_sql "$1")" >&2; }; }

# Remove os DAGs de teste indicados (estado do motor) — ignora inexistentes
reset_dags() { local d; for d in "$@"; do sql "CALL conduit.reset_dag('$d')" >/dev/null; done; }

finish() {
    echo "    → $TESTS_PASSED ok, $TESTS_FAILED falha(s)"
    if [[ $TESTS_FAILED -gt 0 ]]; then
        printf '      - %s\n' "${FAILED_NAMES[@]}"
        exit 1
    fi
    exit 0
}
