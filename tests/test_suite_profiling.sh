#!/bin/bash
# ==============================================================================
# Profiling da suíte e orçamento de tempo dos testes (#119)
#   - tests/run.sh grava o tempo de cada arquivo num JSON (TIMINGS_JSON)
#   - scripts/compare_timings.py compara com uma base e acusa a regressão de um teste
#     de amostra com pg_sleep injetado: aviso (::warning) acima do limite de aviso,
#     falha acima do limite de falha ou do orçamento da suíte; sem base, não falha
#   - scripts/profile_suite.sh roda a suíte (aqui, um teste de amostra) com
#     pg_stat_statements/auto_explain quando disponíveis e gera um relatório Markdown
# As execuções aninhadas de tests/run.sh usam bancos próprios (<banco de teste>_orc,
# _prof) e INSTALL=none (banco vazio) quando o motor não interessa.
# ==============================================================================
source "$(dirname "${BASH_SOURCE[0]}")/lib.sh"

ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
WORK=$(mktemp -d)
trap 'rm -rf "$WORK"' EXIT
DB=$(value "SELECT current_database()")

# Testes de amostra: um estável e outro com pg_sleep(AMOSTRA_SLEEP)
mkdir -p "$WORK/amostra"
cat > "$WORK/amostra/test_amostra.sh" <<EOF
source "$ROOT/tests/lib.sh"
expect_ok "pg_sleep injetado" "SELECT pg_sleep(\${AMOSTRA_SLEEP:-0})"
finish
EOF
cat > "$WORK/amostra/test_estavel.sh" <<EOF
source "$ROOT/tests/lib.sh"
expect_value "consulta estável" "1" "SELECT 1"
finish
EOF

nested_run() {   # nested_run <json> <sleep>
    AMOSTRA_SLEEP=$2 INSTALL=none TEST_DB="${DB}_orc" TIMINGS_JSON="$1" \
        "$ROOT/tests/run.sh" "$WORK/amostra/test_amostra.sh" "$WORK/amostra/test_estavel.sh" 2>&1
}
compare() { python3 "$ROOT/scripts/compare_timings.py" "$@" 2>&1; }
json_get() { python3 -c 'import json,sys; d=json.load(open(sys.argv[1])); print(eval(sys.argv[2], {"d": d}))' "$@" 2>&1; }

# ------------------------------------------------------------------------------
section "tests/run.sh grava o tempo de cada arquivo"
out=$(nested_run "$WORK/base.json" 0); rc=$?
if [[ $rc -eq 0 && -s "$WORK/base.json" ]]; then pass "run.sh com INSTALL=none gera o JSON"
else fail "run.sh com INSTALL=none gera o JSON" "$out"; fi
got=$(json_get "$WORK/base.json" 'sorted(d["files"])')
[[ "$got" == "['test_amostra.sh', 'test_estavel.sh']" ]] && pass "um registro por arquivo" || fail "um registro por arquivo" "$got"
got=$(json_get "$WORK/base.json" '(d["full_run"], d["install"], all(f["ok"] for f in d["files"].values()), d["total_seconds"] >= sum(f["seconds"] for f in d["files"].values()))')
[[ "$got" == "(False, 'none', True, True)" ]] && pass "full_run, install, ok e total" || fail "full_run, install, ok e total" "$got"

out=$(nested_run "$WORK/head.json" 2.5)
got=$(json_get "$WORK/head.json" 'd["files"]["test_amostra.sh"]["seconds"] >= 2.5 and d["files"]["test_estavel.sh"]["seconds"] < 2')
[[ "$got" == "True" ]] && pass "o pg_sleep injetado aparece no tempo da amostra" || fail "o pg_sleep injetado aparece no tempo da amostra" "$got"$'\n'"$out"

# ------------------------------------------------------------------------------
section "comparador: regressão simulada"
LIMITS=(--warn-pct 50 --warn-seconds 1 --fail-pct 1000 --fail-seconds 60 --total-budget 600)
out=$(compare "$WORK/base.json" "$WORK/base.json" "${LIMITS[@]}"); rc=$?
[[ $rc -eq 0 ]] && ! grep -q "::warning" <<<"$out" && pass "sem regressão: sai 0 e sem aviso" || fail "sem regressão: sai 0 e sem aviso" "$out"

out=$(GITHUB_ACTIONS=true GITHUB_STEP_SUMMARY="$WORK/summary.md" compare "$WORK/base.json" "$WORK/head.json" "${LIMITS[@]}"); rc=$?
[[ $rc -eq 0 ]] && pass "regressão abaixo do limite de falha: só avisa (sai 0)" || fail "regressão abaixo do limite de falha: só avisa (sai 0)" "$out"
grep -qE '^::warning file=tests/test_amostra.sh[^:]*::' <<<"$out" && pass "anotação ::warning na amostra" || fail "anotação ::warning na amostra" "$out"
! grep -q 'test_estavel.sh.*::' <<<"$out" && pass "nenhum aviso no teste estável" || fail "nenhum aviso no teste estável" "$out"
grep -q '| `test_amostra.sh` |' "$WORK/summary.md" 2>/dev/null && pass "tabela no resumo do job (GITHUB_STEP_SUMMARY)" || fail "tabela no resumo do job (GITHUB_STEP_SUMMARY)" "$(cat "$WORK/summary.md" 2>&1)"

out=$(compare "$WORK/base.json" "$WORK/head.json" --warn-pct 50 --warn-seconds 1 --fail-pct 100 --fail-seconds 2 --total-budget 600); rc=$?
[[ $rc -eq 1 ]] && grep -q "test_amostra.sh" <<<"$out" && pass "acima do limite de falha: sai 1" || fail "acima do limite de falha: sai 1 (rc=$rc)" "$out"

out=$(TIMING_FAIL_PCT=100 TIMING_FAIL_SECONDS=2 compare "$WORK/base.json" "$WORK/head.json"); rc=$?
[[ $rc -eq 1 ]] && pass "limites configuráveis por variável de ambiente" || fail "limites configuráveis por variável de ambiente (rc=$rc)" "$out"

out=$(compare "$WORK/base.json" "$WORK/head.json" "${LIMITS[@]/600/2}"); rc=$?
[[ $rc -eq 1 ]] && grep -q "passou do orçamento" <<<"$out" && pass "suíte acima do orçamento: sai 1" || fail "suíte acima do orçamento: sai 1 (rc=$rc)" "$out"

out=$(GITHUB_ACTIONS=true compare "$WORK/nao_existe.json" "$WORK/head.json" "${LIMITS[@]}"); rc=$?
[[ $rc -eq 0 ]] && grep -q "::notice" <<<"$out" && pass "sem base do main: avisa e não falha" || fail "sem base do main: avisa e não falha (rc=$rc)" "$out"

out=$(compare "" "$WORK/head.json" "${LIMITS[@]}"); rc=$?
[[ $rc -eq 0 ]] && pass "base vazia (artefato não baixado): não falha" || fail "base vazia (artefato não baixado): não falha (rc=$rc)" "$out"

# ------------------------------------------------------------------------------
section "scripts/profile_suite.sh"
cat > "$WORK/amostra/test_motor.sh" <<EOF
source "$ROOT/tests/lib.sh"
sql "CREATE SCHEMA t_pf; CREATE PROCEDURE t_pf.nap(p DATE) LANGUAGE sql AS \\\$\\\$ SELECT pg_sleep(0.1) \\\$\\\$" >/dev/null
deploy "\$(spec pf_dag '[{"task_name":"pf_t","call_fn":"t_pf.nap"}]')"
expect_ok "run" "CALL conduit.run('pf_dag', '2024-01-01')"
expect_ok "consulta lenta" "SELECT pg_sleep(0.2)"
finish
EOF
out=$(TEST_DB="${DB}_prof" PROFILE_REPORT="$WORK/perfil.md" TOP_N=10 \
      "$ROOT/scripts/profile_suite.sh" "$WORK/amostra/test_motor.sh" 2>&1); rc=$?
[[ $rc -eq 0 && -s "$WORK/perfil.md" ]] && pass "gera o relatório" || fail "gera o relatório (rc=$rc)" "$out"
grep -q '^## Rotinas por tempo próprio' "$WORK/perfil.md" 2>/dev/null \
  && grep -qE '^\| `(conduit|dag_engine)\.[a-z_]+` \|' "$WORK/perfil.md" \
  && pass "rotinas do motor por self_time" || fail "rotinas do motor por self_time" "$(head -60 "$WORK/perfil.md" 2>&1)"
grep -qE '^\| `test_motor.sh` \|' "$WORK/perfil.md" 2>/dev/null && pass "tempo por arquivo de teste" || fail "tempo por arquivo de teste" "$(head -40 "$WORK/perfil.md" 2>&1)"

PGSS=$(value "SELECT current_setting('shared_preload_libraries') ~ 'pg_stat_statements'")
if [[ "$PGSS" == "t" ]]; then
    grep -q '^## Consultas por tempo total' "$WORK/perfil.md" && grep -q 'pg_sleep' "$WORK/perfil.md" \
      && pass "pg_stat_statements: consultas por tempo total" || fail "pg_stat_statements: consultas por tempo total" "$(head -60 "$WORK/perfil.md" 2>&1)"
else
    grep -q 'pg_stat_statements indisponível' "$WORK/perfil.md" 2>/dev/null \
      && pass "sem pg_stat_statements: o relatório avisa" || fail "sem pg_stat_statements: o relatório avisa" "$(head -30 "$WORK/perfil.md" 2>&1)"
fi
grep -qE '^## Planos (capturados|não capturados)' "$WORK/perfil.md" 2>/dev/null \
  && pass "seção de planos (ou o motivo de não haver)" || fail "seção de planos (ou o motivo de não haver)" "$(tail -30 "$WORK/perfil.md" 2>&1)"
expect_value "o banco do profiling é removido no fim" "0" "SELECT count(*) FROM pg_database WHERE datname = '${DB}_prof'"

finish
