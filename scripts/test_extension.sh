#!/bin/bash
# ==============================================================================
# Testes da extensão instalada: upgrade <versão anterior> → atual e pg_dump/restore
# ==============================================================================
#   PSQL="psql -U postgres" scripts/test_extension.sh <git-ref> <versão-anterior>
#
# Gera o script da versão anterior a partir do checkout <git-ref> (mesmo gerador),
# instala os dois scripts e o de upgrade (o script atual: ele é idempotente) no
# diretório de extensões, e então:
#   1. CREATE EXTENSION pg_conduit VERSION '<anterior>'; deploy e runs de um DAG de DAGs;
#   2. ALTER EXTENSION pg_conduit UPDATE: a versão muda, o histórico fica e uma run
#      nova passa; redeploy do mesmo manifest não cria versão;
#   3. os objetos da extensão atualizada são os mesmos de uma instalação nova
#      (mesma lista de membros e mesmo corpo de cada rotina e view);
#   4. a reinstalação (ALTER EXTENSION UPDATE para um script igual) mantém e reaplica a
#      configuração de nó do multi-primário (conduit.configure_node, #101);
#   5. pg_dump do banco atualizado e restore num banco vazio (com triggers desligados,
#      como o README orienta) trazem specs, runs, telemetria e a configuração de nó, e
#      uma run nova passa.
# Requer `make install` da versão atual e escrita em $(pg_config --sharedir)/extension.
# ==============================================================================
set -euo pipefail
REF=${1:?git ref da versão anterior}
OLD=${2:?número da versão anterior}
SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
ROOT="$(dirname "$SCRIPT_DIR")"
source "$SCRIPT_DIR/psql_cmd.sh"
PSQL=$(direct_psql "${PSQL:-psql}")
PG_DUMP="${PG_DUMP:-${PSQL/psql/pg_dump}}"
EXTDIR="$(pg_config --sharedir)/extension"
NEW=$(sed -n "s/^default_version = '\(.*\)'/\1/p" "$ROOT/pg_conduit.control")
[[ -f "$EXTDIR/pg_conduit--$NEW.sql" ]] || { echo "❌ rode make install antes ($EXTDIR/pg_conduit--$NEW.sql)"; exit 1; }

WORK=$(mktemp -d)
cleanup() {
    rm -rf "$WORK" "$EXTDIR/pg_conduit--$OLD.sql" "$EXTDIR/pg_conduit--$OLD--$NEW.sql" "$EXTDIR/pg_conduit--$NEW--$NEW.reapply.sql"
    for db in conduit_upg conduit_new conduit_rst; do $PSQL -X -q -c "DROP DATABASE IF EXISTS $db WITH (FORCE)" >/dev/null 2>&1 || true; done
}
trap cleanup EXIT
git -C "$ROOT" archive "$REF" | tar -x -C "$WORK"
# Sem versões publicadas ainda, a anterior é simulada: o checkout de <git-ref> com o corpo
# de toda rotina PL/pgSQL alterado (um comentário depois do BEGIN), para o upgrade ter de
# substituí-las. Com uma release publicada, passe a tag dela e SIMULATE_OLDER=0.
if [[ "${SIMULATE_OLDER:-1}" == "1" ]]; then
    for f in "$WORK"/engine/*.sql; do sed -i -E 's/^BEGIN\r?$/BEGIN -- versão anterior simulada/' "$f"; done
    echo "   versão anterior simulada: $(grep -c 'versão anterior simulada' "$WORK"/engine/*.sql | awk -F: '{s+=$2} END {print s}') rotinas com outro corpo"
fi
"$SCRIPT_DIR/build_extension.sh" "$WORK" > "$EXTDIR/pg_conduit--$OLD.sql"
cp "$EXTDIR/pg_conduit--$NEW.sql" "$EXTDIR/pg_conduit--$OLD--$NEW.sql"

db() { local d=$1; shift; $PSQL -X -q -At -v ON_ERROR_STOP=1 -d "$d" "$@"; }
FAILED=0
check() {  # <nome> <esperado> <obtido>
    if [[ "$3" == "$2" ]]; then echo "    ✅ $1"; else echo "    ❌ $1"; echo "       esperado: $2"; echo "       obtido:   $3"; FAILED=1; fi
}

for d in conduit_upg conduit_new conduit_rst; do
    $PSQL -X -q -c "DROP DATABASE IF EXISTS $d WITH (FORCE)" -c "CREATE DATABASE $d" >/dev/null
done
echo "◆ upgrade $OLD ($REF) → $NEW"
db conduit_upg -c "CREATE EXTENSION pg_conduit VERSION '$OLD' CASCADE" >/dev/null 2>&1
OLD_BODIES=$(db conduit_upg -c "SELECT count(*) FROM pg_proc WHERE prosrc LIKE '%versão anterior simulada%'")
check "instala a versão anterior" "$OLD" "$(db conduit_upg -c "SELECT extversion FROM pg_extension WHERE extname = 'pg_conduit'")"

MANIFESTS="
CREATE SCHEMA app;
CREATE TABLE app.t (d DATE, n INT);
CREATE PROCEDURE app.carga(p DATE) LANGUAGE sql AS \$\$ INSERT INTO app.t VALUES (p, 1) \$\$;
CALL conduit.deploy('{\"name\": \"upg_filho\", \"tasks\": [{\"task_name\": \"carga\", \"call_fn\": \"app.carga\"}]}');
CALL conduit.deploy('{\"name\": \"upg_pai\", \"tasks\": [{\"task_name\": \"t\", \"trigger\": \"upg_filho\"}]}');"
db conduit_upg >/dev/null 2>"$WORK/deploy.log" <<<"$MANIFESTS" || { echo "    ❌ deploy na versão anterior falhou"; grep -E "ERROR" "$WORK/deploy.log" | head -3; exit 1; }
db conduit_upg -c "CALL conduit.run('upg_pai', '2024-01-01')" >/dev/null 2>&1

db conduit_upg -c "ALTER EXTENSION pg_conduit UPDATE TO '$NEW'" >/dev/null 2>"$WORK/update.log" \
    || { echo "    ❌ ALTER EXTENSION UPDATE falhou"; grep -E "ERROR|LINE" "$WORK/update.log" | head -5; exit 1; }
check "ALTER EXTENSION UPDATE muda a versão" "$NEW" "$(db conduit_upg -c "SELECT extversion FROM pg_extension WHERE extname = 'pg_conduit'")"
check "o histórico fica (runs e versões)" "2|2" \
    "$(db conduit_upg -c "SELECT (SELECT count(*) FROM dag_engine.dag_runs) || '|' || (SELECT count(*) FROM dag_engine.dag_versions)")"
db conduit_upg -c "CALL conduit.run('upg_pai', '2024-01-02')" >/dev/null 2>&1 || true
check "uma run nova passa (pai e filho)" "SUCCESS,SUCCESS" \
    "$(db conduit_upg -c "SELECT string_agg(status, ',' ORDER BY dag_name) FROM dag_engine.dag_runs WHERE run_date = '2024-01-02'")"
db conduit_upg -c "CALL conduit.deploy('{\"name\": \"upg_filho\", \"tasks\": [{\"task_name\": \"carga\", \"call_fn\": \"app.carga\"}]}')" >/dev/null 2>&1
check "redeploy do mesmo manifest não cria versão" "1" \
    "$(db conduit_upg -c "SELECT count(*) FROM dag_engine.dag_versions WHERE dag_name = 'upg_filho'")"

# Objetos da extensão (descrição + corpo das rotinas/views): atualizada = instalação nova
db conduit_new -c "CREATE EXTENSION pg_conduit CASCADE" >/dev/null 2>&1
MEMBERS="
SELECT pg_describe_object(d.classid, d.objid, d.objsubid)
       || COALESCE(' ' || md5(p.prosrc), '') || COALESCE(' ' || md5(pg_get_viewdef(c.oid)), '')
FROM pg_depend d
LEFT JOIN pg_proc p ON d.classid = 'pg_proc'::regclass AND p.oid = d.objid
LEFT JOIN pg_class c ON d.classid = 'pg_class'::regclass AND c.oid = d.objid AND c.relkind IN ('v', 'm')
WHERE d.refclassid = 'pg_extension'::regclass AND d.deptype = 'e'
  AND d.refobjid = (SELECT oid FROM pg_extension WHERE extname = 'pg_conduit')
ORDER BY 1"
db conduit_upg -c "$MEMBERS" > "$WORK/upg.txt"
db conduit_new -c "$MEMBERS" > "$WORK/new.txt"
check "mesmos objetos de uma instalação nova ($(wc -l < "$WORK/new.txt") membros; $OLD_BODIES rotinas substituídas)" "" "$(diff "$WORK/new.txt" "$WORK/upg.txt" | head -10)"

echo "◆ reinstalação mantém a configuração de nó (#101)"
# Uma sequência fora do intercalamento simula a de uma tabela nova do motor
cp "$EXTDIR/pg_conduit--$NEW.sql" "$EXTDIR/pg_conduit--$NEW--$NEW.reapply.sql"
db conduit_new -c "SELECT count(*) FROM conduit.configure_node(1, 2)" >/dev/null
db conduit_new -c "ALTER SEQUENCE dag_engine.dag_runs_run_id_seq INCREMENT BY 1" >/dev/null
db conduit_new -c "ALTER EXTENSION pg_conduit UPDATE TO '$NEW.reapply'" >/dev/null 2>"$WORK/reapply.log" \
    || { echo "    ❌ ALTER EXTENSION UPDATE (reinstalação) falhou"; grep -E "ERROR|LINE" "$WORK/reapply.log" | head -5; exit 1; }
check "configuração mantida e toda sequência do motor intercalada de novo" "1|2|true" \
    "$(db conduit_new -c "SELECT node_index || '|' || node_count || '|' || ids_interleaved FROM dag_engine.fn_node_ids_status()")"

echo "◆ pg_dump/restore"
db conduit_upg -c "SELECT count(*) FROM conduit.configure_node(1, 2)" >/dev/null
COUNTS="SELECT (SELECT count(*) FROM dag_engine.dag_versions) || '|' || (SELECT count(*) FROM dag_engine.dag_runs)
               || '|' || (SELECT count(*) FROM dag_engine.state_transitions) || '|' || (SELECT count(*) FROM dag_medallion.fato_task_exec)"
BEFORE=$(db conduit_upg -c "$COUNTS")
$PG_DUMP -d conduit_upg > "$WORK/dump.sql" 2>"$WORK/dump.log" || { echo "    ❌ pg_dump falhou"; tail -3 "$WORK/dump.log"; exit 1; }
PGOPTIONS='-c session_replication_role=replica' db conduit_rst -f "$WORK/dump.sql" >/dev/null 2>"$WORK/restore.log" \
    || { echo "    ❌ restore falhou"; grep ERROR "$WORK/restore.log" | head -3; exit 1; }
check "restore traz versões, runs, transições e telemetria ($BEFORE)" "$BEFORE" "$(db conduit_rst -c "$COUNTS")"
db conduit_rst -c "CALL conduit.run('upg_pai', '2024-01-03')" >/dev/null 2>&1 || true
check "uma run nova passa no banco restaurado" "SUCCESS,SUCCESS" \
    "$(db conduit_rst -c "SELECT string_agg(status, ',' ORDER BY dag_name) FROM dag_engine.dag_runs WHERE run_date = '2024-01-03'")"
# O dump de uma extensão traz o valor das sequências, não o INCREMENT BY: configure_node
# de novo (com a configuração restaurada) volta a intercalá-las
check "a configuração de nó vem no dump" "1|2" \
    "$(db conduit_rst -c "SELECT node_index || '|' || node_count FROM dag_engine.node_config")"
db conduit_rst -c "SELECT count(*) FROM conduit.configure_node(1, 2)" >/dev/null
check "configure_node a reaplica no banco restaurado" "true" \
    "$(db conduit_rst -c "SELECT ids_interleaved FROM dag_engine.fn_node_ids_status()")"

[[ $FAILED -eq 0 ]] && echo "✅ extensão ok (upgrade $OLD → $NEW, reinstalação, dump/restore)" || { echo "❌ testes da extensão com falhas"; exit 1; }
