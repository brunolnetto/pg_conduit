#!/bin/bash
# ==============================================================================
# Gera o script da extensão (CREATE EXTENSION pg_conduit) a partir do motor
# ==============================================================================
#   scripts/build_extension.sh [raiz-do-projeto] > sql/pg_conduit--<versão>.sql
#
# O motor é um só: pg_conduit.sql (\ir dos módulos de engine/) instala por script e
# este gerador monta a extensão a partir dos mesmos arquivos. Diferenças:
#   - dblink vem do `requires` do pg_conduit.control e o pg_cron continua opcional
#     (CREATE EXTENSION é proibido dentro do script de uma extensão): saem o
#     CREATE EXTENSION dblink e o bloco DO que tenta criar o pg_cron;
#   - no fim, as tabelas do motor entram no pg_dump (pg_extension_config_dump).
# O script inteiro é idempotente, então também serve de upgrade (ver Makefile).
# A raiz é parâmetro para gerar a partir de outro checkout (teste de upgrade no CI).
# ==============================================================================
set -euo pipefail
SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
ROOT="${1:-$(dirname "$SCRIPT_DIR")}"
# shellcheck source=expand_sql.sh
source "$SCRIPT_DIR/expand_sql.sh"

TMP=$(mktemp); trap 'rm -f "$TMP"' EXIT
echo '\echo Use "CREATE EXTENSION pg_conduit" to load this file. \quit'
# awk: tira a linha do dblink e o bloco DO (até "END $$;") cuja 3ª linha cria o pg_cron
expand_sql "$ROOT/pg_conduit.sql" | awk '
    $0 == "CREATE EXTENSION IF NOT EXISTS dblink;" { dblink++; next }
    skip { if ($0 == "END $$;") skip = 0; next }
    held == 2 { if ($0 == "    CREATE EXTENSION IF NOT EXISTS pg_cron;") { cron++; skip = 1; held = 0; next }
                print buf1; print buf2; held = 0 }
    held == 1 { if ($0 ~ /^BEGIN/) { buf2 = $0; held = 2; next } print buf1; held = 0 }
    $0 == "DO $$" { buf1 = $0; held = 1; next }
    { print }
    END { if (dblink != 1 || cron != 1) { print "build_extension: motor com formato inesperado (dblink=" dblink+0 ", pg_cron=" cron+0 ")" > "/dev/stderr"; exit 1 } }
' > "$TMP"
if grep -qiE '^\s*CREATE EXTENSION' "$TMP" || grep -qE '^\\' "$TMP"; then
    echo "build_extension: sobrou CREATE EXTENSION ou meta-comando do psql" >&2; exit 1
fi
cat "$TMP"
cat <<'SQL'

-- ==============================================================================
-- pg_dump: as tabelas do motor guardam dados do usuário (specs versionados, runs,
-- telemetria, registro de camadas). Tabelas de extensão ficam fora do dump, a menos
-- que marcadas aqui; as sequences dos SERIAL vão junto. Ficam de fora as tabelas que o
-- próprio script popula (dim_error_class, time_spine, engine_queries) e as versões
-- semânticas do motor (engine/18): o restore as recria. Só membros
-- da extensão: as tabelas que o motor cria depois, em uso (consultas salvas
-- materializadas, dag_medallion.gold_sq_*), não são da extensão e o pg_dump já as leva.
-- ==============================================================================
DO $$
DECLARE r RECORD;
BEGIN
    FOR r IN
        SELECT c.oid, n.nspname, c.relname FROM pg_class c JOIN pg_namespace n ON n.oid = c.relnamespace
        WHERE n.nspname IN ('dag_engine', 'dag_medallion', 'dag_semantic', 'conduit')
          AND c.relkind IN ('r', 'S')
          AND c.relname NOT IN ('dim_error_class', 'dim_error_class_error_class_sk_seq', 'time_spine', 'engine_queries')
          AND EXISTS (SELECT 1 FROM pg_depend d
                      WHERE d.classid = 'pg_class'::regclass AND d.objid = c.oid AND d.deptype = 'e')
        ORDER BY c.relkind DESC, c.oid
    LOOP
        -- Versões semânticas: só as do usuário; as do motor (engine_*, version_id < 0) o
        -- próprio script recria no restore. Pelo nome (não ::regclass): o script de uma
        -- versão antiga, sem a tabela, sai do mesmo gerador (scripts/test_extension.sh)
        PERFORM pg_catalog.pg_extension_config_dump(r.oid::regclass,
            CASE WHEN (r.nspname, r.relname) = ('dag_semantic', 'semantic_versions') THEN 'WHERE version_id > 0' ELSE '' END);
    END LOOP;
END $$;
SQL
