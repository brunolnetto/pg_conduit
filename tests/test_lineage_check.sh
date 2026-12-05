#!/bin/bash
# ==============================================================================
# dependencies × linhagem de tabelas (fn_lineage_findings, conduit.lineage_check e a
# chave "lineage_check" do manifest): dependência faltando no DAG (A), DAGs fora de
# ordem num orquestrador (B), dependência sem tabela em comum (C), leitura via view,
# FK, leitura da tabela que a própria task escreve e tasks particionadas.
# ==============================================================================
source "$(dirname "${BASH_SOURCE[0]}")/lib.sh"

DAGS=(ln_orch ln_a ln_view ln_slices ln_chunk ln_fk ln_ctrl ln_w ln_r ln_ver ln_novo)
reset_dags "${DAGS[@]}"

sql_script >/dev/null <<'SQL'
DROP SCHEMA IF EXISTS t_lin CASCADE;
CREATE SCHEMA t_lin;
CREATE TABLE t_lin.raw  (d DATE, k TEXT, v INT);
CREATE TABLE t_lin.stg  (d DATE, k TEXT, v INT);
CREATE TABLE t_lin.out  (d DATE, k TEXT, v INT);
CREATE TABLE t_lin.acc  (d DATE, k TEXT, n INT);
CREATE TABLE t_lin.pai  (id INT PRIMARY KEY);
CREATE TABLE t_lin.filho (id INT, pai_id INT REFERENCES t_lin.pai (id));
CREATE VIEW t_lin.v_stg AS SELECT d, k, v FROM t_lin.stg;

CREATE PROCEDURE t_lin.load_raw(p DATE) LANGUAGE sql AS $$
    INSERT INTO t_lin.raw VALUES (p, 'a', 1);
$$;
CREATE PROCEDURE t_lin.build_stg(p DATE) LANGUAGE sql AS $$
    DELETE FROM t_lin.stg WHERE d = p;
    INSERT INTO t_lin.stg SELECT d, k, v FROM t_lin.raw WHERE d = p;
$$;
-- lê stg através da view
CREATE PROCEDURE t_lin.build_out(p DATE) LANGUAGE sql AS $$
    INSERT INTO t_lin.out SELECT d, k, v FROM t_lin.v_stg WHERE d = p;
$$;
-- duas tasks donas de fatias disjuntas de out (DELETE FROM também é visto como leitura)
CREATE PROCEDURE t_lin.slice_a(p DATE) LANGUAGE sql AS $$
    DELETE FROM t_lin.out WHERE d = p AND k = 'a';
    INSERT INTO t_lin.out VALUES (p, 'a', 1);
$$;
CREATE PROCEDURE t_lin.slice_b(p DATE) LANGUAGE sql AS $$
    DELETE FROM t_lin.out WHERE d = p AND k = 'b';
    INSERT INTO t_lin.out VALUES (p, 'b', 2);
$$;
-- Yesterday + Today particionado: cada chunk lê e escreve acc
CREATE PROCEDURE t_lin.accumulate(p DATE) LANGUAGE sql AS $$
    INSERT INTO t_lin.acc
    SELECT p, k, n + 1 FROM t_lin.acc WHERE d = p - 1 AND conduit.in_chunk(k);
$$;
CREATE PROCEDURE t_lin.load_pai(p DATE) LANGUAGE sql AS $$
    INSERT INTO t_lin.pai VALUES (1) ON CONFLICT DO NOTHING;
$$;
CREATE PROCEDURE t_lin.load_filho(p DATE) LANGUAGE sql AS $$
    INSERT INTO t_lin.filho VALUES (1, 1);
$$;
SQL

t() { printf '{"task_name":"%s","call_fn":"t_lin.%s"%s}' "$1" "$2" "${3:+,\"dependencies\":[$3]}"; }
findings() { echo "SELECT COALESCE(string_agg(finding || ':' || task_name || '>' || dependency || ':' || COALESCE(table_name, '-'), ',' ORDER BY 1), '')
                   FROM conduit.lineage_check('$1')"; }
validate() { sql "SELECT conduit.validate_spec('${1//\'/\'\'}')"; }

section "A: dependência faltando no mesmo DAG"
A_TASKS="[$(t ln_a_raw load_raw),$(t ln_a_stg build_stg)]"
A_SPEC=$(spec ln_a "$A_TASKS" '"allow_disconnected": true')
expect_match "deploy avisa a dependência faltando (WARNING)" \
    'WARNING:.*linhagem de tabelas: ln_a_stg lê t_lin.raw, escrita por ln_a_raw' "$(deploy_sql "$A_SPEC")"
expect_value "lineage_check lista MISSING_DEPENDENCY com a tabela" \
    "MISSING_DEPENDENCY:ln_a_stg>ln_a_raw:t_lin.raw" "$(findings ln_a)"
expect_error "\"strict\" recusa o deploy" "dependência\(s\) faltando pela linhagem.*ln_a_stg lê t_lin.raw" \
    "$(deploy_sql "$(spec ln_a "$A_TASKS" '"allow_disconnected": true, "lineage_check": "strict"')")"
out=$(validate "$(spec ln_a "$A_TASKS" '"allow_disconnected": true, "lineage_check": "off"')")
if grep -q "linhagem" <<<"$out"; then fail "\"off\" não confere" "$out"; else pass "\"off\" não confere"; fi
deploy "$(spec ln_a "[$(t ln_a_raw load_raw),$(t ln_a_stg build_stg '"ln_a_raw"')]" '"lineage_check": "strict"')"
expect_value "com a dependência declarada: nenhum achado, e strict aceita" "" "$(findings ln_a)"

expect_value "fn_lineage_findings confere um spec sem deploy" "MISSING_DEPENDENCY|ln_a_stg|ln_a_raw|t_lin.raw" \
    "SELECT finding || '|' || task_name || '|' || dependency || '|' || table_name
     FROM dag_engine.fn_lineage_findings('${A_SPEC//\'/\'\'}'::jsonb)"

section "Leitura via view e dependência transitiva"
deploy "$(spec ln_view "[$(t ln_v_raw load_raw),$(t ln_v_stg build_stg '"ln_v_raw"'),$(t ln_v_out build_out '"ln_v_raw"')]")"
expect_value "ler a view é ler a tabela sob ela (e a dependência de raw fica só de ordem)" \
    "MISSING_DEPENDENCY:ln_v_out>ln_v_stg:t_lin.stg,NO_SHARED_TABLE:ln_v_out>ln_v_raw:-" "$(findings ln_view)"
deploy "$(spec ln_view "[$(t ln_v_raw load_raw),$(t ln_v_stg build_stg '"ln_v_raw"'),$(t ln_v_out build_out '"ln_v_stg"')]")"
expect_value "dependência transitiva basta (out → stg → raw)" "" "$(findings ln_view)"

section "Regras: tabela da própria task e chunks"
deploy "$(spec ln_slices "[$(t ln_s_a slice_a),$(t ln_s_b slice_b)]" '"allow_disconnected": true, "lineage_check": "strict"')"
expect_value "tasks com fatias disjuntas da mesma tabela: sem achado" "" "$(findings ln_slices)"
deploy "$(spec ln_chunk '[{"task_name":"ln_c_acc","call_fn":"t_lin.accumulate","chunk_config":{"buckets":3,"method":"hash"}}]' '"lineage_check": "strict"')"
expect_value "task particionada que lê o que escreve: chunks não dependem uns dos outros" "" "$(findings ln_chunk)"

section "C: dependência sem tabela em comum"
deploy "$(spec ln_fk "[$(t ln_f_pai load_pai),$(t ln_f_filho load_filho '"ln_f_pai"')]")"
expect_value "chave estrangeira conta como tabela em comum" "" "$(findings ln_fk)"
C_SPEC=$(spec ln_ctrl "[$(t ln_k_pai load_pai),$(t ln_k_raw load_raw '"ln_k_pai"')]" '"lineage_check": "strict"')
expect_match "dependência só de ordem: NOTICE, sem recusar (nem com strict)" \
    'NOTICE:.*sem tabela em comum.*ln_k_raw → ln_k_pai' "$(deploy_sql "$C_SPEC")"
expect_value "lineage_check lista NO_SHARED_TABLE" "NO_SHARED_TABLE:ln_k_raw>ln_k_pai:-" "$(findings ln_ctrl)"
expect_ok "task sem linhagem (proc_noop) não gera achado" \
    "$(deploy_sql "$(spec ln_ctrl "[$(t ln_k_pai load_pai),{\"task_name\":\"ln_k_noop\",\"call_fn\":\"dag_engine.proc_noop\",\"dependencies\":[\"ln_k_pai\"]}]")")"
expect_value "… e lineage_check fica vazio" "" "$(findings ln_ctrl)"

section "B: orquestrador dispara o leitor antes do escritor"
deploy "$(spec ln_w "[$(t ln_w_raw load_raw),$(t ln_w_stg build_stg '"ln_w_raw"')]")"
deploy "$(spec ln_r "[$(t ln_r_out build_out)]")"
ORCH_TASKS='[{"task_name":"ln_o_r","trigger":"ln_r"},{"task_name":"ln_o_w","trigger":"ln_w"}]'
expect_match "deploy do orquestrador avisa a ordem entre os DAGs" \
    'WARNING:.*ln_o_r lê t_lin.stg, escrita por ln_o_w \(o DAG ln_r lê, o DAG ln_w escreve\)' \
    "$(deploy_sql "$(spec ln_orch "$ORCH_TASKS" '"allow_disconnected": true')")"
expect_value "lineage_check lista MISSING_DAG_ORDER" "MISSING_DAG_ORDER:ln_o_r>ln_o_w:t_lin.stg" "$(findings ln_orch)"
expect_error "\"strict\" recusa o orquestrador" "ln_o_r lê t_lin.stg, escrita por ln_o_w" \
    "$(deploy_sql "$(spec ln_orch "$ORCH_TASKS" '"allow_disconnected": true, "lineage_check": "strict"')")"
deploy "$(spec ln_orch '[{"task_name":"ln_o_w","trigger":"ln_w"},{"task_name":"ln_o_r","trigger":"ln_r","dependencies":["ln_o_w"]}]' '"lineage_check": "strict"')"
expect_value "com o escritor antes do leitor: nenhum achado" "" "$(findings ln_orch)"

section "Chave lineage_check e versões"
expect_error "valor inválido" '"lineage_check" inválido' \
    "SELECT conduit.validate_spec('$(spec ln_ver "[$(t ln_ver_a load_raw)]" '"lineage_check": "sim"')')"
deploy "$(spec ln_ver "[$(t ln_ver_a load_raw)]")"
deploy "$(spec ln_ver "[$(t ln_ver_a load_raw)]" '"lineage_check": "warn"')"
expect_value "\"warn\" explícito é o default: não cria versão" "1" \
    "SELECT count(*) FROM conduit.versions WHERE dag_name = 'ln_ver'"
deploy "$(spec ln_ver "[$(t ln_ver_a load_raw)]" '"lineage_check": "off"')"
expect_value "mudar lineage_check é PATCH" "v1.0.0,v1.0.1" \
    "SELECT string_agg(version, ',' ORDER BY version_id) FROM conduit.versions WHERE dag_name = 'ln_ver'"
expect_error "lineage_check de DAG inexistente" 'DAG "ln_nada" não encontrado' "SELECT * FROM conduit.lineage_check('ln_nada')"

section "conduit.lineage_check(spec): achados antes do deploy (#40)"
findings_spec() { echo "SELECT COALESCE(string_agg(finding || ':' || task_name || '>' || dependency || ':' || COALESCE(table_name, '-'), ',' ORDER BY 1), '')
                        FROM conduit.lineage_check('${1//\'/\'\'}'::jsonb)"; }
NOVO="[$(t ln_n_raw load_raw),$(t ln_n_stg build_stg)]"
expect_value "spec de um DAG nunca deployado: dependência faltando" "MISSING_DEPENDENCY:ln_n_stg>ln_n_raw:t_lin.raw" \
    "$(findings_spec "$(spec ln_novo "$NOVO" '"allow_disconnected": true')")"
expect_value "… sem criar versão" "0" "SELECT count(*) FROM conduit.versions WHERE dag_name = 'ln_novo'"
expect_value "formato legado (array de tasks)" "MISSING_DEPENDENCY:ln_n_stg>ln_n_raw:t_lin.raw" "$(findings_spec "$NOVO")"
expect_value "orquestrador com o atalho trigger, fora de ordem" "MISSING_DAG_ORDER:ln_o_r>ln_o_w:t_lin.stg" \
    "$(findings_spec "$(spec ln_orch "$ORCH_TASKS" '"allow_disconnected": true')")"
deploy "$(spec ln_novo "$NOVO" '"allow_disconnected": true')"
expect_value "deployado (com aviso): o spec ativo dá o mesmo achado que a consulta por nome" "true|1" \
    "SELECT ((SELECT array_agg(f ORDER BY f) FROM conduit.lineage_check('ln_novo') f)
            IS NOT DISTINCT FROM
            (SELECT array_agg(f ORDER BY f) FROM conduit.lineage_check((SELECT spec FROM conduit.versions
                                                                       WHERE dag_name = 'ln_novo' AND is_active)) f))
           || '|' || (SELECT count(*) FROM conduit.lineage_check('ln_novo'))"
expect_error "spec sem tasks" 'conduit.lineage_check: spec sem "tasks"' "SELECT * FROM conduit.lineage_check('{\"name\": \"x\"}'::jsonb)"

reset_dags "${DAGS[@]}"
sql "DROP SCHEMA t_lin CASCADE" >/dev/null
finish
