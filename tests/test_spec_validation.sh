#!/bin/bash
# ==============================================================================
# Validação de manifest (fn_validate_spec, fn_validate_single_graph, ciclos,
# call_args, schedule), call_args pela aridade (fn_default_call_args) e renderização de
# chamadas (fn_render_call_arg, fn_build_call_sql)
# ==============================================================================
source "$(dirname "${BASH_SOURCE[0]}")/lib.sh"

DAGS=(sv_ok sv_bad sv_args sv_sched sv_disc sv_cycle sv_fn sv_noop sv_arity)
reset_dags "${DAGS[@]}"

bad() {  # bad <nome> <regex> <manifest>
    expect_error "$1" "$2" "$(deploy_sql "$3")"
}
T_OK='{"task_name":"sv_bad_a","call_fn":"t.ok"}'

section "Forma do manifest"
bad "manifest sem name é recusado" 'campo "name" é obrigatório' '{"tasks":[{"task_name":"sv_bad_a","call_fn":"t.ok"}]}'
bad "tasks vazio é recusado" '"tasks" deve ser um array não vazio' '{"name":"sv_bad","tasks":[]}'
bad "tasks que não é array é recusado" '"tasks" deve ser um array não vazio' '{"name":"sv_bad","tasks":{"a":1}}'
bad "chave desconhecida no manifest é recusada e lista as aceitas" 'chave\(s\) desconhecida\(s\) no manifest: owner' \
    "$(spec sv_bad "[$T_OK]" '"owner": "eu"')"
bad "allow_disconnected não booleano é recusado" '"allow_disconnected" deve ser true ou false' \
    "$(spec sv_bad "[$T_OK]" '"allow_disconnected": "sim"')"

section "Forma das tasks"
bad "task que não é objeto é recusada" 'a task #1 não é um objeto JSON' "$(spec sv_bad '["sv_bad_a"]')"
bad "task sem call_fn é recusada" '"task_name" e "call_fn" são obrigatórios' "$(spec sv_bad '[{"task_name":"sv_bad_a"}]')"
bad "task sem task_name é recusada" '"task_name" e "call_fn" são obrigatórios e devem ser texto \(task #1\)' "$(spec sv_bad '[{"call_fn":"t.ok"}]')"
bad "chave desconhecida na task (depends_on) é recusada" 'chave\(s\) desconhecida\(s\) na task "sv_bad_a": depends_on' \
    "$(spec sv_bad '[{"task_name":"sv_bad_a","call_fn":"t.ok","depends_on":["x"]}]')"
bad "task_name longo demais é recusado" 'tem 91 caracteres \(máximo 90\)' \
    "$(spec sv_bad "[{\"task_name\":\"sv_$(printf 'x%.0s' {1..88})\",\"call_fn\":\"t.ok\"}]")"
bad "dependencies que não é array é recusado" '"dependencies" da task "sv_bad_a" deve ser um array' \
    "$(spec sv_bad '[{"task_name":"sv_bad_a","call_fn":"t.ok","dependencies":"x"}]')"
bad "dependência que não é texto é recusada" '"dependencies" da task "sv_bad_a" deve ser um array de nomes' \
    "$(spec sv_bad '[{"task_name":"sv_bad_a","call_fn":"t.ok","dependencies":[1]}]')"
bad "call_args que não é array é recusado" '"call_args" da task "sv_bad_a" deve ser um array' \
    "$(spec sv_bad '[{"task_name":"sv_bad_a","call_fn":"t.ok","call_args":"$1"}]')"
bad "max_retries como texto é recusado" '"max_retries" da task "sv_bad_a" deve ser um inteiro >= 0 \(recebido: "2"\)' \
    "$(spec sv_bad '[{"task_name":"sv_bad_a","call_fn":"t.ok","max_retries":"2"}]')"
bad "retry_delay_seconds negativo é recusado" '"retry_delay_seconds" da task "sv_bad_a" deve ser um inteiro >= 0' \
    "$(spec sv_bad '[{"task_name":"sv_bad_a","call_fn":"t.ok","retry_delay_seconds":-1}]')"
bad "sla_ms_override fracionário é recusado" '"sla_ms_override" da task "sv_bad_a" deve ser um inteiro' \
    "$(spec sv_bad '[{"task_name":"sv_bad_a","call_fn":"t.ok","sla_ms_override":1.5}]')"
bad "layer que não é texto é recusado" '"layer" da task "sv_bad_a" deve ser texto' \
    "$(spec sv_bad '[{"task_name":"sv_bad_a","call_fn":"t.ok","layer":1}]')"
bad "medallion_layer (sinônimo de layer) que não é texto é recusado" '"layer" da task "sv_bad_a" deve ser texto' \
    "$(spec sv_bad '[{"task_name":"sv_bad_a","call_fn":"t.ok","medallion_layer":1}]')"
bad "layer e medallion_layer com valores diferentes são recusados" \
    'declara "layer" \("Silver"\) e "medallion_layer" \("GOLD"\) com valores diferentes' \
    "$(spec sv_bad '[{"task_name":"sv_bad_a","call_fn":"t.ok","layer":"Silver","medallion_layer":"GOLD"}]')"
expect_ok "layer e medallion_layer com o mesmo valor (caixa diferente) são aceitos" \
    "SELECT conduit.validate_spec('$(spec sv_bad '[{"task_name":"sv_bad_a","call_fn":"t.ok","layer":"gold","medallion_layer":"GOLD"}]')')"

section "call_fn"
bad "call_fn sem schema é recusado" 'call_fn "ok" \(task "sv_bad_a"\) deve ter a forma "schema.rotina"' \
    "$(spec sv_bad '[{"task_name":"sv_bad_a","call_fn":"ok"}]')"
bad "call_fn com SQL embutido é recusado" 'deve ter a forma "schema.rotina"' \
    "$(spec sv_bad '[{"task_name":"sv_bad_a","call_fn":"t.ok(now()); DROP TABLE t.log; --"}]')"
bad "call_fn inexistente é recusado" 'call_fn "t.nao_existe" \(task "sv_bad_a"\) não existe' \
    "$(spec sv_bad '[{"task_name":"sv_bad_a","call_fn":"t.nao_existe"}]')"
bad "aridade errada mostra as assinaturas existentes" 'não aceita 3 argumento\(s\).*|Assinatura\(s\) existente\(s\): t.ok\(p date\)' \
    "$(spec sv_bad '[{"task_name":"sv_bad_a","call_fn":"t.ok","call_args":["$1","1","2"]}]')"
expect_error "HINT de aridade lista a assinatura" 'Assinatura\(s\) existente\(s\): t\.ok\(IN p date\)' \
    "$(deploy_sql "$(spec sv_bad '[{"task_name":"sv_bad_a","call_fn":"t.ok","call_args":[]}]')")"

section "call_args analisados no deploy (sem executar)"
bad "string que vira identificador inexistente falha no deploy" 'argumento #2 da task "sv_bad_a" \("rotulo_x"\) não é uma expressão SQL válida: column "rotulo_x" does not exist' \
    "$(spec sv_bad '[{"task_name":"sv_bad_a","call_fn":"t.echo","call_args":["$1","rotulo_x"]}]')"
expect_error "HINT sugere {\"literal\": ...}" 'Para passar texto use \{"literal": "valor"\}' \
    "$(deploy_sql "$(spec sv_bad '[{"task_name":"sv_bad_a","call_fn":"t.echo","call_args":["$1","rotulo_x"]}]')")"
bad "SQL sintaticamente inválido falha no deploy" 'argumento #1 .* não é uma expressão SQL válida: syntax error' \
    "$(spec sv_bad '[{"task_name":"sv_bad_a","call_fn":"t.ok","call_args":["$1 +"]}]')"
bad "objeto de argumento desconhecido é recusado" 'argumento #2 da task "sv_bad_a" inválido: \{"value": "x"\}' \
    "$(spec sv_bad '[{"task_name":"sv_bad_a","call_fn":"t.echo","call_args":["$1",{"value":"x"}]}]')"
bad "objeto com literal e sql juntos é recusado" 'argumento #2 da task "sv_bad_a" inválido' \
    "$(spec sv_bad '[{"task_name":"sv_bad_a","call_fn":"t.echo","call_args":["$1",{"literal":"x","sql":"1"}]}]')"
bad "array JSON como argumento é recusado" 'argumento #2 da task "sv_bad_a" não pode ser um array JSON' \
    "$(spec sv_bad '[{"task_name":"sv_bad_a","call_fn":"t.echo","call_args":["$1",[1,2]]}]')"
bad "tipo incompatível com a procedure falha no deploy" 'a chamada da task "sv_bad_a" não é compatível com "t.echo": t.echo\(unknown, integer\) does not exist' \
    "$(spec sv_bad '[{"task_name":"sv_bad_a","call_fn":"t.echo","call_args":["$1",42]}]')"
bad "tipo incompatível com a função falha no deploy" 'não é compatível com "t.fn_ok": t.fn_ok\(text\) does not exist' \
    "$(spec sv_bad '[{"task_name":"sv_bad_a","call_fn":"t.fn_ok","call_args":["$1::text"]}]')"
expect_value "nenhuma task de spec recusado foi gravada" "0" \
    "SELECT COUNT(*) FROM dag_engine.tasks WHERE dag_name = 'sv_bad'"

section "Formas de call_args aceitas"
deploy "$(spec sv_args '[
  {"task_name":"sv_args_literal","call_fn":"t.echo","call_args":["$1",{"literal":"it'"'"'s; DROP TABLE t.log"},{"literal":42}]},
  {"task_name":"sv_args_sql","call_fn":"t.echo","call_args":[{"sql":"$1::date - 1"},"upper('"'"'abc'"'"')",{"literal":null}],"dependencies":["sv_args_literal"]},
  {"task_name":"sv_args_scalar","call_fn":"t.typed","call_args":["$1",7,true],"dependencies":["sv_args_literal"]}
]')"
expect_ok "run com literal, sql, null, número e booleano" "CALL conduit.run('sv_args', '2024-03-10')"
expect_value "literal com aspas e ; é passado como texto (sem injeção)" "it's; DROP TABLE t.log|42" \
    "SELECT a || '|' || b FROM t.log WHERE task = 'echo' AND run_date = '2024-03-10'"
expect_value "{\"sql\": ...} substitui \$1 e é avaliado" "upper=ABC|b=" \
    "SELECT 'upper=' || a || '|b=' || COALESCE(b, '') FROM t.log WHERE task = 'echo' AND run_date = '2024-03-09'"
expect_value "número e booleano chegam como valores tipados" "7|true" \
    "SELECT a || '|' || b FROM t.log WHERE task = 'typed' AND run_date = '2024-03-10'"
expect_value "t.log continua existindo" "t" "SELECT to_regclass('t.log') IS NOT NULL"

section "fn_render_call_arg e fn_build_call_sql"
expect_value "string → SQL com \$1 substituído" "'2024-01-05'::date - 1" \
    "SELECT dag_engine.fn_render_call_arg('\"\$1::date - 1\"', '2024-01-05')"
expect_value "{\"literal\": texto} → literal escapado" "'it''s'" \
    "SELECT dag_engine.fn_render_call_arg('{\"literal\": \"it''s\"}', '2024-01-05')"
expect_value "{\"literal\": número} → literal entre aspas" "'42'" \
    "SELECT dag_engine.fn_render_call_arg('{\"literal\": 42}', '2024-01-05')"
expect_value "{\"literal\": null} → NULL" "NULL" \
    "SELECT dag_engine.fn_render_call_arg('{\"literal\": null}', '2024-01-05')"
expect_value "JSON null → NULL, número → número, booleano → TRUE" "NULL|3.5|TRUE" \
    "SELECT dag_engine.fn_render_call_arg('null', '2024-01-05') || '|' ||
            dag_engine.fn_render_call_arg('3.5', '2024-01-05') || '|' ||
            dag_engine.fn_render_call_arg('true', '2024-01-05')"
expect_value "tokens de chunk são substituídos" "'f' '2024-01-05 00:00:00' '2024-01-05 05:59:59'" \
    "SELECT dag_engine.fn_render_call_arg('{\"sql\": \"\$chunk_filter \$range_start \$range_end\"}', '2024-01-05',
                                          'f', '2024-01-05 00:00:00', '2024-01-05 05:59:59')"
expect_value "procedure gera CALL" "CALL t.echo('2024-01-05', 'x')" \
    "SELECT dag_engine.fn_build_call_sql('t.echo', '[\"\$1\", {\"literal\": \"x\"}]', '2024-01-05')"
expect_value "função gera SELECT" "SELECT t.fn_ok('2024-01-05')" \
    "SELECT dag_engine.fn_build_call_sql('t.fn_ok', NULL, '2024-01-05')"
expect_value "chunk hash recebe o predicado do bucket (hash mascarado, nunca negativo)" "CALL t.with_filter('2024-01-05', '(hashtext(id::text) & 2147483647) % 3 = 1')" \
    "SELECT dag_engine.fn_build_call_sql('t.with_filter', '[\"\$1\", \"\$chunk_filter\"]', '2024-01-05', 1,
                                         '{\"column\": \"id\", \"method\": \"hash\", \"buckets\": 3}')"
expect_value "último chunk range termina no último microssegundo do dia" "CALL t.window('2024-01-05', '2024-01-05 18:00:00', '2024-01-05 23:59:59.999999')" \
    "SELECT dag_engine.fn_build_call_sql('t.window', '[\"\$1\", \"\$range_start\", \"\$range_end\"]', '2024-01-05', 3,
                                         '{\"column\": \"ts\", \"buckets\": 4}')"
expect_value "faixas range cobrem o dia e são contíguas: fim + 1µs = início da próxima" "2024-01-05 00:00:00|2024-01-05 23:59:59.999999|true" \
    "SELECT MIN(s) || '|' || MAX(e) || '|' || bool_and(nxt IS NULL OR e::timestamp + interval '1 microsecond' = nxt)
     FROM (SELECT m[1] AS s, m[2] AS e, lead(m[1]::timestamp) OVER (ORDER BY i) AS nxt
           FROM generate_series(0, 2) i,
                regexp_match(dag_engine.fn_build_call_sql('t.window', '[\"\$1\", \"\$range_start\", \"\$range_end\"]',
                                                          '2024-01-05', i, '{\"column\": \"ts\", \"buckets\": 3}'),
                             '''([^'']+)'', ''([^'']+)''\)$') m) r"

section "fn_spec_task_rows (topologia executável de um spec)"
CHSPEC='{"name":"x","tasks":[{"task_name":"a","call_fn":"t.ok"},
  {"task_name":"x","call_fn":"t.with_filter","call_args":["$1","$chunk_filter"],"dependencies":["a"],"chunk_config":{"column":"id","method":"hash","buckets":2}},
  {"task_name":"z","trigger":"outro","dependencies":["x","a"]}]}'
expect_value "chunk_config expande em N sub-tasks com as deps do pai; dependentes passam a esperar todos os chunks" \
    "1:a:{}:t.ok:|2:x_chunk_0:{a}:t.with_filter:x/0|3:x_chunk_1:{a}:t.with_filter:x/1|4:z:{x_chunk_0,x_chunk_1,a}:conduit.trigger_dag:" \
    "SELECT string_agg(task_order || ':' || task_name || ':' || dependencies::text || ':' || call_fn || ':' ||
                       COALESCE(parent_task || '/' || chunk_index, ''), '|' ORDER BY task_order)
     FROM dag_engine.fn_spec_task_rows('$CHSPEC')"
expect_value "linhas com defaults explícitos (retries, call_args, chunk_config)" '0|5|["$1", "$chunk_filter"]|hash|2' \
    "SELECT max_retries || '|' || retry_delay_seconds || '|' || call_args::text || '|' || (chunk_config->>'method') || '|' || (chunk_config->>'buckets')
     FROM dag_engine.fn_spec_task_rows('$CHSPEC') WHERE task_name = 'x_chunk_1'"

section "schedule"
bad "schedule em texto livre é recusado" 'schedule inválido: "todo dia"' "$(spec sv_sched "[$T_OK]" '"schedule": "todo dia"')"
bad "cron com 4 campos é recusado" 'schedule inválido' "$(spec sv_sched "[$T_OK]" '"schedule": "0 2 * *"')"
bad "schedule não textual é recusado" 'schedule inválido: 5' "$(spec sv_sched "[$T_OK]" '"schedule": 5')"
expect_value "fn_is_valid_schedule aceita cron, atalhos, nomes e segundos" "t" \
    "SELECT bool_and(dag_engine.fn_is_valid_schedule(s)) FROM unnest(ARRAY[
        '0 2 * * *', '*/5 * * * *', '0 0 1 jan,jul *', '0 9 * * mon-fri', '15,45 8-18/2 * * 1-5',
        '@daily', '@HOURLY', '30 seconds', '1 second']) s"
expect_value "fn_is_valid_schedule recusa formatos inválidos" "f" \
    "SELECT bool_or(dag_engine.fn_is_valid_schedule(s)) FROM unnest(ARRAY[
        'todo dia', '0 2 * *', '0 2 * * * *', '0 2 * * xyz', '60 seconds', '@sometimes', '', NULL]) s"
expect_value "fn_cron_field_int extrai minuto/hora inteiros e ignora o resto" "30|2|||||" \
    "SELECT concat_ws('|', dag_engine.fn_cron_field_int('30 2 * * *', 1), dag_engine.fn_cron_field_int('30 2 * * *', 2),
                      COALESCE(dag_engine.fn_cron_field_int('*/5 * * * *', 1)::text, ''),
                      COALESCE(dag_engine.fn_cron_field_int('0 8-18 * * *', 2)::text, ''),
                      COALESCE(dag_engine.fn_cron_field_int('@daily', 2)::text, ''),
                      COALESCE(dag_engine.fn_cron_field_int('30 seconds', 1)::text, ''),
                      COALESCE(dag_engine.fn_cron_field_int(NULL, 1)::text, ''))"
deploy "$(spec sv_sched '[{"task_name":"sv_sched_a","call_fn":"t.ok"}]' '"schedule": "0 2 * * mon-fri"')"
expect_value "schedule válido é gravado na versão" "0 2 * * mon-fri" \
    "SELECT schedule FROM conduit.versions WHERE dag_name = 'sv_sched' AND is_active"

section "Conectividade e ciclos"
bad "componentes desconexos são recusados com dica" 'componentes desconexos. Tasks isoladas: sv_disc_b' \
    "$(spec sv_disc '[{"task_name":"sv_disc_a","call_fn":"t.ok"},{"task_name":"sv_disc_b","call_fn":"t.ok"}]')"
expect_error "dica menciona allow_disconnected" 'allow_disconnected' \
    "$(deploy_sql "$(spec sv_disc '[{"task_name":"sv_disc_a","call_fn":"t.ok"},{"task_name":"sv_disc_b","call_fn":"t.ok"}]')")"
expect_ok "fn_validate_single_graph aceita grafo conexo" \
    "SELECT dag_engine.fn_validate_single_graph('{\"tasks\":[{\"task_name\":\"a\"},{\"task_name\":\"b\",\"dependencies\":[\"a\"]}]}')"
deploy "$(spec sv_disc '[{"task_name":"sv_disc_a","call_fn":"t.ok"},{"task_name":"sv_disc_b","call_fn":"t.ok"}]' '"allow_disconnected": true')"
expect_ok "allow_disconnected: true permite cadeias independentes" "CALL conduit.run('sv_disc', '2024-03-01')"
expect_value "as duas cadeias rodaram" "2" "SELECT tasks_succeeded FROM conduit.runs WHERE dag_name = 'sv_disc'"
bad "ciclo entre duas tasks é recusado" 'Acyclic DAG Error: Cyclic dependency detected' \
    "$(spec sv_cycle '[{"task_name":"sv_cycle_a","call_fn":"t.ok","dependencies":["sv_cycle_b"]},{"task_name":"sv_cycle_b","call_fn":"t.ok","dependencies":["sv_cycle_a"]}]')"
bad "auto-dependência é recusada" 'Acyclic DAG Error: sv_cycle_a cannot depend on itself' \
    "$(spec sv_cycle '[{"task_name":"sv_cycle_a","call_fn":"t.ok","dependencies":["sv_cycle_a"]}]')"
expect_value "spec com ciclo não deixa tasks gravadas" "0" \
    "SELECT COUNT(*) FROM dag_engine.tasks WHERE dag_name = 'sv_cycle'"

section "Rotinas aceitas como call_fn"
deploy "$(spec sv_fn '[{"task_name":"sv_fn_a","call_fn":"t.fn_ok"}]')"
expect_ok "função (não procedure) como call_fn roda" "CALL conduit.run('sv_fn', '2024-03-02')"
expect_value "função foi chamada com a data da run" "1" \
    "SELECT COUNT(*) FROM t.log WHERE task = 'fn_ok' AND run_date = '2024-03-02'"
deploy "$(spec sv_noop '[{"task_name":"sv_noop_a","call_fn":"dag_engine.proc_noop"}]')"
expect_ok "dag_engine.proc_noop serve como task de orquestração" "CALL conduit.run('sv_noop', '2024-03-02')"
expect_value "procedure_call é derivado de call_fn (trigger)" "CALL dag_engine.proc_noop(\$1)" \
    "SELECT procedure_call FROM dag_engine.tasks WHERE task_name = 'sv_noop_a'"


section "call_args ausente: resolvido pela aridade da rotina"
sql_script >/dev/null <<'SQL'
DROP SCHEMA IF EXISTS t_ar CASCADE;
CREATE SCHEMA t_ar;
CREATE TABLE t_ar.log (task TEXT, arg TEXT);
CREATE PROCEDURE t_ar.zero() LANGUAGE sql AS $$ INSERT INTO t_ar.log VALUES ('zero', NULL) $$;
CREATE FUNCTION t_ar.fzero() RETURNS INT LANGUAGE sql AS $$ INSERT INTO t_ar.log VALUES ('fzero', NULL) RETURNING 1 $$;
CREATE PROCEDURE t_ar.opt(p DATE DEFAULT NULL) LANGUAGE sql AS $$ INSERT INTO t_ar.log VALUES ('opt', p) $$;
CREATE PROCEDURE t_ar.ov() LANGUAGE sql AS $$ INSERT INTO t_ar.log VALUES ('ov()', NULL) $$;
CREATE PROCEDURE t_ar.ov(p DATE) LANGUAGE sql AS $$ INSERT INTO t_ar.log VALUES ('ov(date)', p) $$;
CREATE PROCEDURE t_ar.txt(x TEXT) LANGUAGE sql AS $$ INSERT INTO t_ar.log VALUES ('txt', x) $$;
CREATE PROCEDURE t_ar.two(a DATE, b DATE) LANGUAGE sql AS $$ SELECT 1 $$;
SQL
expect_value "fn_default_call_args: 0 parâmetros → []; 1 aceito → [\"\$1\"]; inexistente → [\"\$1\"]" \
    '[]|[]|["$1"]|["$1"]|["$1"]|["$1"]' \
    "SELECT string_agg(dag_engine.fn_default_call_args(f)::TEXT, '|' ORDER BY o)
     FROM unnest(ARRAY['t_ar.zero', 't_ar.fzero', 't_ar.opt', 't_ar.ov', 't_ar.txt', 't_ar.nada']) WITH ORDINALITY x(f, o)"
ARITY='[{"task_name":"sv_arity_zero","call_fn":"t_ar.zero"},
        {"task_name":"sv_arity_fzero","call_fn":"t_ar.fzero"},
        {"task_name":"sv_arity_opt","call_fn":"t_ar.opt"},
        {"task_name":"sv_arity_ov","call_fn":"t_ar.ov"}]'
expect_ok "procedure e função de 0 parâmetros sem call_args são aceitas" \
    "$(deploy_sql "$(spec sv_arity "$ARITY" '"allow_disconnected": true')")"
expect_value "call_args resolvidos gravados em dag_engine.tasks" \
    'sv_arity_fzero:[]|sv_arity_opt:["$1"]|sv_arity_ov:["$1"]|sv_arity_zero:[]' \
    "SELECT string_agg(task_name || ':' || call_args::TEXT, '|' ORDER BY task_name) FROM dag_engine.tasks WHERE dag_name = 'sv_arity'"
expect_ok "run com call_args resolvidos" "CALL conduit.run('sv_arity', '2024-03-05')"
expect_value "0 parâmetros: sem argumento; DATE DEFAULT NULL e sobrecarga f() + f(date): recebem \$1" \
    "fzero:|opt:2024-03-05|ov(date):2024-03-05|zero:" \
    "SELECT string_agg(task || ':' || COALESCE(arg, ''), '|' ORDER BY task) FROM t_ar.log"
ARITY_EXPLICIT='[{"task_name":"sv_arity_zero","call_fn":"t_ar.zero","call_args":[]},
        {"task_name":"sv_arity_fzero","call_fn":"t_ar.fzero","call_args":[]},
        {"task_name":"sv_arity_opt","call_fn":"t_ar.opt","call_args":["$1"]},
        {"task_name":"sv_arity_ov","call_fn":"t_ar.ov"}]'
expect_match "call_args [] explícito × ausente-resolvido: mesmo spec, sem versão nova" 'Spec equivalente ao ativo' \
    "$(deploy_sql "$(spec sv_arity "$ARITY_EXPLICIT" '"allow_disconnected": true')")"
expect_value "continua uma versão só" "1" "SELECT COUNT(*) FROM dag_engine.dag_versions WHERE dag_name = 'sv_arity'"
out=$(sql "SELECT conduit.validate_spec('$(spec sv_bad '[{"task_name":"sv_bad_a","call_fn":"t_ar.txt"}]')')")
if grep -qE 'WARNING: .*"sv_bad_a" não declara call_args e recebe a data da run \(\$1\) num parâmetro text de "t_ar.txt"' <<<"$out"; then
    pass "1 parâmetro não-data sem call_args: aceito com WARNING"
else fail "1 parâmetro não-data sem call_args: aceito com WARNING" "$out"; fi
expect_value "call_args explícito não gera WARNING" "" \
    "SELECT conduit.validate_spec('$(spec sv_bad '[{"task_name":"sv_bad_a","call_fn":"t_ar.txt","call_args":["$1"]}]')')"
out=$(sql "$(deploy_sql "$(spec sv_bad '[{"task_name":"sv_bad_a","call_fn":"t_ar.txt"}]')")")
expect_value "o deploy avisa uma vez só (proc_load_dag_spec não repete)" "1" "SELECT $(grep -c 'WARNING: .*não declara call_args' <<<"$out")"
sql "CALL conduit.reset_dag('sv_bad')" >/dev/null
bad "rotina que não aceita 0 nem 1 argumento é recusada" 'não aceita 1 argumento.*|.*recebe \$1 \(a data da run\) se aceita 1 argumento, ou nenhum se aceita só 0' \
    "$(spec sv_bad '[{"task_name":"sv_bad_a","call_fn":"t_ar.two"}]')"
sql "DROP SCHEMA t_ar CASCADE" >/dev/null

reset_dags "${DAGS[@]}"
finish
