#!/bin/bash
# ==============================================================================
# API pública (schema conduit): wrappers, views de consulta, run_status,
# validate_spec (dry-run), documentação (COMMENT ON) e compatibilidade dag_engine
# ==============================================================================
source "$(dirname "${BASH_SOURCE[0]}")/lib.sh"

DAGS=(api_main api_compat api_default)
reset_dags "${DAGS[@]}"

MAIN='[{"task_name":"api_main_a","call_fn":"t.ok"},
       {"task_name":"api_main_b","call_fn":"t.fail_on","call_args":["$1","'"'"'2024-09-02'"'"'"],"dependencies":["api_main_a"]}]'

section "Ações com nomes e parâmetros consistentes"
expect_ok "deploy com resumo" "CALL conduit.deploy('$(spec api_main "$MAIN" '"description": "DAG da API", "schedule": "@daily"' | sed "s/'/''/g")', 'primeiro deploy')"
expect_ok "run com parâmetros nomeados" "CALL conduit.run(dag_name => 'api_main', run_date => '2024-09-01')"
expect_ok "run com falha e raise_on_failure => false" \
    "CALL conduit.run('api_main', '2024-09-02', show_progress => true, raise_on_failure => false)"
deploy "$(spec api_default '[{"task_name":"api_default_a","call_fn":"t.ok"}]')"
expect_ok "run sem data usa ontem" "CALL conduit.run('api_default')"
expect_value "data padrão = CURRENT_DATE - 1" "t" \
    "SELECT run_date = CURRENT_DATE - 1 FROM conduit.runs WHERE dag_name = 'api_default'"
expect_ok "catchup com parâmetros nomeados" \
    "CALL conduit.catchup(dag_name => 'api_default', date_from => CURRENT_DATE - 3, date_to => CURRENT_DATE - 1)"
expect_value "catchup pula o dia já processado e cria os outros" "3" \
    "SELECT COUNT(*) FROM conduit.runs WHERE dag_name = 'api_default'"
expect_ok "clear_run com parâmetros nomeados" "CALL conduit.clear_run(dag_name => 'api_default', run_date => CURRENT_DATE - 1)"

section "conduit.dags"
expect_value "versão ativa, schedule, descrição, tasks e última run" "v1.0.0|@daily|DAG da API|2|2024-09-02|FAILED" \
    "SELECT version || '|' || schedule || '|' || description || '|' || task_count || '|' || last_run_date || '|' || last_run_status
     FROM conduit.dags WHERE dag_name = 'api_main'"
expect_value "DAG sem schedule aparece com schedule nulo" "t" \
    "SELECT schedule IS NULL FROM conduit.dags WHERE dag_name = 'api_default'"

section "conduit.runs"
expect_value "run de sucesso: contagens e sem erro" "SUCCESS|v1.0.0|2|2|0|0|true" \
    "SELECT status || '|' || version || '|' || tasks_total || '|' || tasks_succeeded || '|' || tasks_failed || '|' ||
            tasks_pending || '|' || (first_error IS NULL)
     FROM conduit.runs WHERE dag_name = 'api_main' AND run_date = '2024-09-01'"
expect_value "run com falha: primeiro erro com o nome da task" "FAILED|1|1|api_main_b: falha proposital em 2024-09-02" \
    "SELECT status || '|' || tasks_succeeded || '|' || tasks_failed || '|' || first_error
     FROM conduit.runs WHERE dag_name = 'api_main' AND run_date = '2024-09-02'"
expect_true "duração calculada a partir dos timestamps" \
    "SELECT bool_and(duration_ms >= 0 AND finished_at >= started_at) FROM conduit.runs WHERE dag_name = 'api_main'"

section "conduit.run_status"
expect_value "sem data: run mais recente" "api_main_a:SUCCESS,api_main_b:FAILED" \
    "SELECT string_agg(task_name || ':' || status, ',' ORDER BY task_name) FROM conduit.run_status('api_main')"
expect_value "com data: a run daquele dia" "api_main_a:SUCCESS,api_main_b:SUCCESS" \
    "SELECT string_agg(task_name || ':' || status, ',' ORDER BY task_name) FROM conduit.run_status('api_main', '2024-09-01')"
expect_value "tentativa, worker e erro" "1|true|falha proposital em 2024-09-02" \
    "SELECT attempt || '|' || (worker IS NOT NULL) || '|' || error FROM conduit.run_status('api_main') WHERE task_name = 'api_main_b'"
expect_error "DAG sem run gera erro claro" 'Nenhuma run do DAG "api_nada" em 2024-09-01' \
    "SELECT * FROM conduit.run_status('api_nada', '2024-09-01')"

section "conduit.versions e validate_spec"
expect_value "versão com resumo e sem pai" "api_main|v1.0.0|true|primeiro deploy|true" \
    "SELECT dag_name || '|' || version || '|' || is_active || '|' || change_summary || '|' || (parent_version_id IS NULL)
     FROM conduit.versions WHERE dag_name = 'api_main'"
expect_ok "validate_spec aceita spec válido" \
    "SELECT conduit.validate_spec('{\"name\":\"api_dry\",\"tasks\":[{\"task_name\":\"api_dry_a\",\"call_fn\":\"t.ok\"}]}')"
expect_value "validate_spec não grava nada" "0|0" \
    "SELECT (SELECT COUNT(*) FROM dag_engine.tasks WHERE dag_name = 'api_dry') || '|' ||
            (SELECT COUNT(*) FROM dag_engine.dag_versions WHERE dag_name = 'api_dry')"
expect_error "validate_spec recusa spec inválido com a mesma mensagem do deploy" 'depende de "api_dry_x", que não existe' \
    "SELECT conduit.validate_spec('{\"name\":\"api_dry\",\"tasks\":[{\"task_name\":\"api_dry_a\",\"call_fn\":\"t.ok\",\"dependencies\":[\"api_dry_x\"]}]}')"
expect_error "validate_spec exige name" 'deve ser um objeto com o campo "name"' \
    "SELECT conduit.validate_spec('[{\"task_name\":\"a\",\"call_fn\":\"t.ok\"}]')"

section "Documentação"
expect_value "todo objeto do schema conduit tem COMMENT" "" \
    "SELECT string_agg(o, ', ') FROM (
        SELECT p.oid::regprocedure::text AS o FROM pg_proc p
        WHERE p.pronamespace = 'conduit'::regnamespace AND obj_description(p.oid, 'pg_proc') IS NULL
        UNION ALL
        SELECT c.oid::regclass::text FROM pg_class c
        WHERE c.relnamespace = 'conduit'::regnamespace AND obj_description(c.oid, 'pg_class') IS NULL) x"
expect_value "schemas do motor documentados" "4" \
    "SELECT COUNT(*) FROM pg_namespace WHERE nspname IN ('conduit', 'dag_engine', 'dag_medallion', 'dag_semantic')
       AND obj_description(oid, 'pg_namespace') IS NOT NULL"
expect_match "procedures dag_engine apontam para a API pública" 'prefira conduit.run' \
    "SELECT obj_description('dag_engine.proc_run_dag(text,date,boolean,varchar,boolean,int)'::regprocedure, 'pg_proc')"
expect_value "API pública não expõe parâmetros com prefixo p_" "0" \
    "SELECT COUNT(*) FROM pg_proc p, unnest(p.proargnames) a
     WHERE p.pronamespace = 'conduit'::regnamespace AND a LIKE 'p\_%'"

section "Compatibilidade dag_engine"
expect_ok "proc_deploy_dag" \
    "CALL dag_engine.proc_deploy_dag('{\"name\":\"api_compat\",\"tasks\":[{\"task_name\":\"api_compat_a\",\"call_fn\":\"t.ok\"}]}', 'compat')"
expect_ok "proc_run_dag posicional" "CALL dag_engine.proc_run_dag('api_compat', '2024-09-05', false)"
expect_ok "proc_catchup posicional" "CALL dag_engine.proc_catchup('api_compat', '2024-09-05', '2024-09-06', false)"
expect_ok "proc_reset_dag" "CALL dag_engine.proc_reset_dag('api_compat', false)"
expect_value "estado do DAG compat removido" "0" "SELECT COUNT(*) FROM conduit.runs WHERE dag_name = 'api_compat'"

reset_dags "${DAGS[@]}"
finish
