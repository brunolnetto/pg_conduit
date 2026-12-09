#!/bin/bash
# ==============================================================================
# Agendamento com pg_cron: job do DAG acompanha o schedule da versão ativa
# (registro, troca de schedule, remoção do schedule, reset_dag) e o job
# dag_alert_check.
#
# Só roda quando a extensão pg_cron existe no banco de teste, o que exige
# shared_preload_libraries=pg_cron e cron.database_name igual ao banco de teste
# (ver o job "cron" em .github/workflows/tests.yml). Sem ela, o arquivo é pulado,
# a não ser com REQUIRE_PG_CRON=1 (o job de CI usa), que transforma o pulo em falha.
# ==============================================================================
source "$(dirname "${BASH_SOURCE[0]}")/lib.sh"

if [[ "$(value "SELECT EXISTS (SELECT 1 FROM pg_extension WHERE extname = 'pg_cron')")" != "t" ]]; then
    if [[ "${REQUIRE_PG_CRON:-0}" == "1" ]]; then
        echo "    ❌ REQUIRE_PG_CRON=1, mas pg_cron não está instalado no banco de teste"; exit 1
    fi
    echo "    ⏭️  pg_cron não instalado neste banco: testes de agendamento pulados"
    exit 0
fi

DAGS=(cr_dag cr_other)
reset_dags "${DAGS[@]}"

# Schedules que não disparam durante a suíte (1º de janeiro às 03:00)
SCHED_A='0 3 1 1 *'
SCHED_B='30 3 1 1 *'
TASKS='[{"task_name":"cr_dag_a","call_fn":"t.ok"}]'

jobs_of() { echo "SELECT COALESCE(string_agg(schedule || '|' || active, ',' ORDER BY jobid), '') FROM cron.job WHERE jobname = 'dag_run_$1'"; }

section "Registro e troca de schedule"
deploy "$(spec cr_dag "$TASKS" "\"schedule\": \"$SCHED_A\"")"
expect_value "deploy com schedule registra o job dag_run_<dag>" "$SCHED_A|true" "$(jobs_of cr_dag)"
expect_value "o job chama proc_scheduled_run com D-1 (só age no nó de controle, #102)" \
    "CALL dag_engine.proc_scheduled_run('cr_dag', CURRENT_DATE - 1)" \
    "SELECT command FROM cron.job WHERE jobname = 'dag_run_cr_dag'"
expect_ok "o comando do job, executado como o pg_cron o executa" \
    "$(value "SELECT command FROM cron.job WHERE jobname = 'dag_run_cr_dag'")"
expect_value "a run do job grava trigger_source = cron (#91)" "cron" \
    "SELECT trigger_source FROM dag_engine.dag_runs WHERE dag_name = 'cr_dag' AND run_date = CURRENT_DATE - 1"
deploy "$(spec cr_dag "$TASKS" "\"schedule\": \"$SCHED_B\"")"
expect_value "troca de schedule atualiza o job, sem duplicar" "$SCHED_B|true" "$(jobs_of cr_dag)"
expect_ok "redeploy idêntico (sem versão nova) mantém o job" "$(deploy_sql "$(spec cr_dag "$TASKS" "\"schedule\": \"$SCHED_B\"")")"
expect_value "job continua único após redeploy idêntico" "$SCHED_B|true" "$(jobs_of cr_dag)"

section "Remoção do schedule"
deploy "$(spec cr_other '[{"task_name":"cr_other_a","call_fn":"t.ok"}]' "\"schedule\": \"$SCHED_A\"")"
expect_match "redeploy sem schedule avisa que o job foi removido" 'job pg_cron "dag_run_cr_dag" removido' \
    "$(deploy_sql "$(spec cr_dag "$TASKS")")"
expect_value "redeploy sem schedule remove o job" "" "$(jobs_of cr_dag)"
expect_value "versão ativa sem schedule" "" "SELECT COALESCE(schedule, '') FROM conduit.dags WHERE dag_name = 'cr_dag'"
expect_match "redeploy sem schedule e sem job: nada a remover" 'sem schedule definido. Job pg_cron não registrado' \
    "$(deploy_sql "$(spec cr_dag '[{"task_name":"cr_dag_a","call_fn":"t.ok","max_retries":1}]')")"
expect_value "o job de outro DAG não é afetado" "$SCHED_A|true" "$(jobs_of cr_other)"
deploy "$(spec cr_dag "$TASKS" "\"schedule\": \"$SCHED_A\"")"
expect_value "schedule de volta registra o job de novo" "$SCHED_A|true" "$(jobs_of cr_dag)"

section "reset_dag e dag_alert_check"
expect_ok "reset_dag" "CALL conduit.reset_dag('cr_dag')"
expect_value "reset_dag remove o job do DAG" "" "$(jobs_of cr_dag)"
expect_value "o job de outro DAG continua" "$SCHED_A|true" "$(jobs_of cr_other)"
expect_value "dag_alert_check registrado na carga do motor" "*/5 * * * *|SELECT dag_engine.fn_check_alerts()" \
    "SELECT schedule || '|' || command FROM cron.job WHERE jobname = 'dag_alert_check'"
expect_value "dag_recover_runs registrado na carga do motor (#73; só age com auto_recover)" \
    "*/2 * * * *|CALL dag_engine.proc_auto_recover()" \
    "SELECT schedule || '|' || command FROM cron.job WHERE jobname = 'dag_recover_runs'"
expect_value "conduit.schedules lista os dois jobs do motor" "dag_alert_check|true,dag_recover_runs|true" \
    "SELECT string_agg(job || '|' || scheduled, ',' ORDER BY job) FROM conduit.schedules() WHERE dag_name IS NULL"

reset_dags "${DAGS[@]}"
expect_value "reset_dag de todos os DAGs de teste: nenhum job dag_run_cr_*" "0" \
    "SELECT COUNT(*) FROM cron.job WHERE jobname LIKE 'dag\_run\_cr\_%'"
finish
