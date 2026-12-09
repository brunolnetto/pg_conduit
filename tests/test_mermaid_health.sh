#!/bin/bash
# ==============================================================================
# Cores de saúde do Mermaid (#145)
# ==============================================================================
# fn_dag_to_mermaid (e com ele conduit.mermaid e a seção mermaid de conduit.diagnose)
# pinta cada task com execução pela saúde de conduit.health. Até a #145 o laço procurava
# ANOMALIA/MODERADO no rótulo, que dag_medallion.fn_health_label nunca produz: toda task
# saía health_ok, inclusive as críticas. Cada rótulo tem agora a sua classe:
#   🟢 SAUDÁVEL → health_ok, 🟡 ATENÇÃO → health_warn, 🔴 CRÍTICO → health_critical,
#   🔵 CALIBRANDO → health_calibrating.
# Task sem execução não ganha classe de saúde (fica só com a da wave).
#
# Cenário (datas de 2021-09; durações controladas, gravadas no fato e no cubo):
#   mh_dag v1  (tasks independentes, allow_disconnected)
#              ok (duração estável)       → SAUDÁVEL
#              warn (duração bimodal: desvio bem acima de p50/2, 100% sucesso) → ATENÇÃO
#              ruim (sempre falha)        → CRÍTICO
#              10 runs
#   mh_dag v2  + calib (2 runs)           → CALIBRANDO
#   mh_dag v3  + nova, sem run            → sem classe de saúde
#   mh_idle    nunca rodou: nenhuma classe de saúde
# ==============================================================================
source "$(dirname "${BASH_SOURCE[0]}")/lib.sh"

DAGS=(mh_dag mh_idle)
reset_dags "${DAGS[@]}"

T_OK='{"task_name":"ok","call_fn":"t.ok"}'
T_WARN='{"task_name":"warn","call_fn":"t.ok"}'
T_RUIM='{"task_name":"ruim","call_fn":"t.always_fail"}'
T_CALIB='{"task_name":"calib","call_fn":"t.ok"}'
T_NOVA='{"task_name":"nova","call_fn":"t.ok"}'
SOLTAS='"allow_disconnected": true'
deploy "$(spec mh_dag "[$T_OK, $T_WARN, $T_RUIM]" "$SOLTAS")"
for d in $(seq -f '2021-09-%02g' 1 10); do
    sql "CALL conduit.run('mh_dag', '$d', raise_on_failure => false)" >/dev/null 2>&1
done
deploy "$(spec mh_dag "[$T_OK, $T_WARN, $T_RUIM, $T_CALIB]" "$SOLTAS")"
for d in 2021-09-11 2021-09-12; do
    sql "CALL conduit.run('mh_dag', '$d', raise_on_failure => false)" >/dev/null 2>&1
done
deploy "$(spec mh_dag "[$T_OK, $T_WARN, $T_RUIM, $T_CALIB, $T_NOVA]" "$SOLTAS")"
deploy "$(spec mh_idle '[{"task_name":"so","call_fn":"t.ok"}]')"

# Durações controladas (o tempo real de cada task é ruído), as mesmas no fato e no cubo.
# warn: 8 execuções de ~100 ms e 4 de ~1000 ms: p50 ~100 e desvio ~420, o termo de
# estabilidade cai para ~4 de 20 e o score fica ~84 (ATENÇÃO)
out=$(sql_script <<'SQL'
UPDATE dag_medallion.fato_task_exec f
SET duration_ms = CASE WHEN f.task_name = 'warn' AND extract(day FROM f.run_date)::INT % 3 = 0 THEN 1000
                       WHEN f.task_name = 'warn' THEN 100
                       ELSE 100 END + extract(day FROM f.run_date)::INT % 2
WHERE f.dag_name = 'mh_dag' AND f.duration_ms IS NOT NULL;
UPDATE dag_medallion.gold_execution_cube c SET duration_ms = f.duration_ms
FROM dag_medallion.fato_task_exec f
WHERE f.run_id = c.run_id AND f.task_name = c.task_name AND f.attempt = c.attempt
  AND c.dag_name = 'mh_dag';
SQL
) || { echo "falha ao controlar as durações: $out"; exit 1; }

# ------------------------------------------------------------------------------
section "Cenário: um rótulo de fn_health_label por task"
expect_value "conduit.health: SAUDÁVEL, ATENÇÃO, CRÍTICO e CALIBRANDO" \
    "calib:🔵 CALIBRANDO|ok:🟢 SAUDÁVEL|ruim:🔴 CRÍTICO|warn:🟡 ATENÇÃO" \
    "SELECT string_agg(task_name || ':' || health_label, '|' ORDER BY task_name)
     FROM conduit.health('mh_dag') WHERE total_runs > 0"

# ------------------------------------------------------------------------------
section "Classe de saúde de cada task no Mermaid"
M=$(value "SELECT conduit.mermaid('mh_dag')")
mm() { # mm <nome> <linha esperada (literal)>
    if grep -qxF -- "$2" <<<"$M"; then pass "$1"; else fail "$1 (linha ausente: $2)" "$M"; fi; }
mm "SAUDÁVEL → health_ok"             "    class ok health_ok"
mm "ATENÇÃO → health_warn"            "    class warn health_warn"
mm "CRÍTICO → health_critical"        "    class ruim health_critical"
mm "CALIBRANDO → health_calibrating"  "    class calib health_calibrating"
for c in health_ok health_warn health_critical health_calibrating; do
    expect_value "classDef $c definida uma vez" "1" \
        "SELECT count(*) FROM regexp_matches(conduit.mermaid('mh_dag'), '^    classDef $c fill:\S+\$', 'gn')"
done
expect_value "task sem execução (nova) não ganha classe de saúde" "0" \
    "SELECT count(*) FROM regexp_matches(conduit.mermaid('mh_dag'), '^    class nova health_', 'gn')"
expect_value "uma linha de saúde por task com execução, em ordem de nome" \
    "calib,ok,ruim,warn" \
    "SELECT string_agg(m[1], ',' ORDER BY n) FROM regexp_matches(conduit.mermaid('mh_dag'),
         '^    class (\S+) health_\w+\$', 'gn') WITH ORDINALITY AS r(m, n)"
expect_value "conduit.diagnose mostra o mesmo Mermaid" "t" \
    "SELECT conduit.diagnose('mh_dag')->>'mermaid' = conduit.mermaid('mh_dag')"

# ------------------------------------------------------------------------------
section "DAG sem histórico: saída estável"
expect_value "mh_idle: as classDef de saúde e nenhuma task pintada" "4|0" \
    "SELECT (SELECT count(*) FROM regexp_matches(conduit.mermaid('mh_idle'), '^    classDef health_', 'gn'))
            || '|' ||
            (SELECT count(*) FROM regexp_matches(conduit.mermaid('mh_idle'), '^    class \S+ health_', 'gn'))"
expect_value "mh_idle: duas chamadas dão o mesmo texto" "t" \
    "SELECT conduit.mermaid('mh_idle') = conduit.mermaid('mh_idle')"

reset_dags "${DAGS[@]}"
finish
