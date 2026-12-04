-- ==============================================================================
-- Exemplo tabelas_ponte (Aula 07) — dag.sql
-- ==============================================================================
--   alocar_valor_bridge ──────────────────────────────┐
--   derivar_fato_array → alocar_valor_array ───────────┴→ reconciliar_alocacao
--
-- As duas modelagens rodam em paralelo (waves do motor) e uma task de qualidade
-- garante que ambas produzem a mesma alocação, sem inflar o valor da fato.
--
-- Pré-requisitos: pgflow_engine.sql, setup.sql, procedures.sql
-- ==============================================================================

CALL dag_engine.proc_reset_dag('tabelas_ponte_diaria');

CALL dag_engine.proc_deploy_dag('{
    "name": "tabelas_ponte_diaria",
    "description": "Aula 07: alocação de fato multi-valorada via bridge e via arrays",
    "schedule": "0 4 * * *",
    "tasks": [
    {
        "task_name": "alocar_valor_bridge",
        "call_fn": "ponte.proc_alocar_valor_bridge",
        "call_args": ["$1"],
        "medallion_layer": "GOLD",
        "dependencies": []
    },
    {
        "task_name": "derivar_fato_array",
        "call_fn": "ponte.proc_derivar_fato_array",
        "call_args": ["$1"],
        "medallion_layer": "SILVER",
        "dependencies": []
    },
    {
        "task_name": "alocar_valor_array",
        "call_fn": "ponte.proc_alocar_valor_array",
        "call_args": ["$1"],
        "medallion_layer": "GOLD",
        "dependencies": ["derivar_fato_array"]
    },
    {
        "task_name": "reconciliar_alocacao",
        "call_fn": "ponte.proc_reconciliar_alocacao",
        "call_args": ["$1"],
        "medallion_layer": "GOLD",
        "dependencies": ["alocar_valor_bridge", "alocar_valor_array"]
    }
    ]
}'::JSONB,
'Aula 07: bridge × array metrics');

-- Processa cada dia com consultas no raw
DO $$
DECLARE
    v_ini DATE;
    v_fim DATE;
BEGIN
    SELECT MIN(data_consulta), MAX(data_consulta) INTO v_ini, v_fim FROM ponte.fato_consulta;
    CALL dag_engine.proc_catchup('tabelas_ponte_diaria', v_ini, v_fim, FALSE);
END $$;
