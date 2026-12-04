-- ==============================================================================
-- Exemplo atividade_acumulada (Aula 05) — dag.sql
-- ==============================================================================
--   derivar_usuarios_dim ──────────────────────────────┐
--   derivar_atividade_fato → acumular_atividade_usuario ┴→ engajamento_por_segmento
--
-- A "carga do estado de ontem" da aula (PASSO 1, agregação de todo o histórico)
-- não é necessária: o backfill a partir do primeiro dia do raw constrói o estado
-- dia a dia com a MESMA procedure incremental (Backfill = Fast-Forward).
--
-- Pré-requisitos: pgflow_engine.sql, setup.sql, procedures.sql
-- Execute fora de transação (proc_run_dag faz COMMIT interno).
-- ==============================================================================

CALL dag_engine.proc_reset_dag('atividade_acumulada_diaria');

CALL dag_engine.proc_deploy_dag('{
    "name": "atividade_acumulada_diaria",
    "description": "Aula 05: fato de atividade e tabela cumulativa (Yesterday + Today)",
    "schedule": "0 3 * * *",
    "tasks": [
    {
        "task_name": "derivar_usuarios_dim",
        "call_fn": "atividade.proc_derivar_usuarios_dim",
        "call_args": [],
        "medallion_layer": "SILVER",
        "dependencies": []
    },
    {
        "task_name": "derivar_atividade_fato",
        "call_fn": "atividade.proc_derivar_atividade_fato",
        "call_args": ["$1"],
        "medallion_layer": "SILVER",
        "dependencies": []
    },
    {
        "task_name": "acumular_atividade_usuario",
        "call_fn": "atividade.proc_acumular_atividade",
        "call_args": ["($1::DATE - 1)", "$1"],
        "medallion_layer": "SILVER",
        "dependencies": ["derivar_atividade_fato"]
    },
    {
        "task_name": "engajamento_por_segmento",
        "call_fn": "atividade.proc_engajamento_por_segmento",
        "call_args": ["$1"],
        "medallion_layer": "GOLD",
        "dependencies": ["derivar_usuarios_dim", "acumular_atividade_usuario"]
    }
    ]
}'::JSONB,
'Aula 05: atividade acumulada derivada das vendas do varejo');

-- Backfill: do primeiro ao último dia com vendas no raw do varejo
DO $$
DECLARE
    v_ini DATE;
    v_fim DATE;
BEGIN
    SELECT MIN(data_venda), MAX(data_venda) INTO v_ini, v_fim FROM varejo.origem_venda;
    RAISE NOTICE '📥 Backfill atividade_acumulada_diaria: % → %', v_ini, v_fim;
    CALL dag_engine.proc_catchup('atividade_acumulada_diaria', v_ini, v_fim, FALSE);
END $$;
