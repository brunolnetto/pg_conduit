-- ==============================================================================
-- Domínio varejo — dags/dimensoes.sql
-- ==============================================================================
-- snapshot_clientes ────┐
-- upsert_clientes_scd2 ─┴→ reconciliar_scd2
-- upsert_clientes_scd1
-- upsert_produtos_scd3
-- ==============================================================================

-- Dimensões: SCD1 e SCD2 a partir do OLTP, snapshot diário e SCD3. A SCD2 tem duas
-- derivações: incremental do OLTP (dim_cliente_type2) e gap-and-island dos snapshots
-- (view_reconstrucao_scd2); reconciliar_scd2 exige que concordem na data da run.
-- As tasks independentes não têm dependência entre si (allow_disconnected): só a
-- reconciliação espera o snapshot e a SCD2.
CALL pgflow.deploy('{
    "name": "varejo_dimensoes",
    "description": "Dimensões de clientes (SCD1/SCD2) e produtos (SCD3) do varejo",
    "allow_disconnected": true,
    "tasks": [
    {"task_name": "snapshot_clientes", "call_fn": "varejo.proc_snapshot_clientes",
     "call_args": ["$1"], "medallion_layer": "BRONZE"},
    {"task_name": "upsert_clientes_scd1", "call_fn": "varejo.proc_upsert_clientes_scd1",
     "call_args": [], "medallion_layer": "BRONZE"},
    {"task_name": "upsert_clientes_scd2", "call_fn": "varejo.proc_upsert_clientes_scd2",
     "medallion_layer": "SILVER"},
    {"task_name": "reconciliar_scd2", "call_fn": "varejo.proc_reconciliar_scd2",
     "medallion_layer": "SILVER", "dependencies": ["snapshot_clientes", "upsert_clientes_scd2"]},
    {"task_name": "upsert_produtos_scd3", "call_fn": "varejo.proc_upsert_produtos_scd3",
     "medallion_layer": "SILVER"}
    ]
}', 'Spec inicial — dimensões do varejo');
