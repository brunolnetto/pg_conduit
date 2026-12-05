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
CALL conduit.deploy(conduit.dag('varejo_dimensoes',
    description => 'Dimensões de clientes (SCD1/SCD2) e produtos (SCD3) do varejo',
    allow_disconnected => true,
    tasks => ARRAY[
        conduit.task('snapshot_clientes', 'varejo.proc_snapshot_clientes', call_args => '["$1"]'),
        conduit.task('upsert_clientes_scd1', 'varejo.proc_upsert_clientes_scd1'),
        conduit.task('upsert_clientes_scd2', 'varejo.proc_upsert_clientes_scd2'),
        conduit.task('reconciliar_scd2', 'varejo.proc_reconciliar_scd2',
            depends_on => '{snapshot_clientes,upsert_clientes_scd2}'),
        conduit.task('upsert_produtos_scd3', 'varejo.proc_upsert_produtos_scd3')]),
    'Spec inicial — dimensões do varejo');
