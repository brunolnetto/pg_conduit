-- ==============================================================================
-- Domínio saúde — dags/diario.sql
-- ==============================================================================
-- DAG de DAGs: as duas modelagens em paralelo e uma task de qualidade que exige
-- resultados iguais e sem inflar o valor da fato
--     disparar_alocacao_bridge ─┐
--     disparar_alocacao_array ──┴→ reconciliar_alocacao
-- ==============================================================================

CALL conduit.deploy(conduit.dag('saude_diario',
    description => 'Orquestra as duas alocações do dia e reconcilia os resultados',
    schedule => '0 4 * * *',
    tasks => ARRAY[
        conduit.trigger('disparar_alocacao_bridge', 'saude_alocacao_bridge'),
        conduit.trigger('disparar_alocacao_array', 'saude_alocacao_array'),
        conduit.task('reconciliar_alocacao', 'saude.proc_reconciliar_alocacao',
            depends_on => '{disparar_alocacao_bridge,disparar_alocacao_array}')]),
    'Spec inicial — orquestrador da saúde');
