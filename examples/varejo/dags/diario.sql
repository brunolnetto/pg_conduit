-- ==============================================================================
-- Domínio varejo — dags/diario.sql
-- ==============================================================================
-- DAG de DAGs:
--     disparar_dimensoes → disparar_vendas ──┐
--     disparar_engajamento ──────────────────┴→ reconciliar_clientes_ativos
--
-- Requer os DAGs filhos: o deploy recusa "trigger" para um DAG que não existe.
-- ==============================================================================

-- DAG de DAGs: cada task dispara um DAG filho na mesma data e falha se ele falhar.
-- Só o orquestrador tem schedule: os filhos rodam quando ele os dispara.
CALL conduit.deploy(conduit.dag('varejo_diario',
    description => 'Orquestra o dia do varejo: dimensões → vendas, engajamento e reconciliação',
    schedule => '0 2 * * *',
    tasks => ARRAY[
        conduit.trigger('disparar_dimensoes', 'varejo_dimensoes'),
        conduit.trigger('disparar_vendas', 'varejo_vendas', depends_on => '{disparar_dimensoes}'),
        conduit.trigger('disparar_engajamento', 'varejo_engajamento'),
        conduit.task('reconciliar_clientes_ativos', 'varejo.proc_reconciliar_clientes_ativos',
            depends_on => '{disparar_vendas,disparar_engajamento}')]),
    'Spec inicial — orquestrador do varejo');
