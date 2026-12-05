-- ==============================================================================
-- Domínio social — dags/diario.sql
-- ==============================================================================
-- DAG de DAGs: disparar_grafo → disparar_recomendacoes
-- ==============================================================================

CALL conduit.deploy(conduit.dag('social_diario',
    description => 'Orquestra o grafo de leitores e as recomendações derivadas dele',
    schedule => '0 5 * * *',
    tasks => ARRAY[
        conduit.trigger('disparar_grafo', 'social_grafo'),
        conduit.trigger('disparar_recomendacoes', 'social_recomendacoes',
            depends_on => '{disparar_grafo}')]),
    'Spec inicial — orquestrador social');
