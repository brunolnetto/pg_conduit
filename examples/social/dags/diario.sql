-- ==============================================================================
-- Domínio social — dags/diario.sql
-- ==============================================================================
-- DAG de DAGs: disparar_grafo → disparar_recomendacoes
-- ==============================================================================

CALL pgflow.deploy(pgflow.dag('social_diario',
    description => 'Orquestra o grafo de leitores e as recomendações derivadas dele',
    schedule => '0 5 * * *',
    tasks => ARRAY[
        pgflow.trigger('disparar_grafo', 'social_grafo'),
        pgflow.trigger('disparar_recomendacoes', 'social_recomendacoes',
            depends_on => '{disparar_grafo}')]),
    'Spec inicial — orquestrador social');
