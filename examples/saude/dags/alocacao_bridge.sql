-- ==============================================================================
-- Domínio saúde — dags/alocacao_bridge.sql
-- ==============================================================================
-- validar_pesos_bridge → alocar_valor_bridge
-- ==============================================================================

CALL conduit.deploy(conduit.dag('saude_alocacao_bridge',
    description => 'Alocação do valor das consultas por diagnóstico via bridge com pesos (Kimball)',
    tasks => ARRAY[
        conduit.task('validar_pesos_bridge', 'saude.proc_validar_pesos_bridge'),
        conduit.task('alocar_valor_bridge', 'saude.proc_alocar_valor_bridge',
            depends_on => '{validar_pesos_bridge}')],
    contracts => ARRAY[
        conduit.contract('saude.alocacao_bridge',
            partition => 'data_consulta',
            columns => '{
                "codigo_cid": {"not_null": true, "matches": "^[A-Z][0-9]{2}"},
                "valor_alocado": {"not_null": true, "min": 0}}',
            unique_key => '{data_consulta,codigo_cid}',
            rows => '{"min": 1}')]),
    'Spec inicial — alocação via bridge');
