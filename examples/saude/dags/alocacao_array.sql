-- ==============================================================================
-- Domínio saúde — dags/alocacao_array.sql
-- ==============================================================================
-- derivar_fato_array → alocar_valor_array
-- ==============================================================================

CALL conduit.deploy(conduit.dag('saude_alocacao_array',
    description => 'Alocação do valor das consultas por diagnóstico via arrays na fato (Big Data)',
    tasks => ARRAY[
        conduit.task('derivar_fato_array', 'saude.proc_derivar_fato_array'),
        conduit.task('alocar_valor_array', 'saude.proc_alocar_valor_array',
            depends_on => '{derivar_fato_array}')]),
    'Spec inicial — alocação via arrays');
