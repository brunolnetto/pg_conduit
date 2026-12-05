-- ==============================================================================
-- Domínio saúde — dags/_all.sql: deploy dos DAGs
-- ==============================================================================
--   saude_alocacao_bridge   validar_pesos_bridge → alocar_valor_bridge
--   saude_alocacao_array    derivar_fato_array → alocar_valor_array
--
--   saude_diario (DAG de DAGs): as duas modelagens em paralelo e uma task de
--   qualidade que exige resultados iguais e sem inflar o valor da fato
--       disparar_alocacao_bridge ─┐
--       disparar_alocacao_array ──┴→ reconciliar_alocacao
--
-- Pré-requisitos: pgflow_engine.sql, setup.sql, procedures/_all.sql
-- ==============================================================================

CALL pgflow.reset_dag('saude_diario');
CALL pgflow.reset_dag('saude_alocacao_bridge');
CALL pgflow.reset_dag('saude_alocacao_array');

\ir alocacao_bridge.sql
\ir alocacao_array.sql
\ir diario.sql

-- Camada de cada tabela (linhagem e diagramas Mermaid): a camada de uma task é
-- inferida pela tabela que ela escreve, sem "layer" no manifest
INSERT INTO dag_engine.table_layer_registry VALUES
    ('saude', 'dim_diagnostico',          'Bronze'),
    ('saude', 'bridge_grupo_diagnostico', 'Bronze'),
    ('saude', 'fato_consulta',            'Bronze'),
    ('saude', 'fato_consulta_bigdata',    'Silver'),
    ('saude', 'alocacao_bridge',          'Gold'),
    ('saude', 'alocacao_array',           'Gold')
ON CONFLICT DO NOTHING;
