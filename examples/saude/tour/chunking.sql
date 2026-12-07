-- ==============================================================================
-- Domínio saude — tour/chunking
-- ==============================================================================
-- derivar_fato_array em 4 chunks por hash de consulta_id: cada chunk apaga e grava só
-- as suas consultas (a procedure filtra com conduit.in_chunk(consulta_id), que sem
-- chunking é sempre verdadeiro). O mesmo dia é refeito antes e depois.
--
-- Leia wall e trabalho separados: wall = do primeiro início ao último fim dos chunks
-- (o que a run espera); trabalho = soma das durações. O seed tem poucas consultas por
-- dia e a task leva ~10 ms: os chunks só acrescentam custo (conexões e despacho). O
-- deploy avisa disso quando a task tem histórico (3+ execuções); aqui ela tem uma.
--
-- Pré-requisito: tour/versioning.sql (os passos são cumulativos)
-- ==============================================================================

SELECT max(data_consulta) AS ultimo_dia FROM saude.fato_consulta \gset

-- Linha de base: o último dia sem chunking
CALL conduit.clear_run('saude_diario', :'ultimo_dia');
CALL conduit.run('saude_diario', :'ultimo_dia');

DROP TABLE IF EXISTS pg_temp.chunking_medida;
CREATE TEMP TABLE chunking_medida AS
SELECT 'antes'::TEXT AS cenario, count(*) AS pedacos,
       max(start_offset_ms + duration_ms) - min(start_offset_ms) AS wall_ms,
       sum(duration_ms) AS trabalho_ms
FROM conduit.run_profile('saude_diario', :'ultimo_dia')
WHERE task_name ~ '^derivar_fato_array(_chunk_[0-9]+)?$';

-- Mudar chunk_config é bump MINOR; o contrato do tour/versioning continua no manifest
CALL conduit.deploy(conduit.dag('saude_alocacao_array',
    description => 'Alocação do valor das consultas por diagnóstico via arrays na fato (Big Data)',
    tasks => ARRAY[
        conduit.task('derivar_fato_array', 'saude.proc_derivar_fato_array',
            chunk_config => '{"buckets": 4, "method": "hash"}'),
        conduit.task('alocar_valor_array', 'saude.proc_alocar_valor_array',
            depends_on => '{derivar_fato_array}')],
    contracts => ARRAY[
        conduit.contract('saude.alocacao_array',
            partition => 'data_consulta',
            columns => '{
                "codigo_cid": {"not_null": true, "matches": "^[A-Z][0-9]{2}"},
                "valor_alocado": {"not_null": true, "min": 0}}',
            unique_key => '{data_consulta,codigo_cid}',
            rows => '{"min": 1}')]),
    'Chunking hash 4x em derivar_fato_array por consulta_id');

CALL conduit.clear_run('saude_diario', :'ultimo_dia');
CALL conduit.run('saude_diario', :'ultimo_dia');

INSERT INTO chunking_medida
SELECT 'depois', count(*), max(start_offset_ms + duration_ms) - min(start_offset_ms), sum(duration_ms)
FROM conduit.run_profile('saude_diario', :'ultimo_dia')
WHERE task_name ~ '^derivar_fato_array(_chunk_[0-9]+)?$';

\echo '► derivar_fato_array no mesmo dia, antes e depois: wall e trabalho total'
SELECT cenario, pedacos, wall_ms, trabalho_ms FROM chunking_medida ORDER BY cenario;

-- Cada consulta exatamente uma vez: os chunks gravaram partes disjuntas da fato
SELECT count(*) AS consultas_na_fato, count(DISTINCT consulta_id) AS distintas,
       (SELECT count(*) FROM saude.fato_consulta WHERE data_consulta = :'ultimo_dia') AS consultas_no_raw
FROM saude.fato_consulta_bigdata WHERE data_consulta = :'ultimo_dia';

\echo '► Histórico por versão, chunks somados na task lógica (conduit.task_performance)'
SELECT * FROM conduit.task_performance('saude_alocacao_array') WHERE task_name = 'derivar_fato_array';
