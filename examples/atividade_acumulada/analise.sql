-- ==============================================================================
-- Exemplo atividade_acumulada (Aula 05) — analise.sql
-- ==============================================================================
-- Consultas da aula sobre as camadas derivadas, no último snapshot disponível.
-- Pré-requisito: dag.sql
-- ==============================================================================

SELECT MAX(data_snapshot) AS data_hoje FROM atividade.usuarios_atividade_acumulada \gset

-- V1. Sanidade do dataset: volume por camada
SELECT 'usuarios_dim' AS tabela, COUNT(*) AS total_linhas, NULL::NUMERIC AS media_dias_ativos
FROM atividade.usuarios_dim
UNION ALL
SELECT 'usuarios_atividade_fato', COUNT(*), NULL
FROM atividade.usuarios_atividade_fato
UNION ALL
SELECT 'usuarios_atividade_acumulada (snapshot ' || :'data_hoje' || ')', COUNT(*), ROUND(AVG(total_dias_ativos), 2)
FROM atividade.usuarios_atividade_acumulada
WHERE data_snapshot = :'data_hoje'::DATE;

-- V2. Consulta O(1): dias ativos de um usuário sem scan de histórico
SELECT
    a.usuario_id,
    d.segmento,
    a.total_dias_ativos,
    a.datas_atividade[1]                              AS primeira_atividade,
    a.datas_atividade[CARDINALITY(a.datas_atividade)] AS ultima_atividade
FROM atividade.usuarios_atividade_acumulada a
JOIN atividade.usuarios_dim d ON d.usuario_id = a.usuario_id
WHERE a.data_snapshot = :'data_hoje'::DATE
  AND a.usuario_id IN (101, 102, 103);

-- V3. Distribuição de engajamento (lida da camada Gold materializada pelo DAG)
SELECT segmento, bucket, usuarios
FROM atividade.engajamento_diario
WHERE data_snapshot = :'data_hoje'::DATE
ORDER BY segmento, usuarios DESC;

-- Gabarito, pergunta 1: scan da fato (O(N)) × leitura da acumulada (O(1))
SELECT COUNT(DISTINCT data_evento) AS dias_via_fato
FROM atividade.usuarios_atividade_fato
WHERE usuario_id = 101 AND data_evento <= :'data_hoje'::DATE;

SELECT total_dias_ativos AS dias_via_acumulada
FROM atividade.usuarios_atividade_acumulada
WHERE usuario_id = 101 AND data_snapshot = :'data_hoje'::DATE;

-- Reconciliação: a acumulada precisa bater com a fato para TODOS os usuários
DO $$
DECLARE
    v_snap DATE;
    v_divergentes INT;
BEGIN
    SELECT MAX(data_snapshot) INTO v_snap FROM atividade.usuarios_atividade_acumulada;

    SELECT COUNT(*) INTO v_divergentes
    FROM (
        SELECT usuario_id, COUNT(*) AS dias
        FROM atividade.usuarios_atividade_fato
        WHERE data_evento <= v_snap
        GROUP BY usuario_id
    ) f
    FULL JOIN (
        SELECT usuario_id, total_dias_ativos AS dias
        FROM atividade.usuarios_atividade_acumulada
        WHERE data_snapshot = v_snap AND total_dias_ativos > 0
    ) a USING (usuario_id)
    WHERE f.dias IS DISTINCT FROM a.dias;

    IF v_divergentes > 0 THEN
        RAISE EXCEPTION 'Acumulada diverge da fato para % usuário(s) no snapshot %', v_divergentes, v_snap;
    END IF;
    RAISE NOTICE 'VALIDAÇÃO AULA 05: acumulada = fato para todos os usuários em % ✅', v_snap;
END $$;
