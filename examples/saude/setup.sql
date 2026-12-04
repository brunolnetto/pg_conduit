-- ==============================================================================
-- Domínio saúde — setup.sql: raw
-- ==============================================================================
-- Uma consulta médica (fato) envolve múltiplos diagnósticos (dimensão), ligados
-- por uma tabela bridge com pesos de alocação. Raw: diagnósticos, o grupo 100 da
-- bridge (Resfriado + Faringite, 50% cada) e uma consulta de R$ 200 em 2024-03-01.
-- ==============================================================================

DROP SCHEMA IF EXISTS saude CASCADE;
CREATE SCHEMA saude;

-- 1. Dimensão
CREATE TABLE saude.dim_diagnostico (
    diagnostico_id SERIAL PRIMARY KEY,
    codigo_cid VARCHAR(10),
    descricao VARCHAR(200)
);

INSERT INTO saude.dim_diagnostico (codigo_cid, descricao) VALUES
('J00', 'Resfriado comum'),
('J01', 'Sinusite aguda'),
('J02', 'Faringite aguda');

-- 2. Tabela Bridge (Mapeia a Group Key para as FKs da Dimensão)
CREATE TABLE saude.bridge_grupo_diagnostico (
    grupo_diagnostico_key INTEGER,
    diagnostico_id INTEGER REFERENCES saude.dim_diagnostico(diagnostico_id),
    peso_alocacao DECIMAL(5, 4),  -- Essencial para não inflar as métricas!
    PRIMARY KEY (grupo_diagnostico_key, diagnostico_id)
);

INSERT INTO saude.bridge_grupo_diagnostico (grupo_diagnostico_key, diagnostico_id, peso_alocacao) VALUES
(100, 1, 0.5000),
(100, 3, 0.5000);

-- 3. Tabela Fato (Contém a Group Key no lugar da chave de dimensão direta)
CREATE TABLE saude.fato_consulta (
    consulta_id SERIAL PRIMARY KEY,
    data_consulta DATE,
    medico_id INTEGER,
    paciente_id INTEGER,
    grupo_diagnostico_key INTEGER, -- Ligação com o Grupo (Bridge)
    valor_consulta DECIMAL(10, 2)
);

INSERT INTO saude.fato_consulta (data_consulta, medico_id, paciente_id, grupo_diagnostico_key, valor_consulta)
VALUES ('2024-03-01', 1, 10, 100, 200.00);
