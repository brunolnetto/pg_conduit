-- ==============================================================================
-- Domínio varejo — analise/dimensoes.sql (varejo_dimensoes)
-- ==============================================================================
-- Consultas, só leitura: SCD1 × SCD2 × reconstrução por gap-and-island e SCD3.
-- Pré-requisito: executar.sql
-- ==============================================================================

-- Parametrizando o cliente focado na demonstração:
\set p_cliente_id 101

-- A.1 O Cliente (SCD1 e SCD2: Observe a preservação x perda de histórico)
SELECT * FROM varejo.dim_cliente_type1 WHERE cliente_id = :p_cliente_id;
SELECT * FROM varejo.dim_cliente_type2 WHERE cliente_id = :p_cliente_id ORDER BY versao;

-- A mesma SCD2 reconstruída por gap-and-island dos snapshots diários (segunda derivação)
SELECT * FROM varejo.view_reconstrucao_scd2 WHERE cliente_id = :p_cliente_id ORDER BY versao;

-- A.2 O Produto (SCD3: Histórico Colunar)
SELECT * FROM varejo.dim_produto_type3 WHERE produto_id = 'PROD001';
