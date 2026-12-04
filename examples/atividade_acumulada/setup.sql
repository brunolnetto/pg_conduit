-- ==============================================================================
-- Exemplo atividade_acumulada (Aula 05) — setup.sql
-- ==============================================================================
-- Raw: este exemplo NÃO tem seed próprio. Ele reaproveita o raw do varejo
-- (examples/varejo_dw/setup.sql): clientes (origem_cliente) e vendas (origem_venda).
-- As tabelas da aula (usuarios_dim, usuarios_atividade_fato) são DERIVADAS pelo DAG:
--   usuario   = cliente do varejo
--   atividade = dia em que o cliente comprou (grão usuario × dia)
--
-- Aqui criamos apenas o schema de destino e verificamos o raw.
-- ==============================================================================

DO $$
BEGIN
    IF to_regclass('varejo.origem_venda') IS NULL OR to_regclass('varejo.origem_cliente') IS NULL THEN
        RAISE EXCEPTION 'Raw do varejo ausente. Rode antes: examples/varejo_dw/setup.sql';
    END IF;
END $$;

DROP SCHEMA IF EXISTS atividade CASCADE;
CREATE SCHEMA atividade;
