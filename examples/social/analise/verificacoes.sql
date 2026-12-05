-- ==============================================================================
-- Domínio social — analise/verificacoes.sql
-- ==============================================================================
-- Assertions com as contagens do seed e o traversal Q2 contra a tabela materializada;
-- falham com RAISE EXCEPTION se a regra for violada.
-- Pré-requisito: executar.sql
-- ==============================================================================

DO $$
BEGIN
   -- Validação 1: Contagem de Vértices (10 leitores + 8 livros + 7 gêneros)
   IF (SELECT COUNT(*) FROM social.grafo_vertices) != 25 THEN
      RAISE EXCEPTION 'Erro: Esperado 25 vértices, encontrado %', (SELECT COUNT(*) FROM social.grafo_vertices);
   END IF;

   -- Validação 2: Contagem de Arestas (16 SEGUE + 13 RECOMENDOU + 15 LEU + 11 PERTENCE + 13 INTERESSE = 68)
   IF (SELECT COUNT(*) FROM social.grafo_arestas) != 68 THEN
      RAISE EXCEPTION 'Erro: Esperado 68 arestas, encontrado %', (SELECT COUNT(*) FROM social.grafo_arestas);
   END IF;

   -- Validação 3: Teste de Traversal (Ana segue Bruno)
   IF NOT EXISTS (
       SELECT 1 FROM social.grafo_arestas
       WHERE origem_id = 1 AND destino_id = 2 AND tipo_relacao = 'SEGUE'
   ) THEN
      RAISE EXCEPTION 'Erro: Relacionamento Ana→Bruno não encontrado';
   END IF;
   
   -- Validação 4: Verificar relação derivada RECOMENDOU
   IF NOT EXISTS (
       SELECT 1 FROM social.grafo_arestas
       WHERE tipo_relacao = 'RECOMENDOU'
   ) THEN
      RAISE EXCEPTION 'Erro: Relações RECOMENDOU não foram derivadas corretamente';
   END IF;

   -- Validação 5: as recomendações materializadas batem com o traversal Q2 (Ana)
   IF (SELECT COUNT(*) FROM social.recomendacoes_amigos WHERE leitor_id = 1)
      <> (SELECT COUNT(DISTINCT a_rec.destino_id)
          FROM social.grafo_arestas a_segue
          JOIN social.grafo_arestas a_rec ON a_rec.origem_id = a_segue.destino_id AND a_rec.tipo_relacao = 'RECOMENDOU'
          WHERE a_segue.origem_id = 1 AND a_segue.tipo_relacao = 'SEGUE'
            AND NOT EXISTS (SELECT 1 FROM social.grafo_arestas lido
                            WHERE lido.tipo_relacao = 'LEU' AND lido.origem_id = 1
                              AND lido.destino_id = a_rec.destino_id)) THEN
      RAISE EXCEPTION 'Erro: recomendacoes_amigos diverge do traversal para Ana';
   END IF;

   RAISE NOTICE 'Grafo social validado ✅';
END $$;

-- Contrato de task (README, "Escrevendo uma task"): toda task que escreve dados
-- reporta o volume com conduit.report_rows. Ficam de fora os disparos de DAG filho,
-- o no-op, as tasks-portão de data contracts e as tasks que só validam/reconciliam.
DO $$
DECLARE
    v_sem_volume TEXT;
BEGIN
    SELECT string_agg(DISTINCT r.dag_name || '.' || ti.task_name, ', ')
    INTO v_sem_volume
    FROM dag_engine.task_instances ti
    JOIN dag_engine.dag_runs r USING (run_id)
    WHERE r.dag_name LIKE 'social\_%'
      AND ti.status = 'SUCCESS'
      AND ti.rows_processed IS NULL
      AND ti.call_fn NOT IN ('conduit.trigger_dag', 'dag_engine.proc_noop', 'dag_engine.proc_contract_gate')
      AND ti.call_fn !~ '\.proc_(validar|reconciliar)_';
    IF v_sem_volume IS NOT NULL THEN
        RAISE EXCEPTION 'Tasks sem volume reportado (conduit.report_rows): %', v_sem_volume;
    END IF;
    RAISE NOTICE 'Social: todas as tasks de escrita reportam volume ✅';
END $$;

-- Data contracts: toda task-portão dos DAGs do domínio rodou e passou em todas as checagens
DO $$
DECLARE
    v_falhas TEXT;
    v_n      INT;
BEGIN
    SELECT count(*), string_agg(DISTINCT dag_name || ': ' || table_name || ' ' || check_name || ' ' || status, '; ')
             FILTER (WHERE status <> 'PASS')
    INTO v_n, v_falhas
    FROM conduit.contract_results WHERE dag_name LIKE 'social\_%';
    IF v_n = 0 THEN
        RAISE EXCEPTION 'Nenhum resultado de data contract nos DAGs de social';
    END IF;
    IF v_falhas IS NOT NULL THEN
        RAISE EXCEPTION 'Data contracts com violação: %', v_falhas;
    END IF;
    RAISE NOTICE 'Social: % checagens de data contracts, todas PASS ✅', v_n;
END $$;
