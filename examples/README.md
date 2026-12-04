# Exemplos: aulas de modelagem de dados orquestradas pelo pgflow

Cada exemplo reproduz a lógica de uma aula do curso de modelagem de dados como um DAG.

**Regra:** o único dado de entrada é o *raw* da aula (schema + seed em `setup.sql`).
Toda camada intermediária é **derivada** por tasks do DAG — nenhum dado é inventado
no meio do caminho.

## Estrutura de cada exemplo

| Arquivo | Papel |
|---|---|
| `setup.sql` | Raw: schema e seed da aula (recria o schema do exemplo) |
| `procedures.sql` | Tabelas derivadas + uma procedure idempotente por task |
| `dag.sql` | `proc_reset_dag` → `proc_deploy_dag` (spec JSONB) → execução/backfill |
| `analise.sql` | Consultas e assertions da aula sobre os dados derivados |
| `run_all.sql` | `setup` → `procedures` → `dag` → `analise` |

Pré-requisito comum: o motor (`pgflow_engine.sql`). Execute fora de transação:

```bash
psql -v ON_ERROR_STOP=1 -f examples/<exemplo>/run_all.sql
```

## Mapa aula → exemplo

### `varejo_dw` — Aula 08 (Fato e Dimensão na Prática)

- **Raw:** `origem_cliente`, `origem_produto`, `origem_venda` (seed do curso).
- **DAG `daily_varejo_dw`:** snapshot de clientes, SCD1/SCD2/SCD3, fato de vendas
  point-in-time, atividade acumulada (array + bitmap 32d), vendas mensais em array
  posicional, gold diária (OBT).
- **Execução:** 2024-05-04, mudança no OLTP (SCD), 2024-05-05, backfill até 2024-07-04.
- Substitui o orquestrador manual da aula (`proc_executar_pipeline_diario` +
  `proc_run_fast_forward`) e sua telemetria manual.
- `tour/` mostra recursos do motor sobre esse DAG: observabilidade, versionamento,
  execução assíncrona, alertas, chunking e camada semântica.

### `atividade_acumulada` — Aula 05 (Fatos vs. Tabelas Cumulativas)

- **Raw:** o do varejo (`origem_cliente`, `origem_venda`). A aula usa `usuarios_dim` e
  `usuarios_atividade_fato`, que nenhum setup do curso cria; aqui elas são **derivadas**:
  usuário = cliente, atividade = dia com compra.
- **DAG `atividade_acumulada_diaria`:**
  `derivar_atividade_fato → acumular_atividade_usuario` (padrão *Yesterday + Today*) e
  `derivar_usuarios_dim`, ambos alimentando `engajamento_por_segmento` (query V3 da aula
  materializada).
- **Execução:** backfill do primeiro ao último dia de vendas. O "PASSO 1" da aula (carga
  histórica separada) é desnecessário: backfill = fast-forward da mesma procedure.
- `analise.sql` prova que a acumulada (O(1)) bate com o scan da fato (O(N)) para todos
  os usuários.

### `tabelas_ponte` — Aula 07 (Bridge Tables vs. Array Metrics)

- **Raw:** `dim_diagnostico`, `bridge_grupo_diagnostico` (com pesos) e `fato_consulta`.
- **DAG `tabelas_ponte_diaria`:** duas modelagens em paralelo — alocação via bridge
  (Kimball) e via arrays (`fato_consulta_bigdata`, derivada da fato + bridge, com
  `UNNEST`) — e uma task de qualidade que exige resultados iguais e sem inflar o total.
- O "Modelo 2" da aula (conta × titulares) não tem dados no curso e não entra aqui.

### `grafo_social` — Aula 09 (Modelagem de Grafos)

- **Raw:** OLTP da rede social de leitores (pessoas, livros, gêneros, conexões,
  leituras, preferências).
- **DAG `grafo_social`:** wave 0 com 3 tipos de vértice em paralelo; wave 1 com 5 tipos
  de aresta em paralelo (cada uma depende só dos vértices que liga; `RECOMENDOU` é
  derivada de notas ≥ 4); wave 2 valida o grafo contra contagens derivadas do raw.
- `analise.sql` traz os traversals Q1–Q6 e as assertions da aula. A assertion original
  esperava 71 arestas; o seed do curso gera 68 (11 `livro_genero`, 13 `pessoa_preferencia`),
  e o valor foi corrigido.

## Aulas sem exemplo

As aulas 01–04 e 06 são conceituais ou só de DDL (ERD, star × snowflake, taxonomia de
dimensões), sem dados para orquestrar. O schema da Aula 03 continua em
`scripts/setup_biblioteca.sql`.
