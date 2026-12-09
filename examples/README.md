# Exemplos: três domínios orquestrados pelo pg_conduit

Cada domínio parte de um *raw* (o sistema de origem) e deriva tudo o mais com vários
DAGs, coordenados por um orquestrador: um **DAG de DAGs** cujas tasks disparam os
outros DAGs (`"trigger"` no manifest, que chama `conduit.trigger_dag`).

**Regra:** o único dado de entrada é o raw (`setup.sql`). Toda camada intermediária é
**derivada** por tasks — nenhum dado é inventado no meio do caminho.

## Estrutura de cada domínio

Cada domínio é organizado como um projeto dbt, com **um arquivo por DAG**:

```text
examples/<domínio>/
├── setup.sql            # raw: schema + seed
├── procedures/          # tabelas derivadas + uma procedure idempotente por task
│   ├── <dag>.sql
│   └── _all.sql         # \ir na ordem; usado por scripts/setup_database.sql e run_all.sql
├── dags/                # manifests
│   ├── <dag>.sql
│   └── _all.sql         # reset_dag, filhos antes do orquestrador, camadas das tabelas
├── executar.sql         # runs e backfill, sempre pelo orquestrador
├── analise/
│   ├── <dag>.sql        # consultas didáticas, só leitura
│   ├── verificacoes.sql # assertions das quais a validação depende
│   └── _all.sql
├── tour/                # versioning, chunking e semantic do domínio (cada domínio tem o seu)
└── run_all.sql          # setup → procedures → dags → executar → analise → tour
```

| dbt | pg_conduit |
|---|---|
| `seeds/`, sources | `setup.sql` |
| `models/` | `procedures/` |
| `tests/` (singular tests) | `analise/verificacoes.sql` |
| `analyses/` | `analise/<dag>.sql` |
| DAG inferida pelos `ref()` | `dags/` (manifest declarado) |
| `dbt run` / `dbt build` | `executar.sql` |

- **Um arquivo por DAG, não por camada:** cada DAG atravessa Bronze/Silver/Gold e é a
  unidade de deploy e de execução. O orquestrador só tem arquivo em `procedures/` quando
  tem tasks além dos `"trigger"`.
- **`_all.sql` concentra a ordem:** procedures antes do motor (o container carrega
  `scripts/setup_database.sql` antes de `pg_conduit.sql`); DAGs depois dele, com os
  filhos antes do orquestrador, porque o deploy recusa `"trigger"` para DAG inexistente.
- **`executar.sql` é um arquivo só:** cada passo depende do anterior.
- **Data contracts:** `varejo.fato_vendas`, `saude.alocacao_bridge` e `social.grafo_arestas`
  têm contrato no manifest (`dags/`); cada run os confere numa task-portão antes das
  tasks que leem a tabela, e `analise/verificacoes.sql` exige que todos passem.
- **Cada procedure segue o contrato de task** do README principal
  ([Writing a task](../README.md#writing-a-task)): a data da run como único parâmetro,
  idempotente para a data, sem `COMMIT`, e com o volume escrito reportado por
  `conduit.report_rows` (as que só validam ou reconciliam não reportam).
  `analise/verificacoes.sql` confere esse último ponto depois das runs.

Pré-requisito comum: o motor (`pg_conduit.sql`). Execute fora de transação:

```bash
psql -v ON_ERROR_STOP=1 -f examples/run_all.sql            # os três domínios
psql -v ON_ERROR_STOP=1 -f examples/<domínio>/run_all.sql   # um domínio
```

Diagnóstico de qualquer DAG (dos exemplos ou seu) com `conduit.diagnose`: resumo de
plantão, perfil da última run, saúde por task, desempenho por versão e por task, diff da
última versão, data contracts, linhagem e diagrama. Num orquestrador, inclui os DAGs que
ele dispara. O padrão é JSON; em Markdown:

```bash
psql -At -c "SELECT conduit.diagnose('varejo_diario', 'markdown')"
```

## Tour pelos recursos do motor

Cada `run_all.sql` termina com um tour, cumulativo sobre o estado deixado por
`executar.sql` e só pela API pública. Os passos genéricos ficam em `examples/tour/` e
valem para qualquer DAG (`\set dag <nome>` antes de incluí-los); `versioning`,
`chunking` e `semantic` são de cada domínio, em `examples/<domínio>/tour/`:

| Passo | O que mostra |
|---|---|
| `tour/observability.sql` | resumo de plantão, perfil da última run, saúde por task e trilha de auditoria |
| `<domínio>/tour/versioning.sql` | um redeploy: versão calculada pelo motor, diff, a run refeita na versão nova, desempenho por versão e o Mermaid de cada versão |
| `tour/operations.sql` | concorrência e fila da última run, throughput por dia, alertas e agendamentos no pg_cron |
| `<domínio>/tour/chunking.sql` | uma task em 4 chunks, o mesmo dia medido antes e depois (wall e trabalho total) e a conferência de que cada linha foi gravada uma vez |
| `tour/reliability.sql` | confiabilidade por semana e por mês, sequências de saúde por task e anomalias |
| `<domínio>/tour/semantic.sql` | a camada semântica sobre o Gold do domínio: deploy de modelos e métricas, `conduit.metrics` e `metrics_rows`, `explain_metrics` e uma consulta salva materializada; cada um termina conferindo as métricas contra o raw |

| Domínio | Redeploy (`versioning`) | Chunking |
|---|---|---|
| `varejo` | task nova no fim do grafo: MINOR | `snapshot_clientes` e `acumular_atividade`, por cliente |
| `saude` | data contract novo em `saude.alocacao_array`: MINOR e WARNING de contrato mais restrito | `derivar_fato_array`, por consulta |
| `social` | `arestas_interesse` passa a esperar `arestas_leu`: dependência mudou, MAJOR | `arestas_leu`, por leitor |

Os seeds são pequenos: as tasks levam de 10 a 200 ms, e o chunking aparece mais como
custo (conexões e despacho) do que como ganho. É o que `conduit.task_performance` mostra.

### Camada semântica (`tour/semantic.sql`)

Cada domínio declara modelos semânticos sobre o que os seus DAGs produzem (ver
[Semantic layer](../README.md#semantic-layer)); as métricas são versionadas à parte dos
DAGs, e reexecutar o tour não cria versão nova.

| Domínio | Modelos (fonte) | Métricas | Consulta salva materializada |
|---|---|---|---|
| `varejo` | `varejo.fato_vendas`, a SCD2 de clientes (segmento no dia da venda), a SCD3 de produtos, `engajamento.usuarios_atividade_fato` e `usuarios_dim` | `receita`, `vendas`, `ticket_medio` (ratio), `clientes_ativos` (count distinct), `receita_por_cliente_ativo` (derived, dois modelos), `receita_informatica` (filtro por join), `receita_mes_ate_a_data` (cumulative) | `varejo_receita_semanal`: receita, ticket médio e clientes ativos por segmento e semana |
| `saude` | `saude.alocacao_bridge`, `saude.alocacao_array`, `saude.fato_consulta_bigdata` e o cadastro `saude.dim_diagnostico` | `valor_alocado_bridge`, `valor_alocado_array`, `diferenca_bridge_array` (derived), `valor_consultas`, `fator_alocacao_bridge` (ratio) | `saude_alocacao_por_diagnostico`: bridge × array por diagnóstico |
| `social` | `social.grafo_arestas`, `social.grafo_vertices` (como origem e como destino) e `social.recomendacoes_amigos` | `leituras`, `recomendacoes`, `nota_media`, `taxa_recomendacao` (derived), `leituras_acumuladas` (cumulative), `leitores_interessados`, `livros_do_genero`, `livros_a_recomendar` | `social_interesse_por_genero`: leitores interessados e livros do catálogo por gênero |

O tour do `varejo` termina com a telemetria dos seus DAGs pelas métricas `engine_*` do
motor (runs, taxa de sucesso, execuções, p95), e com uma métrica do usuário sobre uma
medida do motor (`varejo_runs_orquestrador`) consultada na mesma chamada que a receita:
o mesmo `conduit.metrics` serve para negócio e operação.

No `social`, um livro tem vários gêneros: "leituras por gênero" contaria a mesma leitura
uma vez por gênero (fanout), e o motor recusa esse join (o tour mostra a recusa). Por gênero ficam as métricas com
um gênero por linha (leitores interessados, livros do catálogo); leituras e recomendações
ficam por livro, por leitor e por mês.

## DAG de DAGs

Uma task do orquestrador dispara outro DAG na mesma data:

```json
{"task_name": "disparar_vendas", "trigger": "varejo_vendas", "dependencies": ["disparar_dimensoes"]}
```

Nos `dags/` deste diretório os manifests são escritos com as funções SQL
(`conduit.dag`, `conduit.task`, `conduit.trigger`, `conduit.contract`); a mesma task fica
`conduit.trigger('disparar_vendas', 'varejo_vendas', depends_on => '{disparar_dimensoes}')`.

`"trigger"` é um atalho para `"call_fn": "conduit.trigger_dag", "call_args": [{"literal":
"varejo_vendas"}, "$1"]`; a forma longa continua aceita e trocar uma pela outra não cria versão.

- O DAG filho roda numa sessão própria; a task espera o fim e **falha se ele falhar**
  (a falha propaga no orquestrador como em qualquer task, com retries se configurados).
- Run filha já em `SUCCESS` no dia é reaproveitada; `FAILED` é refeita.
- A run filha herda o `run_type` (`BACKFILL` num catchup) e guarda `parent_run_id`
  (coluna de `conduit.runs`). `conduit.clear_run` no orquestrador limpa também as runs filhas.
- O deploy recusa filho inexistente, autodisparo e ciclos entre DAGs.
- Só o orquestrador precisa de `schedule`: os filhos rodam quando ele os dispara.

## Domínios

### `varejo` — data warehouse de um varejo

- **Raw:** `origem_cliente`, `origem_produto`, `origem_venda`.
- **`varejo_dimensoes`:** snapshot diário de clientes, SCD1, SCD2 e SCD3 de produtos. A SCD2
  tem duas derivações: incremental a partir do OLTP (`dim_cliente_type2`) e reconstrução por
  gap-and-island dos snapshots (`view_reconstrucao_scd2`). A task `reconciliar_scd2` depende
  das duas e falha se as versões vigentes na data da run divergirem. As demais tasks são
  independentes (`"allow_disconnected": true`).
  - **Limitação de reprocessamento:** snapshot e SCD2 leem o OLTP **atual**, não o estado do
    dia. Reprocessar uma data passada (`clear_run` + run, ou catchup) depois de mudanças no
    OLTP grava no snapshot daquele dia o estado de hoje. A reconciliação roda sempre,
    inclusive em `BACKFILL`; nesse caso uma divergência sinaliza a limitação, e o erro diz
    isso. Fonte fiel ao dia exigiria CDC ou um dump diário do OLTP.
- **`varejo_vendas`:** fato de vendas com SK resolvida *point-in-time* na SCD2, atividade
  acumulada (array + bitmap de 32 dias), vendas mensais em array posicional e uma OBT diária.
- **`varejo_engajamento`:** fato de atividade (cliente × dia com compra) e tabela cumulativa
  *Yesterday + Today*, com a distribuição de engajamento por segmento.
- **`varejo_diario` (orquestrador):** `disparar_dimensoes → disparar_vendas`, em paralelo
  com `disparar_engajamento`, e `reconciliar_clientes_ativos`, que exige que a fato de
  vendas e a fato de atividade enxerguem os mesmos clientes no dia.
- **Execução:** 2024-05-29, mudança no OLTP (SCD), 2024-05-30 e backfill até 2024-06-04 — uma semana,
  virando o mês (o array mensal recomeça em junho).
- `tour/`: redeploy com versionamento (task nova no fim do grafo, MINOR) e chunking do
  caminho crítico, medido no mesmo dia antes e depois (wall e trabalho total).

### `saude` — alocação de uma fato multi-valorada

- **Raw:** `dim_diagnostico`, `bridge_grupo_diagnostico` (com pesos) e `fato_consulta`:
  uma consulta envolve vários diagnósticos.
- **`saude_alocacao_bridge`:** valida que os pesos de cada grupo somam 1 e aloca o valor
  das consultas via bridge (Kimball).
- **`saude_alocacao_array`:** desnormaliza diagnósticos e pesos em arrays na própria fato
  e aloca com `UNNEST`, sem JOIN.
- **`saude_diario` (orquestrador):** as duas alocações em paralelo e
  `reconciliar_alocacao`, que exige resultados iguais e sem inflar o valor da fato.

### `social` — rede social de leitores como grafo

- **Raw:** OLTP de pessoas, livros, gêneros, conexões, leituras e preferências.
- **`social_grafo`:** 3 tipos de vértice em paralelo, 5 tipos de aresta em paralelo (cada
  uma depende só dos vértices que liga; `RECOMENDOU` é derivada de notas ≥ 4) e a
  validação do grafo contra contagens derivadas do raw.
- **`social_recomendacoes`:** lê o grafo e materializa influenciadores, livros
  recomendados por quem cada leitor segue (sem os já lidos) e sugestões de conexão por
  gênero em comum, com uma task final de invariantes.
- **`social_diario` (orquestrador):** `disparar_grafo → disparar_recomendacoes`.
- `analise/grafo.sql` traz os traversals Q1–Q6, e `analise/verificacoes.sql` confere as
  tabelas materializadas contra eles.
