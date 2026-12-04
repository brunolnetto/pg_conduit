# pgflow

Native PostgreSQL DAG orchestration engine (Airflow/dbt-like) built entirely in SQL/PLpgSQL, with built-in observability layers (Medallion: Bronze/Silver/Gold) and semantic reporting.

## TL;DR

- **Runs DAG orchestration inside PostgreSQL** (no external Python scheduler required).
- **Supports dependencies, retries, scheduling, async workers, and catchup/backfill**.
- **Includes observability and SLA analytics** in `dag_medallion` and `dag_semantic`.
- **Comes with demo domains** (`varejo`, `biblioteca`, `rede_social`) and validation scripts.

---

## Table of Contents

- [Architecture Overview](#architecture-overview)
- [Repository Structure](#repository-structure)
- [Prerequisites](#prerequisites)
- [Quick Start](#quick-start)
- [Core Schemas](#core-schemas)
- [Deploy and Run a DAG](#deploy-and-run-a-dag)
- [Operations and Monitoring](#operations-and-monitoring)
- [Validation / Testing](#validation--testing)
- [Async Execution Notes](#async-execution-notes)
- [Important Caveats](#important-caveats)
- [Development Workflow](#development-workflow)
- [License](#license)

---

## Architecture Overview

`pgflow` is centered around three schema layers:

1. **`dag_engine`**  
   Core orchestration engine:
   - DAG/task metadata
   - dependency graph management (cycle prevention)
   - execution state transitions (`PENDING` → `RUNNING` → `SUCCESS` / `FAILED`)
   - scheduling and execution procedures
   - async worker dispatch (`pg_background` preferred, `dblink` fallback)

2. **`dag_medallion`**  
   Observability model:
   - **Bronze**: raw execution/state snapshots
   - **Silver**: normalized dimensions/facts (`dim_task`, `dim_run`, `fato_task_exec`)
   - **Gold**: SLA, critical-path, and health-oriented analytics

3. **`dag_semantic`**  
   Reporting/consumption layer for operational and management views.

---

## Repository Structure

```text
.
├── pgflow_engine.sql           # Entry point: loads engine/ modules in dependency order (idempotent)
├── engine/
│   ├── 01_bootstrap.sql        # Extensions, dag_engine schema, tasks, call builder, cycle guard
│   ├── 02_runtime_tables.sql   # dag_runs, task_instances, state_transitions, dag_versions
│   ├── 03_runner_helpers.sql   # Schedule helper, task health/percentile views, spec validation
│   ├── 04_medallion_bronze_silver.sql
│   ├── 05_medallion_gold.sql   # Gold views, materialized views, partitioning, proc_run_medallion
│   ├── 06_semantic.sql         # dag_semantic reports and views
│   ├── 07_versioning.sql       # Semver, proc_deploy_dag, version diff/lineage
│   ├── 08_lineage_mermaid.sql  # Table lineage, topological sort, Mermaid rendering
│   ├── 09_catchup.sql          # Backfill
│   ├── 10_async_workers.sql    # Worker wrapper, chunking, proc_load_dag_spec
│   ├── 11_scheduler_runner.sql # pg_cron registration, dblink dispatch, proc_run_dag, clear run
│   └── 12_proactive_observability.sql  # Queue depth, throughput, alerts
├── examples/                   # One DAG per course lesson — see examples/README.md
│   ├── <example>/
│   │   ├── setup.sql           # Raw data: the lesson's own schema + seed
│   │   ├── procedures.sql      # Derived layers (one procedure per task)
│   │   ├── dag.sql             # proc_deploy_dag + run/backfill
│   │   ├── analise.sql         # The lesson's queries/assertions on derived data
│   │   └── run_all.sql         # setup → procedures → dag → analise
│   ├── varejo_dw/              # Lesson 08 (+ tour/ of engine features)
│   ├── atividade_acumulada/    # Lesson 05
│   ├── tabelas_ponte/          # Lesson 07
│   └── grafo_social/           # Lesson 09
├── scripts/
│   ├── setup_database.sql      # Resets schemas; loads every example's raw + procedures
│   ├── setup_biblioteca.sql    # Lesson 03 schema (DDL only, no DAG)
│   └── validate_all.sh         # End-to-end validation (reset → engine ×2 → all examples → invariants → API contract)
├── tests/
│   └── api_contract.sh         # API contract tests: validation errors, exit codes, failure handling
├── docker/initdb/              # First-boot init scripts for the container
├── Dockerfile                  # postgres:15 + pg_cron (preloaded) + dblink
└── docker-compose.yaml
```

---

## Prerequisites

- Docker + Docker Compose (the bundled `Dockerfile` provides everything below), or
- PostgreSQL 15+ with:
  - `dblink` (required: async task workers)
  - `pg_cron` (optional: automatic scheduling; without it, DAGs run only when called)
  - `pg_background` (optional, preferred async worker path; not included in the image)

> `pg_cron` must be present in `shared_preload_libraries`, and `cron.database_name`
> must point to the pgflow database. The `Dockerfile` already configures both.

---

## Quick Start

### 1) Build and start PostgreSQL

```bash
docker compose up -d --build
```

From `docker-compose.yaml`:
- Container: `curso_modelagem_postgres`
- Database: `curso_modelagem`
- User: `aluno`
- Password: `modelagem_password`

The repository is mounted read-only at `/pgflow`. On the **first** start (empty volume)
the container runs `scripts/setup_database.sql` (raw data + procedures of every
example) and then `pgflow_engine.sql`.
To re-run initialization from scratch: `docker compose down -v && docker compose up -d --build`.

### 2) Run the examples

Each example turns a lesson of the data-modelling course into a DAG: the lesson's
raw seed is the only input, and every intermediate layer is derived by DAG tasks.

| Example | Lesson | DAG | Raw → derived |
|---|---|---|---|
| `varejo_dw` | 08 Fact & dimension in practice | `daily_varejo_dw` | OLTP sales/customers → SCD1/2/3, facts, cumulative arrays/bitmaps, gold OBT |
| `atividade_acumulada` | 05 Fact vs cumulative tables | `atividade_acumulada_diaria` | Retail sales → activity fact → cumulative table → engagement buckets |
| `tabelas_ponte` | 07 Bridge tables | `tabelas_ponte_diaria` | Fact + bridge → allocation via bridge ∥ via arrays → reconciliation |
| `grafo_social` | 09 Graph modelling | `grafo_social` | Social OLTP → vertices (3 parallel) → edges (5 parallel) → validation |

```bash
docker exec -i curso_modelagem_postgres \
  psql -U aluno -d curso_modelagem -v ON_ERROR_STOP=1 -f /pgflow/examples/varejo_dw/run_all.sql
```

`run_all.sql` rebuilds the example from its raw seed. `atividade_acumulada` reads the
retail raw data, so run `varejo_dw/setup.sql` (or `scripts/setup_database.sql`) first.
Each `dag.sql` starts with `proc_reset_dag`, so examples can be re-run independently
without touching other DAGs. Details: [`examples/README.md`](examples/README.md).

### 3) Validate

```bash
./scripts/validate_all.sh
```

### Without Docker

`pgflow_engine.sql` and `run_all.sql` use `\ir`, so they work from any directory:

```bash
export PGHOST=localhost PGUSER=aluno PGDATABASE=curso_modelagem
psql -v ON_ERROR_STOP=1 -f pgflow_engine.sql
psql -v ON_ERROR_STOP=1 -f examples/varejo_dw/run_all.sql
psql -v ON_ERROR_STOP=1 -f examples/atividade_acumulada/run_all.sql
psql -v ON_ERROR_STOP=1 -f examples/tabelas_ponte/run_all.sql
psql -v ON_ERROR_STOP=1 -f examples/grafo_social/run_all.sql
```

---

## Core Schemas

### Engine/analytics schemas
- `dag_engine`
- `dag_medallion`
- `dag_semantic`

### Example schemas
- `varejo` (retail raw + DW — lesson 08)
- `atividade` (cumulative activity — lesson 05)
- `ponte` (bridge tables — lesson 07)
- `rede_social` (social raw + graph — lesson 09)
- `biblioteca` (library DDL — lesson 03, no DAG)

---

## Deploy and Run a DAG

### Declarative DAG deployment

```sql
CALL dag_engine.proc_deploy_dag('{
  "name": "daily_varejo_dw",
  "description": "Carga D-1 completa das Fatos e Dimensões do Varejo",
  "schedule": "0 2 * * *",
  "tasks": [
    {
      "task_name": "1_snapshot_clientes",
      "call_fn": "varejo.proc_snapshot_clientes",
      "call_args": ["$1"],
      "medallion_layer": "BRONZE",
      "dependencies": [],
      "max_retries": 0
    }
  ]
}'::JSONB, 'Initial deploy');
```

### Run a specific execution date

```sql
CALL dag_engine.proc_run_dag('daily_varejo_dw', '2024-05-04');
```

### Run catchup/backfill

```sql
CALL dag_engine.proc_catchup('daily_varejo_dw', '2024-05-06', '2024-07-04');
```

### Spec validation

`proc_deploy_dag` validates the whole spec before writing anything and rejects:

- a dependency that is not a task of the same spec (typos included);
- a `task_name` repeated in the spec, or already owned by **another** DAG
  (`task_name` is unique engine-wide: prefix tasks with the DAG name);
- an invalid `chunk_config`: unknown keys, missing `column`, `buckets` outside 2–64,
  `method` other than `hash`/`range`, or `call_args` without the method's token
  (`$chunk_filter` for `hash`; `$range_start` and `$range_end` for `range`);
- a graph that has a cycle or is not a single connected component.

### Failures are errors

`proc_run_dag` raises an `ERROR` (non-zero `psql` exit code) when the DAG does not exist,
when a run for that date already exists (use `proc_clear_run`), and when the run ends
`FAILED` or `DEADLOCK`. The run state and its telemetry are committed before the error,
so they stay queryable. Pass `p_raise_on_failure => FALSE` to only get the final status.

`proc_catchup` processes the whole range, then raises one `ERROR` listing the failed
dates. Dates already `SUCCESS` are skipped, so re-running it retries only the failures.

---

## Operations and Monitoring

Useful operational calls/queries:

### Clear a run

```sql
CALL dag_engine.proc_clear_run('daily_varejo_dw', '2024-05-04');
```

### Reset a whole DAG

Removes runs, versions, tasks, medallion telemetry, alerts and the pg_cron job of one
DAG; other DAGs and the business tables written by tasks are untouched.

```sql
CALL dag_engine.proc_reset_dag('daily_varejo_dw');
```

### Render DAG dependency graph (Mermaid)

```sql
SELECT dag_engine.fn_dag_to_mermaid('daily_varejo_dw');
```

### Engine percentile performance view

```sql
SELECT *
FROM dag_engine.v_task_percentiles
ORDER BY p99_ms DESC;
```

### Basic task metadata check

```sql
SELECT * FROM dag_engine.tasks;
```

---

## Validation / Testing

Primary validation path:

```bash
./scripts/validate_all.sh
```

It resets the database, applies the engine twice (idempotency check), runs every example from its raw seed and asserts:
expected run count per DAG, all runs/tasks `SUCCESS`, no orphan dblink workers, at most one
active version per DAG, and every derived layer populated. Each example's `analise.sql` also
runs the lesson's own assertions. Finally `tests/api_contract.sh` checks the API's error
contract (rejected specs, exit codes, persisted state on failure). Logs go to `validation_log.txt`.

To target a server other than the compose container:

```bash
PSQL="psql -h localhost -p 5432 -U aluno -d curso_modelagem" ./scripts/validate_all.sh
```

---

## Async Execution Notes

Execution model:
- Prefer **`pg_background`** when available.
- Fallback to **`dblink`** async execution when `pg_background` is unavailable.

Workers connect back to the same database over the local Unix socket
(`unix_socket_directories` + `port` + current database/user). To override, set the
`dag_engine.worker_dsn` GUC, e.g.:

```sql
ALTER DATABASE curso_modelagem SET dag_engine.worker_dsn = 'host=/var/run/postgresql port=5432 dbname=curso_modelagem user=aluno';
```

If no worker connection can be opened, tasks fall back to synchronous execution
(`task_instances.worker_conn = 'SYNC_FALLBACK'`).

---

## Important Caveats

- Some procedures use internal `COMMIT` for orchestration/worker control.
  - Do **not** call these inside outer transaction blocks — this includes
    `psql -c "CALL a; CALL b"`, which runs both statements in one implicit transaction.
- Cycle-prevention logic is enforced by trigger (`trg_check_cycles`) to block circular dependencies.
- Scheduling behavior depends on correct `pg_cron` environment/configuration.

---

## Development Workflow

1. Modify SQL objects in the relevant `engine/NN_*.sql` module and/or the examples.
   Keep each object defined **once**, in a module loaded after everything it references
   (views are bound at creation time; PL/pgSQL bodies are not). New modules must be
   added to `pgflow_engine.sql` in the right position.
2. Reapply SQL to local PostgreSQL (`pgflow_engine.sql` is idempotent).
3. Run validation script:
   ```bash
   ./scripts/validate_all.sh
   ```
4. Verify operational views/procedures with sample DAG runs.

---

## License

MIT License  
Copyright (c) 2026 Bruno Peixoto
