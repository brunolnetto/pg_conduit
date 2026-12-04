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
- [Public API (`pgflow` schema)](#public-api-pgflow-schema)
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
   - async worker dispatch over `dblink` (synchronous fallback)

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
│   ├── 12_proactive_observability.sql  # Queue depth, throughput, alerts
│   └── 13_public_api.sql       # pgflow schema: the public, documented API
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
│   ├── expand_sql.sh           # Inlines \ir includes so SQL can be piped to psql
│   └── validate_all.sh         # End-to-end validation (reset → engine ×2 → all examples → invariants → engine tests)
├── tests/
│   ├── run.sh                  # Test runner: throwaway database, all test files, coverage gate
│   ├── lib.sh, fixtures.sql    # Assertion helpers and fixture routines
│   └── test_*.sh               # Tests per area (spec, execution, operations, API, versioning, telemetry)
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

## Public API (`pgflow` schema)

The `pgflow` schema is the stable, documented interface (`\df+ pgflow.*` shows each
routine's comment). `dag_engine`, `dag_medallion` and `dag_semantic` are internal; the
`dag_engine.proc_*` procedures keep working for compatibility.

| Action | Call |
|---|---|
| Validate and publish a manifest (automatic semver) | `CALL pgflow.deploy(spec jsonb, summary text DEFAULT NULL)` |
| Dry-run validation, writes nothing | `SELECT pgflow.validate_spec(spec jsonb)` |
| Run one date (default: yesterday) | `CALL pgflow.run(dag_name, run_date, show_progress => false, raise_on_failure => true)` |
| Backfill a range (inclusive) | `CALL pgflow.catchup(dag_name, date_from, date_to, show_progress => false, version_id => NULL)` |
| Remove one run to reprocess it | `CALL pgflow.clear_run(dag_name, run_date)` |
| Remove all state of one DAG | `CALL pgflow.reset_dag(dag_name)` |

| Query | Returns |
|---|---|
| `pgflow.dags` | one row per DAG: active version, schedule, task count, last run |
| `pgflow.runs` | one row per run: status, version, duration, tasks by state, first error |
| `pgflow.versions` | version history with the published spec |
| `pgflow.run_status(dag_name, run_date DEFAULT NULL)` | the tasks of a run (default: the latest) |
| `pgflow.mermaid(dag_name, version_id DEFAULT NULL)` | Mermaid flowchart of the DAG |
| `pgflow.diff_versions(from_version_id, to_version_id)` | added / removed / changed tasks |

### Manifest

```sql
CALL pgflow.deploy('{
  "name": "daily_sales",
  "description": "D-1 sales load",
  "schedule": "0 2 * * *",
  "tasks": [
    {"task_name": "sales_extract", "call_fn": "sales.extract"},
    {"task_name": "sales_load",    "call_fn": "sales.load",
     "call_args": ["$1", {"literal": "full"}],
     "dependencies": ["sales_extract"], "max_retries": 2, "retry_delay_seconds": 10},
    {"task_name": "sales_by_customer", "call_fn": "sales.aggregate",
     "call_args": ["$1", "$chunk_filter"],
     "dependencies": ["sales_load"],
     "chunk_config": {"column": "customer_id", "method": "hash", "buckets": 4}}
  ]
}', 'initial deploy');

CALL pgflow.run('daily_sales', '2024-05-04');
CALL pgflow.catchup('daily_sales', '2024-05-01', '2024-05-31');
SELECT * FROM pgflow.runs WHERE dag_name = 'daily_sales' ORDER BY run_date;
```

| Key | Meaning |
|---|---|
| `name` *(required)*, `description`, `schedule` | `schedule`: 5-field cron, `@daily`-style macro or `N seconds` |
| `allow_disconnected` | `true` accepts independent chains in one DAG (default: a single connected graph) |
| `tasks[].task_name`, `tasks[].call_fn` *(required)* | `call_fn` is `schema.routine` (procedure or function). `task_name` is unique across the engine: prefix it with the DAG name |
| `tasks[].call_args` | default `["$1"]` (the run date). Each element is a JSON string = SQL expression, `{"literal": v}` = value quoted for you, `{"sql": "..."}` = explicit SQL, or a JSON number/boolean/null. Tokens: `$1`, `$chunk_filter`, `$range_start`, `$range_end` |
| `tasks[].dependencies` | names of tasks of the same DAG |
| `tasks[].max_retries`, `retry_delay_seconds`, `sla_ms_override` | non-negative integers |
| `tasks[].medallion_layer`, `layer` | free-text labels used by the telemetry and diagrams |
| `tasks[].chunk_config` | `{"column", "buckets" (2–64, default 4), "method": "hash" \| "range"}`. `hash` passes `$chunk_filter` (a predicate); `range` (default) passes `$range_start`/`$range_end`, contiguous inclusive windows covering the whole day |

### Validation happens at deploy time

`pgflow.deploy` (and `pgflow.validate_spec`) check the whole manifest before writing
anything, and reject with a message naming the task and the fix:

- unknown keys (e.g. `depends_on`), wrong types, missing `name`/`task_name`/`call_fn`;
- a `call_fn` that does not exist, or does not accept those arguments (the hint lists its signatures);
- `call_args` that are not valid SQL or do not match the routine's parameter types — every
  argument and the full call are analysed with `PREPARE`, nothing is executed;
- dependencies that are not tasks of the same spec, duplicate task names, task names
  owned by another DAG, cycles, disconnected graphs;
- invalid `chunk_config`, or `call_args` without the method's token;
- an invalid `schedule` (checked even without pg_cron).

A redeploy that changes nothing (or only task order / explicit defaults) creates no version.

### Failures are errors

`pgflow.run` raises an `ERROR` (non-zero `psql` exit code) when the DAG does not exist,
when a run for that date already exists (use `pgflow.clear_run`), and when the run ends
`FAILED` or `DEADLOCK`. The run state and its telemetry are committed before the error,
so they stay queryable. `raise_on_failure => false` only records the status.

`pgflow.catchup` processes the whole range, then raises one `ERROR` listing the failed
dates. Dates already `SUCCESS` are skipped, so re-running it retries only the failures.

A failed task marks every downstream task `UPSTREAM_FAILED`; independent branches go on.

### Operations

```sql
CALL pgflow.clear_run('daily_sales', '2024-05-04');   -- then run it again
CALL pgflow.reset_dag('daily_sales');                  -- runs, versions, tasks, telemetry, cron job
SELECT pgflow.mermaid('daily_sales');
SELECT * FROM pgflow.run_status('daily_sales');
SELECT * FROM dag_engine.v_task_percentiles ORDER BY p99_ms DESC;
```

`clear_run` does not undo what tasks wrote: tasks must be idempotent (e.g. delete-then-insert
for the run date).

---

## Validation / Testing

```bash
./scripts/validate_all.sh   # examples end to end + the engine test suite
tests/run.sh                # engine test suite only
```

`validate_all.sh` resets the database, applies the engine twice (idempotency check), runs
every example from its raw seed and asserts the expected run count per DAG, all
runs/tasks `SUCCESS`, no orphan dblink workers, at most one active version per DAG and
every derived layer populated. Each example's `analise.sql` also runs the lesson's own
assertions. Finally it runs the engine test suite. Logs go to `validation_log.txt`.

`tests/run.sh` creates a throwaway database (`TEST_DB`, default `pgflow_test`), loads the
engine and `tests/fixtures.sql`, runs every `tests/test_*.sh`, and enforces coverage:

- every routine in `pgflow`, `dag_engine`, `dag_medallion` and `dag_semantic` must run
  successfully at least once (measured with `track_functions = all`; requires a superuser);
- every view and materialized view must be checked by a test.

```bash
tests/run.sh tests/test_execution.sh   # one file, no coverage gate
KEEP_DB=1 tests/run.sh                 # keep the test database for inspection
```

CI (`.github/workflows/tests.yml`) runs `validate_all.sh` — examples plus the engine suite
and its coverage gate — on PostgreSQL 15 and 16 for every pull request.

To target a server other than the compose container:

```bash
PSQL="psql -h localhost -p 5432 -U aluno -d curso_modelagem" ./scripts/validate_all.sh
```

---

## Async Execution Notes

Execution model:
- Each task runs in its own session opened with **`dblink`** (`dblink_send_query`), so independent tasks run in parallel.

Workers connect back to the same database over the local Unix socket
(`unix_socket_directories` + `port` + current database/user). To override, set the
`dag_engine.worker_dsn` GUC, e.g.:

```sql
ALTER DATABASE curso_modelagem SET dag_engine.worker_dsn = 'host=/var/run/postgresql port=5432 dbname=curso_modelagem user=aluno';
```

If no worker connection can be opened, tasks fall back to synchronous execution
(`task_instances.worker_conn = 'SYNC_FALLBACK'`).

A worker running longer than `dag_engine.worker_timeout` (default `30 minutes`) is
cancelled: its task becomes `FAILED` and its dependents `UPSTREAM_FAILED`.

```sql
ALTER DATABASE curso_modelagem SET dag_engine.worker_timeout = '2 hours';
```

---

## Important Caveats

- `pgflow.run` and `pgflow.catchup` `COMMIT` between steps, so they cannot run inside a
  transaction block. Inside `BEGIN ... COMMIT` they fail fast with an explanatory error;
  `psql -c "CALL a; CALL b"` is also one implicit transaction — use one `CALL` per command.
- Cycle-prevention logic is enforced by trigger (`trg_prevent_cycles`) to block circular dependencies.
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
