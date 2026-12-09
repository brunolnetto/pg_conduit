# pg_conduit

Native PostgreSQL DAG orchestration engine (Airflow/dbt-like) built entirely in SQL/PLpgSQL, with built-in observability layers (Medallion: Bronze/Silver/Gold) and semantic reporting.

## TL;DR

- **Runs DAG orchestration inside PostgreSQL** (no external Python scheduler required).
- **Supports dependencies, retries, scheduling, async workers, catchup/backfill and DAGs of DAGs**.
- **Includes observability and SLA analytics** in `dag_medallion` and `dag_semantic`.
- **Comes with three example domains** (`varejo`, `saude`, `social`), each with several DAGs and an orchestrator DAG.

---

## Table of Contents

- [Architecture Overview](#architecture-overview)
- [Repository Structure](#repository-structure)
- [Prerequisites](#prerequisites)
- [Installation](#installation)
- [Quick Start](#quick-start)
- [Core Schemas](#core-schemas)
- [Public API (`conduit` schema)](#public-api-conduit-schema)
- [Validation / Testing](#validation--testing)
- [Async Execution Notes](#async-execution-notes)
- [Remote executors](#remote-executors)
- [Orchestration across clusters](#orchestration-across-clusters)
- [Multi-primary clusters](#multi-primary-clusters)
- [Multi-primary clusters: the control node](#multi-primary-clusters-the-control-node)
- [Multi-primary: collision-free IDs](#multi-primary-collision-free-ids)
- [Multi-primary: run claims](#multi-primary-run-claims)
- [Important Caveats](#important-caveats)
- [Development Workflow](#development-workflow)
- [License](#license)

---

## Architecture Overview

`pg_conduit` is centered around three schema layers:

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
   - **Silver**: normalized dimensions/facts (`dim_task` per version, `dim_run`, `fato_task_exec` per attempt)
   - **Gold**: the execution cube (`gold_execution_cube`), the data quality cube (`gold_quality_cube`) and SLA, critical-path, and health-oriented analytics

3. **`dag_semantic`**  
   Reporting/consumption layer for operational and management views.

---

## Repository Structure

```text
.
├── pg_conduit.sql           # Entry point: loads engine/ modules in dependency order (idempotent)
├── pg_conduit.control       # Extension control file (requires dblink)
├── Makefile                 # PGXS: builds sql/pg_conduit--<version>.sql from the engine, make install
├── META.json                # PGXN distribution metadata
├── engine/
│   ├── 01_bootstrap.sql        # Extensions, dag_engine schema, tasks, call builder, cycle guard
│   ├── 02_runtime_tables.sql   # dag_runs, task_instances, state_transitions, dag_versions
│   ├── 03_runner_helpers.sql   # Schedule helper, task health/percentile views, spec validation
│   ├── 04_medallion_bronze_silver.sql
│   ├── 05_medallion_gold.sql   # Gold views, materialized views, proc_run_medallion
│   ├── 06_semantic.sql         # dag_semantic reports and views
│   ├── 07_versioning.sql       # Semver, proc_deploy_dag, version diff/lineage
│   ├── 08_lineage_mermaid.sql  # Table lineage, topological sort, Mermaid rendering
│   ├── 09_catchup.sql          # Backfill
│   ├── 10_async_workers.sql    # Worker wrapper, spec → task rows (chunking), proc_load_dag_spec
│   ├── 11_scheduler_runner.sql # pg_cron registration, dblink dispatch, proc_run_dag, clear run
│   ├── 12_proactive_observability.sql  # Queue depth, throughput, alerts
│   ├── 13_public_api.sql       # pg_conduit schema: the public, documented API
│   ├── 14_data_contracts.sql   # Data contracts: deploy checks, gate tasks, results
│   ├── 15_node_ids.sql         # Multi-primary: interleaved sequences (configure_node)
│   ├── 16_semantic_layer.sql   # Semantic layer: semantic models, metrics (simple/ratio/derived/cumulative), joins by entities, versioned deploy, metric queries
│   ├── 17_semantic_saved_queries.sql # Semantic layer: saved queries and their Gold materializations
│   ├── 18_engine_semantic.sql  # Engine telemetry as semantic models and metrics; the per-DAG functions that read them
│   └── 99_finalize.sql         # Always last: steps that need the whole engine (re-applies configure_node)
├── examples/                   # Three domains, several DAGs each — see examples/README.md
│   ├── <domain>/
│   │   ├── setup.sql           # Raw data: the source system's schema + seed (the only input)
│   │   ├── procedures/         # One file per DAG (one procedure per task) + _all.sql
│   │   ├── dags/               # One manifest per DAG; _all.sql: children, then the orchestrator
│   │   ├── executar.sql        # Runs and backfill through the orchestrator
│   │   ├── analise/            # Read-only queries per DAG + verificacoes.sql (assertions)
│   │   └── run_all.sql         # setup → procedures → dags → executar → analise
│   ├── varejo/                 # Retail DW (each domain ends with a tour/ of engine features and its semantic layer)
│   ├── saude/                  # Multi-valued fact allocation (bridge vs arrays)
│   ├── social/                 # Social network as a graph + recommendations
│   └── run_all.sql             # All three domains
├── scripts/
│   ├── setup_database.sql      # Resets the public schema; loads every domain's raw + procedures
│   ├── expand_sql.sh           # Inlines \ir includes so SQL can be piped to psql
│   ├── build_extension.sh      # Engine → extension script (CREATE EXTENSION pg_conduit)
│   ├── test_extension.sh       # Extension upgrade (ALTER EXTENSION UPDATE) and pg_dump/restore
│   ├── psql_cmd.sh             # Uses the psql binary directly instead of Debian's pg_wrapper
│   ├── bench_workers.sql       # Dispatch overhead per task (short tasks, serial and wide DAGs)
│   ├── profile_suite.sh        # Test suite under pg_stat_statements + auto_explain → Markdown report
│   ├── profile_report.py       # Builds that report (statements, routines, plans from the server log)
│   ├── compare_timings.py      # CI test time budget: per-file timings vs. main's artifact
│   └── validate_all.sh         # End-to-end validation (reset → engine ×2 → all examples → invariants → engine tests)
├── tests/
│   ├── run.sh                  # Test runner: throwaway database, all test files, coverage gate
│   ├── lib.sh, fixtures.sql    # Assertion helpers and fixture routines
│   └── test_*.sh               # Tests per area (spec, execution, orchestration, run context, operations, API, versioning, telemetry)
├── docker/initdb/              # First-boot init scripts for the container
├── Dockerfile                  # postgres:15 + pg_cron (preloaded) + dblink
└── docker-compose.yaml
```

---

## Prerequisites

- Docker + Docker Compose (the bundled `Dockerfile` provides everything below), or
- PostgreSQL 14+ with:
  - `dblink` (required: async task workers)
  - `pg_cron` (optional: automatic scheduling; without it, DAGs run only when called)

> `pg_cron` must be present in `shared_preload_libraries`, and `cron.database_name`
> must point to the pg_conduit database. The `Dockerfile` already configures both.

---

## Installation

The engine installs either as an extension or as a plain script. Both are built from the
same `engine/` modules and create the same objects (schemas `conduit`, `dag_engine`,
`dag_medallion`, `dag_semantic`). It needs a superuser (`dblink` is not a trusted
extension). Install `pg_cron` first if you want scheduling: the engine detects it at
runtime.

**From PGXN**

```bash
pgxn install pg_conduit
psql -d mydb -c 'CREATE EXTENSION pg_conduit CASCADE'   # CASCADE also creates dblink
```

**From a checkout (PGXS)**

```bash
make && sudo make install            # uses the pg_config on PATH (PG_CONFIG=... to pick another)
psql -d mydb -c 'CREATE EXTENSION pg_conduit CASCADE'
```

**As a script** (development, or where you cannot install extension files)

```bash
psql -d mydb -v ON_ERROR_STOP=1 -f pg_conduit.sql   # idempotent: re-running it upgrades
```

### Upgrades, backups and removal (extension)

- **Upgrade:** install the new version's files and run
  `ALTER EXTENSION pg_conduit UPDATE`. The engine script is idempotent, so the upgrade
  script from each earlier version is the new script itself (`UPGRADE_FROM` in the
  `Makefile` lists the versions it is generated for).
- **Backup:** specs, versions, runs and telemetry are in the engine's tables, which are
  marked for `pg_dump`. Restore with triggers off, so the engine's state-change triggers
  do not log the restored rows a second time:
  `PGOPTIONS='-c session_replication_role=replica' psql -d newdb -f dump.sql`.
  Materialized saved queries (`dag_medallion.gold_sq_*`) are created at run time, so
  they are not extension members and `pg_dump` takes them as ordinary tables.
  The engine's own semantic models and metrics (`engine_*`) are not dumped: the
  engine installs them on load.
  The dump of an extension carries each sequence's value but not its `INCREMENT BY`: on a
  node set up for multi-primary, run `conduit.configure_node` again after the restore
  (the restored `dag_engine.node_config` has the values; `conduit.diagnose` shows
  `ids_interleaved = false` until then).
- **Removal:** `DROP EXTENSION pg_conduit CASCADE` removes every engine schema and object,
  and with them anything of yours that depends on them. Jobs in `pg_cron` belong to
  `pg_cron` and stay: unschedule them first
  (`SELECT cron.unschedule(jobname) FROM cron.job WHERE jobname = 'dag_alert_check' OR jobname LIKE 'dag\_run\_%'`).

---

## Quick Start

### 1) Build and start PostgreSQL

```bash
docker compose up -d --build
```

From `docker-compose.yaml`:
- Container: `conduit_postgres`
- Database: `conduit`
- User: `conduit`
- Password: `conduit`
- Host port: `5432` (set `CONDUIT_PORT` to use another one, e.g. `CONDUIT_PORT=55432 docker compose up -d --build`
  when a local PostgreSQL already listens on 5432)

The repository is mounted read-only at `/pg_conduit`. On the **first** start (empty volume)
the container runs `scripts/setup_database.sql` (raw data + procedures of every
domain) and then `pg_conduit.sql`.
To re-run initialization from scratch: `docker compose down -v && docker compose up -d --build`
(`-v` deletes the volume: runs, versions and telemetry are lost).

### 2) Run the examples

Each domain starts from the raw data of a source system and derives every other layer
with several DAGs, coordinated by an orchestrator DAG whose tasks trigger the others
(`"trigger"` in the manifest).

| Domain | DAGs | Raw → derived |
|---|---|---|
| `varejo` | `varejo_dimensoes`, `varejo_vendas`, `varejo_engajamento`; orchestrator `varejo_diario` | OLTP sales/customers → SCD1/2/3, point-in-time fact, cumulative arrays/bitmaps, gold OBT, engagement; cross-DAG reconciliation |
| `saude` | `saude_alocacao_bridge`, `saude_alocacao_array`; orchestrator `saude_diario` | Fact + bridge → allocation via bridge ∥ via arrays → reconciliation |
| `social` | `social_grafo`, `social_recomendacoes`; orchestrator `social_diario` | Social OLTP → graph (vertices, edges, validation) → influencers, recommendations, connection suggestions |

```bash
docker exec -i conduit_postgres \
  psql -U conduit -d conduit -v ON_ERROR_STOP=1 -f /pg_conduit/examples/run_all.sql
```

`run_all.sql` rebuilds each domain from its raw seed; `examples/<domain>/run_all.sql` runs
one. Each `dags/_all.sql` starts with `conduit.reset_dag` for its own DAGs, so domains can be
re-run independently without touching other DAGs. Details: [`examples/README.md`](examples/README.md).

To diagnose any DAG (an example or your own), in Markdown:

```bash
psql -At -c "SELECT conduit.diagnose('varejo_diario', 'markdown')"
```

### 3) Validate

```bash
./scripts/validate_all.sh
```

### Without Docker

`pg_conduit.sql` and `run_all.sql` use `\ir`, so they work from any directory:

```bash
export PGHOST=localhost PGUSER=conduit PGDATABASE=conduit
psql -v ON_ERROR_STOP=1 -f pg_conduit.sql
psql -v ON_ERROR_STOP=1 -f examples/run_all.sql
```

---

## Core Schemas

### Engine/analytics schemas
- `dag_engine`
- `dag_medallion`
- `dag_semantic`

### Example schemas
- `varejo` (retail raw + DW) and `engajamento` (customer activity), domain `varejo`
- `saude` (consultations, diagnoses, bridge and allocations)
- `social` (social OLTP, graph and recommendations)

---

## Public API (`conduit` schema)

The `conduit` schema is the stable, documented interface (`\df+ conduit.*` shows each
routine's comment). `dag_engine`, `dag_medallion` and `dag_semantic` are internal; the
`dag_engine.proc_*` procedures keep working for compatibility.

| Action | Call |
|---|---|
| Write a task routine (signature, idempotency, volume, chunking) | see [Writing a task](#writing-a-task) |
| Validate and publish a manifest (automatic semver) | `CALL conduit.deploy(spec jsonb, summary text DEFAULT NULL)` |
| Build the manifest in SQL instead of JSON | `conduit.dag(name, tasks => ARRAY[conduit.task(...), conduit.trigger(...)], contracts => ARRAY[conduit.contract(...)])`, see [Writing the manifest in SQL](#writing-the-manifest-in-sql) |
| Dry-run validation, writes nothing | `SELECT conduit.validate_spec(spec jsonb)` |
| Run one date (default: yesterday) | `CALL conduit.run(dag_name, run_date, show_progress => false, raise_on_failure => true)` |
| Backfill a range (inclusive) | `CALL conduit.catchup(dag_name, date_from, date_to, show_progress => false, version_id => NULL)` |
| Remove one run to reprocess it | `CALL conduit.clear_run(dag_name, run_date)` |
| Remove all state of one DAG | `CALL conduit.reset_dag(dag_name)` |
| Resume (or fail) runs left `RUNNING` by a failover | `CALL conduit.recover_runs(mode => 'requeue' \| 'fail')`, see [Recovering runs after a failover](#recovering-runs-after-a-failover) |
| Set the layer of tables (diagrams; a task takes the layer of the table it writes) | `SELECT conduit.set_layer('Gold', 'sales.daily', ...)`, `conduit.unset_layer(...)` |
| Run another DAG from a task (DAG of DAGs) | `{"task_name": "...", "trigger": "child_dag"}` in the manifest |
| Run a task on another PostgreSQL server | `SELECT conduit.set_executor(name, dsn)`, `conduit.install_executor(name)`, then `"executor": "<name>"` in the task; `conduit.unset_executor(name)`, see [Remote executors](#remote-executors) |
| Run a DAG on another pg_conduit cluster | `SELECT conduit.set_remote(name, dsn)`, then `"trigger": "<dag>", "remote": "<name>"` in the task; `conduit.unset_remote(name)`, see [Orchestration across clusters](#orchestration-across-clusters) |
| Transient execution state UNLOGGED (less WAL) or LOGGED (default; readable on replicas) | `CALL conduit.set_unlogged_state(true)`, see [Important caveats](#important-caveats) |
| Make this node the control node of a multi-primary cluster | `SELECT conduit.set_control_node()`, `conduit.unset_control_node()`, see [Multi-primary clusters](#multi-primary-clusters-the-control-node) |
| Accept writes on several primaries without ID collisions | `SELECT * FROM conduit.configure_node(node_index, node_count)` on each node, see [Multi-primary: collision-free IDs](#multi-primary-collision-free-ids) |
| Declare semantic models and metrics (versioned, independent of DAG deploys) | `CALL conduit.deploy_semantic(conduit.semantic_model(...) \| conduit.metric(...) \| jsonb array of them)`; dry run: `SELECT * FROM conduit.validate_semantic(spec)`, see [Semantic layer](#semantic-layer) |
| Save a metric query, optionally materialized as a Gold table | `CALL conduit.deploy_semantic(conduit.saved_query(name, metrics, group_by, grain, "where", fill_gaps, materialize))`; `CALL conduit.refresh_saved_query(name)`, `CALL conduit.drop_saved_query(name)`, see [Saved queries and materialization](#saved-queries-and-materialization) |
| Report rows processed, from inside a task | `PERFORM conduit.report_rows(n)` |
| Run date, from inside a task (error outside a run) | `conduit.run_date()` |
| Previous scheduled date, from inside a task | `conduit.prev_run_date(d DEFAULT conduit.run_date())` |
| Current run / DAG, from inside a task (NULL outside a run) | `conduit.run_id()`, `conduit.dag_name()` |
| Filter the current chunk, from inside a chunked task | `conduit.in_chunk(value)`, `conduit.chunk_window()` |

| Query | Returns |
|---|---|
| `conduit.dags` | one row per DAG: active version, schedule, task count, last run |
| `conduit.runs` | one row per run: status, version, duration, tasks by state, first error, `parent_run_id`, `trigger_source` (reads the live task state: unavailable on a replica with the transient state UNLOGGED, where `conduit.run_facts` has the runs already loaded) |
| `conduit.remotes`, `conduit.remote_runs`, `conduit.federated_runs` | registered remote clusters (DSN masked); the remote child run each task triggered; the runs of this cluster and of every remote in one view, see [Orchestration across clusters](#orchestration-across-clusters) |
| `conduit.versions` | version history with the published spec, generation in the version tree, parent version tag and runs executed |
| `conduit.executors` | remote executors: name and DSN (password masked) ([details](#remote-executors)) |
| `conduit.control_node` | the designated control node (`system_identifier`, `set_at`, `is_this_node`); empty = single node ([details](#multi-primary-clusters-the-control-node)) |
| `conduit.run_claims` | which node each (DAG, date) belongs to (`system_identifier`, `claimed_at`, `is_this_node`), its run (`run_id` NULL while the run does not exist here) and how many nodes claimed it (`claims`) ([details](#multi-primary-run-claims)) |
| `conduit.coordinators` | one row per run in progress: the coordinator that owns it (node `system_identifier`, timeline, pid), lease expiry, time remaining and `expired` ([details](#coordinator-lease-and-fencing)) |
| `conduit.run_status(dag_name, run_date DEFAULT NULL)` | the tasks of a run (default: the latest), with `rows_processed` |
| `conduit.mermaid(dag_name, version_id DEFAULT NULL)` | Mermaid flowchart of the DAG; each task with executions gets the class of its `conduit.health` label: `health_ok` (healthy), `health_warn` (attention), `health_critical` (critical), `health_calibrating` (fewer than 10 executions) |
| `conduit.diff_versions(from_version_id, to_version_id)` | added / removed / changed tasks |
| `conduit.report(dag_name)` | on-call summary of the latest run: status, failures, retries, SLA breaches, anomalies (reads the live task state: unavailable on a replica with the transient state UNLOGGED) |
| `conduit.run_profile(dag_name, run_date DEFAULT NULL)` | the tasks of a run (default: the latest): start relative to the run, queue wait, duration, volume, status, SLA, anomaly (reads the live task state: unavailable on a replica with the transient state UNLOGGED) |
| `conduit.health(dag_name)` | per active task: executions, success and retry rates, p50/p95, health score (with the standard deviation of the duration) and label, from the final executions in the execution cube (`engine_execution_*` metrics) |
| `conduit.version_performance(dag_name)` | per version: runs, success rate, mean and median wall time |
| `conduit.task_performance(dag_name)` | per task and version, chunks summed into their task: wall time (first start → last end) and total work (sum of durations); finished runs from the execution cube, runs in progress from the live task state (on a replica with the transient state UNLOGGED, only the runs already in the cube, with a `NOTICE`) |
| `conduit.diff_versions(dag_name)` | the diff between the two latest versions |
| `conduit.executions(dag_name)` | the execution cube: one row per run × task × attempt, with version, date, topology, chunk, outcome, duration, queue wait, volume, SLA and metrics accumulated up to that run, see [Execution cube](#execution-cube) |
| `conduit.run_facts(dag_name)` | the run cube: one row per run, with version, date, origin (`trigger_source`), milestones, wall, work, parallelism, critical path, queue, tasks by status, retries and volume, see [Run cube](#run-cube) |
| `conduit.table_layers` | tables with a registered layer or touched by active tasks: layer (NULL = not registered), tasks that write and read each one |
| `conduit.diagnose(dag_name)`, `conduit.diagnose(dag_name, format)` | all of the above for one DAG in one document: JSONB with a key per section (`dag`, `report`, `run_profile`, `health`, `version_performance`, `task_performance`, `version_impact`, `diff`, `contracts`, `lineage`, `concurrency`, `audit_trail`, `throughput`, `reliability`, `health_history`, `anomalies`, `alerts`, `remote_dags`, `mermaid`, `quality`, `run_facts` (the 30 latest runs), `dora` (the last `dag_engine.analytics_window_days` days)); `format => 'json'` (indented text) or `'markdown'` (a table per section, Mermaid in a fenced block) |
| `conduit.version_impact(dag_name)` | per task and version, against the previous one: success rate, logical-task wall, p95, queue wait and an impact signal (finished INCREMENTAL runs only, from the execution cube) |
| `conduit.concurrency(dag_name, run_date DEFAULT NULL)` | timeline of a run (default: the latest) and its child runs: tasks running, queued and blocked by dependencies at each transition (reads the live task state: unavailable on a replica with the transient state UNLOGGED) |
| `conduit.audit_trail(dag_name, run_date DEFAULT NULL)` | every state change of the tasks of a run (default: the latest) and its child runs, in order: attempt and, when an attempt fails (retry or final failure), its error (reads the live task state: unavailable on a replica with the transient state UNLOGGED) |
| `conduit.throughput(dag_name)` | per day: tasks, success rate, wall, average parallelism, tasks per wall hour, 7-day average and day-over-day change |
| `conduit.reliability(dag_name)` | weekly (against the previous 4 weeks) and monthly (× SLA) reliability, finished INCREMENTAL runs only (run cube: a run in progress is not counted) |
| `conduit.health_history(dag_name)` | streaks of healthy/degraded days per task and version, with a 32-day bitmap on the current streak |
| `conduit.anomalies(dag_name)` | out-of-normal durations (z-score) and volumes, and incidents classified by topology (reads the live task state: unavailable on a replica with the transient state UNLOGGED) |
| `conduit.alerts(dag_name)` | alerts fired: low health, SLA, continuous degradation |
| `conduit.check_alerts()` | evaluates alert conditions now, logs and notifies on `dag_alerts`; returns how many fired (pg_cron runs it every 5 min) |
| `conduit.schedules()` | the pg_cron job of each scheduled DAG and the alert job: schedule, scheduled/active, last execution |
| `conduit.contracts` | the data contracts of each DAG's active version: table, gate task, writer tasks, severity |
| `conduit.contract_results` | every contract check of every run: status, failing rows, detail |
| `conduit.check_contract(dag_name, table_name, run_date DEFAULT NULL)` | evaluates a contract now, without recording |
| `conduit.quality(dag_name)` | the data quality cube: one row per run × table × check × attempt, with version, date, table layer, severity, pass/warn/fail, failing rows and pass rates accumulated up to that run, see [Data quality cube](#data-quality-cube) |
| `conduit.lineage_check(dag_name)`, `conduit.lineage_check(spec jsonb)` | `dependencies` that disagree with the tables the routines read and write, for the active version or for a spec before the deploy ([details](#dependencies-and-table-lineage)) |
| `conduit.metrics(metrics, group_by, "where", grain, fill_gaps)`, `conduit.metrics_rows(...)`, `conduit.explain_metrics(...)` | semantic layer queries: metrics × dimensions (of the metric's model or of models joined by entities) × filter × grain as JSONB, as rows, or the generated SQL; `conduit.semantic_models`, `conduit.semantic_metrics`, `conduit.semantic_versions`, `conduit.diff_semantic(from_version_id, to_version_id)`, see [Semantic layer](#semantic-layer) |
| `conduit.semantic_saved_queries`, `conduit.saved_query_metrics(name)` | active saved queries with their materialization (table, version, last refresh, `status`: `fresh`, `stale`, `error`, `never_refreshed`, `not_materialized`), and a saved query's result as JSONB, see [Saved queries and materialization](#saved-queries-and-materialization) |
| `conduit.occupancy(dag_name, from_ts, to_ts, grain DEFAULT '1 minute')` | the occupancy cube: per interval of the grain, tasks running and queued (mean and peak), worker occupancy, time with a queue and time with a queue and no free slot; intervals with no activity show zero, see [Occupancy cube](#occupancy-cube) |
| `conduit.changes(dag_name)` | the change cube: one row per published version, with bump, `deployed_by`, change types, tasks added/removed/changed, contracts tightened/loosened, lead time and whether it failed in its first N runs, see [Change and incident cubes, DORA](#change-and-incident-cubes-dora) |
| `conduit.incidents(dag_name)` | the incident cube: one row per incident, from the first alert to the first healthy run after it, with task, alert type, version, alerts absorbed and time to recover |
| `conduit.dora(dag_name, from_ts DEFAULT NULL, to_ts DEFAULT NULL)` | DORA metrics per DAG over a window (default: the last 30 days): deployment frequency, lead time, change failure rate and time to restore |

The diagnosis functions (`report`, `run_profile`, `health`, `version_performance`,
`task_performance`, `diff_versions(dag_name)`, `version_impact`, `concurrency`, `audit_trail`, `throughput`, `reliability`,
`health_history`, `anomalies`, `alerts`, `executions`, `quality`, `occupancy`, `run_facts`, `changes`, `incidents`, `dora`, `diagnose`) filter by DAG; for an orchestrator they include the DAGs it
triggers, recursively, and every row carries its `dag_name`, so DAGs never mix.

### Execution cube

`conduit.executions(dag_name)` reads `dag_medallion.gold_execution_cube`, which the telemetry
step of every run (backfills included) loads for that run. It is the table to point a BI
tool at:

- **Grain: run × task × attempt.** A retried task has one row per attempt: the earlier
  ones with `outcome = 'RETRY'`, their own duration and their own error; the last one with
  `is_final_attempt`. Filter `is_final_attempt` to count executions, as the reports do.
- **Dimensions, denormalized:** DAG, version, `run_date`, `day_of_week`, `month`, run type,
  the task's topological layer, root/leaf **in the version of that run**, chunk
  (`logical_task_name`, `chunk_index`) and error class.
- **Measures of that execution:** outcome, duration, queue wait, volume, and SLA: the
  version's `sla_ms_override`, otherwise the p95 of the previous successful executions in
  the executions window (`sla_target_ms`, `sla_breached`).
- **Metrics accumulated up to that run**, in two windows: `days_*` over the executions of
  the last N days up to `run_date` (`dag_engine.analytics_window_days`, default 30) and
  `runs_*` over the last N executions up to that one (`dag_engine.analytics_window_runs`,
  default 20). Each has executions, success rate, retry rate, p50 and p95 (successful
  executions). A historical row does not change as history grows; the current figures
  are in `conduit.health`.

```sql
-- success rate of each task over its last 20 executions, as it was on each day
SELECT run_date, task_name, runs_executions, runs_success_rate, runs_p95_ms
FROM conduit.executions('daily') WHERE is_final_attempt ORDER BY task_name, run_date;
```

Underneath, `dag_engine.state_transitions` records the attempt of each transition and, when
an attempt fails, its error; `fato_task_exec` has one row per attempt, and `dim_task` one
row per version × task, so an old execution keeps the topology it ran with.

### Data quality cube

`conduit.quality(dag_name)` reads `dag_medallion.gold_quality_cube`, loaded for each run
(backfills included) from `conduit.contract_results`, in the same telemetry step as the
execution cube:

- **Grain: run × table × check × attempt**, one row per contract check of each attempt of
  the gate task (`gate_task`, `attempt`, `is_final_attempt`).
- **Dimensions, denormalized:** DAG, version, `run_date`, `day_of_week`, `month`, run type,
  table, its layer (`conduit.set_layer`, as it was when the row was first loaded; NULL when
  the table has no layer), check, column (or expression name) and severity.
- **Measures of that check:** `status`, and `passed`, `warned`, `failed` as 0/1 so they
  sum; `failing_rows` (0 when the check passed).
- **Rates accumulated up to that run**, per DAG × table × check × column, over every check
  (each attempt counts), in the two windows of the execution cube: `days_*` over the last N
  days up to `run_date` (`dag_engine.analytics_window_days`, default 30) and `runs_*` over
  the last N runs in which that check ran (`dag_engine.analytics_window_runs`, default 20).
  Each has evaluations, pass, warn and fail rates and the failing rows summed.

```sql
-- pass rate per layer over time
SELECT run_date, layer, round(100.0 * sum(passed) / count(*), 2) AS pass_rate
FROM conduit.quality('daily') GROUP BY run_date, layer ORDER BY run_date, layer;
```

`conduit.diagnose` has a `quality` section: the latest check of each table × check × column,
with its accumulated rates, lowest pass rate first.

### Run cube

`conduit.run_facts(dag_name)` reads `dag_medallion.gold_run_cube`, loaded by the telemetry
step of every run (backfills included). It is an accumulating snapshot, one row per run:

- **Milestones**, in order: `created_at` (the run was created), `first_task_start_at`,
  `last_task_end_at`, `finished_at` and `loaded_at` (the Gold load). A milestone the run
  never reached (no task started) stays NULL.
- **Dimensions:** DAG, version, `run_date`, `day_of_week`, `month`, run type, status,
  `origin` (`direct`, or `orchestrator` with `parent_run_id` and `parent_dag_name`) and
  `trigger_source`.
- **Measures**, which cannot be summed from the execution cube because wall time and
  parallelism do not add up:
  - `wall_ms`: run end − creation, the `duration_ms` of `conduit.runs`;
  - `tasks_wall_ms`: last task end − first task start, the wall of `conduit.task_performance`;
    `startup_ms`: first task start − creation;
  - `work_ms`: the sum of the durations of every attempt; `avg_parallelism = work_ms / tasks_wall_ms`;
  - `critical_path_ms`: the dependency chain (topology of the run's version) with the
    largest sum of durations;
  - `queue_ms`, tasks by final status, `retries` (attempts before the final one) and
    `rows_processed`.

`trigger_source` (also in `dag_runs` and `conduit.runs`) says who started the run:

| Value | Written by |
|---|---|
| `manual` | `conduit.run` (and a direct call to `dag_engine.proc_run_dag`) |
| `cron` | the DAG's pg_cron job (`dag_engine.proc_scheduled_run`) |
| `catchup` | `conduit.catchup` |
| `orchestrator` | `conduit.trigger_dag`, local or on a remote cluster |
| `recovery` | a resumed orphan run: `conduit.recover_runs`, or `conduit.run` on the same day |

Runs created before the column existed keep `trigger_source = NULL`: their origin was not
recorded, and the engine does not guess it. Upgrading re-registers the pg_cron jobs of
scheduled DAGs with the new command.

```sql
-- how much of each day's wall time the critical path explains, per origin
SELECT run_date, trigger_source, wall_ms, critical_path_ms, avg_parallelism
FROM conduit.run_facts('daily') ORDER BY run_date;
```
`dag_semantic.vw_master` and `dag_semantic.dashboard_config` were removed: the cube replaces
the first, and nothing read the second.

### Occupancy cube

`conduit.occupancy(dag_name, from_ts, to_ts, grain)` reads `dag_medallion.gold_occupancy_cube`,
a periodic snapshot rebuilt from `dag_engine.state_transitions`: one row per minute × DAG
with activity. Use it to size workers and to place schedules.

- **Running:** a task from the moment it enters RUNNING until it leaves it (a task still
  RUNNING counts up to the end of the loaded window; a finished run closes what it left open).
- **Queued:** PENDING and ready to dispatch: its dependencies already in SUCCESS and, for a
  retry, the retry delay elapsed. Waiting for a dependency or for the retry delay is not a queue.
- **Measures per interval:** running and queued tasks, mean (task-seconds / interval
  length) and peak; worker occupancy (`occupancy_pct`, mean running / `worker_slots`);
  `queued_seconds`, the time with a queue; and `saturated_seconds`, the time with a queue
  while the tasks running in the cluster, of any DAG, fill every slot. Overlapping runs of
  a DAG add up.
- **Slots:** the `dag_engine.worker_slots` GUC, the number of tasks the server can run at
  once (below `max_connections` and `max_worker_processes`; the engine does not cap
  parallelism, each task is a `dblink` session). **Set it to get `occupancy_pct` and
  `saturated_seconds`**: without it the capacity is unknown and they are NULL, while the
  running and queued measures stay; `conduit.diagnose` in Markdown points this out. The
  value at load time is kept on the row.

  ```sql
  ALTER DATABASE mydb SET dag_engine.worker_slots = 8;
  ```
- **Grain:** a multiple of 1 minute (default `'1 minute'`), aligned to midnight; the first
  interval contains `from_ts`. Coarser grains average the minutes, take the highest peak
  and add the times. An interval with no activity shows zero.
- **Load:** incremental, in the global refresh after each run (and at the end of a
  catchup): from a watermark up to the last closed minute, with one minute of slack, so only
  new intervals. `CALL dag_medallion.proc_upsert_occupancy_cube(from_ts, to_ts)` reloads a
  window from the transitions that still exist.
- **`clear_run`** loads the closed minutes before deleting the run's transitions and keeps
  the past occupancy (the workers were busy; a new execution of that date lands on other
  minutes). `reset_dag` deletes the DAG's rows. With `conduit.set_unlogged_state(true)`,
  `state_transitions` is UNLOGGED: the cube is the copy that survives a crash.

```sql
-- peak and mean running tasks per hour over the last day, with the time spent queued with no free slot
SELECT dag_name, bucket_start, running_avg, running_peak, occupancy_pct, saturated_seconds
FROM conduit.occupancy('daily', now()::timestamp - interval '1 day', now()::timestamp, '1 hour');
```

### Change and incident cubes, DORA

Two more cubes in `dag_medallion`, crossed with the run cube into the DORA metrics of the
pipeline.

**Change cube** (`gold_change_cube`, read with `conduit.changes(dag_name)`): one row per
published version, loaded at deploy time (and, on upgrade, for every version without a row),
diffed against its parent version.

- **Dimensions:** DAG, `deployed_at` (`deploy_date`, `day_of_week`, `month`), `deployed_by`,
  `bump` (`INITIAL`, `MAJOR`, `MINOR`, `PATCH`, from the version tags) and `change_types`:
  `ADDED`, `REMOVED`, `PROC_CHANGED`, `DEPS_CHANGED`, `CONFIG_CHANGED` (as in
  `conduit.diff_versions`), `CONTRACT_TIGHTENED`, `CONTRACT_LOOSENED`, `CONTRACT_CHANGED`,
  `SCHEDULE_CHANGED` and `MANIFEST_CHANGED` (description, `allow_disconnected`,
  `lineage_check`). The first deploy is `{INITIAL}`, with every task counted as added.
- **Measures:** `tasks_total`, `tasks_added`, `tasks_removed`, `tasks_changed` (tasks with a
  changed routine, dependencies or settings) and the contracts (tables) with a rule
  tightened, loosened or changed with no possible comparison.
- **From the runs of the version**, computed when read from the run cube:
  `first_success_at` and `lead_time_ms`, and `first_runs` / `first_runs_failed` /
  `change_failed` over the first N runs (see below).

**Incident cube** (`gold_incident_cube`, read with `conduit.incidents(dag_name)`): an
accumulating snapshot, one row per incident.

- **Start:** an alert of the DAG (`alert_log`: health, SLA, degradation streak, failover
  recovery) while the DAG has no open incident. It gives the incident its id (the
  `alert_id`), task, alert type and date; the version is the one published at that moment.
- **End:** the first healthy run after the alert: a run of the DAG, of any type, with status
  `SUCCESS` and **created at or after the alert**, the one that finishes first. A run already
  in progress when the alert fired does not count: it may be the one that caused it.
  `time_to_recover_ms` = its end − the alert.
- Alerts of the DAG fired while the incident is open join it (`alerts_count`,
  `alert_types`, `last_alert_at`); an alert at or after the recovery opens a new one. With no
  healthy run yet the incident stays open (`is_open`).
- **Load:** in the global refresh after each run (and at the end of a catchup): open
  incidents are rewritten and new ones opened; closed ones do not change. `clear_run`
  recomputes the DAG's incidents whose recovery may depend on the cleared run; `reset_dag`
  deletes both cubes' rows.

**`conduit.dora(dag_name, from_ts, to_ts)`**: one row per DAG of the family over the window
`[from_ts, to_ts)` (default: the last `dag_engine.analytics_window_days` days, 30, up to now):

| Metric | Definition |
|---|---|
| `deployments`, `deploys_per_week` | versions published in the window (the first deploy counts) |
| `lead_time_median_ms`, `lead_time_avg_ms` | deploy → end of the first successful run of that version, over the versions of the window that already have one |
| `change_failure_rate` | `changes_failed` / `changes_evaluated` × 100: a version fails when any of its **first N runs** (creation order, any run type) ends `FAILED` or `DEADLOCK`; it is evaluated once one of them has finished. N is `dag_engine.change_failure_runs` (default 3, reported as `failure_window_runs`) |
| `incidents`, `incidents_recovered`, `incidents_open` | incidents opened in the window |
| `time_to_restore_median_ms`, `time_to_restore_avg_ms` | over the recovered incidents opened in the window |

```sql
-- DORA over the last quarter, and the versions that failed
SELECT * FROM conduit.dora('daily', now()::timestamp - interval '90 days', now()::timestamp);
SELECT version, bump, change_types, lead_time_ms FROM conduit.changes('daily') WHERE change_failed;
```

`conduit.diagnose` has a `dora` section with the default window.

### Semantic layer

Metrics are defined once, over **semantic models**, and the SQL is generated (inspired by
MetricFlow; #71, phases 1 and 2). A semantic model binds a table or view to:

- **entities**: keys, `primary` (one row per value; at most one per model, and an entity is
  `primary` in one model only), `unique` or `foreign`. `primary`/`unique` are checked
  against the data (or a single-column unique index) at deploy time;
- **dimensions**: `categorical` (default) or `time`, with a minimum `grain` (`day`, `week`, `month`);
- **measures**: `sum`, `count`, `count_distinct`, `avg`, `min`, `max`, `percentile` (`p`),
  `stddev`, `stddev_pop` and `sum_boolean`, each with its time dimension of aggregation
  (`agg_time_dimension`: the measure's, the model's, or the model's only time dimension).
  Measure names are unique across models. `sum`, `avg`, `percentile`, `stddev` and
  `stddev_pop` need a numeric `expr`. `stddev` is the sample standard deviation
  (PostgreSQL's `stddev`/`stddev_samp`, the one `conduit.health` uses) and `stddev_pop` the
  population one; as in PostgreSQL, both are `NULL` over no rows, and over one row `stddev`
  is `NULL` and `stddev_pop` is 0. In a `cumulative` metric the deviation is computed over
  the rows of the window.

`expr` (default: the column with the item's name; `count` without `expr` counts rows) is
either one word, a column, quoted for you, or a scalar SQL expression over one row, written
by whoever deploys (like `call_fn`): no `;`, comments, `$` or `\`, balanced quotes and
parentheses, compiled against the table at deploy time.

**Metrics** are:

- `simple`: one measure, optional `filter`;
- `ratio`: `numerator` ÷ `denominator`, two measures (of the same model, then with the same
  time dimension, or of two models), `NULL` on a zero denominator;
- `derived`: an `expr` over other metrics (`metrics`: names, or `{"name", "alias",
  "offset_window"}`). `offset_window` (`<n> day|week|month`) compares with an earlier
  period: the input's time is shifted forward before it is truncated to the query grain, so
  the row for week *t* holds the value of week *t* − 1 week (needs `metric_time` in
  `group_by`). `expr` is not SQL: input names (alias, or the metric name), numbers,
  `+ - * /`, parentheses and `abs`, `ceil`, `coalesce`, `floor`, `greatest`, `least`,
  `nullif`, `round`, rewritten token by token and compiled at deploy time. Derived metrics
  can use derived metrics; a cycle is refused at deploy time;
- `cumulative`: a measure accumulated over the time spine, with a moving `window`
  (`<n> day|week|month`), `grain_to_date` (`week`, `month`: from the start of that period)
  or neither (since the beginning). Each period of the query grain holds the value as of
  its end: the rows in the window that ends where the next period starts. Periods come from
  `dag_semantic.time_spine`, from the first to the last row of the measure; needs
  `metric_time` in `group_by`, and the query grain cannot be coarser than `grain_to_date`.
  A `"where"` on `metric_time` selects the periods shown (the window still looks back).

```sql
CALL conduit.deploy_semantic(jsonb_build_array(
    conduit.semantic_model('orders', source => 'shop.orders',
        entities   => '{"order": {"type": "primary", "expr": "order_id"}, "customer": {"type": "foreign", "expr": "customer_id"}}',
        dimensions => '{"ordered_at": {"type": "time", "grain": "day"}, "status": {}, "channel": {}}',
        measures   => '{"orders": {"agg": "count"}, "revenue": {"agg": "sum", "expr": "amount"},
                        "paid": {"agg": "sum_boolean", "expr": "status = ''PAID''"}}'),
    conduit.metric('revenue', measure => 'revenue'),
    conduit.metric('web_revenue', measure => 'revenue', filter => 'channel = ''web'''),
    conduit.metric('paid_rate', type => 'ratio', numerator => 'paid', denominator => 'orders'),
    conduit.metric('revenue_wow', type => 'derived', expr => 'revenue - prev',
        metrics => '["revenue", {"name": "revenue", "alias": "prev", "offset_window": "1 week"}]'),
    conduit.metric('revenue_7d', type => 'cumulative', measure => 'revenue', "window" => '7 days'),
    conduit.metric('revenue_mtd', type => 'cumulative', measure => 'revenue', grain_to_date => 'month')));

SELECT conduit.metrics(ARRAY['revenue', 'paid_rate'], ARRAY['metric_time', 'channel'],
                       'status <> ''CANCELLED''', 'week');                     -- JSONB: [{...}, ...]
SELECT * FROM conduit.metrics_rows(ARRAY['revenue'], ARRAY['metric_time'], grain => 'month')
    AS r(metric_time date, revenue numeric);                                 -- rows
SELECT conduit.explain_metrics(ARRAY['web_revenue'], ARRAY['channel']);      -- the SQL
```

- **Deploy** (`conduit.deploy_semantic(spec, summary)`): one definition or a JSONB array
  (models first, then metrics). Each model and each metric has its own semver history in
  `conduit.semantic_versions`, independent of DAG deploys. The stored definition is
  normalized, so the same model written differently is not a new version. Bump: an item
  removed, a `type`, the `source` or a coarser grain is MAJOR; an item added, `expr`, `agg`,
  `p`, `agg_time_dimension`, a finer grain or a metric's measure/filter is MINOR;
  `description`/`label` is PATCH. Derived and cumulative metrics follow the same rule (MAJOR
  when a query that worked may stop working, MINOR when values change): a derived `expr`
  or its inputs, a `window` and a coarser `grain_to_date` are MINOR; a finer (or new, except
  `month`) `grain_to_date` and an input with `offset_window` where there was none (the
  metric now needs `metric_time`) are MAJOR. Within an array, derived metrics are deployed
  after the metrics they use. A model cannot drop a measure an active metric uses.
  `conduit.validate_semantic(spec)` runs the deploy and rolls it back; `conduit.diff_semantic`
  compares two versions.
- **What a deploy revalidates.** Only what depends on the items that changed, not the whole
  catalog (the engine alone has ~48 metrics): the items themselves; the active metrics that
  use a changed model (its measures, the derived metrics over them, in a chain, and the
  metrics whose `filter` uses a name reached through it by a join) or a changed metric
  (derived metrics, checked at the end of the deploy, so a derived metric and its input can
  change together in one array); the saved queries over them; and the engine's per-DAG
  queries over them (`dag_semantic.engine_queries`; the others keep their SQL). A model
  affects a name reached by a join when it defines the name (before or after the change:
  removed, retyped, or a new candidate that makes the name ambiguous) or shares an entity
  with the measure's model (it may be the middle of a two-join path). Every identifier in a
  `"where"` or `filter` counts as a name used, keywords included, and anything that cannot
  be resolved is always revalidated. The engine's reload does the same for the user's
  metrics and saved queries.
- **Query** (`metrics`, `group_by`, `"where"`, `grain` = `day`, `fill_gaps` = false): metrics
  of any models. `group_by` takes dimensions, entities and `metric_time` (each measure's time
  dimension, truncated to `grain`); time
  dimensions are truncated to `grain` too, which cannot be finer than their own. Columns:
  `group_by` in order, then the metrics; metric values are `numeric` (`min`/`max` keep the
  expression's type) and time keys are `date`. Rows are ordered by the `group_by` columns.
  `fill_gaps => true` (needs `metric_time`) adds the empty periods from the time spine
  (`dag_semantic.time_spine`, 2000–2099) for every combination of the other keys, with `NULL` metrics.
- **Joins by entities.** A name in `group_by`, `"where"` or a metric `filter` is looked up
  in the measure's model first, then in the models it reaches through entities, up to two
  joins: model A reaches B through entity `e` when both have `e` and `e` is `primary` or
  `unique` in B (at most one B row per A row). The join is a `LEFT JOIN` (no A row is
  lost), and each joined model is a subquery projecting only the expressions used. Each
  measure is aggregated in its own model, so metrics of different models in one query are
  computed separately and joined on the `group_by` keys. Refused, with a clear error:
  - an **ambiguous path** (a model reaching another by two routes, e.g.
    orders → customers → regions and orders → stores → regions), at deploy time;
  - **fanout**: a name reachable only through a join to a `foreign` entity (many rows per
    value) would multiply the measure's rows, e.g. counting customers by the channel of
    their orders; at deploy time for a metric `filter`, at query time for `group_by`/`"where"`;
  - a name found in two reachable models (rename one of the dimensions); a name of the
    measure's own model always wins.

  `conduit.explain_metrics` shows the joins, the `offset_window` shifts and the time spine
  of cumulative metrics.
- **`where` and `filter` are not SQL.** They come from whoever queries, so they accept only
  a restricted format, parsed and regenerated (values quoted with `quote_literal`):
  `name op value`, `name IS [NOT] NULL`, `name [NOT] IN (v, ...)`, `name [NOT] BETWEEN v AND v`,
  `name [NOT] LIKE|ILIKE 'text'`, combined with `AND`, `OR`, `NOT` and parentheses. `name`
  is a dimension or an entity (of the model or of a joined model) or `metric_time` (the
  untruncated time; in a cumulative metric, the period); `op` is `= <> != < <= > >=`; values are `'text'` (`''` inside), numbers, `TRUE`, `FALSE`. Anything
  else (`;`, comments, functions, subqueries, other columns) is an error.

#### Saved queries and materialization

A **saved query** names the parameters of `conduit.metrics` (phase 3 of #71). It is
deployed with `conduit.deploy_semantic`, like models and metrics (kind `saved_query`, its
own semver history; in an array, models go first, then metrics, then saved queries). The
stored `where` is canonical (tokens of the restricted format, lowercase names), so the same
filter written differently is not a new version. Bump: `metrics`, `group_by` or `grain`
(the shape of the result) is MAJOR, `where` or `fill_gaps` MINOR, `materialize` and
`description` PATCH. The name follows the usual pattern, up to 55 characters.

```sql
CALL conduit.deploy_semantic(conduit.saved_query('weekly_sales',
    metrics => ARRAY['revenue', 'paid_rate'], group_by => ARRAY['metric_time', 'channel'],
    grain => 'week', "where" => 'status <> ''CANCELLED''', materialize => true));

SELECT conduit.saved_query_metrics('weekly_sales');                      -- runs it
SELECT conduit.metrics(ARRAY['paid_rate', 'revenue'], ARRAY['channel', 'metric_time'],
                       'status <> ''CANCELLED''', 'week');               -- served by the Gold table
SELECT conduit.explain_metrics(ARRAY['revenue', 'paid_rate'], ARRAY['metric_time', 'channel'],
                               'status <> ''CANCELLED''', 'week');
-- -- materialização: consulta salva "weekly_sales" v1.0.0 (dag_medallion.gold_sq_weekly_sales), atualizada em ...
-- SELECT metric_time, channel, revenue, paid_rate FROM dag_medallion.gold_sq_weekly_sales ORDER BY 1, 2
```

- **Materialization** is opt-in (`materialize => true`): the result is stored in the Gold
  table `dag_medallion.gold_sq_<name>`, registered in
  `dag_semantic.saved_query_materializations` with the saved query version and a hash of
  the SQL that produced it. The whole table is recomputed (a metric does not split by run
  in general: `count_distinct`, `percentile`, `ratio`):
  - by the telemetry refresh (`proc_refresh_global_telemetry`), that is after every
    non-`BACKFILL` run and once at the end of a catchup. A failing refresh (a dropped
    source, a data error) does not fail the run: it is kept in `last_error`, with a `WARNING`;
  - by hand: `CALL conduit.refresh_saved_query(name)` (an error if it fails), or with no
    name, all of them;
  - by every semantic deploy, in the same transaction: a saved query whose version or
    generated SQL changed (its own redeploy, or a metric/model it uses) is rematerialized.
    The deploy also fails if a model or metric change breaks an active saved query (a
    dimension it groups or filters by is gone). `conduit.validate_semantic` checks without
    materializing.
- **Query:** `conduit.metrics`, `metrics_rows` and `explain_metrics` read the Gold table
  when the query matches a materialized saved query: the same metrics and the same
  `group_by` (in any order: the columns and the row order follow the request), the same
  `grain` and `fill_gaps`, and the same canonical `where`. A subset of the metrics or a
  coarser grain is computed on the fly in this phase. The table is used only if the SQL the
  compiler generates for the saved query today is the one that built it and its version is
  the active one, so the result is the one computed on the fly as of the last refresh.
  `explain_metrics` starts with a comment saying which materialization was used, or why a
  matching one was not (`stale`); without a match the SQL is unchanged.
- **Removal:** `materialize => false` in a redeploy, or `CALL conduit.drop_saved_query(name)`
  (deactivates the version, keeping the history), drops the table. Table and column names
  are validated names quoted with `%I`.

#### Engine telemetry as semantic models

The engine declares its own telemetry in the semantic layer (phase 4 of #71): the cubes
and the sources of the per-DAG functions are semantic models, and the success rates,
percentiles, wall times and DORA figures are metrics. They are installed with the engine
(`engine/18_engine_semantic.sql`) and queried like any other metric:

| Model | Source | Metrics (examples) |
|---|---|---|
| `engine_executions` | `gold_execution_cube` | `engine_executions`, `engine_execution_success_rate`, `engine_execution_retry_rate`, `engine_execution_p50_ms`, `engine_execution_p95_ms`, `engine_execution_queue_wait_ms`, `engine_execution_tasks`, `engine_rows_processed` (`conduit.version_impact`); `engine_execution_duration_p50_ms`, `engine_execution_duration_p95_ms`, `engine_execution_duration_stddev_ms` (all final executions, failed ones included; `conduit.health`) |
| `engine_runs` | `gold_run_cube` | `engine_run_count`, `engine_run_ok_count`, `engine_run_success_rate` (`conduit.reliability`), `engine_run_wall_ms`, `engine_run_wall_p95_ms`, `engine_run_parallelism`, `engine_run_critical_path_ms`, `engine_run_queue_ms` |
| `engine_task_runs` | `dag_semantic.vw_engine_task_runs`: run × logical task, from `gold_execution_cube` (`vw_engine_task_runs_closed`), or from `task_instances` while the run is not in the cube yet (`is_open`); on a replica with the transient state UNLOGGED, the engine queries read only `vw_engine_task_runs_closed` | `engine_task_chunks`, `engine_task_ok_runs`, `engine_task_wall_ms`, `engine_task_wall_median_ms`, `engine_task_work_ms` (`conduit.task_performance`; the wall of `conduit.version_impact`) |
| `engine_run_log` | `dag_engine.dag_runs` (every run, in progress included) | measures only |
| `engine_quality` | `gold_quality_cube` | `engine_contract_checks`, `engine_contract_pass_rate`, `engine_contract_failing_rows` |
| `engine_occupancy` | `gold_occupancy_cube` | `engine_running_task_seconds`, `engine_queued_task_seconds`, `engine_saturated_seconds`, `engine_running_peak` |
| `engine_changes` | `dag_semantic.vw_engine_changes` | `engine_deployments`, `engine_lead_time_median_ms`, `engine_change_failure_rate` (`conduit.dora`, `conduit.changes`) |
| `engine_incidents` | `gold_incident_cube` | `engine_incidents`, `engine_incidents_open`, `engine_time_to_restore_median_ms` (`conduit.dora`) |

```sql
SELECT * FROM conduit.semantic_metrics WHERE name LIKE 'engine\_%';      -- the full list
SELECT conduit.metrics(ARRAY['engine_run_count', 'engine_run_success_rate'],
                       ARRAY['dag_name', 'metric_time'], 'run_type = ''INCREMENTAL''', 'month');
SELECT * FROM conduit.metrics_rows(ARRAY['engine_execution_p95_ms'], ARRAY['task_name'],
                                   'dag_name = ''daily''') AS r(task_name text, p95 numeric);
```

- **The functions read the metrics.** `conduit.task_performance`, `version_impact`,
  `reliability`, `dora` and `health` compute their figures with these metrics (rounding,
  the comparison with the previous version or weeks, the health score and the signals stay
  in the function), so
  a metric means the same thing in a function and in `conduit.metrics`. Their queries are
  compiled when the semantic catalog changes (`dag_semantic.engine_queries`), not on each
  call, and filter the DAG family (`dag_name IN (...)`) before aggregating.
- **One health score.** The health score of `conduit.health` is also what the daily
  health bitmap and monthly array (`conduit.health_history`), the colors of
  `conduit.mermaid`, the `HEALTH_DEGRADED` alert and the health columns of the monthly
  report (`conduit.reliability`) use. Inside a run, the bitmap and the array read the same
  query written as static SQL over the execution cube (its plan is cached instead of
  compiled and planned on each run); a test keeps the two equal.
- **The cubes are the source.** The per-DAG functions read the cubes, which are durable
  (they survive a failover with `conduit.set_unlogged_state(true)`, where the new primary
  gets the transient task state empty) and complete: reloading the engine loads into them
  the runs that are in `fato_task_exec` but not in the cubes, i.e. the history of an
  installation upgraded from a version without the cubes
  (`dag_medallion.proc_load_missing_cubes`). The live state only covers what the cube does
  not have yet: `conduit.task_performance` adds the runs in progress from `task_instances`
  (`engine_task_runs`, `is_open`). `version_impact` and `reliability` count finished runs
  only, so a run in progress no longer counts as a run without success. There is one wall
  per logical task (`engine_task_wall_ms`) for both `task_performance` and `version_impact`.
- **The `engine_` prefix is reserved.** `conduit.deploy_semantic` and `validate_semantic`
  refuse a model, metric or measure named `engine_*` and an `engine_*` entity declared
  `primary` or `unique`, so the engine's definitions cannot be replaced. A user model can
  reach the engine's through a `foreign` entity (`engine_run` = `run_id`,
  `engine_version` = `version_id`, `engine_incident` = `incident_id`), e.g. a cost per run
  grouped by `run_status`.
- **Installation.** Reloading the engine (`ALTER EXTENSION UPDATE`, the script again)
  deploys only the definitions that changed: an unchanged reload creates no version. The
  engine's versions have negative `version_id`s and are left out of the extension's
  `pg_dump`: a restore keeps the user's versions and the engine reinstalls its own.
  On a multi-primary cluster only the control node installs them.
- **Lifecycle of the engine's definitions.** On each reload that changes something:
  - an `engine_*` model or metric that left the engine is deactivated (its versions stay
    in `dag_semantic.semantic_versions`);
  - a user metric or saved query that no longer compiles against the new engine
    definitions (e.g. a derived metric over a removed `engine_*` metric) is deactivated
    too, rather than failing the reload: a `WARNING`, a `SEMANTIC_DEACTIVATED` row in
    `dag_engine.alert_log` (with the reason) and a `pg_notify` on `dag_alerts`. Its history
    stays; deploy a version that compiles to bring it back. A deactivated saved query's
    materialization is dropped;
  - materialized saved queries whose SQL changed (they use an `engine_*` metric the reload
    changed) are refreshed at once; under `CREATE/ALTER EXTENSION` they stay `stale`
    (computed live by `conduit.metrics`) until the next refresh, after a run or
    `conduit.refresh_saved_query()`, so the recreated table does not become an extension
    member;
  - the per-DAG functions declare their column types (`dag_semantic.engine_queries.types`),
    so a definition that would change one (e.g. `max` over an `INT` column where the
    function declares `numeric`) is refused when the queries are compiled, naming the
    metric, the function and both types, and the whole deploy is rolled back. User metrics
    declare no type and are not checked.
- **Removed in 0.2.0.** The models `engine_task_executions` and `engine_task_run_execs`
  (views `dag_semantic.vw_engine_task_executions` and `vw_engine_task_run_execs`) duplicated
  `engine_executions` and `engine_task_runs` and are gone, with their metrics. Use instead:

  | Removed | Use |
  |---|---|
  | `engine_task_executions`, `engine_task_ok_executions`, `engine_task_success_rate` | `engine_executions`, `engine_execution_ok`, `engine_execution_success_rate` |
  | `engine_task_chunk_count`, `engine_task_p95_ms`, `engine_task_queue_wait_ms` | `engine_execution_tasks`, `engine_execution_p95_ms`, `engine_execution_queue_wait_ms` |
  | `engine_task_exec_wall_ms`, `engine_task_exec_work_ms` | `engine_task_wall_ms`, `engine_task_work_ms` with `is_open = FALSE` |

  The `engine_executions` metrics count the final attempt only, as before; its dimension
  for the result is `outcome` (was `final_status`). In `engine_task_runs` the logical task
  is `task_name` (was `logical_task_name`).

#### Semantic layer in the examples

Each example domain ends its tour with `examples/<domain>/tour/semantic.sql` (phase 5 of
#71): semantic models over the tables its DAGs produce, metrics, `conduit.metrics` and
`metrics_rows`, `explain_metrics` and a materialized saved query, checked against the raw
seed at the end. `scripts/validate_all.sh` runs them on a clean database and requires each
saved query to be materialized and `fresh`.

| Domain | Models over | Metrics | Saved query (materialized) |
|---|---|---|---|
| `varejo` | `varejo.fato_vendas`, the customer SCD2 (segment on the day of the sale), the product SCD3, the purchase activity fact | revenue, number of sales, average ticket (`ratio`), active customers (`count_distinct`), revenue per active customer (`derived`, two models), month-to-date revenue (`cumulative`) | `varejo_receita_semanal`: revenue, average ticket and active customers by segment and week |
| `saude` | `saude.alocacao_bridge`, `saude.alocacao_array`, the consultation fact, the diagnosis dimension (joined by the `diagnostico` entity) | allocated value via bridge and via arrays, their difference (`derived`), allocated ÷ consultation value (`ratio`) | `saude_alocacao_por_diagnostico`: bridge × array by diagnosis |
| `social` | `social.grafo_arestas`, `social.grafo_vertices` (as edge origin and as destination), `social.recomendacoes_amigos` | readings, recommendations, average rating, recommendation rate (`derived`), cumulative readings; interested readers and catalog books by genre | `social_interesse_por_genero`: interested readers and books by genre |

The `varejo` tour also queries the `engine_*` metrics of its own DAGs (runs, success rate,
executions, p95) and a user metric over an engine measure (`varejo_runs_orquestrador`,
runs of the orchestrator) in the same `conduit.metrics` call as the revenue: one API for
business and operations. In `social` a book has several genres, so readings by genre
would count a reading once per genre: the tour shows the engine refusing that query
(fanout) and keeps genre-level metrics to the facts with one genre per row.

### Manifest

```sql
CALL conduit.deploy('{
  "name": "daily_sales",
  "description": "D-1 sales load",
  "schedule": "0 2 * * *",
  "tasks": [
    {"task_name": "sales_extract", "call_fn": "sales.extract"},
    {"task_name": "sales_load",    "call_fn": "sales.load",
     "call_args": ["$1", {"literal": "full"}],
     "dependencies": ["sales_extract"], "max_retries": 2, "retry_delay_seconds": 10},
    {"task_name": "sales_by_customer", "call_fn": "sales.aggregate",
     "dependencies": ["sales_load"],
     "chunk_config": {"method": "hash", "buckets": 4}}
  ]
}', 'initial deploy');

CALL conduit.run('daily_sales', '2024-05-04');
CALL conduit.catchup('daily_sales', '2024-05-01', '2024-05-31');
SELECT * FROM conduit.runs WHERE dag_name = 'daily_sales' ORDER BY run_date;
```

| Key | Meaning |
|---|---|
| `name` *(required)*, `description`, `schedule` | `schedule`: 5-field cron, `@daily`-style macro or `N seconds` |
| `allow_disconnected` | `true` accepts independent chains in one DAG (default: a single connected graph) |
| `contracts` | data contracts on the tables the DAG writes, checked at deploy and on every run, see [Data contracts](#data-contracts) |
| `lineage_check` | `"warn"` (default), `"strict"` or `"off"`: how the deploy treats `dependencies` that disagree with the tables the routines read and write, see [Dependencies and table lineage](#dependencies-and-table-lineage) |
| `tasks[].task_name`, `tasks[].call_fn` *(required; `call_fn` unless `trigger`)* | `call_fn` is `schema.routine` (procedure or function). `task_name` is unique within the DAG; other DAGs may reuse it (see [Versions and runs](#versions-and-runs)) |
| `tasks[].trigger` | name of a DAG to run for the same date (DAG of DAGs), instead of `call_fn`/`call_args`. Shorthand for `"call_fn": "conduit.trigger_dag", "call_args": [{"literal": "<dag>"}, "$1"]`; cannot be combined with `call_fn`, `call_args` or `chunk_config` |
| `tasks[].call_args` | when omitted, resolved from the routine's arity: `["$1"]` (the run date) if it accepts one argument, `[]` if it accepts only zero (a `WARNING` flags a single non-date parameter). Each element is a JSON string = SQL expression, `{"literal": v}` = value quoted for you, `{"sql": "..."}` = explicit SQL, or a JSON number/boolean/null. Tokens: `$1`, `$chunk_filter`, `$range_start`, `$range_end` |
| `tasks[].remote` | with `trigger`: the DAG runs on that remote cluster (`conduit.set_remote`) instead of this one, see [Orchestration across clusters](#orchestration-across-clusters) |
| `tasks[].dependencies` | names of tasks of the same DAG |
| `tasks[].executor` | name of a remote executor (`conduit.set_executor`): the routine runs on that server, see [Remote executors](#remote-executors). Not valid with `trigger` |
| `tasks[].max_retries`, `retry_delay_seconds`, `sla_ms_override` | non-negative integers |
| `tasks[].layer` | layer shown in the diagrams (`conduit.mermaid`, `vw_topological_sort`). Precedence: `layer` → the layer of the table the task writes (`conduit.set_layer`) → `ORCHESTRATION`. The active version follows the current table layers; each deploy also stores the layers in force, so the diagram of an older version (`conduit.mermaid(dag, version_id)`) does not change when a table is reclassified later. `Bronze`/`Silver`/`Gold`/`Semantic` are matched case-insensitively; other values are kept as written. Set it only to override the registry. `medallion_layer` is a deprecated synonym (accepted with a `WARNING`; both with different values is an error) |
| `tasks[].chunk_config` | `{"buckets" (2–64, default 4), "method": "hash" \| "range" (default)}`: the task runs as N parallel chunks. The routine filters its own rows with `conduit.in_chunk(<column>)` (`hash`) or `<timestamp> <@ conduit.chunk_window()` (`range`), see [Chunking](#chunking). The older form still works: `$chunk_filter` (needs `"column"`) or `$range_start`/`$range_end` in `call_args` |

#### Writing the manifest in SQL

`conduit.dag`, `conduit.task`, `conduit.trigger` and `conduit.contract` build the same JSON
from named parameters, so you don't write JSON inside a SQL string. They only assemble
the manifest: each emits just the keys you pass, the JSON is still what gets versioned,
and validation still happens at deploy. The same DAG written either way is the same
version: deploying one over the other reports `Spec idêntico ao ativo` and creates nothing.

<table>
<tr><th>JSON</th><th>SQL</th></tr>
<tr><td>

```sql
CALL conduit.deploy('{
  "name": "daily_sales",
  "schedule": "0 2 * * *",
  "tasks": [
    {"task_name": "sales_extract",
     "call_fn": "sales.extract"},
    {"task_name": "sales_load",
     "call_fn": "sales.load",
     "dependencies": ["sales_extract"],
     "max_retries": 2},
    {"task_name": "run_reports",
     "trigger": "reports_daily",
     "dependencies": ["sales_load"]}
  ],
  "contracts": [
    {"table": "sales.fact_sales",
     "partition": "sale_date",
     "unique": ["sale_id"],
     "rows": {"min": 1}}
  ]
}');
```

</td><td>

```sql
CALL conduit.deploy(conduit.dag('daily_sales',
  schedule => '0 2 * * *',
  tasks => ARRAY[
    conduit.task('sales_extract',
                'sales.extract'),
    conduit.task('sales_load', 'sales.load',
      depends_on => '{sales_extract}',
      retries => 2),
    conduit.trigger('run_reports',
                   'reports_daily',
      depends_on => '{sales_load}')],
  contracts => ARRAY[
    conduit.contract('sales.fact_sales',
      partition => 'sale_date',
      unique_key => '{sale_id}',
      rows => '{"min": 1}')]));
```

</td></tr>
</table>

Parameters are named after the manifest keys, except where SQL needs another name:

| Function | Parameter | Manifest key |
|---|---|---|
| `conduit.task`, `conduit.trigger` | `depends_on text[]` | `dependencies` |
| `conduit.task`, `conduit.trigger` | `retries` | `max_retries` |
| `conduit.trigger` | `dag` (2nd argument) | `trigger` |
| `conduit.contract` | `table_name` (1st argument) | `table` |
| `conduit.contract` | `unique_key text[]` | `unique` |

Nested values stay JSON: `call_args`, `chunk_config`, and the contract's `columns`,
`rows`, `volume`, `freshness` and `expressions`. All the DAGs in `examples/` are written
this way. A test derives the keys from the lists the deploy accepts, so a new manifest
key without a parameter fails the suite.

### Validation happens at deploy time

`conduit.deploy` (and `conduit.validate_spec`) check the whole manifest before writing
anything, and reject with a message naming the task and the fix:

- unknown keys (e.g. `depends_on`), wrong types, missing `name`/`task_name`/`call_fn`
  (or `trigger`), `trigger` combined with `call_fn`/`call_args`/`chunk_config`;
- a `call_fn` that does not exist, or does not accept those arguments (the hint lists its signatures);
- `call_args` that are not valid SQL or do not match the routine's parameter types — every
  argument and the full call are analysed with `PREPARE`, nothing is executed;
- dependencies that are not tasks of the same spec, duplicate task names, task names
  owned by another DAG, cycles, disconnected graphs;
- DAG of DAGs tasks whose child DAG does not exist, that trigger their own DAG or close
  a cycle across DAGs, and `conduit.trigger_dag` calls without a literal child DAG;
- invalid `chunk_config`, or a chunked task whose routine does not receive the chunk (no
  direct call to `conduit.in_chunk` / `conduit.chunk_window` in its body, and no token in `call_args`);
- an invalid `schedule` (checked even without pg_cron);
- `contracts` that disagree with the catalog (missing table or column, a `type` that is not
  the column's, `min`/`max` that do not cast, invalid regex, `expressions` that do not
  compile) or whose table no task of the DAG writes ([Data contracts](#data-contracts));
- with `"lineage_check": "strict"`, a task that reads a table another task writes without
  depending on it ([Dependencies and table lineage](#dependencies-and-table-lineage)).

A redeploy that changes nothing (or only task order, explicit defaults or `trigger` written
in the long form) creates no version: versions are compared on the normalized spec, while
`conduit.versions` keeps the manifest as written.

### Dependencies and table lineage

`dependencies` are declared, not inferred. The deploy checks them against the tables each
routine reads and writes (the same lineage `conduit.mermaid` draws, parsed from the
routine body):

- **Missing dependency** (`MISSING_DEPENDENCY`): a task reads a table that another task of
  the DAG writes, and does not depend on it, directly or transitively.
- **DAGs out of order** (`MISSING_DAG_ORDER`), on the orchestrator's deploy: a `trigger`
  task counts as reading and writing what the tasks of the DAGs it reaches do, so a child
  DAG that reads what a sibling writes must be triggered after it.
- **Dependency without a shared table** (`NO_SHARED_TABLE`): informative only, as a
  `NOTICE`. Ordering-only dependencies are normal (a validation gate, a fixed order).

With `"lineage_check": "warn"` (the default) the first two are a `WARNING`; with
`"strict"` they reject the deploy; `"off"` skips the check. Changing it is a PATCH
version. `SELECT * FROM conduit.lineage_check('daily_sales')` lists the findings of the
active version; `conduit.lineage_check(spec::jsonb)` does the same for a spec that isn't
deployed yet (while writing the DAG, or in CI before the deploy).

To keep false positives out:

- reading a table the task itself writes is not consumption (`DELETE FROM` is parsed as a
  read; Yesterday + Today; tasks that own disjoint slices of a table);
- the check works on the manifest, before chunk expansion: the chunks of one task are
  the same routine and never depend on each other;
- reading a view counts as reading the tables under it; writing a table with a foreign
  key counts as sharing the referenced table, but not as consuming it (tasks often
  write disjoint slices of the referenced table).

The parser is regex based. It does not see table names built in dynamic SQL
(`format('%I', ...)`), resolves unqualified names to `public` regardless of
`search_path`, follows nothing through other routines a task calls, and gives no
lineage for overloaded routines or the engine's own (`conduit.*`, `dag_engine.*`). Child
DAGs deployed after their orchestrator are checked on the orchestrator's next deploy.

#### Why dependencies are explicit

dbt infers the graph from `ref()`. pg_conduit could infer it from the same lineage, but the
lineage is a regex reading of routine bodies, and measured on the 10 DAGs in `examples/`
(40 tasks) it would build the wrong graph:

| | |
|---|---|
| Dependencies inferred (task A reads a table task B writes) | 40 |
| Dependencies declared | 34 |
| In both | 15 |
| Pairs inferred in both directions (A → B and B → A) | 10 |

The 10 two-way pairs are all in `social_grafo`: its tasks write separate slices of the
same tables, and each `DELETE` counts as a read of the others' slices. The inferred graph
isn't even acyclic. Add dynamic SQL, which the parser can't see, and ordering-only
dependencies (a validation gate), which have no table at all.

So the manifest is the source of truth, and the lineage is a check on it: it is good at
pointing out a dependency you forgot, and the rules above filter the common false
positives. A wrong guess costs a warning you can read, not a wrong run order.

### Data contracts

A contract declares what a table must look like: a table the DAG writes, checked after the
tasks that write it (`"role": "producer"`, the default), or a table the DAG only reads, a
source or another DAG's output, checked at the start of the run (`"role": "consumer"`). The
deploy checks it against the catalog; every run checks it against the data, before the
tasks that read the table. A table on a [remote executor](#remote-executors) is written
`"<executor>:schema.table"`: the catalog and the data are checked there.

```sql
CALL conduit.deploy('{
  "name": "daily_sales",
  "tasks": [
    {"task_name": "sales_load", "call_fn": "sales.load"},
    {"task_name": "sales_by_customer", "call_fn": "sales.aggregate", "dependencies": ["sales_load"]}
  ],
  "contracts": [
    {"table": "sales.fact", "partition": "sale_date",
     "columns": {
       "sale_id":     {"type": "integer", "not_null": true, "unique": true},
       "customer_id": {"references": {"table": "sales.customer", "column": "customer_id"}},
       "amount":      {"type": "numeric", "min": 0},
       "status":      {"accepted_values": ["paid", "refunded"]}},
     "unique": ["sale_date", "sale_id"],
     "rows": {"min": 1},
     "volume": {"min_pct": 50, "max_pct": 200},
     "expressions": [{"name": "positive_qty", "sql": "quantity > 0", "severity": "warn"}]}
  ]
}');
```

| Key | Fails when |
|---|---|
| `columns.<c>.type` | the column has another type. Without a modifier only the base type is compared (`numeric` accepts `numeric(10,2)`); with one, the full type (`varchar(20)`) |
| `columns.<c>.not_null`, `unique` | there are nulls / repeated values |
| `columns.<c>.accepted_values`, `min`, `max`, `matches` | values outside the list, the range or the regex |
| `columns.<c>.references` (`table`, `column`) | values without a match in the other table |
| `unique` (list of columns) | the composite key repeats |
| `rows` (`min`, `max`) | the row count is outside the range |
| `volume` (`min_pct`, `max_pct`, `window_days` = 7, `min_history` = 3) | the run date's partition has fewer/more rows than `min_pct`/`max_pct` % of the average of the previous days with rows in the window. With fewer than `min_history` such days it passes, calibrating. Needs `partition` |
| `freshness` (`max_age_days`) | the newest partition up to the run date is more than `max_age_days` older than it (no date, as in `check_contract` without one: today). Meant for sources read with `role` `consumer`. Needs `partition` |
| `expressions` (`name`, `sql`, `severity`?) | rows where the expression is not true |
| `strict_columns` | the table has columns the contract does not declare |
| `partition` | *(scope)* a `DATE`/`TIMESTAMP` column: content checks look only at the run date's rows. Without it, the whole table |
| `severity` | `"error"` (default) fails the run; `"warn"` records and goes on |
| `role` | `"producer"` (default): the DAG writes the table. `"consumer"`: the DAG only reads it (refused if a task writes it) |
| `tasks`, `name` | the tasks that write the table, or read it with `role` `consumer` (default: from [table lineage](#dependencies-and-table-lineage); declare them for dynamic SQL) and the gate task's name (default `<dag>__contract_<table>`) |

How it runs:

- Each contract becomes a **gate task** in the run's topology: it depends on the tasks
  that write the table (all chunks of a chunked one), and the tasks that depended
  directly on a writer now also depend on it. Unless that would close a cycle: a task that
  is an ancestor of a writer does not wait for the gate. A violation with
  severity `error` fails the gate, and the readers end `UPSTREAM_FAILED`, as in
  `dbt build`. The rows the writer wrote stay committed, for investigation; `clear_run`
  and a new run redo them.
- A **consumer** contract's gate has no dependencies: it runs at the start, and the tasks that
  read the table depend on it. Tasks that do not read it run regardless.

  ```json
  {"table": "raw.orders", "role": "consumer", "partition": "order_date",
   "rows": {"min": 1}, "freshness": {"max_age_days": 1}}
  ```
- Across DAGs: when an orchestrator triggers a DAG that reads a table with a producer
  contract in another DAG, the reader must run after the writer. Otherwise the deploy is
  refused, even with `"lineage_check": "warn"` (without a contract it is a warning, see
  [Dependencies and table lineage](#dependencies-and-table-lineage)); `"off"` skips the check.
- The gate checks the contract of the run's own version, and appears in
  `conduit.run_profile`, `conduit.report`, telemetry and Mermaid like any task.
- Every check of every attempt lands in `conduit.contract_results` (`PASS`, `WARN`, `FAIL`,
  failing rows), including the attempts that failed. `conduit.contracts` lists the active
  contracts; `SELECT * FROM conduit.check_contract('daily_sales', 'sales.fact', '2024-05-04')`
  evaluates one now, without recording.
- A contract change is versioned by what it does to the guarantee readers rely on, rule by rule:
  - **loosening** (a rule or a contract removed, a wider range or `accepted_values`, a composite `unique` with more columns, `severity` `error` → `warn`, `partition` added) is **MAJOR**;
  - a change that **can't be compared** (another `matches` regex, `type`, `role`, expression SQL, `volume.window_days`, a non-numeric `min`/`max`) is also **MAJOR**;
  - **tightening** (a new rule or contract, a narrower range or set, `warn` → `error`) is **MINOR**, and the deploy raises a WARNING, because data that passed before may now fail: check it first with `conduit.check_contract`;
  - `name` and `tasks` are **PATCH**.

  The version's diff names each rule, e.g. `[MAJOR] contrato de varejo.fato_vendas: columns.status.not_null: true → — (afrouxa)`.

### Failures are errors

`conduit.run` raises an `ERROR` (non-zero `psql` exit code) when the DAG does not exist,
when a run for that date already exists (use `conduit.clear_run`), and when the run ends
`FAILED` or `DEADLOCK`. The run state and its telemetry are committed before the error,
so they stay queryable. `raise_on_failure => false` only records the status.

`conduit.catchup` processes the whole range, then raises one `ERROR` listing the failed
dates. Dates already `SUCCESS` are skipped, so re-running it retries only the failures.
Backfill runs record their own telemetry but skip the global part (gold materialized
views, dependency edges, dashboard dates, on-call report); the catchup refreshes it once
at the end, including for child runs triggered by an orchestrator.

A failed task marks every downstream task `UPSTREAM_FAILED`; independent branches go on.

### DAG of DAGs

A task with `"trigger": "<dag>"` runs another DAG for the same date:

```sql
CALL conduit.deploy('{
  "name": "daily",
  "schedule": "0 2 * * *",
  "tasks": [
    {"task_name": "daily_dimensions", "trigger": "dimensions"},
    {"task_name": "daily_sales", "trigger": "sales", "dependencies": ["daily_dimensions"]},
    {"task_name": "daily_check", "call_fn": "sales.reconcile",
     "dependencies": ["daily_sales"]}
  ]
}');
```

`"trigger": "sales"` is shorthand for `"call_fn": "conduit.trigger_dag", "call_args":
[{"literal": "sales"}, "$1"]`; the long form is still accepted, and switching between the
two creates no version.

- The child DAG runs in its own session; the task waits for it and fails if it fails,
  so failures propagate (and retries apply) like any other task.
- A child run already `SUCCESS` for that date is reused; a `FAILED` one is redone.
- The child run inherits the `run_type` (`BACKFILL` during a catchup) and records
  `parent_run_id`. `clear_run` on the orchestrator also clears the child runs it triggered.
- Deploy rejects a child that does not exist, a DAG triggering itself and cycles across DAGs.
- Only the orchestrator needs a `schedule`.
- With `"remote": "<name>"` the child DAG runs on another cluster, see
  [Orchestration across clusters](#orchestration-across-clusters).

### Operations

```sql
CALL conduit.clear_run('daily_sales', '2024-05-04');   -- then run it again
CALL conduit.reset_dag('daily_sales');                  -- runs, versions, tasks, telemetry, cron job
SELECT conduit.mermaid('daily_sales');
SELECT * FROM conduit.run_status('daily_sales');
SELECT * FROM dag_engine.v_task_percentiles ORDER BY p99_ms DESC;
```

`clear_run` does not undo what tasks wrote: tasks must be idempotent (e.g. delete-then-insert
for the run date).

### Versions and runs

Every deploy that changes the manifest publishes a new version, tagged by the engine from
the changes; the largest bump wins:

| Change | Bump |
|---|---|
| task removed; `call_fn` changed; a task's `dependencies` changed | MAJOR |
| task added; `call_args`, `chunk_config` or `schedule` changed | MINOR |
| `description`, `allow_disconnected`, `max_retries`, `retry_delay_seconds`, `sla_ms_override`, `layer` | PATCH |
| data contracts | see [Data contracts](#data-contracts) |

A task added at the end of the graph, or in a parallel branch, is MINOR. Inserting one in
the middle is MAJOR, because the existing task that now depends on it changes its
`dependencies`.

Each run executes the spec of one version (`dag_runs.version_id`): at start, the run copies
that version's topology (functions, arguments, dependencies, chunks, retries) into its own
`task_instances`, and dispatch, retries and the dependency cascade read only that copy.

- A `deploy` while a run is in progress does not change it: the run finishes with the
  topology it started with, and the next run uses the new active version.
- `conduit.catchup(..., version_id => id)` runs the range with that version (it must belong to
  the DAG) without touching the active version or `dag_engine.tasks`; an interrupted catchup
  leaves nothing to restore.
- `dag_engine.tasks` mirrors the active version only (deploy, Mermaid, reports); it is not
  read during execution.
- A task is identified by `(dag_name, task_name)`: two DAGs can both have a `load` task.
  Dependencies always refer to tasks of the same DAG, and the telemetry keeps them apart:
  `dim_task`, `fato_task_exec`, `gold_execution_cube`, `alert_log` and the gold/semantic views carry `dag_name`, and
  their baselines (p95 SLA, z-scores, health score, version regression) are per DAG and task.
  Group or join those views by `dag_name, task_name`, not by `task_name` alone.

### Run context

A task receives the run date as `$1`, and that explicit parameter stays the recommended
form: it keeps the procedure callable by hand. From inside a task, the run context is
also available:

```sql
CREATE PROCEDURE sales.accumulate(p_today DATE) LANGUAGE plpgsql AS $$
DECLARE
    v_yesterday DATE := conduit.prev_run_date(p_today);   -- Yesterday + Today pattern
BEGIN
    ...
END $$;
```

- `conduit.run_date()` is the date of the current run (in a backfill, the day being
  reprocessed); outside a run it raises an error.
- `conduit.prev_run_date(d)` is the scheduled date before `d`, by the schedule of the run's
  version: the previous day for a daily schedule, the previous Friday for a Monday on a
  weekdays schedule. A child DAG without a schedule uses the schedule of the orchestrator
  that triggered it. With no schedule, or outside a run, it is `d - 1`.
- `conduit.run_id()` and `conduit.dag_name()` identify the current run (NULL outside one).

### Chunking

With `chunk_config`, a task runs as N parallel sub-tasks (`<task>_chunk_<i>`), and each
one sees its chunk in the session. The routine keeps its signature and filters with
static SQL:

```sql
CREATE PROCEDURE sales.aggregate(p_date DATE) LANGUAGE sql AS $$
    INSERT INTO sales.by_customer
    SELECT customer_id, sum(amount) FROM sales.fact
    WHERE sale_date = p_date AND conduit.in_chunk(customer_id)   -- "method": "hash"
    GROUP BY customer_id
$$;
--  ... WHERE sold_at <@ conduit.chunk_window()                  -- "method": "range"
```

- `conduit.in_chunk(value)`: true when `value` belongs to the current hash chunk
  (`(hashtext(value::text) & 2147483647) % buckets = index`; NULL goes to chunk 0). Outside
  a hash chunk it is true, so the same routine works unchunked.
- `conduit.chunk_window()`: the chunk's half-open window `[start, end)` within the run date
  (the day split into `buckets` contiguous slices). Outside a range chunk, the whole run date.
- The deploy requires a direct call to the method's function in the routine body (or the
  tokens in `call_args`): a routine that delegates to another function is refused, since
  accepting it unfiltered would make every chunk process everything.
- `in_chunk` is inlined by the planner; it costs about 0.2 µs per row more than the literal
  predicate (it reads the chunk from the session on each row).

**When chunking pays off.** Each chunk is a task of its own: it opens a worker connection
and goes through dispatch (tens of ms each). It shortens the run only when:

- the task is heavy: a task of ~100 ms gets slower with chunks, not faster;
- each chunk really does ~1/N of the work: the chunk filter should restrict what the task
  reads, not discard rows after reading the whole day;
- the chunks write disjoint rows, so they do not wait on each other's locks.

Deploying `chunk_config` on a task whose median duration (last 30 successful executions,
at least 3) is below `dag_engine.chunk_min_task_ms` (default `1000`) raises a notice.
Afterwards, `conduit.task_performance(dag_name)` shows both sides per version: **wall**
(what the run waits for) should go down, while **work** (the sum of the chunks) should stay
close to the unchunked duration.

### Volume telemetry

The engine cannot count the rows a task touches, so the task reports them. The total
lands in `rows_processed` (`conduit.run_status`, `dag_medallion.fato_task_exec`) and feeds
`silver_throughput` and the volume anomaly detection.

```sql
CREATE PROCEDURE sales.load_day(p_date DATE) LANGUAGE plpgsql AS $$
DECLARE v_n BIGINT;
BEGIN
    DELETE FROM sales.fact WHERE sale_date = p_date;
    INSERT INTO sales.fact SELECT ... WHERE sale_date = p_date;
    GET DIAGNOSTICS v_n = ROW_COUNT;
    PERFORM conduit.report_rows(v_n);      -- sums when called more than once
END $$;
```

A task that is a function returning `smallint`, `integer` or `bigint` reports its return
value without calling anything; `conduit.report_rows` takes precedence over it. Failed
attempts are not counted, and tasks that report nothing keep `rows_processed` null.

Throughput (`dag_engine.v_throughput_metrics`) and cross-task correlation
(`dag_medallion.gold_cross_run_correlation`) are computed per DAG: one row per
`(dag_name, run_date)`, and pairs only between tasks of the same DAG, so DAGs that run
on the same day do not mix.

### Writing a task

A task is a procedure or function that the engine calls once per run date. The contract,
in one place:

```sql
CREATE PROCEDURE sales.load_day(p_date DATE)          -- 1. one DATE parameter (or none)
LANGUAGE plpgsql AS $$
DECLARE
    v_prev DATE := conduit.prev_run_date(p_date);       -- 5. context, if needed
    v_n    BIGINT;
BEGIN
    DELETE FROM sales.daily WHERE sale_date = p_date;  -- 2. idempotent: owns its date
    INSERT INTO sales.daily
    SELECT p_date, customer_id, sum(amount)
    FROM sales.fact
    WHERE sale_date = p_date AND conduit.in_chunk(customer_id)   -- 6. only if chunked
    GROUP BY customer_id;
    GET DIAGNOSTICS v_n = ROW_COUNT;
    PERFORM conduit.report_rows(v_n);                   -- 4. volume
END $$;                                                -- 3. no COMMIT / ROLLBACK
```

1. **Signature.** A procedure or function, schema-qualified, taking the run date as its
   only parameter, or nothing. With one parameter `call_args` can be omitted (it defaults
   to `["$1"]`; with none, to `[]`). Keeping the date as a parameter keeps the routine
   callable by hand.
2. **Idempotent.** Running the same date twice gives the same result: delete-then-insert
   of the date, `ON CONFLICT ... DO UPDATE`, or `TRUNCATE` + insert for a full snapshot.
   Retries, `clear_run` and `catchup` all rely on it.
3. **No transaction control.** The task runs inside a function call: no `COMMIT` or
   `ROLLBACK`. An error rolls back the whole attempt and triggers the retries; raise an
   exception to fail the task (a validation task is just a routine that raises).
4. **Volume.** Report the rows written with `conduit.report_rows(n)` (it sums across calls),
   or make the task a function returning the count. In `LANGUAGE sql`:
   `WITH ins AS (INSERT ... RETURNING 1) SELECT conduit.report_rows(count(*)) FROM ins;`.
   See [Volume telemetry](#volume-telemetry).
5. **Context.** `conduit.run_date()`, `conduit.prev_run_date()`, `conduit.run_id()`,
   `conduit.dag_name()` ([Run context](#run-context)). Use `prev_run_date` instead of
   `p_date - 1` for cumulative tables, so weekday schedules and backfills stay right.
6. **Chunking.** A chunked task filters with `conduit.in_chunk()` or `conduit.chunk_window()`
   ([Chunking](#chunking)). Chunks run in parallel with no order between them: each one
   writes only its own slice, and nothing in a chunk may depend on another chunk's rows.
7. **Shared tables.** Two tasks that write the same table must write disjoint slices
   (e.g. one `tipo_relacao` each, as in `examples/social`), or depend on each other.
   Otherwise their delete-then-insert steps race.

To have the engine check what a task writes, declare a [data contract](#data-contracts) for the table.

**What the deploy checks** ([Validation happens at deploy time](#validation-happens-at-deploy-time)):
the routine exists and accepts the arguments, the argument types match, a chunked routine
calls the chunk functions, `trigger_dag` targets exist. It warns when the single parameter
is not a date, and when a task reads a table that another task writes without depending
on it ([Dependencies and table lineage](#dependencies-and-table-lineage)). **What it cannot check:** idempotency, transaction control inside the body,
whether the volume is reported, and whether two tasks write overlapping slices. Those are
the author's part of the contract; `examples/*/analise/verificacoes.sql` shows how to
assert some of them after a run (e.g. that every writing task reported its volume).

---

## Validation / Testing

```bash
./scripts/validate_all.sh   # example domains end to end + the engine test suite
tests/run.sh                # engine test suite only
```

`validate_all.sh` resets the database, applies the engine twice (idempotency check), runs
every domain from its raw seed and asserts the expected run count per DAG, that every
child run was triggered by its domain's orchestrator, all runs/tasks `SUCCESS`, no orphan
dblink workers, at most one active version per DAG and every derived layer populated.
Each domain's `analise/verificacoes.sql` also runs its own assertions. Finally it runs the engine test suite. Logs go to `validation_log.txt`.

`tests/run.sh` creates a throwaway database (`TEST_DB`, default `conduit_test`), loads the
engine and `tests/fixtures.sql`, runs every `tests/test_*.sh`, and enforces coverage:

- every routine in `conduit`, `dag_engine`, `dag_medallion` and `dag_semantic` must run
  successfully at least once (measured with `track_functions = all`; requires a superuser);
- every view and materialized view must be checked by a test.

```bash
tests/run.sh tests/test_execution.sh   # one file, no coverage gate
KEEP_DB=1 tests/run.sh                 # keep the test database for inspection
```

Each run writes the duration of every test file to `test_timings.json` (`TIMINGS_JSON`);
see [Profiling the test suite](#profiling-the-test-suite) and
[Test time budget in CI](#test-time-budget-in-ci).

CI (`.github/workflows/tests.yml`) runs `validate_all.sh` — examples plus the engine suite
and its coverage gate — on PostgreSQL 14, 15 and 16 for every pull request.

`tests/test_cron.sh` (scheduling: job registered, updated and removed with the manifest's
`schedule`) is skipped unless `pg_cron` is installed in the test database, which requires
`cron.database_name` to name it (`conduit_test`). A separate CI job runs it on the
`Dockerfile` image with `REQUIRE_PG_CRON=1`, which turns the skip into a failure.

To target a server other than the compose container:

```bash
PSQL="psql -h localhost -p 5432 -U conduit -d conduit" ./scripts/validate_all.sh
```

---

## Async Execution Notes

Execution model:
- Each task runs in a worker session over **`dblink`** (`dblink_send_query`), so independent tasks run in parallel.
- **Worker pool per run:** a run keeps its worker connections (`dag_pool_<run_id>_<n>`)
  open and hands an idle one to the next task, so the pool grows only to the run's widest
  wave. A finished task's connection is reset with `DISCARD ALL` before it is reused:
  `search_path`, session `SET`s, temporary tables, advisory locks and prepared plans do not
  leak into the next task. A worker cancelled by the timeout is closed, never reused. The
  pool closes when the run ends (leftovers from a run that aborted are closed by the next
  run in the same session).
- **Commits:** a task commits three times (dispatch, result, collection). These
  intermediate commits don't wait for the WAL flush (`synchronous_commit = off`, local
  to each transaction); the commit that sets the run's final status does, and since the
  WAL is sequential it makes everything before it durable: a finished run is entirely on
  disk. A crash mid-run can lose the last few task updates of that run, which is left
  `RUNNING` and is redone with `conduit.clear_run`. To keep every commit synchronous:
  `ALTER DATABASE conduit SET dag_engine.synchronous_task_commit = on;`
- The coordinator polls its workers every 1 ms right after something changes, backing off
  to 10 ms, and to 50 ms after a second with nothing finishing.

Workers connect back to the same database over the local Unix socket
(`unix_socket_directories` + `port` + current database/user). To override, set the
`dag_engine.worker_dsn` GUC, e.g.:

```sql
ALTER DATABASE conduit SET dag_engine.worker_dsn = 'host=/var/run/postgresql port=5432 dbname=conduit user=conduit';
```

If no worker connection can be opened, tasks fall back to synchronous execution
(`task_instances.worker_conn = 'SYNC_FALLBACK'`).

A worker running longer than `dag_engine.worker_timeout` (default `30 minutes`) is
cancelled: its task becomes `FAILED` and its dependents `UPSTREAM_FAILED`.

```sql
ALTER DATABASE conduit SET dag_engine.worker_timeout = '2 hours';
```

### Coordinator lease and fencing

The locks that keep a task from running twice (`FOR UPDATE SKIP LOCKED` and advisory
locks) are local to one instance. Two nodes that both believe they are the primary
(split-brain after a badly fenced failover) don't share them. So each run also has an
owner with a deadline, the **coordinator lease** (`dag_engine.coordinator_lease`, shown by
`conduit.coordinators`):

- The session that runs `conduit.run` takes the lease when it creates the run, recording
  the node (`system_identifier`), its **timeline** and its pid.
- On every pass of its loop, before collecting or dispatching anything, the coordinator
  checks that the lease is still its own and renews it when less than half of
  `dag_engine.lease_ttl` (default `30 seconds`) is left.
- A coordinator that **lost the lease** (another one took it over) cancels its own
  workers and stops with `pg_conduit: este coordenador perdeu o lease da run ...`,
  without touching the run, which now belongs to the other coordinator.
- **Fencing by timeline:** a promotion starts a new timeline. A coordinator that sees the
  node's timeline differ from the one it started on stops with
  `a timeline mudou de N para M (promoção ou failover)`.
- A lease is released when the run ends. An `expired` lease belongs to a coordinator that
  died or hung, and can be taken over. Another coordinator trying to take a live lease
  fails with `o lease da run ... pertence a outro coordenador`.

```sql
ALTER DATABASE conduit SET dag_engine.lease_ttl = '1 minute';
SELECT run_id, dag_name, system_identifier, timeline, pid, remaining, expired FROM conduit.coordinators;
```

A task running in the synchronous fallback (no dblink) blocks the coordinator's loop, so
the lease is not renewed while it runs: keep `lease_ttl` above the longest task there.

### Recovering runs after a failover

When the primary fails over (Patroni, CloudNativePG, RDS Multi-AZ), the coordinator and
workers of the runs in progress die with it. The runs reach the new primary `RUNNING`,
with nobody driving them. Each run records who executes it (`dag_runs.coordinator_*`:
node, timeline, address, pid), and `dag_engine.fn_orphaned_runs()` lists the `RUNNING`
runs without a live coordinator:

- the run has no lease;
- the lease is from another timeline (the coordinator was on the previous primary);
- the lease is from this node and the coordinator's pid no longer exists;
- the lease expired.

`conduit.recover_runs` handles them one at a time, by date:

- `mode => 'requeue'` (default): the tasks that were `RUNNING` go back to `PENDING` with a
  new attempt, and the run resumes. Tasks already `SUCCESS` don't run again: the task
  contract already requires idempotency per date.
- `mode => 'fail'`: the run closes `FAILED`, with a failover error on the interrupted tasks.

With `conduit.set_unlogged_state(true)`, `task_instances` is UNLOGGED, so it is not
replicated and reaches the new primary empty. A requeued run then rebuilds its tasks from its
version's spec, and all of them run again. With the default (LOGGED), the tasks reach the new
primary and the ones already `SUCCESS` don't run again.

Each recovery is logged as a `FAILOVER_RECOVERY` alert (`conduit.alerts`, `NOTIFY dag_alerts`),
and the `RUNNING → PENDING` transitions show in `conduit.audit_trail`.

A task that was running on a [remote executor](#remote-executors) is cancelled there first
(its backend's pid is in `dag_engine.async_workers`), so the resent attempt never overlaps
the old one; the alert lists it in `cancelled_remote`.

`conduit.run` on a day whose run is orphaned recovers it (requeue) instead of failing. If the
run's coordinator is alive, it fails with `já está RUNNING em ..., coordenada por ...`.

To automate it, turn on the opt-in `dag_recover_runs` pg_cron job, which runs every 2
minutes and acts only on the primary:

```sql
ALTER DATABASE conduit SET dag_engine.auto_recover = on;
CALL conduit.recover_runs();                    -- or by hand
SELECT * FROM dag_engine.fn_orphaned_runs();     -- what would be recovered, and why
```

CI covers a real failover: in `ci/topologies/replica.sh`, the primary is killed mid-run, the
standby is promoted, and `recover_runs` finishes the run there.

### Fixed cost per run and JIT

Before dispatching, a run expands its version's spec into task instances
(`dag_engine.fn_spec_task_rows`). The planner can't estimate the JSONB functions in that
expansion well, so with PostgreSQL's default `jit = on` the query crossed
`jit_above_cost` and was compiled with LLVM on every run and every deploy: ~300 ms per run
before the first task, for a few milliseconds of actual work. The function now carries
`SET jit = off`, so a run reaches its first task in ~10 ms.

This only touches the engine's own query. Your task procedures run with whatever `jit`
setting your database uses. A test (`tests/test_execution.sh`) fails if the function loses
the setting.

---

## Remote executors

A task can run on another PostgreSQL server, the **executor**, while pg_conduit and all of
its state stay on this database, the **coordinator**. The executor needs only the task's
routine and a role the coordinator can connect as; it does not need pg_conduit. CI runs
this topology on every pull request (`ci/topologies/executors.sh`: two containers).

```sql
SELECT conduit.set_executor('warehouse', 'host=wh.internal port=5432 dbname=dw user=conduit');
SELECT conduit.install_executor('warehouse');   -- optional, see below

CALL conduit.deploy('{"name": "nightly", "tasks": [
  {"task_name": "extract", "call_fn": "staging.extract"},
  {"task_name": "build",   "call_fn": "dw.build_facts", "executor": "warehouse",
   "dependencies": ["extract"], "max_retries": 2}]}');
```

- **Execution.** The coordinator opens a connection to the executor from the run's
  worker pool (`dag_pool_<run_id>_<n>@<executor>`, shown as the task's `worker`), sends
  the call asynchronously and records the outcome itself: status, retries,
  `UPSTREAM_FAILED`, duration and volume all live on the coordinator. The executor decides
  `CALL` or `SELECT` from its own catalog.
- **`conduit.install_executor(name)`** installs `conduit_executor.run_task` on the
  executor. It applies the run's context to the session before calling the routine, so
  the routine can use `conduit.run_date()`, `conduit.prev_run_date()`, `conduit.run_id()`,
  `conduit.dag_name()`, `conduit.in_chunk()`, `conduit.chunk_window()` and
  `conduit.report_rows()` (on an executor without pg_conduit it also creates these
  functions). `prev_run_date()` comes computed in the run's context (the schedule of the
  run's version, or of the orchestrator that triggered it); `prev_run_date(d)` applies the
  same schedule to another date. Without it, remote tasks
  still run: the routine gets its arguments, and a function that returns an integer
  reports it as the volume.
- **Deploy.** The routine is checked in the executor's catalog: a missing routine or a
  wrong arity is an error. If the executor does not answer, the deploy goes on with a
  `WARNING` and the run fails while it stays down. Arguments are evaluated on the
  executor, so they are not prepared on the coordinator. When `call_args` is omitted, the
  arity is resolved in the executor's catalog with the local rule (`["$1"]` for a routine
  that takes the date, `[]` for one without parameters, a `WARNING` for a single parameter
  that is not a date) and kept in `dag_engine.executor_routines`; if the executor has
  never answered, the task gets `["$1"]`.
- **Data contracts.** A contract can check a table on an executor:
  `"table": "<executor>:schema.table"`, the lineage notation. The deploy checks the table,
  columns, types and expressions in the executor's catalog (a `WARNING` if it does not
  answer), the writers come from the remote lineage, and the gate task runs every check
  on the executor through one connection and records the results on the coordinator
  (`conduit.contract_results`). `references` point to a table on the same executor.
- **Failures.** An error in the remote routine is the task's error (the remote message).
  An executor that can't be reached fails the attempt with `executor "<name>"
  indisponível: ...`; retries apply, and there is no fallback to local execution.
- **Coordinator failover.** The dispatch records the remote backend's pid in
  `dag_engine.async_workers` (with the executor and the task), which replicates with the
  run. `conduit.recover_runs` cancels that backend on the executor (`pg_cancel_backend`,
  then `pg_terminate_backend` after `dag_engine.executor_cancel_wait`, default 5 s) over a
  new connection before it resends the task, so two attempts never overlap; the
  `FAILOVER_RECOVERY` alert lists them in `cancelled_remote`. As a second line, pool
  connections to an executor carry `dag_engine.executor_conn_options` (default
  `-c client_connection_check_interval=10s` and `tcp_keepalives_*`): an orphaned query
  stops by itself once its backend notices the coordinator is gone. The check needs
  PostgreSQL 14+ on the executor; for an older one, drop it from the setting. A DSN that
  already sets `options`, or a URI DSN, is left as is; set the setting to `''` to turn it
  off.
- **Lineage.** The executor's routines and tables are read from its catalog and shown as
  `<executor>:schema.table`, so `conduit.lineage_check` and `conduit.mermaid` see remote
  reads and writes without mixing them with local tables of the same name.
- **Versions.** Changing a task's executor is a MINOR change (`EXECUTOR_CHANGED`).
  `conduit.unset_executor` refuses an executor that an active version uses.
- **Security.** The DSN is stored in `dag_engine.executors` as written; prefer a
  `.pgpass` file or a role with only the privileges the tasks need. `conduit.executors`
  masks passwords.

## Orchestration across clusters

An orchestrator can trigger a DAG that lives on **another pg_conduit installation**, the
**remote**: each cluster keeps its own DAGs, runs and state, and the orchestrator waits
for the remote run like it waits for a local child. CI runs this topology on every pull
request (`ci/topologies/clusters.sh`: two containers, each with pg_conduit).

```sql
SELECT conduit.set_remote('eu', 'host=pg-eu.internal port=5432 dbname=dw user=conduit');

CALL conduit.deploy('{"name": "global_daily", "schedule": "0 3 * * *", "tasks": [
  {"task_name": "local_sales", "trigger": "sales"},
  {"task_name": "eu_sales",    "trigger": "sales", "remote": "eu"},
  {"task_name": "consolidate", "call_fn": "dw.consolidate",
   "dependencies": ["local_sales", "eu_sales"]}]}');
```

- **Registration.** `conduit.set_remote(name, dsn)` checks that the remote answers, has
  pg_conduit and the same major version; `conduit.unset_remote(name)` refuses a remote
  that an active version uses. Both run on the primary only.
- **Deploy.** The remote must be registered and the child DAG must exist there; if the
  remote does not answer, the deploy goes on with a `WARNING`. A remote child is not part
  of the local DAG family (a local DAG with the same name is a different DAG), and cycle
  detection stops at the cluster boundary.
- **Execution.** `{"trigger": "<dag>", "remote": "<name>"}` is shorthand for
  `"call_fn": "conduit.trigger_dag", "call_args": [{"literal": "<dag>"}, "$1",
  {"literal": "<name>"}]`. The task connects to the remote and runs the child DAG there
  for the same date, with the orchestrator's `run_type`: a remote run already `SUCCESS` is
  reused, one still `RUNNING` is an error, any other is cleared and redone. The task fails
  when the remote run fails, with the remote error (`DAG "<dag>" no remoto "<name>"
  terminou FAILED em ...: <error>`), or when the remote can't be reached (`remoto
  "<name>" inacessível: ...`); retries apply.
- **Observability.** `conduit.remote_runs` links each task to the remote run it
  triggered (`remote_run_id`, status, first error), and is kept even when the task fails.
  `conduit.federated_runs` lists the runs of this cluster (`cluster` = the
  `dag_engine.cluster_name` setting, default `local`) and of every remote; a remote that
  does not answer shows one row with status `UNREACHABLE`. `conduit.diagnose` includes the
  remote DAGs the orchestrator triggered, with the remote's own diagnosis, under
  `remote_dags`, and `conduit.mermaid` draws them as `remote:dag` nodes.
- **Security.** The DSN is stored in `dag_engine.remotes` as written; prefer a `.pgpass`
  file and a role on the remote that can run its DAGs. `conduit.remotes` masks passwords.

## Multi-primary clusters

pg_conduit runs on a cluster where every node accepts writes and the engine state is
replicated both ways by logical replication (pgEdge/Spock, PGD, ...). Three pieces make
it safe: [collision-free IDs](#multi-primary-collision-free-ids) (`configure_node`), a
[control node](#multi-primary-clusters-the-control-node) for the global work
(`set_control_node`) and [run claims](#multi-primary-run-claims), so a DAG and date run
on one node only. CI runs two Spock nodes on every pull request
(`ci/topologies/multimaster.sh`, an optional job): deploy on the control node only, IDs
from both nodes side by side, the same DAG and date started on both nodes at once (one
run, `SUCCESS`; the other node gives up before dispatching), failing tasks classified on
both nodes, a scheduled job that runs once, and no replication conflict or apply error.
The image is pgEdge's public `ghcr.io/pgedge/pgedge-postgres:16.16-spock5.0.15-standard-1`
(PostgreSQL 16.16 + Spock 5.0.15; the `standard` variant, because the engine needs
`dblink` and the `minimal` one lacks it).

**What replicates and what does not.**

| Replicated (the `conduit` replication set) | Local to each node (leave out) |
|--------------------------------------------|--------------------------------|
| Definitions: `dag_engine.tasks`, `dag_versions`, `dag_semantic.*` | `dag_engine.node_config` and `dag_engine.state_storage`: the node's own `configure_node` and `set_unlogged_state` settings |
| Runs: `dag_runs`, `run_claims`, `coordinator_lease`, `remote_child_runs` | `dag_medallion.dim_error_class`: reference data, the same seed with the same keys (1 to 7) on every node |
| Global settings: `control_node`, `executors`, `executor_routines`, `remotes`, `table_layer_registry` | Execution state of the node that runs the run: `dag_engine.task_instances`, `state_transitions`, `async_workers` and their Bronze snapshots `dag_medallion.brnz_task_instances_snap`, `brnz_state_transitions_snap` (transient; logical replication skips them when UNLOGGED, see `conduit.set_unlogged_state`) |
| Observability: `alert_log`, `contract_results`, the Medallion Silver and Gold tables (`dim_run`, `dim_task`, `dim_dependency_edge`, `fato_task_exec`, `gold_*`, `task_health_*`) | Sequences (interleaved per node), materialized views (`mgold_*`, refreshed locally) and `cron.job` |

So the live state of a run in progress (`conduit.run_status`, the task instances) is only
on the node that coordinates it; every other node sees the run in `conduit.runs`
(`dag_runs`), the versions, and, once the run ends, its Medallion rows and cubes.

**Recommended replication set** (Spock; one set, every engine table but the local ones):

```sql
-- on every node
SELECT spock.node_create('node_a', 'host=node_a dbname=conduit user=conduit');
SELECT spock.repset_create('conduit');
SELECT spock.repset_add_all_tables('conduit', ARRAY['dag_engine', 'dag_medallion', 'dag_semantic']);
SELECT spock.repset_remove_table('conduit', t::regclass) FROM unnest(ARRAY[
    'dag_engine.node_config', 'dag_engine.state_storage', 'dag_medallion.dim_error_class',
    'dag_engine.task_instances', 'dag_engine.state_transitions', 'dag_engine.async_workers',
    'dag_medallion.brnz_task_instances_snap', 'dag_medallion.brnz_state_transitions_snap']) t;
-- on node_a, one subscription per other node (and the mirror on node_b)
SELECT spock.sub_create('sub_a_b', 'host=node_b dbname=conduit user=conduit', ARRAY['conduit']);
```

The tables your tasks write go in a set or not as your data needs; the engine does not
require them. After an upgrade that adds tables, add them to the set (Spock does not,
unless DDL replication is on).

**Conflict resolution.** In normal operation the engine causes no replication conflicts:
IDs are interleaved, the global writes happen on the control node, and each node writes
its own run claim row, so two claims of the same date made at once both arrive everywhere
and every node gives the date to the smaller `(claimed_at, system_identifier)`, whatever
the replication keeps. That tie-break therefore needs no resolver setting: Spock 5 only
offers `last_update_wins` (the default, which needs `track_commit_timestamp = on`), and
it is fine. What the claims do need is a settle window (`dag_engine.claim_settle`, 2 s by
default with `node_count > 1`) longer than the replication lag between the nodes. CI
checks that `spock.resolutions` (with `spock.save_resolutions = on`) and
`spock.exception_log` stay empty.

**Steps.**

1. Start each node with logical replication on. For Spock: `shared_preload_libraries =
   'spock'` (plus `pg_cron` for schedules), `wal_level = logical`,
   `track_commit_timestamp = on`; pgEdge's PostgreSQL also needs
   `output_plugin_libraries = 'pgoutput, spock_output'`.
2. Install pg_conduit on every node **before** replication starts, so each gets the same
   seed; subscribe without copying structure or data (Spock's default:
   `synchronize_structure` and `synchronize_data` false).
3. Create the replication set and the subscriptions (above).
4. On every node, with no run in progress, `SELECT * FROM conduit.configure_node(i, n)`:
   a different `i` on each, `n` = number of nodes.
5. On one node, `SELECT conduit.set_control_node()`; deploy there. The deploy registers a
   DAG's pg_cron job on that node only (`cron.job` is not replicated); a node that becomes
   the control node later registers it with `CALL dag_engine.proc_register_cron_job('<dag>')`.
   A job left on a node that is no longer the control node does nothing.

## Multi-primary clusters: the control node

In a multi-primary cluster (BDR/PGD, pgEdge, Spock) every node accepts writes and the
engine state is replicated asynchronously. Deploying on two nodes at once would create two
versions with the same number, and the pg_cron jobs, registered on every node, would fire
on all of them. So the global work happens on one **control node**, identified by its
`system_identifier` (`pg_control_system()`):

```sql
SELECT conduit.set_control_node();   -- run on the chosen node; returns its system_identifier
SELECT * FROM conduit.control_node;  -- system_identifier, set_at, is_this_node
```

- The designation is a one-row table (`dag_engine.control_node`), replicated with the rest
  of the state. **Without it, every node acts as the control node**: the single-node
  behavior, unchanged.
- On any other node, `deploy`, `reset_dag`, `set_layer`/`unset_layer`,
  `set_executor`/`unset_executor`, `set_remote`/`unset_remote` and `check_alerts` fail at
  once with `pg_conduit: este nó não é o nó de controle (system_identifier ...); execute
  conduit.deploy no nó de controle (system_identifier ...)`.
- The pg_cron jobs stay registered on every node but act only on the control node; on the
  others they return at once: a DAG's schedule (`dag_run_<dag>`, which calls
  `dag_engine.proc_scheduled_run`), `dag_alert_check` and `dag_recover_runs`.
- `conduit.run`, `catchup` and `clear_run` still run on any node (two nodes cannot both
  run the same DAG and date: see [run claims](#multi-primary-run-claims)), and every query works
  everywhere. `conduit.diagnose` reports `is_control_node` and `control_node` under `node`.
- To move the role (the control node is down), run `conduit.set_control_node()` on the new
  one; `conduit.unset_control_node()` goes back to single-node behavior. A promoted
  physical standby keeps the `system_identifier` of its primary, so it stays the control
  node after a failover.

## Citus

Install pg_conduit on the **coordinator**. Orchestration (state, workers, schedules)
stays there; the work of each task is distributed by Citus, because the task routines
run their SQL against distributed and reference tables. CI runs this topology on every
pull request (`ci/topologies/citus.sh`: coordinator + 2 workers), covering idempotent
`DELETE`/`INSERT` per run date, data contracts, lineage and layers on distributed tables.

- **Chunking `range`** works as is: `conduit.chunk_window()` takes no column, so Citus
  evaluates it on the coordinator and sends a constant to the workers.
- **Chunking `hash`**: Citus rejects `conduit.in_chunk(column)` in a distributed query
  (a STABLE function called with a column). Write the same predicate in the routine,
  with the session-dependent part in functions that take no column:
  ```sql
  WHERE (hashtext(cliente_id::text) & 2147483647) % conduit.chunk_modulus() = conduit.chunk_slot()
  ```
  The deploy accepts this form as the chunk filter. Chunk by the distribution column, so
  each chunk's rows stay colocated. Unlike `in_chunk`, a NULL value falls in no chunk.
- Citus already parallelizes a distributed statement across workers; chunking adds
  parallelism on top only when one task's statement is the bottleneck.

## Multi-primary: collision-free IDs

With two nodes accepting writes (logical replication both ways), `SERIAL` keys would
get the same values on both, and applying the other node's row would fail or overwrite.
`conduit.configure_node` interleaves the engine's sequences instead, keeping the keys
as integers (`run_id` and friends stay `INT`):

```sql
SELECT * FROM conduit.configure_node(0, 2);   -- on node A
SELECT * FROM conduit.configure_node(1, 2);   -- on node B
```

- Every sequence in the engine's schemas (`conduit`, `dag_engine`, `dag_medallion`,
  `dag_semantic`, found in the catalog, not from a fixed list) gets `INCREMENT BY
  node_count`, with its next value ≡ `node_index` (mod `node_count`) and above the largest
  value already used, in the sequence or in its column (which may hold rows replicated
  from the other node). It returns one row per sequence (`sequence_name`, `next_value`).
- `node_index` goes from 0 to `node_count - 1`, a different one on each primary;
  anything else is refused. `configure_node(0, 1)` goes back to a single node.
- The setting is local to the node, in `dag_engine.node_config`: leave that table out of
  the publication. Reinstalling the engine (`pg_conduit.sql` again, or
  `ALTER EXTENSION pg_conduit UPDATE`) keeps it and applies it again, including to
  sequences a new version adds.
- `conduit.diagnose` shows it in `node`: `node_index`, `node_count` (0 and 1 when not
  configured) and `ids_interleaved` (every engine sequence follows the setting).
- Configure while no run is in progress: an insert racing with the adjustment can take a
  value outside the interleaving.
- `dag_medallion.dim_error_class` is reference data: the engine seeds the same classes
  with the same keys (1 to 7) on every node, so leave it out of the publication too, or
  let replication keep the existing row. Classes you add by hand take keys from the
  interleaved sequence.

## Multi-primary: run claims

With several primaries, `conduit.run` (or a schedule, a catchup, a `trigger_dag`) on two
nodes for the same DAG and date would create two runs: the advisory locks and the
[coordinator lease](#coordinator-lease-and-fencing) do not cross nodes, and with
interleaved IDs the two runs get different `run_id`s. So before creating a run, the
coordinator **claims** its natural key, `(dag_name, run_date)`, for its node in
`dag_engine.run_claims`, a replicated table (shown by `conduit.run_claims`):

```sql
SELECT dag_name, run_date, system_identifier, claimed_at, is_this_node, run_id, run_status, claims
FROM conduit.run_claims;
```

- **A claim from another node is refused** at once: `pg_conduit: a run de <dag> em <date>
  pertence ao nó <system_identifier>, reivindicada em ...`, nothing is created. If that node
  is gone for good, `CALL conduit.clear_run(dag, date)` frees the date (it also works on
  a claim without a run).
- **Settle window.** After claiming, the coordinator commits the claim, waits
  `dag_engine.claim_settle` and reads it again; it creates the run (and dispatches the
  first task) only if the claim is still its own. The window must exceed the replication
  lag between primaries. Default: **2 seconds when `node_count > 1`** in
  `conduit.configure_node`, and **zero on a single node**, so the common case does not
  wait. Setting the GUC always wins (`'0'` turns it off):
  `ALTER DATABASE conduit SET dag_engine.claim_settle = '5s';`
- **Tie-break.** Each node writes its own row, `(dag_name, run_date, system_identifier)`,
  so two claims of the same date made at once never conflict in replication: both rows
  reach every node, and the date belongs to the one with the smaller `(claimed_at,
  system_identifier)` on all of them. `conduit.run_claims` shows that owner (one row per
  date) and how many nodes claimed it (`claims`). No conflict resolution setting is
  involved (see [Multi-primary clusters](#multi-primary-clusters)). The losing claim stays
  until `clear_run` or `reset_dag`; it changes nothing.
- **During the run**, the coordinator checks on every loop turn, next to the lease, that
  the claim is still its node's. If a conflict applied later gave the date to another node,
  it stops with `pg_conduit: a reivindicação da run ... passou ao nó ...`, like a lost
  lease. Such a run is not an orphan: `recover_runs` does not take it back.
- **Lifecycle.** The claim stays after the run ends (the date is done there).
  `clear_run` and `reset_dag` remove it; `recover_runs` (or `conduit.run` on the same day)
  moves the claim of an orphan run to the node that resumes it, so a run left by a
  primary that went down can be finished on another one.
- `catchup` skips a date claimed by another node (neither cleared nor rerun) and reports
  it as a failure of the range; `trigger_dag` fails the task instead of clearing and
  rerunning the other node's run. A `trigger_dag` to a remote cluster leaves the claims
  to that cluster: its own `proc_run_dag` claims the date there and refuses another node's
  claim, but a `FAILED` run there is cleared first, like `clear_run`, whichever node of
  that cluster claimed it (remotes of earlier versions have no claims to check).
- Runs created before claims existed have none; they behave as before.

## Important Caveats

- `conduit.run` and `conduit.catchup` `COMMIT` between steps, so they cannot run inside a
  transaction block. Inside `BEGIN ... COMMIT` they fail fast with an explanatory error,
  and so does `psql -c "CALL a; CALL b"` (several commands in one message run as one
  implicit transaction): send one command per message (`psql -c "CALL a" -c "CALL b"`,
  or a file with `psql -f`).
- Cycle-prevention logic is enforced by trigger (`trg_prevent_cycles`) to block circular dependencies.
- Scheduling behavior depends on correct `pg_cron` environment/configuration.
- **Replicas (hot standby):** orchestration runs on the primary only. On a replica, the
  routines that write (`deploy`, `run`, `catchup`, `clear_run`, `reset_dag`, `trigger_dag`,
  `check_alerts`, `set_layer`, `unset_layer`, `configure_node`) fail at once with
  `pg_conduit: este nó é uma réplica (somente leitura)`. Every query (`conduit.runs`,
  `run_status`, `report`, `health`, `diagnose`, ...) works there and offloads the primary;
  `conduit.diagnose` reports the node in `node` (`is_replica`, `replay_lag_s`, `unlogged_state`,
  `unavailable_sections`, `partial_sections`, and `node_index`, `node_count`, `ids_interleaved` from
  [multi-primary](#multi-primary-collision-free-ids)).
- **Transient execution state, LOGGED or UNLOGGED:** `dag_engine.task_instances`,
  `state_transitions`, `async_workers` and their Bronze snapshots
  (`dag_medallion.brnz_task_instances_snap`, `brnz_state_transitions_snap`) are LOGGED by
  default, so a replica reads them and a failover keeps them.
  `CALL conduit.set_unlogged_state(true)` makes them UNLOGGED: less WAL per run, but a
  replica cannot read them (`conduit.runs` fails there, and `conduit.diagnose` returns the
  sections that need them as NULL, listed in `node.unavailable_sections`), and a failover
  hands them to the new primary empty. PostgreSQL rejects such a query while planning it,
  even when a filter would skip the UNLOGGED table, so the semantic telemetry queries switch
  to a form that reads only the cubes there: `conduit.task_performance` answers with the runs
  already loaded into the execution cube (runs in progress, or finished but not loaded yet,
  are left out), raises a `NOTICE` saying so, and is listed in `node.partial_sections` of
  `conduit.diagnose`; `conduit.version_impact` (finished runs only) gives the same result as
  on the primary. `conduit.version_performance` reads `dag_runs` and works there too.
  `conduit.runs`, `report`, `run_profile`, `concurrency`, `audit_trail` and `anomalies` stay
  unavailable there (`diagnose` lists the last five in `node.unavailable_sections`): they read
  the live task state, and serving them from the cubes would cost on the primary (a per-run
  function call or a per-transition counter). On such a replica, use the functions over the
  cubes and the fact table instead: `conduit.run_facts` (runs with tasks by status),
  `conduit.executions`, `conduit.health`, `conduit.throughput`, `conduit.reliability`,
  `conduit.version_performance`, `conduit.version_impact` and `conduit.task_performance`.
  `CALL conduit.set_unlogged_state(false)` goes back.
  Both rewrite the tables and refuse while a run is `RUNNING`. The choice is stored per node
  in `dag_engine.state_storage` and reapplied every time the engine is loaded
  (`pg_conduit.sql` or `ALTER EXTENSION UPDATE`). After a `pg_dump`/restore of the
  extension, call `set_unlogged_state(true)` again to reapply it.
  pg_cron also runs jobs only on the primary: after a failover the jobs, replicated in
  `cron.job`, run on the new primary. The runs that were in progress are resumed with
  `conduit.recover_runs` ([details](#recovering-runs-after-a-failover)).

---

## Development Workflow

1. Modify SQL objects in the relevant `engine/NN_*.sql` module and/or the examples.
   Keep each object defined **once**, in a module loaded after everything it references
   (views are bound at creation time; PL/pgSQL bodies are not). New modules must be
   added to `pg_conduit.sql` in the right position.
2. Reapply SQL to local PostgreSQL (`pg_conduit.sql` is idempotent).
3. Run validation script:
   ```bash
   ./scripts/validate_all.sh
   ```
4. Verify operational views/procedures with sample DAG runs.

The test suite can also run against the extension (`make install` first):
`INSTALL=extension tests/run.sh` ends with `DROP EXTENSION`, which must remove every
engine schema; `scripts/test_extension.sh <git-ref> <version>` checks an upgrade from the
version built at `<git-ref>` and a `pg_dump`/restore.

### Profiling the test suite

Some slowdowns only show up with the volume the whole suite accumulates (in #120,
`conduit.diagnose` spent ~20 s per call JIT-compiling one large query, and CI went from
~2 to 8–10 minutes). `scripts/profile_suite.sh` runs `tests/run.sh` (the whole suite, or
the files given) in its own database (`TEST_DB`, default `conduit_profile`) with the
instrumentation switched on for that database only (`ALTER DATABASE ... SET`):

- `track_functions = all` (the suite already sets it): self time per routine;
- `pg_stat_statements` with `track = all`, so statements nested in functions are counted,
  filtered by the database's `dbid` (it must be in `shared_preload_libraries`);
- `auto_explain` (`session_preload_libraries`) with `log_analyze`, `log_nested_statements`,
  `log_verbose` and `log_format = json`, for statements over `AUTO_EXPLAIN_MIN_MS` (50).

```bash
PSQL="psql -h localhost -p 5432 -U conduit -d conduit" ./scripts/profile_suite.sh
./scripts/profile_suite.sh tests/test_diagnostics.sh     # only some files
```

It needs a superuser and `python3`, and writes `profile_report.md` (`PROFILE_REPORT`) with:

1. the slowest test files;
2. the top `TOP_N` (20) statements by total time, with calls, mean and max, and the engine
   routine they come from (the routine whose body contains the longest constant-free
   fragment of the statement; *nível superior* means the test sent it);
3. the top routines by self time (`pg_stat_user_functions`);
4. the slowest `auto_explain` plan of each of those statements, matched by query id,
   with the routine from the log's `CONTEXT` line and the JIT time, if any.

`auto_explain` writes to the server log, which the script reads from `SERVER_LOG_CMD` if
set (e.g. `docker logs --since 30m my_container`), else from the `logging_collector`
file (`pg_read_file`, from where it was at the start), else from `docker logs` of
`CONTAINER_NAME`; only stderr-format logs are parsed. Without an accessible log, without
`pg_stat_statements` or without `auto_explain`, the report says so and keeps the other
sections. `log_analyze` inflates timings: compare them with each other, not with CI.

### Test time budget in CI

`tests/run.sh` writes each test file's duration to `TIMINGS_JSON` (default
`test_timings.json`; `INSTALL=none` runs against an empty database). The `validate (16)`
job uploads it as the `test-timings` artifact and, on pull requests, compares it with the
latest artifact from `main` (`scripts/compare_timings.py`; no artifact yet means only the
total budget is checked):

| condition | default | effect |
|---|---|---|
| a file is slower than on `main` by more than `TIMING_WARN_PCT`% **and** `TIMING_WARN_SECONDS` s | 50%, 5 s | `::warning` annotation |
| a file is slower than on `main` by more than `TIMING_FAIL_PCT`% **and** `TIMING_FAIL_SECONDS` s | 200%, 30 s | job fails |
| the whole suite takes more than `TIMING_TOTAL_BUDGET` s | 360 s | job fails |

The limits can be changed with repository variables of the same names. Both conditions
must hold for a file, which keeps runner noise on short and long files out. To compare two
local runs: `scripts/compare_timings.py base.json head.json [--warn-pct N ...]`.

### Releasing to PGXN

1. Bump the version in `pg_conduit.control` (`default_version`) and in `META.json`
   (`version` and `provides.pg_conduit.version`; CI checks that they agree), and add the
   previous version to `UPGRADE_FROM` in the `Makefile`.
2. Tag it: `git tag v1.0.1 && git push origin v1.0.1`. The `release` workflow bundles the
   repository with `pgxn-bundle`, uploads it to PGXN (secrets `PGXN_USERNAME` and
   `PGXN_PASSWORD`) and attaches the zip to a GitHub release.

---

## License

MIT License  
Copyright (c) 2026 Bruno Peixoto
