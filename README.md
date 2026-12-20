# WarehouseFlow — Retail Analytics Data Warehouse

WarehouseFlow is an end-to-end analytics warehouse built and verified with real PostgreSQL 17, dbt Core 1.9.2,
Apache Airflow 2.10.5 and Streamlit. It ingests seeded synthetic retail batches (CSV plus API-style JSON) with
controlled faults, builds typed deduplicated staging views, a dbt SCD Type 2 customer snapshot, dimensions,
incremental delete+insert facts and eight analytical marts, then tests and reconciles the results. All data is
synthetic.

**Status:** Implemented and verified on GitHub-hosted CI with real PostgreSQL, Airflow, dbt and Streamlit.
Acceptance, benchmark and screenshot evidence was collected at code commit
`08351c15e10168efd714218bf1bcf74bf86cefa4` (CI run 50563049869 success). A follow-up commit sets dbt
`threads: 1` after one CI run hit a PostgreSQL deadlock between concurrent `CREATE OR REPLACE VIEW` statements;
the latest verified commit and run are recorded in the parent portfolio final verification report. All pipeline
logic and results are otherwise unchanged.

## Business problem

Retail reporting breaks when teams compute revenue, retention and product performance with inconsistent
definitions, duplicate loads, untyped source files, silent bad rows or changing customer attributes that rewrite
history. Analysts need one tested warehouse with clear definitions, historical customer versions, idempotent
backfills and reconciliation against the source.

## Engineering objectives

- Ingest source batches idempotently into raw tables; never duplicate reruns.
- Clean, type and deduplicate in staging with explicit validity rules and reject invalid rows.
- Track customer attribute changes as SCD Type 2 with valid-from/valid-to windows and current flags.
- Load incremental facts keyed by primary keys using delete+insert with an ingestion watermark.
- Publish consistent revenue, AOV, repeat-purchase, product, region, cohort and retention marts.
- Run dbt schema and singular tests plus source freshness and post-load reconciliation.
- Orchestrate everything in a real Airflow DAG with retries and verify task retry recovery.
- Measure full load, incremental load, query latency, backfill and replay with an independent Python reference.

## Implemented features

- Seeded synthetic retail generator (`src/generators/retail.py`) for four profiles: `initial`, `incremental`,
  `benchmark`, `benchmark_incremental`. Controlled faults include duplicate natural keys, invalid rows, negative
  amounts, late-arriving orders, an updated customer version and a new customer.
- Raw loader with batch manifest-driven loading into `raw.raw_*` tables; a batch already loaded is skipped
  (idempotent replay).
- dbt models:
  - 8 staging views (`stg_regions`, `stg_stores`, `stg_customers`, `stg_products`, `stg_orders`,
    `stg_order_items`, `stg_payments`, `stg_returns`) with trimming, type casting, format checks, referential
    filtering and ranked deduplication;
  - 1 intermediate view (`int_orders_enriched`);
  - 1 snapshot (`snap_customers`, timestamp SCD Type 2);
  - 5 dimensions (`dim_customer`, `dim_product`, `dim_store`, `dim_region`, `dim_date`);
  - 4 incremental facts (`fact_orders`, `fact_order_items`, `fact_payments`, `fact_returns`);
  - 8 analytical marts (`mart_daily_revenue`, `mart_monthly_revenue`, `mart_average_order_value`,
    `mart_repeat_purchase_rate`, `mart_product_performance`, `mart_regional_sales`,
    `mart_customer_cohorts`, `mart_customer_retention`);
  - schema tests in `schema.yml` and six singular assertion SQL files (fact vs staging counts/totals, SCD2
    window validity, single current version per customer, no negative amounts).
- Airflow DAG `warehouseflow_pipeline` with 7 tasks and retries (2 retries, 5 s delay), triggered via real REST
  API in CI; `--simulate-failure` verifies retry recovery (`ingest_raw` succeeds on try 2).
- Post-load reconciliation Python task comparing raw/staging/fact counts and totals.
- Streamlit operations dashboard reading marts.
- CI evidence: unit tests, three DAG runs, 18/18 acceptance checks against an independent Python reference,
  10,000-order benchmark, screenshots and uploaded artifacts.

## Technology stack

| Component | Version | Role |
| --- | --- | --- |
| Python | 3.11 | Generator, loader, reconciliation, DAG callables, tests, benchmarks |
| PostgreSQL | 17.12 (`postgres:17-alpine`) | Warehouse schemas + Airflow metadata |
| dbt-core / dbt-postgres | 1.9.2 / 1.9.1 | SQL transformations, snapshots, data and singular tests |
| Apache Airflow | 2.10.5-python3.11 (LocalExecutor) | DAG scheduling, retries, REST-triggered runs |
| Streamlit / pandas / psycopg2-binary | 1.41.1 / 2.2.3 / 2.9.10 | Dashboard and database access |
| Docker Compose, pytest, GitHub Actions | compose v2 / 8.3.4 / ubuntu-latest | Reproducible verification |
| Playwright (CI host) | 1.49.0 | Screenshot capture |

Resume reconciliation: the resume names **Snowflake**; this implementation runs standard dimension/fact/SCD2 SQL
on local PostgreSQL 17 because no cloud account or paid service is used. Resume bullets are updated in the parent
portfolio report. Metabase from the original proposal was replaced by an in-repo Streamlit dashboard.

## Architecture

```text
Synthetic batches (CSV + JSON) ──► Airflow DAG warehouseflow_pipeline
                                       │
   generate_sources → ingest_raw ──► raw.raw_* (batch_id, ingested_at)
                                       │
                    dbt_staging_intermediate (views: stg_* → int_orders_enriched)
                                       │
                    dbt_snapshot_and_marts (snap_customers, dim_*, fact_* incremental, mart_*)
                                       │
                    dbt_tests ──► dbt_source_freshness ──► reconciliation
                                       │
                                       ▼
                     PostgreSQL warehouse + Streamlit dashboard
```

See [docs/architecture.md](docs/architecture.md).

## Data flow

1. Generator writes a batch directory `batch_id=<id>/` containing CSV files (regions, stores, customers, orders,
   payments, returns), JSON payloads (products, order_items), and `manifest.json`.
2. `load_batch` loads each entity's rows with `batch_id` and `ingested_at` into `raw.raw_*`, skipping a batch
   that already exists.
3. Staging views validate, cast, deduplicate and join to valid parent entities; invalid rows are excluded.
4. The snapshot captures customer changes; `dim_customer` exposes validity windows; facts resolve the customer
   version valid at `order_date`.
5. Incremental facts load rows whose `ingested_at` exceeds the existing maximum per fact table, then
   delete+insert by primary key.
6. Marts aggregate captured payments, returns, orders and items into consistent reporting tables.
7. Reconciliation asserts facts match staging counts and totals.

## Repository structure

```text
airflow/dags/         warehouseflow_pipeline DAG
src/generators/       seeded synthetic source generator
src/loaders/          idempotent raw loader
src/reconciliation/   post-load reconciliation checks
dbt/                  dbt project (models, snapshots, tests, profiles, macros)
benchmarks/           benchmark runner (isolated warehouse_benchmark database)
tests/unit/           pytest unit tests (generator determinism, fault counts, coverage)
tests/acceptance/     acceptance suite + independent Python reference calculator
dashboard/            Streamlit dashboard and Dockerfile
scripts/              init-db.sql, airflow_init.sh, run_airflow.py, screenshot.py
configs/pipeline.yml  batch profiles and seeds
docs/                 architecture, data-model, operations, verification, benchmarks, security
```

## Setup instructions

Requires Docker Compose v2 (CI uses GitHub-hosted ubuntu-latest; local Docker is unavailable on the Windows
development machine). Demonstration credentials are local values in `.env.example`.

```bash
docker compose build
docker compose up -d
# Airflow UI/API http://127.0.0.1:18080 (admin / warehouse-admin-2026)
# Streamlit dashboard http://127.0.0.1:18502
```

Compose services: `db` (PostgreSQL 17, host 127.0.0.1:15433), `airflow-init` (metadata migrate, admin user,
unpause DAG), `airflow-webserver`, `airflow-scheduler`, `dashboard`. The DAG is unpaused at startup.

## Pipeline execution instructions

On the CI host (or any host with Docker Compose started):

```bash
python scripts/run_airflow.py --batch-id initial-001 --profile initial --seed 42 --label initial
python scripts/run_airflow.py --batch-id incremental-002 --profile incremental --seed 43 --label incremental
python scripts/run_airflow.py --batch-id initial-001 --profile initial --seed 42 --label replay_retry --simulate-failure
```

Inside the scheduler container:

```bash
python -m pytest tests/unit -q
python -m tests.acceptance.acceptance
python -m benchmarks.run --orders 10000 --seed 42
```

`run_airflow.py` waits for the DAG (basic-auth REST), triggers a manual run with conf, polls to completion, appends
to `evidence/airflow_runs.json`, and on failure saves `evidence/failed_task_<task>.log` with filtered errors.
The Airflow scheduler also executes the daily `@daily` schedule; manual runs are independent of it.

## Database or storage design

Databases `warehouse` (warehouse data) and `airflow` (Airflow metadata, initialized by `scripts/init-db.sql`).
Schemas: `raw`, `staging`, `intermediate`, `snapshots`, `marts`.

| Table | Type | Key design |
| --- | --- | --- |
| `raw.raw_*` | raw tables | source columns + `batch_id`, `ingested_at`; unique batch+key load guard |
| `staging.stg_*` | views | validity predicates + `row_number` dedupe by natural key |
| `snapshots.snap_customers` | dbt snapshot | timestamp SCD2 on `customer_id`/`updated_at` |
| `marts.dim_customer` | table | surrogate `customer_sk`, `valid_from`, `valid_to`, `is_current` |
| `marts.fact_orders` | incremental delete+insert | PK `order_id`; customer_sk from valid SCD2 window |
| `marts.fact_order_items` | incremental | PK `order_item_id`; line_total = quantity × unit_price |
| `marts.fact_payments` | incremental | PK `payment_id` |
| `marts.fact_returns` | incremental | PK `return_id` |
| `marts.mart_*` | tables | revenue, AOV, repeat rate, product, region, cohort, retention |

Acceptance reference values after `initial-001` + `incremental-002`: staged rows regions 4, stores 5, customers
31, products 13, orders 61, order_items 122, payments 61, returns 10; fact totals orders 267,700 cents,
items 267,700, payments 267,700, refunds 23,200; snapshot 33 versions, 31 current customers; monthly revenue
2026-01 net 160,600 and 2026-02 net 83,900 (cents). See [docs/data-model.md](docs/data-model.md).

## Testing instructions

- Unit (`pytest tests/unit -q`): 3 tests passed — deterministic initial batch, row counts and labels; incremental
  batch updates/late order/faults; benchmark batch size/fault counts. Verified locally and in CI.
- Acceptance (`python -m tests.acceptance.acceptance`): 18/18 checks passed in CI at `08351c1`. Compares raw and
  staged counts, all four fact count/total pairs, SCD2 version details and valid_to/is_current chains, fact
  surrogate keys against the reference's chosen customer version, daily/monthly revenue, AOV, repeat purchase
  rate, product performance, regional sales, cohorts and retention with an independent Python recalculation from
  source files. It also verifies Airflow retry recovery (`ingest_raw` try 2 success) and that all manual runs
  succeeded. Evidence: `docs/evidence/acceptance.json`.
- dbt tests: full `dbt test` suite (schema + six singular assertions) runs inside the DAG; the selected
  snapshot/marts path contains 87 tests (schema tests plus six singular assertions on selected models); the
  full `dbt test` suite has 107 tests total (observed in an earlier CI diagnostic log before the selector fixes).
  In the verified run the `dbt_tests` task succeeded on all three manual DAG runs.
- Airflow runs at `08351c1`: `initial` success in 40.8 s, `incremental` success in 25.06 s, `replay_retry`
  success in 31.16 s with `ingest_raw` try_number 2 (all 7 tasks success).
- Reconciliation: values for initial-001 raw_orders 66 → staging_orders 61 → fact_orders 61; staging/fact
  order totals 267,700; payment totals 267,700; refund totals 23,200; net revenue 244,500; all checks passed.

## Actual benchmark results

GitHub-hosted Docker Compose runner (Linux x86_64, 4 CPUs, 15,982 MB RAM, Python 3.11.11, PostgreSQL 17.12,
dbt Core 1.9.2), workload 10,000 orders seed 42 plus 1,078 incremental rows (1,000 new orders, 2,000 items,
1,000 payments), 1 repetition, timings measured inside the Airflow container at code commit
`08351c15e10168efd714218bf1bcf74bf86cefa4` (the JSON `environment.commit` field reads `unknown` because
`SOURCE_COMMIT` was not forwarded to the container for that run; fixed by adding it to compose afterwards).
The outputs were verified against the independent Python reference (`reconciliation.passed=true`, all 9 checks).

| Measurement | Result |
| --- | --- |
| Initial raw rows loaded | 42,442 (10,300 orders raw rows, 20,200 order items, 10,200 payments, 1,428 returns) |
| Full initial pipeline | 77.085 s total: raw load 7.507 s, staging+intermediate 4.989 s, snapshot+marts 10.119 s, dbt tests 54.470 s, dbt total 69.578 s |
| Incremental batch raw rows loaded | 4,220 in 0.725 s (1,000 orders, 2,000 items, 1,000 payments inserted) |
| Incremental pipeline | 69.025 s total: raw load 0.725 s, staging 3.586 s, snapshot+marts 6.369 s, dbt tests 58.345 s, dbt total 68.300 s |
| Rejected records (staging) | customers 5 of 206 (e.g. empty email), products 1 of 101, orders 330 of 11,330, order items 220 of 22,220, payments 220 of 11,220; regions 0/4, stores 0/10, returns 0/1,571 |
| Query latency (5 iterations, median) | monthly revenue 4.061 ms; top products 10.421 ms; regional sales 5.753 ms; cohort retention 22.017 ms |
| Query plan (monthly revenue) | Aggregate node, planning 0.262 ms, execution 4.512 ms, 2 actual rows, 309 shared hit blocks, 0 shared read blocks |
| Backfill initial batch (replay) | raw load 0.008 s, dbt 68.346 s, total 68.354 s; fact_orders remained 11,000 |
| Recovery replay incremental batch | raw load 0.002 s, dbt 68.264 s, total 68.266 s; fact_orders remained 11,000 |
| Idempotent reruns | true (counts identical after backfill and recovery) |

dbt test duration dominates both pipelines because the benchmark runs the full test suite every phase. Full
JSON: `benchmarks/results_10000_orders.json`; method and limits in [docs/benchmarks.md](docs/benchmarks.md).

## Failure recovery procedures

- **Task failure:** `run_airflow.py` reports failed state and saves the failed task log; Airflow default retries
  (2 retries, 5 s delay) recover transient failures. Verified with `--simulate-failure`: first `ingest_raw`
  attempt fails, second succeeds, whole DAG succeeds.
- **Raw replay duplicates:** `load_batch` checks existing `batch_id` per entity and skips already loaded rows; backfill
  replay keeps fact counts stable.
- **Bad source rows:** excluded in staging by validity predicates; reconciliation and acceptance compare only
  valid rows and the independent reference.
- **dbt incremental drift:** facts use delete+insert by primary key with an `ingested_at` watermark; replaying a
  batch re-runs transforms without duplicating facts. A full dbt rebuild can be performed by running dbt with
  `--full-refresh` against the warehouse, then re-running the DAG.
- **Airflow metadata vs warehouse DB:** separated databases; recreating Airflow does not delete warehouse data.
- **Known edge case:** an order dated before a customer's earliest known version (updated_at) would not match
  the SCD2 join window; generators keep customer version start dates valid for late orders.
- **Redis:** not used in WarehouseFlow.

## Security considerations

- Local demonstration trust boundary: Compose binds PostgreSQL, Airflow and dashboard to `127.0.0.1`.
  Demonstration credentials are local values in `.env.example`/Compose; `.env` is gitignored.
- Airflow REST uses basic auth with admin credentials from environment; password must be at least 8 characters.
- psycopg2 parameterised SQL for data; identifiers are fixed constants; generator produces synthetic `.test`
  emails only; no real PII or cloud credentials.
- No dashboard authentication, no TLS, no dependency/container scanning configured. See
  [docs/security.md](docs/security.md) and the parent portfolio limitations report.

## Known limitations

- Synthetic dataset only; not production scale or real customer data.
- 10,000-order workload only was run; generator supports larger sizes but 50k/100k were not executed.
- Single PostgreSQL container, LocalExecutor Airflow, one repetition per measurement; no concurrency repetitions.
- Snowflake-specific features are not used or claimed; warehouse SQL runs on local PostgreSQL 17.
- Metabase from the original proposal is not used; replaced by a Streamlit dashboard.
- No query-optimization percentage is claimed; plans and latencies are recorded as measured without before/after
  index changes.
- Backfill/recovery timings measure idempotent replay of already-loaded batches; crash during an in-flight dbt
  run is not simulated here.
- The SCD2 window join uses the customer version whose window contains `order_date`; late-arriving orders dated
  before a customer's first version would be excluded from facts unless the customer's history starts earlier.
- The benchmark environment JSON in the verified run records commit `unknown` because `SOURCE_COMMIT` was not
  forwarded to the container; the code commit verified is `08351c1` and compose now forwards it.
- `dbt source freshness` checks depend on `loaded_at_field` and warnings/errors configured in `sources.yml`;
  see `sources.yml`.
- No monitoring stack (Prometheus/Grafana) is part of WarehouseFlow; DataGuard covers observability.

## Demonstration screenshots

![WarehouseFlow Streamlit dashboard](docs/screenshots/warehouse_dashboard.png)

![Airflow DAG grid for warehouseflow_pipeline](docs/screenshots/airflow_dag_runs.png)

Captured by `scripts/screenshot.py` from the running Compose stack during CI.

## Documentation

- [docs/architecture.md](docs/architecture.md)
- [docs/data-model.md](docs/data-model.md)
- [docs/operations.md](docs/operations.md)
- [docs/verification.md](docs/verification.md)
- [docs/benchmarks.md](docs/benchmarks.md)
- [docs/security.md](docs/security.md)
- [dbt/README.md](dbt/README.md)

GitHub: https://github.com/Mithileshan/WarehouseFlow
