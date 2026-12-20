# WarehouseFlow architecture

## Components

| Component | Technology | Responsibility |
| --- | --- | --- |
| PostgreSQL 17 (`postgres:17-alpine`) | databases `warehouse` and `warehouse_airflow` | Raw landing schema `raw`, staging/views `staging`, snapshots `snapshots`, marts `marts`; Airflow metadata in separate database |
| Airflow 2.10.5 (python3.11) webserver + scheduler (LocalExecutor) | `apache/airflow:2.10.5-python3.11` | Runs `warehouseflow_pipeline` DAG through REST trigger or daily schedule |
| dbt-core 1.9.2 + dbt-postgres 1.9.1 | inside Airflow image | Staging views, intermediate views, incremental facts, SCD2 snapshot, dimensions, marts, schema and singular tests, source freshness |
| Generator (`src/generators/retail.py`) | Python | Seeded synthetic source batches in CSV and JSON (API-style JSON for products/order_items) with controlled faults |
| Raw loader (`src/loaders/load_raw.py`) | psycopg2 | Idempotent batch load into `raw.raw_*` tables (one load per batch_id; replaying a batch does not duplicate raw rows) |
| Reconciliation (`src/reconciliation/checks.py`) | psycopg2 | Post-load source/staging/fact reconciliation report, written to evidence |
| Streamlit dashboard | streamlit 1.41.1, pandas 2.2.3, psycopg2-binary 2.9.10 | Read-only warehouse overview built from marts |
| `scripts/run_airflow.py` | host Python + requests | Triggers DAG via Airflow REST API, records run/task evidence, supports `--simulate-failure` retry test |
| Streamlit dashboard | read-only marts view | Operational/reporting demonstration |

## DAG flow: `warehouseflow_pipeline`

`generate_sources → ingest_raw → dbt_staging_intermediate → dbt_snapshot_and_marts → dbt_tests → dbt_source_freshness → reconciliation`

- `generate_sources`: PythonOperator calls `generate_batch` with the DAG conf (`batch_id`, `profile`, `seed`).
- `ingest_raw`: PythonOperator calls `load_batch`; when `conf.simulate_failure=true` the first attempt raises a
  simulated transient failure controlled by a marker file, and Airflow retries (default `retries=2`, 5 s delay).
- `dbt_staging_intermediate`: `dbt run --select staging intermediate` builds views over raw tables.
- `dbt_snapshot_and_marts`: `dbt build --select snap_customers path:models/marts` builds the snapshot, dimensions,
  facts, analytics marts and their data tests.
- `dbt_tests`: `dbt test` full test suite (schema tests + singular assertions).
- `dbt_source_freshness`: `dbt source freshness` checks raw source freshness metadata.
- `reconciliation`: PythonOperator writes `reconciliation.json`.

DAG settings: `schedule="@daily"`, `catchup=False`, `max_active_runs=1`, task `execution_timeout` 5–15 min.
The scheduler also independently runs the daily schedule, so more than the three manually triggered runs can
appear in Airflow.

## Layered data transformations

1. **Raw (`raw.raw_*`)** — loaded from CSV/JSON batch files with `batch_id` and `ingested_at`. Unique
   `(batch_id, ...)` natural key deduplicates replay at load time.
2. **Staging (`staging.stg_*`)** — views: trim/typing/validation, referential joins to valid parents, dedupe by
   ranked natural key (`updated_at desc, ingested_at desc, batch_id desc` for customers/orders/products; latest
   ingestion for items/payments/returns). Invalid rows are excluded (missing keys, bad timestamps, non-numeric
   amounts, negative/zero amounts).
3. **Intermediate (`intermediate.int_orders_enriched`)** — order joined with store and region.
4. **Snapshot (`snapshots.snap_customers`)** — dbt timestamp SCD Type 2 snapshot on `customer_id` and `updated_at`.
5. **Dimensions (`marts.dim_customer`, `dim_product`, `dim_store`, `dim_region`, `dim_date`)** — surrogate keys,
   customer history with `valid_from`, `valid_to`, `is_current`.
6. **Facts (`marts.fact_orders`, `fact_order_items`, `fact_payments`, `fact_returns`)** — incremental
   `delete+insert` by primary key (`unique_key`), watermark `ingested_at > max(existing ingested_at)`, primary
   key constraints added by post-hooks. Facts resolve surrogate keys for the customer SCD2 version valid at the
   order date (`order_date >= valid_from and order_date < valid_to`).
7. **Marts (`marts.mart_*`)** — table materializations for revenue, AOV, repeat purchase, product performance,
   regional sales, cohorts, retention.

## Idempotency, backfill and recovery design

- Raw load is idempotent per `batch_id` (replaying an already-loaded batch skips rows).
- dbt snapshots and incremental facts with `delete+insert` are de-duplicated by primary key.
- Replaying both batches produces the same fact counts (verified in benchmark: backfill and recovery runs leave
  fact order counts identical to the pre-replay counts).
- Task retry recovery is verified by the replay run with `simulate_failure=true` where `ingest_raw` first fails
  and succeeds on try number 2.

## Design decisions

- **Why PostgreSQL 17 locally instead of Snowflake:** no cloud account or paid service is used. All star-schema
  and SCD2 SQL is standard PostgreSQL; Snowflake-specific syntax is not claimed.
- **Why Airflow LocalExecutor:** single container demonstration on a GitHub runner; no Celery/Redis dependency.
  Redis is not part of WarehouseFlow.
- **Why dbt snapshot for SCD2:** native dbt `timestamp` strategy maintained by dbt rather than hand-written merge.
- **Why `path:models/marts` selector:** directory-name selectors matched staging/intermediate folders, but the
  path selector for nested marts requires the full project-relative path prefix.
- **Why dbt `threads: 1`:** a CI run hit a PostgreSQL deadlock (`deadlock detected`) between concurrent dbt
  threads replacing staging views (`stg_products` vs `stg_regions`). Setting `threads: 1` in `dbt/profiles.yml`
  serializes model DDL and removes the race; the small warehouse size does not need parallelism.
