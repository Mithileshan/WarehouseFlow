# WarehouseFlow operations

## Setup (Docker Compose)

```bash
docker compose build
docker compose up -d
# Airflow UI/API http://127.0.0.1:18080 (admin / warehouse-admin-2026)
# Dashboard http://127.0.0.1:18502
```

Services: `db` (PostgreSQL 17, host port 15433), `airflow-init` (migrates metadata, creates admin user,
unpauses DAG), `airflow-webserver` (18080), `airflow-scheduler`, `dashboard` (18502).
`AIRFLOW__API__AUTH_BACKENDS=airflow.api.auth.backend.basic_auth,airflow.api.auth.backend.session` enables
basic-auth REST access for host scripts.

## Running the pipeline

```bash
# initial load
python scripts/run_airflow.py --batch-id initial-001 --profile initial --seed 42 --label initial
# incremental load (updates, late order, faults)
python scripts/run_airflow.py --batch-id incremental-002 --profile incremental --seed 43 --label incremental
# idempotent replay with simulated ingest failure and retry
python scripts/run_airflow.py --batch-id initial-001 --profile initial --seed 42 --label replay_retry --simulate-failure
```

`scripts/run_airflow.py` waits for the DAG to be unpaused via `GET /api/v1/dags/warehouseflow_pipeline`, posts a
manual run with conf, polls every 3 s up to 900 s, writes `evidence/airflow_runs.json`, and on failure writes the
failed task log (`evidence/failed_task_<task_id>.log`) plus filtered FAIL/ERROR lines and the last 80 lines.

Manual CLI generation and load (inside the Airflow container):

```bash
python -m src.generators.retail --sources-root /opt/airflow/project/evidence/lake/sources \
  --batch-id initial-001 --profile initial --seed 42
```

## Verification commands (CI)

```bash
docker compose run --rm airflow-scheduler python -m pytest tests/unit -q
docker compose exec -T airflow-scheduler python -m tests.acceptance.acceptance
docker compose exec -T airflow-scheduler python -m benchmarks.run --orders 10000 --seed 42
python scripts/screenshot.py   # host, playwright==1.49.0
```

## Daily operations and troubleshooting

| Symptom | Check | Response |
| --- | --- | --- |
| `dbt_tests` failure in Airflow | task log in Airflow UI or `evidence/failed_task_dbt_tests.log` | compare staging/fact counts; typical cause is unmatched row due to SCD2 window or invalid data; fix generator/data or model, rerun batch |
| `dbt_snapshot_and_marts` success but missing marts | dbt selection in DAG/benchmark | selector must be `path:models/marts` (not `path:marts`), otherwise 0 marts are built and tests fail with relation does not exist |
| Airflow REST returns 401 | `AIRFLOW__API__AUTH_BACKENDS` and admin password ≥ 8 chars | set basic auth backend in compose and `AIRFLOW_ADMIN_PASSWORD` |
| Benchmark `assert_fact_orders_match_staging` fails | benchmark incremental customer window vs late order | new customer c201 must be valid before the Jan 20 late order (updated_at BASE); ensure no conflicting duplicate order rows in batch |
| Raw replay duplicates | `load_batch` batch existence check | replay skips existing `batch_id`; verify `raw_load_stats` |
| dbt incremental rerun stale | watermark `ingested_at` | rows loaded in a new transaction have newer ingested_at; replay of same batch does not reload raw rows, so rerun uses existing data |
| dbt `deadlock detected` on staging views | concurrent `CREATE OR REPLACE VIEW` threads | keep `threads: 1` in `dbt/profiles.yml`; retrying the dbt phase also recovers |

## Backfill and recovery

- Replaying an already loaded batch skips raw loading; dbt rebuilds staging, snapshot and incremental facts via
  delete+insert keyed on primary keys, so final counts remain stable (verified by benchmark backfill/recovery
  runs).
- To recover from a failed Airflow task: inspect the failed task log, fix cause, then clear/retry the task in
  Airflow or trigger a new run with the same `batch_id` conf.
- Database state is in the named Compose volumes; Airflow metadata in `warehouse_airflow` is separate from
  warehouse data so Airflow resets do not drop marts.
- Redis is not used.

## Evidence artifacts

CI uploads `evidence/`: `acceptance.json`, `benchmark.json`, `airflow_runs.json`, `reconciliation.json`,
`simulated_failure.marker`, `screenshots/`, and the generated lake source batches.
