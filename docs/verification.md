# WarehouseFlow verification

## Verification environment

GitHub Actions `ubuntu-latest` (4 CPUs, 15,982 MB RAM reported inside container) with Docker Compose:
`postgres:17-alpine`, custom Airflow image (`apache/airflow:2.10.5-python3.11` plus dbt-core 1.9.2,
dbt-postgres 1.9.1, psycopg2-binary 2.9.10, pytest 8.3.4, requests 2.32.3) and Streamlit dashboard image.
Local Docker is unavailable on the Windows development machine; all stack verification runs in GitHub-hosted CI.
Acceptance/benchmark/screenshot evidence was collected at code commit
`08351c15e10168efd714218bf1bcf74bf86cefa4`, CI run 50563049869 success. A later commit set dbt `threads: 1`
after one CI run hit a PostgreSQL deadlock between concurrent staging `CREATE OR REPLACE VIEW` statements; the
final verified commit and run are recorded in `PORTFOLIO_NINE_PROJECT_FINAL_VERIFICATION.md`.

## CI workflow (`.github/workflows/ci.yml`)

1. Build Airflow/dbt and dashboard images; start PostgreSQL, Airflow init, webserver, scheduler, dashboard.
2. Unit tests inside Airflow image: `python -m pytest tests/unit -q` — 3 passed.
3. Airflow DAG initial load `initial-001` profile initial seed 42.
4. Airflow DAG incremental load `incremental-002` profile incremental seed 43.
5. Airflow DAG replay with `--simulate-failure` and `initial-001` profile initial seed 42.
6. Acceptance: `python -m tests.acceptance.acceptance` — 18 checks.
7. Benchmark: `python -m benchmarks.run --orders 10000 --seed 42` in isolated `warehouse_benchmark` database.
8. Host Python 3.12 with Playwright 1.49.0 captures Airflow DAG grid and Streamlit dashboard screenshots.
9. Upload `warehouseflow-evidence` artifact; on failure print `docker compose ps` and logs.

## Results at `08351c1` (CI run 50563049869)

- Unit: 3 passed (locally also 3 passed).
- Airflow runs (`docs/evidence/airflow_runs.json`):
  - `initial`: success, 40.8 s, all 7 tasks try 1.
  - `incremental`: success, 25.06 s, all 7 tasks try 1.
  - `replay_retry`: success, 31.16 s, `ingest_raw` try_number 2 (simulated transient failure recovered by
    Airflow retry), all other tasks try 1.
- Acceptance (`docs/evidence/acceptance.json`): 18/18 passed, `failed_checks: []`:
  raw counts match sources; staging dedup/validation counts match independent reference (regions 4, stores 5,
  customers 31, products 13, orders 61, order_items 122, payments 61, returns 10); fact orders 61 / 267,700
  cents; fact order items 122 / 267,700; fact payments 61 / 267,700; fact returns 10 / 23,200; SCD2 history
  matches reference (33 versions, 31 current) including valid_to/is_current chains; facts reference the correct
  SCD2 customer version; all eight marts match reference (daily and monthly revenue, AOV, repeat purchase rate,
  product performance, regional sales, cohorts, retention); Airflow retry recovery verified; all Airflow runs
  successful.
- Reconciliation (`docs/evidence/reconciliation.json`): passed for `initial-001`; raw_orders 66, staging_orders
  61, fact_orders 61, staging/fact order total 267,700, payment total 267,700, refund total 23,200,
  net_revenue_cents 244,500; all four reconciliation checks plus `passed`.
- dbt tests: the selected snapshot+marts build contains 87 tests and the full `dbt test` suite has 107 tests
  (observed in an earlier CI failure log before selector fixes). In the verified run, the `dbt_tests` task
  succeeded on all three manual Airflow runs, so the full test suite passed each time.
- Benchmark (`docs/evidence/benchmark.json`): see [benchmarks.md](benchmarks.md). Reconciliation all_passed true;
  idempotent reruns true; backfill and recovery left fact_orders at 11,000.
- Screenshots captured: `docs/screenshots/airflow_dag_runs.png`, `warehouse_dashboard.png`.

## Known verification limits

- Local Docker/Windows execution unavailable; all stack checks are CI Linux results.
- `SOURCE_COMMIT` in the benchmark environment reads `unknown` for this run (env not forwarded into the
  container); fixed in compose afterwards and will be recorded in future runs.
- Screenshots are visual evidence only; assertions in acceptance/benchmark are the functional verification.
- Airflow scheduler also runs daily scheduled executions independently of the three manual CI runs.
