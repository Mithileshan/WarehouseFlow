# WarehouseFlow benchmarks

## Method

`benchmarks/run.py --orders 10000 --seed 42` creates a fresh `warehouse_benchmark` database, generates and loads
`bench-001` (10,000 synthetic orders plus duplicates every 50th order and invalid negative orders every 100th
order, 2 items per order, captured payments and weekly returns), runs:
- raw load timing (`load_batch`);
- dbt phases: `dbt run --select staging intermediate`, `dbt build --select snap_customers path:models/marts`,
  `dbt test`;
then generates and loads `bench-002` (1,000 new orders, 5 updated customers, a new customer, an updated product,
duplicates, invalid orders and a late-arriving January order dated before batch load), runs dbt phases again,
measures median query latency over 5 iterations for four mart queries and captures an `EXPLAIN (ANALYZE, BUFFERS)`
plan for monthly revenue. Finally it replays `bench-001` (backfill) and `bench-002` (recovery) and checks that
fact counts do not change (idempotency). All fact and mart totals are compared against the independent Python
reference calculator. Work happens inside the Airflow container against the PostgreSQL 17 service.

## Measured result

Environment: GitHub-hosted Docker Compose runner, Linux x86_64, 4 CPUs, 15,982 MB RAM, Python 3.11.11,
PostgreSQL 17.12, dbt-core 1.9.2/dbt-postgres 1.9.1, 1 repetition. Evidence measured at code commit
`08351c15e10168efd714218bf1bcf74bf86cefa4` (CI run 50563049869); JSON `environment.commit` reads `unknown`
because `SOURCE_COMMIT` was not forwarded into the container during that run (fixed in compose afterwards). A
later commit only set dbt `threads: 1` after a CI deadlock between concurrent staging view replacements; the
latest verified commit/run is in the final portfolio verification report.

| Measurement | Result |
| --- | --- |
| Workload | 10,000 initial orders (10,300 raw order rows), 1,000 incremental orders; raw rows loaded initial 42,442, incremental 4,220 |
| Full initial pipeline | 77.085 s total: raw load 7.507 s, staging/intermediate 4.989 s, snapshot+marts 10.119 s, dbt tests 54.470 s, dbt total 69.578 s |
| Incremental pipeline | 69.025 s total: raw load 0.725 s, staging/intermediate 3.586 s, snapshot+marts 6.369 s, dbt tests 58.345 s, dbt total 68.300 s |
| Incremental inserts | orders 1,000; payments 1,000; order items 2,000 |
| Staging rejects (initial+incremental) | customers 5/206, products 1/101, orders 330/11,330, order items 220/22,220, payments 220/11,220; returns 0/1,571; regions 0/4; stores 0/10 |
| Query latency median (5 iterations) | monthly revenue 4.061 ms (min 4.044, max 4.719); top products 10.421 ms (10.348–11.946); regional sales 5.753 ms (5.684–6.030); cohort retention 22.017 ms (21.856–23.203) |
| Monthly revenue query plan | top node Aggregate; planning 0.262 ms; execution 4.512 ms; 2 actual rows; 309 shared hit blocks; 0 shared read blocks |
| Backfill replay of `bench-001` | raw load 0.008 s (skipped existing batch), dbt 68.346 s (staging 3.566, snapshot+marts 6.298, tests 58.482), total 68.354 s; fact_orders after 11,000 |
| Recovery replay of `bench-002` | raw load 0.002 s, dbt 68.264 s (staging 3.667, snapshot+marts 6.314, tests 58.283), total 68.266 s; fact_orders after 11,000 |
| Idempotent reruns | true |
| Reconciliation against reference | all 9 checks true (fact orders/items/payments/returns, daily revenue totals, AOV, repeat purchase rate, regional net revenue) |

dbt tests dominate each phase (~54–58 s of the ~68–69 s dbt time). The full test suite is intentionally executed
after every transform in the benchmark.

## Limitations

- Synthetic single-warehouse workload; not production volume or real customer data.
- Single PostgreSQL container, LocalExecutor Airflow, one repetition; no concurrency or variance studies.
- Only the 10,000-order workload was measured; the generator supports larger counts but 50,000/100,000 were not
  executed.
- No query-optimization percentage claimed; plans and latencies are recorded as measured without before/after
  index changes.
- Backfill/recovery timing measures idempotent replay of already-loaded batches; a crash in the middle of a dbt
  run is not simulated.
- `environment.commit` reads unknown for the verified run (fixed in compose for future runs).
