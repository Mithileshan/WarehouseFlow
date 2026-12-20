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
PostgreSQL 17.12, dbt-core 1.9.2/dbt-postgres 1.9.1, dbt `threads: 1`, 1 repetition. Evidence measured at code
commit `e56b7cd317c12b1343b822176d1c3d6183786ef5` (CI run 50564836122); `environment.commit` matches that commit.
The committed `benchmarks/results_10000_orders.json` is the final 1-thread artifact. The earlier 2-thread run at
`08351c1` (77.085 s full / 69.025 s incremental) is superseded; it hit a PostgreSQL view-replacement deadlock
on another run and had `environment.commit: unknown`.

| Measurement | Result |
| --- | --- |
| Workload | 10,000 initial orders (10,300 raw order rows), 1,000 incremental orders; raw rows loaded initial 42,442, incremental 4,220 |
| Full initial pipeline | 104.962 s total: raw load 9.532 s, staging/intermediate 4.534 s, snapshot+marts 11.713 s, dbt tests 79.183 s, dbt total 95.430 s |
| Incremental pipeline | 102.808 s total: raw load 0.930 s, staging/intermediate 3.186 s, snapshot+marts 7.237 s, dbt tests 91.455 s, dbt total 101.878 s |
| Incremental inserts | orders 1,000; payments 1,000; order items 2,000 |
| Staging rejects (initial+incremental) | customers 5/206, products 1/101, orders 330/11,330, order items 220/22,220, payments 220/11,220; returns 0/1,571; regions 0/4; stores 0/10 |
| Query latency median (5 iterations) | monthly revenue 3.709 ms (min 3.666, max 4.333); top products 9.948 ms (9.875–11.457); regional sales 5.495 ms (5.230–5.563); cohort retention 22.455 ms (21.599–26.253) |
| Monthly revenue query plan | top node Aggregate; planning 0.255 ms; execution 4.278 ms; 2 actual rows; 309 shared hit blocks; 0 shared read blocks |
| Backfill replay of `bench-001` | raw load 0.006 s (skipped existing batch), dbt 102.289 s (staging 3.370, snapshot+marts 7.440, tests 91.479), total 102.295 s; fact_orders after 11,000 |
| Recovery replay of `bench-002` | raw load 0.002 s, dbt 102.081 s (staging 3.294, snapshot+marts 7.288, tests 91.499), total 102.083 s; fact_orders after 11,000 |
| Idempotent reruns | true |
| Benchmark assertions against reference | all 9 benchmark assertions true (fact orders/items/payments/returns, daily revenue totals, AOV, repeat purchase rate, regional net revenue) |
| Repository reconciliation module | 4 checks: fact order count, order total, payment total and refund total match staging; raw-to-staging drops are reported separately in the reject table, not as a pass/fail gate |

dbt tests dominate each phase (~79–91 s of the ~95–102 s dbt time). The full test suite is intentionally executed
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
- One repetition only; single-thread dbt raises runtime relative to the superseded 2-thread run but removes the
  concurrent view-replacement deadlock. The final artifact is small-sample evidence, not a stable mean.
