"""WarehouseFlow benchmark: reproducible synthetic workloads against real PostgreSQL + dbt.

Runs in an isolated database (warehouse_benchmark) using the Airflow container's dbt and
psycopg2. Measures ingestion, full/incremental transformation, query latency, backfill and
idempotent rerun durations, and verifies results against the independent Python reference.
"""
import argparse
from decimal import Decimal
import json
import os
from pathlib import Path
import platform
import statistics
import subprocess
import sys
import time

import psycopg2
import psycopg2.extras

from src.generators.retail import generate_batch
from src.loaders.load_raw import load_batch
from src.settings import db_config, evidence_dir, project_dir
from tests.acceptance.reference import expected

BENCH_DB = "warehouse_benchmark"


def timed(fn):
    start = time.perf_counter()
    result = fn()
    return result, time.perf_counter() - start


def admin_connection():
    cfg = db_config()
    cfg["dbname"] = "postgres"
    conn = psycopg2.connect(**cfg)
    conn.autocommit = True
    return conn


def reset_benchmark_db():
    conn = admin_connection()
    try:
        with conn.cursor() as cur:
            cur.execute(f"DROP DATABASE IF EXISTS {BENCH_DB} WITH (FORCE)")
            cur.execute(f"CREATE DATABASE {BENCH_DB}")
    finally:
        conn.close()


def run_dbt(command):
    dbt_dir = project_dir() / "dbt"
    started = time.perf_counter()
    result = subprocess.run(
        ["dbt", "--no-use-colors", *command.split(), "--profiles-dir", str(dbt_dir)],
        cwd=str(dbt_dir), capture_output=True, text=True, timeout=900,
    )
    duration = time.perf_counter() - started
    if result.returncode != 0:
        raise RuntimeError(f"dbt {command} failed:\n{result.stdout[-3000:]}\n{result.stderr[-2000:]}")
    return duration


def dbt_phase(timings):
    timings["dbt_staging_intermediate_seconds"] = round(
        run_dbt("run --select staging intermediate"), 3
    )
    timings["dbt_snapshot_and_marts_seconds"] = round(
        run_dbt("build --select snap_customers path:models/marts"), 3
    )
    timings["dbt_tests_seconds"] = round(run_dbt("test"), 3)
    timings["dbt_total_seconds"] = round(
        timings["dbt_staging_intermediate_seconds"]
        + timings["dbt_snapshot_and_marts_seconds"]
        + timings["dbt_tests_seconds"],
        3,
    )


def scalar(conn, sql):
    with conn.cursor() as cur:
        cur.execute(sql)
        return cur.fetchone()[0]


def query_latency(conn, iterations=5):
    queries = {
        "monthly_revenue": "SELECT * FROM marts.mart_monthly_revenue ORDER BY revenue_month",
        "top_products": "SELECT product_id, units_sold, item_revenue_cents FROM marts.mart_product_performance ORDER BY item_revenue_cents DESC LIMIT 10",
        "regional_sales": "SELECT * FROM marts.mart_regional_sales ORDER BY region_id",
        "cohort_retention": "SELECT * FROM marts.mart_customer_retention ORDER BY cohort_month, month_offset",
    }
    results = {}
    for name, sql in queries.items():
        samples = []
        for _ in range(iterations):
            start = time.perf_counter()
            with conn.cursor() as cur:
                cur.execute(sql)
                cur.fetchall()
            samples.append((time.perf_counter() - start) * 1000)
        results[name] = {
            "iterations": iterations,
            "median_ms": round(statistics.median(samples), 3),
            "min_ms": round(min(samples), 3),
            "max_ms": round(max(samples), 3),
        }
    return results


def explain_plan(conn, sql):
    with conn.cursor() as cur:
        cur.execute("EXPLAIN (ANALYZE, BUFFERS, FORMAT JSON) " + sql)
        plan = cur.fetchone()[0]
    entry = plan[0]
    top_plan = entry.get("Plan", {})
    return {
        "query": sql,
        "planning_time_ms": entry.get("Planning Time"),
        "execution_time_ms": entry.get("Execution Time"),
        "top_node_type": top_plan.get("Node Type"),
        "plan_rows": top_plan.get("Plan Rows"),
        "actual_rows": top_plan.get("Actual Rows"),
        "shared_hit_blocks": top_plan.get("Shared Hit Blocks"),
        "shared_read_blocks": top_plan.get("Shared Read Blocks"),
    }


def correctness(conn, want):
    out = {}
    with conn.cursor() as cur:
        cur.execute("SELECT COUNT(*), COALESCE(SUM(order_total_cents),0) FROM marts.fact_orders")
        count, total = cur.fetchone()
        out["fact_orders"] = int(count) == want["facts"]["orders"]["count"] and Decimal(str(total)) == Decimal(str(want["facts"]["orders"]["order_total_cents"]))
        cur.execute("SELECT COUNT(*), COALESCE(SUM(line_total_cents),0) FROM marts.fact_order_items")
        count, total = cur.fetchone()
        out["fact_order_items"] = int(count) == want["facts"]["order_items"]["count"] and Decimal(str(total)) == Decimal(str(want["facts"]["order_items"]["line_total_cents"]))
        cur.execute("SELECT COUNT(*), COALESCE(SUM(amount_cents),0) FROM marts.fact_payments")
        count, total = cur.fetchone()
        out["fact_payments"] = int(count) == want["facts"]["payments"]["count"] and Decimal(str(total)) == Decimal(str(want["facts"]["payments"]["amount_cents"]))
        cur.execute("SELECT COUNT(*), COALESCE(SUM(refund_amount_cents),0) FROM marts.fact_returns")
        count, total = cur.fetchone()
        out["fact_returns"] = int(count) == want["facts"]["returns"]["count"] and Decimal(str(total)) == Decimal(str(want["facts"]["returns"]["refund_amount_cents"]))
        cur.execute("SELECT COALESCE(SUM(gross_revenue_cents),0), COALESCE(SUM(refund_cents),0), COALESCE(SUM(net_revenue_cents),0) FROM marts.mart_daily_revenue")
        gross, refund, net = cur.fetchone()
        expected_gross = sum(v["gross_revenue_cents"] for v in want["marts"]["daily"].values())
        expected_refund = sum(v["refund_cents"] for v in want["marts"]["daily"].values())
        out["daily_revenue_totals"] = (
            Decimal(str(gross)) == Decimal(str(expected_gross))
            and Decimal(str(refund)) == Decimal(str(expected_refund))
            and Decimal(str(net)) == Decimal(str(expected_gross - expected_refund))
        )
        cur.execute("SELECT order_count, average_order_value_cents FROM marts.mart_average_order_value")
        order_count, average = cur.fetchone()
        out["average_order_value"] = int(order_count) == want["marts"]["aov"]["order_count"] and abs(float(average) - want["marts"]["aov"]["average_order_value_cents"]) <= 0.01
        cur.execute("SELECT purchasing_customers, repeat_customers FROM marts.mart_repeat_purchase_rate")
        purchasing, repeat = cur.fetchone()
        out["repeat_purchase_rate"] = int(purchasing) == want["marts"]["repeat"]["purchasing_customers"] and int(repeat) == want["marts"]["repeat"]["repeat_customers"]
        cur.execute("SELECT COALESCE(SUM(net_revenue_cents),0) FROM marts.mart_regional_sales")
        regional_net = cur.fetchone()[0]
        out["regional_net_revenue"] = Decimal(str(regional_net)) == Decimal(str(expected_gross - expected_refund))
    out["all_passed"] = all(out.values())
    return out


def version_info():
    try:
        out = subprocess.run(["dbt", "--version"], capture_output=True, text=True, timeout=20)
        dbt_version = (out.stdout or out.stderr).splitlines()[0]
    except Exception:
        dbt_version = "unknown"
    memory_mb = None
    try:
        for line in Path("/proc/meminfo").read_text().splitlines():
            if line.startswith("MemTotal:"):
                memory_mb = round(int(line.split()[1]) / 1024)
    except Exception:
        pass
    return {
        "commit": os.getenv("SOURCE_COMMIT", "unknown"),
        "execution_environment": "docker-compose airflow container",
        "os": platform.platform(),
        "cpu_count": os.cpu_count(),
        "memory_mb": memory_mb,
        "python": sys.version.split()[0],
        "dbt": dbt_version,
    }


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--orders", type=int, default=10000)
    parser.add_argument("--seed", type=int, default=42)
    args = parser.parse_args()
    bench_root = Path(evidence_dir()) / "benchmark"
    sources_root = bench_root / "sources"
    sources_root.mkdir(parents=True, exist_ok=True)
    reset_benchmark_db()
    os.environ["DB_NAME"] = BENCH_DB
    db = db_config()
    db["dbname"] = BENCH_DB
    conn = psycopg2.connect(**db)
    conn.autocommit = True
    try:
        postgres_version = scalar(conn, "SELECT version()")

        # Full initial load
        manifest_initial = generate_batch(sources_root, "bench-001", "benchmark", args.seed,
                                          orders_count=args.orders)
        full_timings = {}
        stats, full_timings["raw_load_seconds"] = timed(lambda: load_batch(conn, sources_root, "bench-001"))
        dbt_phase(full_timings)
        full_timings["full_pipeline_seconds"] = round(
            full_timings["raw_load_seconds"] + full_timings["dbt_total_seconds"], 3
        )
        raw_rows_initial = sum(scalar(conn, f"SELECT COUNT(*) FROM raw.raw_{e}")
                               for e in manifest_initial["files"])

        # Incremental load: new orders + updated customers
        new_orders = max(1, args.orders // 10)
        manifest_incremental = generate_batch(sources_root, "bench-002", "benchmark_incremental",
                                              args.seed, new_orders=new_orders)
        counts_before = {
            "orders": scalar(conn, "SELECT COUNT(*) FROM marts.fact_orders"),
            "payments": scalar(conn, "SELECT COUNT(*) FROM marts.fact_payments"),
            "items": scalar(conn, "SELECT COUNT(*) FROM marts.fact_order_items"),
        }
        inc_timings = {}
        inc_stats, inc_timings["raw_load_seconds"] = timed(lambda: load_batch(conn, sources_root, "bench-002"))
        dbt_phase(inc_timings)
        inc_timings["incremental_pipeline_seconds"] = round(
            inc_timings["raw_load_seconds"] + inc_timings["dbt_total_seconds"], 3
        )
        counts_after = {
            "orders": scalar(conn, "SELECT COUNT(*) FROM marts.fact_orders"),
            "payments": scalar(conn, "SELECT COUNT(*) FROM marts.fact_payments"),
            "items": scalar(conn, "SELECT COUNT(*) FROM marts.fact_order_items"),
        }

        want = expected(sources_root)
        checks = correctness(conn, want)
        rejected = {}
        for entity in manifest_initial["files"].keys():
            raw_count = scalar(conn, f"SELECT COUNT(*) FROM raw.raw_{entity}")
            staged_count = scalar(conn, f"SELECT COUNT(*) FROM staging.stg_{entity}")
            rejected[entity] = {"raw": raw_count, "staged": staged_count, "rejected": raw_count - staged_count}

        latency = query_latency(conn)
        plan = explain_plan(
            conn,
            "SELECT revenue_month, gross_revenue_cents, refund_cents, net_revenue_cents "
            "FROM marts.mart_monthly_revenue ORDER BY revenue_month",
        )

        # Backfill (replay of the initial batch) and recovery (replay of incremental batch)
        generate_batch(sources_root, "bench-001", "benchmark", args.seed, orders_count=args.orders)
        backfill = {}
        _, backfill["raw_load_seconds"] = timed(lambda: load_batch(conn, sources_root, "bench-001"))
        dbt_phase(backfill)
        backfill["total_seconds"] = round(backfill["raw_load_seconds"] + backfill["dbt_total_seconds"], 3)
        orders_after_backfill = scalar(conn, "SELECT COUNT(*) FROM marts.fact_orders")

        generate_batch(sources_root, "bench-002", "benchmark_incremental", args.seed, new_orders=new_orders)
        recovery = {}
        _, recovery["raw_load_seconds"] = timed(lambda: load_batch(conn, sources_root, "bench-002"))
        dbt_phase(recovery)
        recovery["total_seconds"] = round(recovery["raw_load_seconds"] + recovery["dbt_total_seconds"], 3)
        orders_after_recovery = scalar(conn, "SELECT COUNT(*) FROM marts.fact_orders")
        idempotent = orders_after_backfill == counts_after["orders"] == orders_after_recovery

        dbt_version = version_info()
        dbt_version["postgres"] = postgres_version.split(",")[0]
        result = {
            "project": "WarehouseFlow",
            "synthetic_data": True,
            "dataset_seed": args.seed,
            "workload_size_orders": args.orders,
            "incremental_orders": new_orders,
            "repetitions": 1,
            "environment": dbt_version,
            "source_record_counts": {
                "orders_raw_rows": manifest_initial["row_counts"]["orders"],
                "order_items_raw_rows": manifest_initial["row_counts"]["order_items"],
                "payments_raw_rows": manifest_initial["row_counts"]["payments"],
                "returns_raw_rows": manifest_initial["row_counts"]["returns"],
                "raw_rows_loaded": raw_rows_initial,
            },
            "full_load": full_timings,
            "incremental_load": {
                **inc_timings,
                "orders_inserted": counts_after["orders"] - counts_before["orders"],
                "payments_inserted": counts_after["payments"] - counts_before["payments"],
                "items_inserted": counts_after["items"] - counts_before["items"],
                "raw_rows_loaded": inc_stats["loaded_rows"],
            },
            "rejected_records": rejected,
            "reconciliation": {
                "passed": checks["all_passed"],
                "checks": checks,
                "expected_staged_counts": want["staged_counts"],
                "expected_facts": want["facts"],
            },
            "query_latency": latency,
            "query_plan": plan,
            "backfill_initial_batch": {**backfill, "orders_after": orders_after_backfill},
            "recovery_replay_incremental_batch": {**recovery, "orders_after": orders_after_recovery},
            "idempotent_reruns": idempotent,
            "limitations": [
                "Synthetic data only; not production-scale or real customer data.",
                "Single PostgreSQL container, LocalExecutor Airflow, single run per size; no concurrency repetitions.",
                "Only the 10,000-order workload was measured on this runner; 50,000/100,000 are supported by the generator CLI but were not executed.",
                "No query optimization percentage is claimed; plans and latencies are recorded as measured without before/after index changes.",
                "Backfill/recovery durations measure idempotent replay of already loaded batches; crash recovery during a partially executed dbt run is not measured here.",
            ],
        }
        out = Path(evidence_dir())
        out.mkdir(parents=True, exist_ok=True)
        (out / "benchmark.json").write_text(json.dumps(result, indent=2), encoding="utf-8")
        print(json.dumps({
            "orders": args.orders,
            "full_pipeline_seconds": full_timings["full_pipeline_seconds"],
            "incremental_pipeline_seconds": inc_timings["incremental_pipeline_seconds"],
            "idempotent_reruns": idempotent,
            "correctness": checks["all_passed"],
        }, indent=2))
        if not checks["all_passed"]:
            raise SystemExit("Benchmark correctness failed")
    finally:
        conn.close()


if __name__ == "__main__":
    main()
