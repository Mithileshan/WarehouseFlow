"""WarehouseFlow acceptance verification against the live PostgreSQL warehouse.

Compares all facts, SCD Type 2 history and analytical marts with an independent Python
recalculation from the synthetic source files. Also verifies retry/recovery evidence
recorded by the Airflow API driver.
"""
from datetime import date, datetime, timezone
from decimal import Decimal
import json
from pathlib import Path
import sys

import psycopg2
import psycopg2.extras

from src.settings import db_config, evidence_dir, sources_dir
from tests.acceptance.reference import expected


def connect():
    return psycopg2.connect(cursor_factory=psycopg2.extras.RealDictCursor, **db_config())


def norm_ts(value):
    if isinstance(value, str):
        return value.replace("+00:00", "Z")
    if isinstance(value, datetime):
        if value.tzinfo is None:
            value = value.replace(tzinfo=timezone.utc)
        return value.astimezone(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")
    return value


def money_equal(db_value, expected_value):
    return Decimal(str(db_value)) == Decimal(str(expected_value))


def rate_equal(db_value, expected_value, tolerance=1e-6):
    return abs(float(db_value) - float(expected_value)) <= tolerance


def main():
    want = expected(sources_dir())
    checks = {}
    details = {}
    conn = connect()
    try:
        with conn.cursor() as cur:
            # Raw and staging counts
            raw_actual = {}
            for entity in ["regions", "stores", "customers", "products", "orders", "order_items", "payments", "returns"]:
                cur.execute(f"SELECT COUNT(*) AS count FROM raw.raw_{entity}")
                raw_actual[entity] = cur.fetchone()["count"]
            staged_actual = {}
            for entity in ["regions", "stores", "customers", "products", "orders", "order_items", "payments", "returns"]:
                cur.execute(f"SELECT COUNT(*) AS count FROM staging.stg_{entity}")
                staged_actual[entity] = cur.fetchone()["count"]
            checks["raw_counts_match_sources"] = all(
                raw_actual[k] == want["raw_counts"].get(k) for k in raw_actual
            )
            checks["staging_dedup_and_validation_counts_match_reference"] = staged_actual == want["staged_counts"]
            details["raw_counts"] = {"actual": raw_actual, "expected": want["raw_counts"]}
            details["staged_counts"] = {"actual": staged_actual, "expected": want["staged_counts"]}

            # Facts
            cur.execute("SELECT COUNT(*) AS count, COALESCE(SUM(order_total_cents), 0) AS total FROM marts.fact_orders")
            row = cur.fetchone()
            checks["fact_orders_count_and_total"] = (
                row["count"] == want["facts"]["orders"]["count"]
                and money_equal(row["total"], want["facts"]["orders"]["order_total_cents"])
            )
            cur.execute("SELECT COUNT(*) AS count, COALESCE(SUM(line_total_cents), 0) AS total FROM marts.fact_order_items")
            row = cur.fetchone()
            checks["fact_order_items_count_and_total"] = (
                row["count"] == want["facts"]["order_items"]["count"]
                and money_equal(row["total"], want["facts"]["order_items"]["line_total_cents"])
            )
            cur.execute("SELECT COUNT(*) AS count, COALESCE(SUM(amount_cents), 0) AS total FROM marts.fact_payments")
            row = cur.fetchone()
            checks["fact_payments_count_and_total"] = (
                row["count"] == want["facts"]["payments"]["count"]
                and money_equal(row["total"], want["facts"]["payments"]["amount_cents"])
            )
            cur.execute("SELECT COUNT(*) AS count, COALESCE(SUM(refund_amount_cents), 0) AS total FROM marts.fact_returns")
            row = cur.fetchone()
            checks["fact_returns_count_and_total"] = (
                row["count"] == want["facts"]["returns"]["count"]
                and money_equal(row["total"], want["facts"]["returns"]["refund_amount_cents"])
            )

            # SCD Type 2 dimension and historical fact relationships
            cur.execute(
                "SELECT customer_id, valid_from, valid_to, is_current, segment, region_id "
                "FROM marts.dim_customer ORDER BY customer_id, valid_from"
            )
            dim_rows = cur.fetchall()
            dim_map = {}
            for row in dim_rows:
                dim_map.setdefault(row["customer_id"], []).append(row)
            current_count = sum(1 for row in dim_rows if row["is_current"])
            expected_details = want["snapshot"]["version_details"]
            scd2_match = len(dim_rows) == want["snapshot"]["total_versions"] and current_count == want["snapshot"]["current_customers"]
            details["scd2_mismatches"] = {}
            for customer_id, expected_versions in expected_details.items():
                actual_versions = dim_map.get(customer_id, [])
                actual_simplified = [
                    {"valid_from": norm_ts(r["valid_from"]), "segment": r["segment"], "region_id": r["region_id"]}
                    for r in actual_versions
                ]
                if actual_simplified != expected_versions:
                    scd2_match = False
                    details["scd2_mismatches"][customer_id] = {
                        "actual": actual_simplified, "expected": expected_versions
                    }
                windows_valid = all(
                    norm_ts(row["valid_to"]) == (
                        norm_ts(actual_versions[index + 1]["valid_from"])
                        if index + 1 < len(actual_versions) else "9999-12-31T00:00:00Z"
                    )
                    and row["is_current"] == (index == len(actual_versions) - 1)
                    for index, row in enumerate(actual_versions)
                )
                if not windows_valid:
                    scd2_match = False
                    details["scd2_mismatches"][f"{customer_id}_windows"] = "invalid valid_to/is_current chain"
            checks["scd2_customer_history_matches_reference"] = scd2_match

            cur.execute(
                """
                SELECT dc.customer_id, dc.valid_from, COUNT(*) AS orders
                FROM marts.fact_orders fo
                JOIN marts.dim_customer dc ON dc.customer_sk = fo.customer_sk
                GROUP BY 1, 2
                """
            )
            actual_versions = {
                f"{row['customer_id']}|{norm_ts(row['valid_from'])}": row["orders"] for row in cur.fetchall()
            }
            checks["facts_reference_correct_scd2_customer_version"] = (
                actual_versions == want["order_versions"]
            )
            details["order_versions"] = {"actual": actual_versions, "expected": want["order_versions"]}

            # Daily and monthly revenue marts
            cur.execute("SELECT revenue_date, gross_revenue_cents, refund_cents, net_revenue_cents FROM marts.mart_daily_revenue")
            actual_daily = {}
            for row in cur.fetchall():
                day = row["revenue_date"].isoformat() if isinstance(row["revenue_date"], date) else str(row["revenue_date"])
                actual_daily[day] = {
                    "gross_revenue_cents": int(row["gross_revenue_cents"]),
                    "refund_cents": int(row["refund_cents"]),
                    "net_revenue_cents": int(row["net_revenue_cents"]),
                }
            checks["mart_daily_revenue_matches_reference"] = actual_daily == want["marts"]["daily"]
            cur.execute("SELECT revenue_month, gross_revenue_cents, refund_cents, net_revenue_cents FROM marts.mart_monthly_revenue")
            actual_monthly = {
                row["revenue_month"]: {
                    "gross_revenue_cents": int(row["gross_revenue_cents"]),
                    "refund_cents": int(row["refund_cents"]),
                    "net_revenue_cents": int(row["net_revenue_cents"]),
                }
                for row in cur.fetchall()
            }
            checks["mart_monthly_revenue_matches_reference"] = actual_monthly == want["marts"]["monthly"]

            # AOV and repeat purchase rate
            cur.execute("SELECT order_count, total_order_value_cents, average_order_value_cents FROM marts.mart_average_order_value")
            row = cur.fetchone()
            checks["mart_average_order_value_matches_reference"] = (
                int(row["order_count"]) == want["marts"]["aov"]["order_count"]
                and money_equal(row["total_order_value_cents"], want["marts"]["aov"]["total_order_value_cents"])
                and rate_equal(row["average_order_value_cents"], want["marts"]["aov"]["average_order_value_cents"], 0.01)
            )
            cur.execute("SELECT purchasing_customers, repeat_customers, repeat_purchase_rate FROM marts.mart_repeat_purchase_rate")
            row = cur.fetchone()
            checks["mart_repeat_purchase_rate_matches_reference"] = (
                int(row["purchasing_customers"]) == want["marts"]["repeat"]["purchasing_customers"]
                and int(row["repeat_customers"]) == want["marts"]["repeat"]["repeat_customers"]
                and rate_equal(row["repeat_purchase_rate"], want["marts"]["repeat"]["repeat_purchase_rate"])
            )

            # Product performance
            cur.execute("SELECT product_id, units_sold, item_revenue_cents, order_count FROM marts.mart_product_performance")
            actual_products = {
                row["product_id"]: {
                    "units_sold": int(row["units_sold"]),
                    "item_revenue_cents": int(row["item_revenue_cents"]),
                    "order_count": int(row["order_count"]),
                }
                for row in cur.fetchall()
            }
            checks["mart_product_performance_matches_reference"] = actual_products == want["marts"]["products"]

            # Regional sales
            cur.execute("SELECT region_id, orders, order_value_cents, gross_revenue_cents, refund_cents, net_revenue_cents FROM marts.mart_regional_sales")
            actual_regional = {
                row["region_id"]: {
                    "orders": int(row["orders"]),
                    "order_value_cents": int(row["order_value_cents"]),
                    "gross_revenue_cents": int(row["gross_revenue_cents"]),
                    "refund_cents": int(row["refund_cents"]),
                    "net_revenue_cents": int(row["net_revenue_cents"]),
                }
                for row in cur.fetchall()
            }
            checks["mart_regional_sales_matches_reference"] = actual_regional == want["marts"]["regional"]

            # Cohorts and retention
            cur.execute("SELECT cohort_month, cohort_size, repeat_customers, total_orders, total_order_value_cents, avg_order_value_cents FROM marts.mart_customer_cohorts")
            actual_cohorts = {}
            cohorts_ok = True
            for row in cur.fetchall():
                expected_cohort = want["marts"]["cohorts"].get(row["cohort_month"])
                if expected_cohort is None:
                    cohorts_ok = False
                    continue
                actual_cohorts[row["cohort_month"]] = dict(row)
                if not (
                    int(row["cohort_size"]) == expected_cohort["cohort_size"]
                    and int(row["repeat_customers"]) == expected_cohort["repeat_customers"]
                    and int(row["total_orders"]) == expected_cohort["total_orders"]
                    and money_equal(row["total_order_value_cents"], expected_cohort["total_order_value_cents"])
                    and rate_equal(row["avg_order_value_cents"], expected_cohort["avg_order_value_cents"], 0.01)
                ):
                    cohorts_ok = False
            checks["mart_customer_cohorts_matches_reference"] = cohorts_ok and set(actual_cohorts) == set(want["marts"]["cohorts"])

            cur.execute("SELECT cohort_month, month_offset, active_customers, cohort_size, retention_rate FROM marts.mart_customer_retention")
            actual_retention = {}
            retention_ok = True
            for row in cur.fetchall():
                key = f"{row['cohort_month']}|{row['month_offset']}"
                expected_retention = want["marts"]["retention"].get(key)
                if expected_retention is None:
                    retention_ok = False
                    continue
                actual_retention[key] = dict(row)
                if not (
                    int(row["active_customers"]) == expected_retention["active_customers"]
                    and int(row["cohort_size"]) == expected_retention["cohort_size"]
                    and rate_equal(row["retention_rate"], expected_retention["retention_rate"])
                ):
                    retention_ok = False
            checks["mart_customer_retention_matches_reference"] = retention_ok and set(actual_retention) == set(want["marts"]["retention"])
    finally:
        conn.close()

    # Airflow execution evidence: retry recovery and successful replay runs.
    runs_path = Path(evidence_dir()) / "airflow_runs.json"
    runs = json.loads(runs_path.read_text(encoding="utf-8")) if runs_path.exists() else []
    retry_runs = [run for run in runs if run.get("conf", {}).get("simulate_failure")]
    retry_ok = False
    if retry_runs:
        run = retry_runs[-1]
        ingest = [task for task in run.get("tasks", []) if task.get("task_id") == "ingest_raw"]
        retry_ok = (
            run.get("state") == "success"
            and bool(ingest)
            and ingest[0].get("state") == "success"
            and int(ingest[0].get("try_number") or 0) >= 2
        )
    checks["airflow_retry_recovery_verified"] = retry_ok
    checks["all_airflow_runs_successful"] = bool(runs) and all(run.get("state") == "success" for run in runs)
    details["airflow_runs"] = [
        {"label": run.get("label"), "dag_run_id": run.get("dag_run_id"), "state": run.get("state"),
         "duration_seconds": run.get("duration_seconds"),
         "ingest_try_number": next((t.get("try_number") for t in run.get("tasks", []) if t["task_id"] == "ingest_raw"), None)}
        for run in runs
    ]

    failed = [name for name, ok in checks.items() if not ok]
    report = {
        "passed": not failed,
        "failed_checks": failed,
        "checks": checks,
        "details": details,
        "expected_summary": {
            "staged_counts": want["staged_counts"],
            "facts": want["facts"],
            "snapshot": {"total_versions": want["snapshot"]["total_versions"],
                         "current_customers": want["snapshot"]["current_customers"]},
            "monthly_revenue": want["marts"]["monthly"],
        },
    }
    out = Path(evidence_dir())
    out.mkdir(parents=True, exist_ok=True)
    (out / "acceptance.json").write_text(json.dumps(report, indent=2, default=str), encoding="utf-8")
    print(json.dumps({"passed": report["passed"], "failed": failed, "checks": len(checks)}, indent=2))
    if failed:
        raise SystemExit(f"Acceptance failed: {failed}")


if __name__ == "__main__":
    main()
