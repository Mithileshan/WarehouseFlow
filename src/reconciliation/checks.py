"""Post-load/transform reconciliation between raw, staging and warehouse facts."""
import json
from pathlib import Path

from src.settings import db_config, evidence_dir


def _connect():
    import psycopg2

    return psycopg2.connect(**db_config())


QUERIES = {
    "raw_orders": "SELECT COUNT(*) FROM raw.raw_orders",
    "staging_orders": "SELECT COUNT(*) FROM staging.stg_orders",
    "fact_orders": "SELECT COUNT(*) FROM marts.fact_orders",
    "staging_order_total": "SELECT COALESCE(SUM(order_total_cents), 0)::text FROM staging.stg_orders",
    "fact_order_total": "SELECT COALESCE(SUM(order_total_cents), 0)::text FROM marts.fact_orders",
    "staging_payment_total": "SELECT COALESCE(SUM(amount_cents), 0)::text FROM staging.stg_payments",
    "fact_payment_total": "SELECT COALESCE(SUM(amount_cents), 0)::text FROM marts.fact_payments",
    "staging_refund_total": "SELECT COALESCE(SUM(refund_amount_cents), 0)::text FROM staging.stg_returns",
    "fact_refund_total": "SELECT COALESCE(SUM(refund_amount_cents), 0)::text FROM marts.fact_returns",
    "net_revenue_cents": "SELECT COALESCE(SUM(net_revenue_cents), 0)::text FROM marts.mart_monthly_revenue",
}


def reconcile(batch_id):
    conn = _connect()
    try:
        values = {}
        with conn.cursor() as cur:
            for name, sql in QUERIES.items():
                cur.execute(sql)
                values[name] = cur.fetchone()[0]
    finally:
        conn.close()
    checks = {
        "fact_orders_match_staging": values["fact_orders"] == values["staging_orders"],
        "order_totals_match_staging": str(values["fact_order_total"]) == str(values["staging_order_total"]),
        "payment_totals_match_staging": str(values["fact_payment_total"]) == str(values["staging_payment_total"]),
        "refund_totals_match_staging": str(values["fact_refund_total"]) == str(values["staging_refund_total"]),
    }
    report = {"batch_id": batch_id, "values": {k: str(v) for k, v in values.items()}, "checks": checks,
              "passed": all(checks.values())}
    out = Path(evidence_dir())
    out.mkdir(parents=True, exist_ok=True)
    (out / "reconciliation.json").write_text(json.dumps(report, indent=2), encoding="utf-8")
    if not report["passed"]:
        raise RuntimeError(f"Reconciliation failed: {checks}")
    return report
