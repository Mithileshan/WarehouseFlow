"""Independent reference calculator for WarehouseFlow acceptance and benchmarks.

Reads the synthetic source files (CSV/JSON produced by the generator) directly and
recomputes expected staged rows, SCD Type 2 history, facts and analytical marts in
Python. It does not import dbt SQL or pipeline transformation code.
"""
from collections import defaultdict
from datetime import datetime, timezone
from decimal import Decimal, ROUND_HALF_UP
import csv
import json
from pathlib import Path
import re

ENTITIES = {
    "regions": ["region_id", "region_name"],
    "stores": ["store_id", "store_name", "region_id"],
    "customers": ["customer_id", "name", "email", "region_id", "segment", "updated_at"],
    "products": ["product_id", "name", "category", "unit_price_cents", "updated_at"],
    "orders": ["order_id", "customer_id", "store_id", "order_date", "status", "order_total_cents", "updated_at"],
    "order_items": ["order_item_id", "order_id", "product_id", "quantity", "unit_price_cents"],
    "payments": ["payment_id", "order_id", "payment_date", "amount_cents", "method", "status"],
    "returns": ["return_id", "order_id", "product_id", "return_date", "refund_amount_cents"],
}
JSON_ENTITIES = {"products", "order_items"}
DATE_RE = re.compile(r"^\d{4}-\d{2}-\d{2}T\d{2}:\d{2}:\d{2}")
DIGITS_RE = re.compile(r"^\d+$")


def blank(value):
    return value is None or (isinstance(value, str) and not value.strip())


def parse_ts(value):
    if not isinstance(value, str) or not DATE_RE.match(value):
        return None
    try:
        return datetime.fromisoformat(value.replace("Z", "+00:00")).astimezone(timezone.utc)
    except ValueError:
        return None


def iso(dt):
    return dt.astimezone(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")


def money(value):
    return int(Decimal(value).quantize(Decimal("1")))


def round_half_up(numerator, denominator, places):
    if not denominator:
        return 0.0
    value = Decimal(numerator) / Decimal(denominator)
    quant = Decimal("1").scaleb(-places)
    return float(value.quantize(quant, rounding=ROUND_HALF_UP))


def read_rows(sources_root):
    root = Path(sources_root)
    rows = defaultdict(list)
    sequence = 0
    if not root.exists():
        return rows
    batches = sorted(
        p for p in root.iterdir()
        if p.is_dir() and p.name.startswith("batch_id=") and (p / "manifest.json").exists()
    )
    for batch in batches:
        manifest = json.loads((batch / "manifest.json").read_text(encoding="utf-8"))
        for entity, filename in manifest.get("files", {}).items():
            if entity not in ENTITIES:
                continue
            path = batch / filename
            if entity in JSON_ENTITIES:
                data = json.loads(path.read_text(encoding="utf-8"))
            else:
                with path.open(newline="", encoding="utf-8") as handle:
                    data = list(csv.DictReader(handle))
            for index, row in enumerate(data):
                sequence += 1
                rows[entity].append((sequence, index, {col: row.get(col) for col in ENTITIES[entity]}))
    return rows


def latest(candidates, key_fields, order_fields):
    """Deduplicate rows by key_fields keeping the max according to order_fields."""
    best = {}
    for item in candidates:
        key = tuple(item[key] for key in key_fields)
        current = best.get(key)
        if current is None or tuple(item[field] for field in order_fields) > tuple(
            current[field] for field in order_fields
        ):
            best[key] = item
    return list(best.values())


def expected(sources_root):
    raw = read_rows(sources_root)
    raw_counts = {entity: len(rows) for entity, rows in raw.items()}

    def with_seq(entity):
        result = []
        for sequence, index, row in raw[entity]:
            result.append({**row, "_seq": sequence, "_idx": index})
        return result

    # regions
    regions = []
    for row in with_seq("regions"):
        if blank(row["region_id"]) or blank(row["region_name"]):
            continue
        regions.append({"region_id": row["region_id"].strip(), "region_name": row["region_name"].strip(),
                        "_seq": row["_seq"], "_idx": row["_idx"]})
    regions = latest(regions, ["region_id"], ["_seq", "_idx"])
    region_ids = {r["region_id"] for r in regions}

    # stores
    stores = []
    for row in with_seq("stores"):
        if blank(row["store_id"]) or blank(row["store_name"]) or blank(row["region_id"]):
            continue
        region_id = row["region_id"].strip()
        if region_id not in region_ids:
            continue
        stores.append({"store_id": row["store_id"].strip(), "store_name": row["store_name"].strip(),
                       "region_id": region_id, "_seq": row["_seq"], "_idx": row["_idx"]})
    stores = latest(stores, ["store_id"], ["_seq", "_idx"])
    store_region = {s["store_id"]: s["region_id"] for s in stores}

    # customer versions from valid rows (snapshot history)
    valid_customers = []
    for row in with_seq("customers"):
        if any(blank(row[f]) for f in ["customer_id", "name", "email", "region_id", "segment", "updated_at"]):
            continue
        updated = parse_ts(row["updated_at"])
        if updated is None or row["region_id"].strip() not in region_ids:
            continue
        valid_customers.append({
            "customer_id": row["customer_id"].strip(), "name": row["name"].strip(),
            "email": row["email"].strip().lower(), "region_id": row["region_id"].strip(),
            "segment": row["segment"].strip(), "updated_at": updated,
            "_seq": row["_seq"], "_idx": row["_idx"],
        })
    customers = latest(valid_customers, ["customer_id"], ["updated_at", "_seq", "_idx"])
    customer_ids = {c["customer_id"] for c in customers}
    versions_by_customer = defaultdict(list)
    for row in valid_customers:
        versions_by_customer[row["customer_id"]].append(row)
    customer_versions = {}
    for customer_id, rows in versions_by_customer.items():
        by_updated = {}
        for row in rows:
            by_updated[row["updated_at"]] = max(
                by_updated.get(row["updated_at"], row), row, key=lambda r: (r["_seq"], r["_idx"])
            )
        ordered = [by_updated[key] for key in sorted(by_updated)]
        customer_versions[customer_id] = ordered

    # products
    products = []
    for row in with_seq("products"):
        if any(blank(row[f]) for f in ["product_id", "name", "category", "unit_price_cents", "updated_at"]):
            continue
        updated = parse_ts(row["updated_at"])
        if updated is None or not DIGITS_RE.match(str(row["unit_price_cents"]).strip()):
            continue
        products.append({"product_id": row["product_id"].strip(), "name": row["name"].strip(),
                         "category": row["category"].strip(),
                         "unit_price_cents": int(str(row["unit_price_cents"]).strip()),
                         "updated_at": updated, "_seq": row["_seq"], "_idx": row["_idx"]})
    products = latest(products, ["product_id"], ["updated_at", "_seq", "_idx"])
    product_ids = {p["product_id"] for p in products}

    # orders
    orders = []
    for row in with_seq("orders"):
        if any(blank(row[f]) for f in ["order_id", "customer_id", "store_id", "order_date", "status", "order_total_cents", "updated_at"]):
            continue
        order_date = parse_ts(row["order_date"])
        updated = parse_ts(row["updated_at"])
        if order_date is None or updated is None or not DIGITS_RE.match(row["order_total_cents"].strip()):
            continue
        customer_id = row["customer_id"].strip()
        store_id = row["store_id"].strip()
        if customer_id not in customer_ids or store_id not in store_region:
            continue
        orders.append({"order_id": row["order_id"].strip(), "customer_id": customer_id,
                       "store_id": store_id, "order_date": order_date, "status": row["status"].strip(),
                       "order_total_cents": int(row["order_total_cents"]), "updated_at": updated,
                       "_seq": row["_seq"], "_idx": row["_idx"]})
    orders = latest(orders, ["order_id"], ["updated_at", "_seq", "_idx"])
    order_map = {o["order_id"]: o for o in orders}

    # order items
    items = []
    for row in with_seq("order_items"):
        if any(blank(row[f]) for f in ["order_item_id", "order_id", "product_id", "quantity", "unit_price_cents"]):
            continue
        if not DIGITS_RE.match(str(row["quantity"]).strip()) or not DIGITS_RE.match(str(row["unit_price_cents"]).strip()):
            continue
        quantity = int(row["quantity"])
        if quantity <= 0:
            continue
        order_id = row["order_id"].strip()
        product_id = row["product_id"].strip()
        if order_id not in order_map or product_id not in product_ids:
            continue
        items.append({"order_item_id": row["order_item_id"].strip(), "order_id": order_id,
                      "product_id": product_id, "quantity": quantity,
                      "unit_price_cents": int(str(row["unit_price_cents"]).strip()),
                      "_seq": row["_seq"], "_idx": row["_idx"]})
    items = latest(items, ["order_item_id"], ["_seq", "_idx"])

    # payments
    payments = []
    for row in with_seq("payments"):
        if any(blank(row[f]) for f in ["payment_id", "order_id", "payment_date", "amount_cents", "method", "status"]):
            continue
        payment_date = parse_ts(row["payment_date"])
        if payment_date is None or not DIGITS_RE.match(row["amount_cents"].strip()):
            continue
        amount = int(row["amount_cents"])
        if amount <= 0 or row["order_id"].strip() not in order_map:
            continue
        payments.append({"payment_id": row["payment_id"].strip(), "order_id": row["order_id"].strip(),
                         "payment_date": payment_date, "amount_cents": amount,
                         "method": row["method"].strip(), "status": row["status"].strip(),
                         "_seq": row["_seq"], "_idx": row["_idx"]})
    payments = latest(payments, ["payment_id"], ["_seq", "_idx"])

    # returns
    returns = []
    for row in with_seq("returns"):
        if any(blank(row[f]) for f in ["return_id", "order_id", "product_id", "return_date", "refund_amount_cents"]):
            continue
        return_date = parse_ts(row["return_date"])
        if return_date is None or not DIGITS_RE.match(row["refund_amount_cents"].strip()):
            continue
        refund = int(row["refund_amount_cents"])
        if refund <= 0 or row["order_id"].strip() not in order_map or row["product_id"].strip() not in product_ids:
            continue
        returns.append({"return_id": row["return_id"].strip(), "order_id": row["order_id"].strip(),
                        "product_id": row["product_id"].strip(), "return_date": return_date,
                        "refund_amount_cents": refund, "_seq": row["_seq"], "_idx": row["_idx"]})
    returns = latest(returns, ["return_id"], ["_seq", "_idx"])

    # Expected SCD2 fact mapping: choose customer version valid at order_date.
    expected_order_versions = defaultdict(int)
    for order in orders:
        versions = customer_versions[order["customer_id"]]
        chosen = None
        for version in versions:
            if version["updated_at"] <= order["order_date"]:
                chosen = version
        if chosen is None:
            chosen = versions[0]
        expected_order_versions[(order["customer_id"], iso(chosen["updated_at"]))] += 1

    # Expected marts
    daily = {}
    payments_by_date = defaultdict(int)
    for payment in payments:
        if payment["status"] == "captured":
            payments_by_date[payment["payment_date"].date().isoformat()] += payment["amount_cents"]
    refunds_by_date = defaultdict(int)
    for ret in returns:
        refunds_by_date[ret["return_date"].date().isoformat()] += ret["refund_amount_cents"]
    for day in set(payments_by_date) | set(refunds_by_date):
        gross = payments_by_date.get(day, 0)
        refund = refunds_by_date.get(day, 0)
        daily[day] = {"gross_revenue_cents": gross, "refund_cents": refund, "net_revenue_cents": gross - refund}
    monthly = {}
    for day, values in daily.items():
        month = day[:7]
        entry = monthly.setdefault(month, {"gross_revenue_cents": 0, "refund_cents": 0, "net_revenue_cents": 0})
        for field in entry:
            entry[field] += values[field]

    order_total = sum(o["order_total_cents"] for o in orders)
    aov = {
        "order_count": len(orders),
        "total_order_value_cents": order_total,
        "average_order_value_cents": round_half_up(order_total, len(orders), 2),
    }
    per_customer = defaultdict(int)
    for order in orders:
        per_customer[order["customer_id"]] += 1
    purchasing = len(per_customer)
    repeat = sum(1 for count in per_customer.values() if count > 1)
    repeat_mart = {
        "purchasing_customers": purchasing,
        "repeat_customers": repeat,
        "repeat_purchase_rate": round_half_up(repeat, purchasing, 6),
    }

    product_metrics = {p["product_id"]: {"product_name": p["name"], "category": p["category"],
                                         "units_sold": 0, "item_revenue_cents": 0, "orders": set()}
                       for p in products}
    for item in items:
        entry = product_metrics.get(item["product_id"])
        if entry is None:
            continue
        entry["units_sold"] += item["quantity"]
        entry["item_revenue_cents"] += item["quantity"] * item["unit_price_cents"]
        entry["orders"].add(item["order_id"])
    products_mart = {
        pid: {"units_sold": value["units_sold"], "item_revenue_cents": value["item_revenue_cents"],
              "order_count": len(value["orders"])}
        for pid, value in product_metrics.items()
    }

    regional = {}
    for region in regions:
        regional[region["region_id"]] = {"orders": 0, "order_value_cents": 0, "gross_revenue_cents": 0,
                                         "refund_cents": 0, "net_revenue_cents": 0}
    for order in orders:
        region_id = store_region[order["store_id"]]
        regional[region_id]["orders"] += 1
        regional[region_id]["order_value_cents"] += order["order_total_cents"]
    for payment in payments:
        if payment["status"] != "captured":
            continue
        order = order_map[payment["order_id"]]
        regional[store_region[order["store_id"]]]["gross_revenue_cents"] += payment["amount_cents"]
    for ret in returns:
        order = order_map[ret["order_id"]]
        regional[store_region[order["store_id"]]]["refund_cents"] += ret["refund_amount_cents"]
    for values in regional.values():
        values["net_revenue_cents"] = values["gross_revenue_cents"] - values["refund_cents"]

    # cohorts and retention
    first_order = {}
    for order in orders:
        day = order["order_date"].date().replace(day=1).isoformat()
        if order["customer_id"] not in first_order or day < first_order[order["customer_id"]]:
            first_order[order["customer_id"]] = day
    cohorts_raw = defaultdict(lambda: {"customers": set(), "repeat": set(), "orders": 0, "value": 0})
    retention_raw = defaultdict(lambda: {"active": set()})
    for order in orders:
        cohort = first_order[order["customer_id"]][:7]
        order_month = order["order_date"].date().replace(day=1)
        cohort_date = datetime.fromisoformat(first_order[order["customer_id"]] + "T00:00:00+00:00").date()
        offset = (order_month.year - cohort_date.year) * 12 + (order_month.month - cohort_date.month)
        entry = cohorts_raw[cohort]
        entry["customers"].add(order["customer_id"])
        entry["orders"] += 1
        entry["value"] += order["order_total_cents"]
        if order_month.isoformat() > first_order[order["customer_id"]]:
            entry["repeat"].add(order["customer_id"])
        retention_raw[(cohort, offset)]["active"].add(order["customer_id"])
    cohorts_mart = {}
    for cohort, entry in cohorts_raw.items():
        cohorts_mart[cohort] = {
            "cohort_size": len(entry["customers"]),
            "repeat_customers": len(entry["repeat"]),
            "total_orders": entry["orders"],
            "total_order_value_cents": entry["value"],
            "avg_order_value_cents": round_half_up(entry["value"], entry["orders"], 2),
        }
    retention_mart = {}
    for (cohort, offset), entry in retention_raw.items():
        cohort_size = cohorts_mart[cohort]["cohort_size"]
        active = len(entry["active"])
        retention_mart[f"{cohort}|{offset}"] = {
            "cohort_month": cohort, "month_offset": offset, "active_customers": active,
            "cohort_size": cohort_size, "retention_rate": round_half_up(active, cohort_size, 6),
        }

    return {
        "raw_counts": raw_counts,
        "staged_counts": {
            "regions": len(regions), "stores": len(stores), "customers": len(customers),
            "products": len(products), "orders": len(orders), "order_items": len(items),
            "payments": len(payments), "returns": len(returns),
        },
        "facts": {
            "orders": {"count": len(orders), "order_total_cents": order_total},
            "order_items": {"count": len(items),
                            "line_total_cents": sum(i["quantity"] * i["unit_price_cents"] for i in items)},
            "payments": {"count": len(payments), "amount_cents": sum(p["amount_cents"] for p in payments)},
            "returns": {"count": len(returns),
                        "refund_amount_cents": sum(r["refund_amount_cents"] for r in returns)},
        },
        "snapshot": {
            "total_versions": sum(len(v) for v in customer_versions.values()),
            "current_customers": len(customers),
            "versions": {cid: [iso(version["updated_at"]) for version in versions]
                         for cid, versions in customer_versions.items()},
            "version_details": {
                cid: [{"valid_from": iso(version["updated_at"]), "segment": version["segment"],
                       "region_id": version["region_id"]} for version in versions]
                for cid, versions in customer_versions.items()
            },
        },
        "order_versions": {f"{cid}|{valid_from}": count
                           for (cid, valid_from), count in sorted(expected_order_versions.items())},
        "marts": {
            "daily": daily, "monthly": monthly, "aov": aov, "repeat": repeat_mart,
            "products": products_mart, "regional": regional,
            "cohorts": cohorts_mart, "retention": retention_mart,
        },
    }
