"""Seeded synthetic retail source generator.

Produces CSV and JSON files per batch (and a simulated API-style JSON payload) for a
synthetic retail business. All data is synthetic. Controlled faults are injected:
duplicate natural keys, invalid values and later-arriving records in the incremental
batch.
"""
import argparse
import csv
from datetime import datetime, timedelta, timezone
import json
from pathlib import Path
import random

BASE = "2026-01-01T00:00:00Z"
UPDATED = "2026-02-01T00:00:00Z"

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


def _add_days(timestamp, days):
    dt = datetime.fromisoformat(timestamp.replace("Z", "+00:00")) + timedelta(days=days)
    return dt.astimezone(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")


def _write_entity(directory, entity, rows):
    directory.mkdir(parents=True, exist_ok=True)
    columns = ENTITIES[entity]
    if entity in JSON_ENTITIES:
        path = directory / f"{entity}.json"
        path.write_text(json.dumps(rows, indent=1), encoding="utf-8")
    else:
        path = directory / f"{entity}.csv"
        with path.open("w", newline="", encoding="utf-8") as handle:
            writer = csv.DictWriter(handle, fieldnames=columns)
            writer.writeheader()
            for row in rows:
                writer.writerow({column: row.get(column, "") for column in columns})
    return path.name, len(rows)


def _small_initial(batch_id, seed):
    random.Random(seed)
    regions = [
        {"region_id": "r1", "region_name": "North"},
        {"region_id": "r2", "region_name": "South"},
        {"region_id": "r3", "region_name": "East"},
        {"region_id": "r4", "region_name": "West"},
    ]
    stores = [
        {"store_id": "s1", "store_name": "Store One", "region_id": "r1"},
        {"store_id": "s2", "store_name": "Store Two", "region_id": "r2"},
        {"store_id": "s3", "store_name": "Store Three", "region_id": "r3"},
        {"store_id": "s4", "store_name": "Store Four", "region_id": "r4"},
        {"store_id": "s5", "store_name": "Store Five", "region_id": "r1"},
    ]
    customers = [
        {
            "customer_id": f"c{index:03d}", "name": f"Customer {index:03d}",
            "email": f"c{index:03d}@example.test", "region_id": f"r{(index - 1) % 4 + 1}",
            "segment": ["SMB", "Mid", "Enterprise"][(index - 1) % 3], "updated_at": BASE,
        }
        for index in range(1, 31)
    ]
    customers.append(dict(customers[4]))  # duplicate c005
    customers.append({"customer_id": "c_bad1", "name": "Invalid Customer", "email": "",
                      "region_id": "r1", "segment": "SMB", "updated_at": BASE})
    products = [
        {
            "product_id": f"p{index:03d}", "name": f"Product {index:03d}",
            "category": ["Audio", "Home", "Outdoor", "Office"][(index - 1) % 4],
            "unit_price_cents": 500 + (index - 1) * 100, "updated_at": BASE,
        }
        for index in range(1, 13)
    ]
    price = {p["product_id"]: p["unit_price_cents"] for p in products}
    orders, items, payments, returns = [], [], [], []
    return_counter = 1
    for n in range(1, 41):
        order_id = f"o{n:05d}"
        customer_id = f"c{(n - 1) % 30 + 1:03d}"
        store_id = f"s{(n - 1) % 5 + 1}"
        order_date = f"2026-01-{2 + (n * 7) % 18:02d}T10:00:00Z"
        order_items = []
        for k in range(2):
            product_id = f"p{((n - 1) + k * 5) % 12 + 1:03d}"
            quantity = 1 + (n + k) % 3
            unit_price = price[product_id]
            order_items.append({
                "order_item_id": f"oi{n:05d}{k + 1}", "order_id": order_id,
                "product_id": product_id, "quantity": str(quantity),
                "unit_price_cents": str(unit_price),
            })
        total = sum(int(i["quantity"]) * int(i["unit_price_cents"]) for i in order_items)
        orders.append({
            "order_id": order_id, "customer_id": customer_id, "store_id": store_id,
            "order_date": order_date, "status": "completed" if n % 4 else "shipped",
            "order_total_cents": str(total), "updated_at": order_date,
        })
        items.extend(order_items)
        payments.append({
            "payment_id": f"pay{n:05d}", "order_id": order_id, "payment_date": order_date,
            "amount_cents": str(total), "method": ["card", "bank", "wallet"][n % 3],
            "status": "captured",
        })
        if n % 7 == 0:
            first = order_items[0]
            returns.append({
                "return_id": f"ret{return_counter:05d}", "order_id": order_id,
                "product_id": first["product_id"], "return_date": _add_days(order_date, 5),
                "refund_amount_cents": str(int(first["quantity"]) * int(first["unit_price_cents"])),
            })
            return_counter += 1
    orders.append(dict(orders[4]))  # duplicate o00005
    orders.append({"order_id": "o_bad1", "customer_id": "c001", "store_id": "s1",
                   "order_date": "2026-01-10T10:00:00Z", "status": "completed",
                   "order_total_cents": "-500", "updated_at": BASE})
    items.append(dict(items[0]))  # duplicate oi000011
    items.append({"order_item_id": "oi_bad1", "order_id": "o00001", "product_id": "p001",
                  "quantity": "0", "unit_price_cents": "500"})
    payments.append(dict(payments[4]))  # duplicate pay00005
    payments.append({"payment_id": "pay_bad1", "order_id": "o00001",
                     "payment_date": "2026-01-05T10:00:00Z", "amount_cents": "-100",
                     "method": "card", "status": "captured"})
    returns.append({"return_id": "ret_bad1", "order_id": "o00001", "product_id": "p001",
                    "return_date": "2026-01-20T10:00:00Z", "refund_amount_cents": "-50"})
    return {
        "regions": regions, "stores": stores, "customers": customers, "products": products,
        "orders": orders, "order_items": items, "payments": payments, "returns": returns,
    }


def _small_incremental(batch_id, seed):
    random.Random(seed)
    customers = [
        {"customer_id": "c001", "name": "Customer 001", "email": "c001@example.test",
         "region_id": "r1", "segment": "Enterprise", "updated_at": UPDATED},
        {"customer_id": "c002", "name": "Customer 002", "email": "c002@example.test",
         "region_id": "r4", "segment": "Mid", "updated_at": UPDATED},
        {"customer_id": "c031", "name": "Customer 031", "email": "c031@example.test",
         "region_id": "r1", "segment": "SMB", "updated_at": UPDATED},
        # Older duplicate row arrives later; dedupe must keep the newer updated_at row.
        {"customer_id": "c002", "name": "Customer 002", "email": "c002@example.test",
         "region_id": "r2", "segment": "Mid", "updated_at": BASE},
        {"customer_id": "c032", "name": "Invalid Customer", "email": "", "region_id": "r1",
         "segment": "SMB", "updated_at": UPDATED},
    ]
    products = [
        {"product_id": "p003", "name": "Product 003", "category": "Home",
         "unit_price_cents": 2500, "updated_at": UPDATED},
        {"product_id": "p013", "name": "Product 013", "category": "Office",
         "unit_price_cents": 2000, "updated_at": UPDATED},
        {"product_id": "p003", "name": "Product 003", "category": "Home",
         "unit_price_cents": 700, "updated_at": BASE},
        {"product_id": "p_bad", "name": "Invalid Product", "category": "Home",
         "unit_price_cents": -100, "updated_at": UPDATED},
    ]
    price = {f"p{i:03d}": 500 + (i - 1) * 100 for i in range(1, 13)}
    price["p003"] = 2500
    price["p013"] = 2000
    orders, items, payments, returns = [], [], [], []
    return_counter = 100
    new_orders = list(range(41, 61))
    for offset, n in enumerate(new_orders):
        order_id = f"o{n:05d}"
        if offset < 3:
            customer_id = "c001"
        elif offset == 19:
            customer_id = "c031"
        else:
            customer_id = f"c{(n - 1) % 30 + 1:03d}"
        store_id = f"s{(n - 1) % 5 + 1}"
        order_date = f"2026-02-{1 + (n % 8):02d}T10:00:00Z"
        order_items = []
        for k in range(2):
            product_id = f"p{((n - 1) + k * 5) % 13 + 1:03d}"
            quantity = 1 + (n + k) % 3
            order_items.append({
                "order_item_id": f"oi{n:05d}{k + 1}", "order_id": order_id,
                "product_id": product_id, "quantity": str(quantity),
                "unit_price_cents": str(price[product_id]),
            })
        total = sum(int(i["quantity"]) * int(i["unit_price_cents"]) for i in order_items)
        orders.append({"order_id": order_id, "customer_id": customer_id, "store_id": store_id,
                       "order_date": order_date, "status": "completed",
                       "order_total_cents": str(total), "updated_at": order_date})
        items.extend(order_items)
        payments.append({"payment_id": f"pay{n:05d}", "order_id": order_id,
                         "payment_date": order_date, "amount_cents": str(total),
                         "method": ["card", "bank", "wallet"][n % 3], "status": "captured"})
        if offset % 4 == 1:
            first = order_items[0]
            returns.append({"return_id": f"ret{return_counter:05d}", "order_id": order_id,
                            "product_id": first["product_id"],
                            "return_date": _add_days(order_date, 3),
                            "refund_amount_cents": str(int(first["quantity"]) * int(first["unit_price_cents"]))})
            return_counter += 1
    # Late-arriving order: created in February but dated January.
    late_id = "o00061"
    late_items = [
        {"order_item_id": "oi000611", "order_id": late_id, "product_id": "p004",
         "quantity": "2", "unit_price_cents": str(price["p004"])},
        {"order_item_id": "oi000612", "order_id": late_id, "product_id": "p003",
         "quantity": "1", "unit_price_cents": str(price["p003"])},
    ]
    late_total = sum(int(i["quantity"]) * int(i["unit_price_cents"]) for i in late_items)
    orders.append({"order_id": late_id, "customer_id": "c001", "store_id": "s2",
                   "order_date": "2026-01-15T10:00:00Z", "status": "completed",
                   "order_total_cents": str(late_total), "updated_at": "2026-02-15T00:00:00Z"})
    items.extend(late_items)
    payments.append({"payment_id": "pay00061", "order_id": late_id,
                     "payment_date": "2026-01-15T10:00:00Z", "amount_cents": str(late_total),
                     "method": "card", "status": "captured"})
    orders.append(dict(orders[0]))  # duplicate new order o00041
    orders.append({"order_id": "o00010", "customer_id": "c010", "store_id": "s5",
                   "order_date": "2026-01-18T10:00:00Z", "status": "completed",
                   "order_total_cents": "4900", "updated_at": "2026-01-18T10:00:00Z"})
    orders.append({"order_id": "o_bad2", "customer_id": "c001", "store_id": "s1",
                   "order_date": "2026-02-03T10:00:00Z", "status": "completed",
                   "order_total_cents": "-300", "updated_at": UPDATED})
    items.append(dict(items[0]))
    items.append({"order_item_id": "oi_bad2", "order_id": "o00001", "product_id": "p001",
                  "quantity": "-1", "unit_price_cents": "500"})
    payments.append(dict(payments[0]))
    payments.append({"payment_id": "pay_bad2", "order_id": "o00002",
                     "payment_date": "2026-02-03T10:00:00Z", "amount_cents": "-20",
                     "method": "card", "status": "captured"})
    returns.append({"return_id": "ret_bad2", "order_id": "o00002", "product_id": "p002",
                    "return_date": "2026-02-04T10:00:00Z", "refund_amount_cents": "-10"})
    return {
        "customers": customers, "products": products, "orders": orders,
        "order_items": items, "payments": payments, "returns": returns,
    }


def _benchmark_initial(batch_id, seed, orders_count):
    rng = random.Random(seed)
    regions = [
        {"region_id": "r1", "region_name": "North"}, {"region_id": "r2", "region_name": "South"},
        {"region_id": "r3", "region_name": "East"}, {"region_id": "r4", "region_name": "West"},
    ]
    stores = [{"store_id": f"s{i:02d}", "store_name": f"Store {i}", "region_id": f"r{(i - 1) % 4 + 1}"}
              for i in range(1, 11)]
    customers = [
        {"customer_id": f"c{i:03d}", "name": f"Customer {i:03d}", "email": f"c{i:03d}@example.test",
         "region_id": f"r{(i - 1) % 4 + 1}", "segment": ["SMB", "Mid", "Enterprise"][(i - 1) % 3],
         "updated_at": BASE}
        for i in range(1, 201)
    ]
    products = [
        {"product_id": f"p{i:03d}", "name": f"Product {i:03d}",
         "category": ["Audio", "Home", "Outdoor", "Office"][(i - 1) % 4],
         "unit_price_cents": 500 + ((i - 1) % 50) * 100, "updated_at": BASE}
        for i in range(1, 101)
    ]
    price = {p["product_id"]: p["unit_price_cents"] for p in products}
    orders, items, payments, returns = [], [], [], []
    return_counter = 1
    for n in range(1, orders_count + 1):
        order_id = f"o{n:05d}"
        customer_id = f"c{(n - 1) % 200 + 1:03d}"
        store_id = f"s{(n - 1) % 10 + 1:02d}"
        order_date = f"2026-01-{2 + (n * 7) % 20:02d}T10:00:00Z"
        order_items = []
        for k in range(2):
            product_id = f"p{((n - 1) + k * 17) % 100 + 1:03d}"
            quantity = 1 + (n + k) % 4
            order_items.append({
                "order_item_id": f"oi{n:05d}{k + 1}", "order_id": order_id,
                "product_id": product_id, "quantity": str(quantity),
                "unit_price_cents": str(price[product_id]),
            })
        total = sum(int(i["quantity"]) * int(i["unit_price_cents"]) for i in order_items)
        order = {"order_id": order_id, "customer_id": customer_id, "store_id": store_id,
                 "order_date": order_date, "status": "completed" if n % 4 else "shipped",
                 "order_total_cents": str(total), "updated_at": order_date}
        orders.append(order)
        if n % 50 == 0:
            orders.append(dict(order))
        if n % 100 == 0:
            orders.append({"order_id": f"o_bad{n:05d}", "customer_id": customer_id,
                           "store_id": store_id, "order_date": order_date,
                           "status": "completed", "order_total_cents": "-500",
                           "updated_at": order_date})
        items.extend(order_items)
        if n % 50 == 0:
            items.append(dict(order_items[0]))
        payment = {"payment_id": f"pay{n:05d}", "order_id": order_id,
                   "payment_date": order_date, "amount_cents": str(total),
                   "method": ["card", "bank", "wallet"][n % 3], "status": "captured"}
        payments.append(payment)
        if n % 50 == 0:
            payments.append(dict(payment))
        if n % 7 == 0:
            first = order_items[0]
            returns.append({"return_id": f"ret{return_counter:05d}", "order_id": order_id,
                            "product_id": first["product_id"],
                            "return_date": _add_days(order_date, 4),
                            "refund_amount_cents": str(int(first["quantity"]) * int(first["unit_price_cents"]))})
            return_counter += 1
    random_guard = rng.random()  # keep seeded RNG usage explicit and deterministic
    assert 0 <= random_guard <= 1
    return {
        "regions": regions, "stores": stores, "customers": customers, "products": products,
        "orders": orders, "order_items": items, "payments": payments, "returns": returns,
    }


def _benchmark_incremental(batch_id, seed, new_orders):
    regions, stores = None, None
    base_price = lambda index: 500 + ((index - 1) % 50) * 100  # noqa: E731
    customers = []
    for index in [1, 2, 3, 4, 5]:
        customers.append({
            "customer_id": f"c{index:03d}", "name": f"Customer {index:03d}",
            "email": f"c{index:03d}@example.test",
            "region_id": f"r{(index % 4) + 1}" if index % 2 == 0 else f"r{index % 4 + 1}",
            "segment": "Enterprise" if index % 2 else "Mid", "updated_at": UPDATED,
        })
    new_customer = {"customer_id": "c201", "name": "Customer 201", "email": "c201@example.test",
                    "region_id": "r1", "segment": "SMB", "updated_at": UPDATED}
    customers.append(new_customer)
    products = [{"product_id": "p001", "name": "Product 001", "category": "Audio",
                 "unit_price_cents": 1800, "updated_at": UPDATED}]
    orders, items, payments, returns = [], [], [], []
    return_counter = 5000
    start = 200001
    for offset in range(new_orders):
        n = start + offset
        order_id = f"o{n:06d}"
        customer_id = "c201" if offset % 10 == 0 else f"c{(offset % 200) + 1:03d}"
        store_id = f"s{(offset % 10) + 1:02d}"
        if offset == 0:
            order_date = "2026-01-20T10:00:00Z"  # late-arriving fact dated in January
        else:
            order_date = f"2026-02-{1 + (offset % 20):02d}T10:00:00Z"
        items_for_order = []
        for k in range(2):
            product_index = ((offset + k * 17) % 100) + 1
            product_id = f"p{product_index:03d}"
            unit_price = 1800 if product_id == "p001" else base_price(product_index)
            quantity = 1 + (offset + k) % 4
            items_for_order.append({
                "order_item_id": f"oi{n:06d}{k + 1}", "order_id": order_id,
                "product_id": product_id, "quantity": str(quantity),
                "unit_price_cents": str(unit_price),
            })
        total = sum(int(i["quantity"]) * int(i["unit_price_cents"]) for i in items_for_order)
        order = {"order_id": order_id, "customer_id": customer_id, "store_id": store_id,
                 "order_date": order_date, "status": "completed" if offset % 4 else "shipped",
                 "order_total_cents": str(total), "updated_at": order_date}
        orders.append(order)
        items.extend(items_for_order)
        payment = {"payment_id": f"pay{n:06d}", "order_id": order_id, "payment_date": order_date,
                   "amount_cents": str(total), "method": ["card", "bank", "wallet"][offset % 3],
                   "status": "captured"}
        payments.append(payment)
        if offset % 50 == 0:
            orders.append(dict(order))
            items.append(dict(items_for_order[0]))
            payments.append(dict(payment))
        if offset % 100 == 0:
            orders.append({"order_id": f"o_bad{n:06d}", "customer_id": customer_id,
                           "store_id": store_id, "order_date": order_date, "status": "completed",
                           "order_total_cents": "-1", "updated_at": order_date})
        if offset % 7 == 0:
            first = items_for_order[0]
            returns.append({"return_id": f"ret{return_counter:05d}", "order_id": order_id,
                            "product_id": first["product_id"],
                            "return_date": _add_days(order_date, 3),
                            "refund_amount_cents": str(int(first["quantity"]) * int(first["unit_price_cents"]))})
            return_counter += 1
    # Late-arriving return for an existing January order.
    orders.append({"order_id": "o00007", "customer_id": "c007", "store_id": "s07",
                   "order_date": "2026-01-02T10:00:00Z", "status": "completed",
                   "order_total_cents": "0", "updated_at": "2026-01-02T10:00:00Z"})
    return {
        "customers": customers, "products": products, "orders": orders,
        "order_items": items, "payments": payments, "returns": returns,
    }


def generate_batch(sources_root, batch_id, profile, seed=42, orders_count=None, new_orders=None):
    if profile == "initial":
        datasets = _small_initial(batch_id, seed)
    elif profile == "incremental":
        datasets = _small_incremental(batch_id, seed)
    elif profile == "benchmark":
        datasets = _benchmark_initial(batch_id, seed, int(orders_count or 10000))
    elif profile == "benchmark_incremental":
        datasets = _benchmark_incremental(batch_id, seed, int(new_orders or 1000))
    else:
        raise ValueError(f"Unknown profile: {profile}")
    directory = Path(sources_root) / f"batch_id={batch_id}"
    directory.mkdir(parents=True, exist_ok=True)
    manifest = {
        "batch_id": batch_id,
        "profile": profile,
        "seed": seed,
        "synthetic": True,
        "generated_at": datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ"),
        "files": {},
        "row_counts": {},
    }
    for entity, rows in datasets.items():
        filename, count = _write_entity(directory, entity, rows)
        manifest["files"][entity] = filename
        manifest["row_counts"][entity] = count
    (directory / "manifest.json").write_text(json.dumps(manifest, indent=2), encoding="utf-8")
    return manifest


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--sources-root", required=True)
    parser.add_argument("--batch-id", required=True)
    parser.add_argument("--profile", required=True,
                        choices=["initial", "incremental", "benchmark", "benchmark_incremental"])
    parser.add_argument("--seed", type=int, default=42)
    parser.add_argument("--orders", type=int)
    parser.add_argument("--new-orders", type=int)
    args = parser.parse_args()
    manifest = generate_batch(args.sources_root, args.batch_id, args.profile, args.seed,
                              args.orders, args.new_orders)
    print(json.dumps(manifest["row_counts"], indent=2))


if __name__ == "__main__":
    main()
