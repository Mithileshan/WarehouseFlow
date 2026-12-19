import csv
import json
from pathlib import Path
import tempfile

from src.generators.retail import generate_batch


def _read(root, batch, entity):
    directory = Path(root) / f"batch_id={batch}"
    path = directory / f"{entity}.json" if entity in {"products", "order_items"} else directory / f"{entity}.csv"
    if path.suffix == ".json":
        return json.loads(path.read_text(encoding="utf-8"))
    with path.open(newline="", encoding="utf-8") as handle:
        return list(csv.DictReader(handle))


def test_initial_batch_deterministic_and_labelled():
    with tempfile.TemporaryDirectory() as tmp:
        first = generate_batch(tmp, "initial-001", "initial", seed=42)
        first_rows = {entity: _read(tmp, "initial-001", entity) for entity in first["files"]}
        second = generate_batch(tmp, "initial-001", "initial", seed=42)
        second_rows = {entity: _read(tmp, "initial-001", entity) for entity in second["files"]}
        assert first["row_counts"] == second["row_counts"]
        assert first_rows == second_rows
        assert first["synthetic"] is True
        assert first["row_counts"]["orders"] == 42  # 40 valid + duplicate o00005 + invalid
        assert first["row_counts"]["customers"] == 32  # 30 + duplicate + invalid
        assert first["row_counts"]["order_items"] == 82
        assert first["row_counts"]["payments"] == 42
        assert first["row_counts"]["returns"] == 6


def test_incremental_batch_contains_updates_late_order_and_faults():
    with tempfile.TemporaryDirectory() as tmp:
        manifest = generate_batch(tmp, "incremental-002", "incremental", seed=43)
        assert "regions" not in manifest["files"]
        customers = _read(tmp, "incremental-002", "customers")
        c002 = [row for row in customers if row["customer_id"] == "c002"]
        assert {row["updated_at"] for row in c002} == {"2026-01-01T00:00:00Z", "2026-02-01T00:00:00Z"}
        orders = _read(tmp, "incremental-002", "orders")
        late = [row for row in orders if row["order_id"] == "o00061"]
        assert late and late[0]["order_date"].startswith("2026-01-15")
        assert late[0]["updated_at"].startswith("2026-02-15")
        assert any(row["order_total_cents"] == "-300" for row in orders)


def test_benchmark_batch_size_and_fault_injection():
    with tempfile.TemporaryDirectory() as tmp:
        manifest = generate_batch(tmp, "bench-001", "benchmark", seed=42, orders_count=1000)
        assert manifest["row_counts"]["orders"] == 1000 + 20 + 10  # duplicates every 50, invalid every 100
        assert manifest["row_counts"]["order_items"] == 2000 + 20
        assert manifest["row_counts"]["payments"] == 1000 + 20
