"""Idempotent raw-layer loader: writes batch files (CSV/JSON) into PostgreSQL raw tables."""
import argparse
import csv
import hashlib
import json
import os
from pathlib import Path
import sys

from src.generators.retail import ENTITIES, JSON_ENTITIES
from src.settings import db_config, sources_dir


def _connect():
    import psycopg2

    return psycopg2.connect(**db_config())


def _quote(identifier):
    return '"' + identifier.replace('"', '""') + '"'


def ensure_raw_schema(conn):
    with conn.cursor() as cur:
        cur.execute("CREATE SCHEMA IF NOT EXISTS raw")
        cur.execute(
            """
            CREATE TABLE IF NOT EXISTS raw.ingest_batches (
                batch_id TEXT NOT NULL,
                entity TEXT NOT NULL,
                source_file TEXT NOT NULL,
                checksum TEXT NOT NULL,
                row_count INTEGER NOT NULL,
                ingested_at TIMESTAMPTZ NOT NULL DEFAULT now(),
                PRIMARY KEY (batch_id, entity)
            )
            """
        )
        for entity, columns in ENTITIES.items():
            column_sql = ", ".join(f"{_quote(column)} TEXT" for column in columns)
            cur.execute(
                f"""
                CREATE TABLE IF NOT EXISTS raw.raw_{entity} (
                    batch_id TEXT NOT NULL,
                    source_file TEXT NOT NULL,
                    ingested_at TIMESTAMPTZ NOT NULL,
                    {column_sql}
                )
                """
            )
    conn.commit()


def _read_rows(path, entity):
    if entity in JSON_ENTITIES:
        rows = json.loads(path.read_text(encoding="utf-8"))
        if not isinstance(rows, list):
            raise ValueError(f"Expected a JSON list in {path}")
        return rows
    with path.open(newline="", encoding="utf-8") as handle:
        return list(csv.DictReader(handle))


def load_batch(conn, root, batch_id, dbname_note=None):
    root = Path(root)
    directory = root / f"batch_id={batch_id}"
    manifest_path = directory / "manifest.json"
    if not manifest_path.exists():
        raise FileNotFoundError(f"Manifest not found for batch {batch_id}: {manifest_path}")
    manifest = json.loads(manifest_path.read_text(encoding="utf-8"))
    ensure_raw_schema(conn)
    stats = {"batch_id": batch_id, "entities": {}, "loaded_rows": 0, "skipped_entities": 0}
    with conn.cursor() as cur:
        cur.execute("SELECT pg_advisory_xact_lock(hashtext(%s))", (f"warehouseflow:{batch_id}",))
        ingested_at = None
        for entity, filename in manifest["files"].items():
            path = directory / filename
            raw_bytes = path.read_bytes()
            checksum = hashlib.sha256(raw_bytes).hexdigest()
            cur.execute(
                "SELECT checksum, row_count FROM raw.ingest_batches WHERE batch_id = %s AND entity = %s",
                (batch_id, entity),
            )
            existing = cur.fetchone()
            if existing:
                if existing[0] != checksum:
                    raise ValueError(
                        f"Batch {batch_id} entity {entity} already loaded with different checksum"
                    )
                stats["entities"][entity] = {"rows": existing[1], "skipped": True}
                stats["skipped_entities"] += 1
                continue
            rows = _read_rows(path, entity)
            columns = ENTITIES[entity]
            if ingested_at is None:
                cur.execute("SELECT now()")
                ingested_at = cur.fetchone()[0]
            insert_columns = ["batch_id", "source_file", "ingested_at"] + columns
            placeholders = ", ".join(["%s"] * len(insert_columns))
            column_sql = ", ".join(_quote(column) for column in insert_columns)
            values = [
                [batch_id, filename, ingested_at] + [str(row.get(column, "") if row.get(column) is not None else "")
                                                     for column in columns]
                for row in rows
            ]
            if values:
                cur.executemany(
                    f"INSERT INTO raw.raw_{entity} ({column_sql}) VALUES ({placeholders})",
                    values,
                )
            cur.execute(
                "INSERT INTO raw.ingest_batches (batch_id, entity, source_file, checksum, row_count, ingested_at)"
                " VALUES (%s, %s, %s, %s, %s, %s)",
                (batch_id, entity, filename, checksum, len(rows), ingested_at),
            )
            stats["entities"][entity] = {"rows": len(rows), "skipped": False}
            stats["loaded_rows"] += len(rows)
    conn.commit()
    return stats


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--batch-id", required=True)
    parser.add_argument("--sources-root", default=str(sources_dir()))
    args = parser.parse_args()
    conn = _connect()
    try:
        stats = load_batch(conn, args.sources_root, args.batch_id)
    finally:
        conn.close()
    print(json.dumps(stats, indent=2))


if __name__ == "__main__":
    main()
