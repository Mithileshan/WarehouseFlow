"""Airflow DAG orchestrating the synthetic WarehouseFlow pipeline.

Manual trigger with conf:
  {"batch_id": "initial-001", "profile": "initial", "seed": 42}
Supported profiles: initial, incremental, benchmark, benchmark_incremental.
Set "simulate_failure": true to exercise task retry handling (the first ingest
attempt fails and Airflow retries it).
"""
from datetime import datetime, timedelta
import os
from pathlib import Path

from airflow import DAG
from airflow.operators.bash import BashOperator
from airflow.operators.python import PythonOperator

PROJECT_DIR = "/opt/airflow/project"
DBT_DIR = f"{PROJECT_DIR}/dbt"


def _conf(context):
    dag_run = context.get("dag_run")
    return dict(dag_run.conf or {}) if dag_run is not None else {}


def task_generate_sources(**context):
    from src.generators.retail import generate_batch
    from src.settings import sources_dir

    conf = _conf(context)
    manifest = generate_batch(
        sources_dir(),
        conf.get("batch_id", "initial-001"),
        conf.get("profile", "initial"),
        int(conf.get("seed", 42)),
        orders_count=conf.get("orders_count"),
        new_orders=conf.get("new_orders"),
    )
    print(f"generated synthetic batch {manifest['batch_id']} profile={manifest['profile']} rows={manifest['row_counts']}")


def task_ingest_raw(**context):
    from src.loaders.load_raw import _connect, load_batch
    from src.settings import evidence_dir, sources_dir

    conf = _conf(context)
    if conf.get("simulate_failure"):
        marker = Path(evidence_dir()) / "simulated_failure.marker"
        if not marker.exists():
            marker.write_text("simulated transient failure for retry verification\n", encoding="utf-8")
            raise RuntimeError("Simulated transient ingest failure; Airflow should retry this task")
    conn = _connect()
    try:
        stats = load_batch(conn, sources_dir(), conf.get("batch_id", "initial-001"))
    finally:
        conn.close()
    print(f"raw ingestion {stats['batch_id']} loaded_rows={stats['loaded_rows']} skipped_entities={stats['skipped_entities']}")


def task_reconcile(**context):
    from src.reconciliation.checks import reconcile

    conf = _conf(context)
    report = reconcile(conf.get("batch_id", "initial-001"))
    print(f"reconciliation passed={report['passed']} values={report['values']}")


def dbt_command(command):
    return f"cd {DBT_DIR} && dbt --no-use-colors {command} --profiles-dir {DBT_DIR}"


with DAG(
    dag_id="warehouseflow_pipeline",
    description="Synthetic retail warehouse: ingestion, dbt staging/intermediate, snapshots, marts, tests, freshness and reconciliation",
    schedule="@daily",
    start_date=datetime(2026, 1, 1),
    catchup=False,
    max_active_runs=1,
    default_args={
        "owner": "warehouseflow",
        "retries": 2,
        "retry_delay": timedelta(seconds=5),
        "depends_on_past": False,
    },
    tags=["warehouse", "dbt", "synthetic"],
) as dag:
    generate_sources = PythonOperator(
        task_id="generate_sources",
        python_callable=task_generate_sources,
        execution_timeout=timedelta(minutes=10),
    )
    ingest_raw = PythonOperator(
        task_id="ingest_raw",
        python_callable=task_ingest_raw,
        execution_timeout=timedelta(minutes=10),
    )
    dbt_staging = BashOperator(
        task_id="dbt_staging_intermediate",
        bash_command=dbt_command("run --select staging intermediate"),
        execution_timeout=timedelta(minutes=10),
    )
    dbt_marts = BashOperator(
        task_id="dbt_snapshot_and_marts",
        bash_command=dbt_command("build --select snap_customers path:models/marts"),
        execution_timeout=timedelta(minutes=15),
    )
    dbt_tests = BashOperator(
        task_id="dbt_tests",
        bash_command=dbt_command("test"),
        execution_timeout=timedelta(minutes=10),
    )
    dbt_freshness = BashOperator(
        task_id="dbt_source_freshness",
        bash_command=dbt_command("source freshness"),
        execution_timeout=timedelta(minutes=5),
    )
    reconciliation = PythonOperator(
        task_id="reconciliation",
        python_callable=task_reconcile,
        execution_timeout=timedelta(minutes=5),
    )

    generate_sources >> ingest_raw >> dbt_staging >> dbt_marts >> dbt_tests >> dbt_freshness >> reconciliation
