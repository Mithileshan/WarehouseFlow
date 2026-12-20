"""Trigger a real Airflow DAG run through the REST API and wait for completion."""
import argparse
import json
import os
from pathlib import Path
import time

import requests

BASE = os.getenv("AIRFLOW_URL", "http://127.0.0.1:18080")
AUTH = (os.getenv("AIRFLOW_ADMIN_USER", "admin"), os.getenv("AIRFLOW_ADMIN_PASSWORD", "warehouse-admin-2026"))
DAG_ID = "warehouseflow_pipeline"
EVIDENCE = Path(os.getenv("EVIDENCE_DIR", "evidence"))


def wait_for_dag(timeout=300):
    deadline = time.monotonic() + timeout
    url = f"{BASE}/api/v1/dags/{DAG_ID}"
    last = None
    while time.monotonic() < deadline:
        try:
            response = requests.get(url, auth=AUTH, timeout=10)
            last = response.status_code
            if response.status_code == 200 and response.json().get("is_paused") is False:
                return
            if response.status_code == 401:
                last = f"401 {response.text[:200]}"
        except requests.RequestException as exc:
            last = str(exc)
        time.sleep(3)
    raise SystemExit(f"DAG {DAG_ID} not ready at {BASE}: {last}")


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--batch-id", required=True)
    parser.add_argument("--profile", default="initial")
    parser.add_argument("--seed", type=int, default=42)
    parser.add_argument("--label", default="run")
    parser.add_argument("--simulate-failure", action="store_true")
    parser.add_argument("--orders", type=int)
    parser.add_argument("--new-orders", type=int)
    args = parser.parse_args()
    wait_for_dag()
    conf = {"batch_id": args.batch_id, "profile": args.profile, "seed": args.seed}
    if args.simulate_failure:
        conf["simulate_failure"] = True
    if args.orders:
        conf["orders_count"] = args.orders
    if args.new_orders:
        conf["new_orders"] = args.new_orders
    trigger_url = f"{BASE}/api/v1/dags/{DAG_ID}/dagRuns"
    response = requests.post(trigger_url, auth=AUTH, json={"conf": conf}, timeout=30)
    if response.status_code not in (200, 201):
        raise SystemExit(f"Trigger failed: {response.status_code} {response.text[:500]}")
    run_id = response.json()["dag_run_id"]
    print(f"triggered {run_id} conf={conf}", flush=True)
    started = time.monotonic()
    state = None
    deadline = started + 900
    while time.monotonic() < deadline:
        status = requests.get(f"{trigger_url}/{run_id}", auth=AUTH, timeout=15).json()
        state = status.get("state")
        if state in ("success", "failed"):
            break
        time.sleep(3)
    duration = round(time.monotonic() - started, 2)
    tasks = requests.get(f"{trigger_url}/{run_id}/taskInstances", auth=AUTH, timeout=30).json()
    task_summary = [
        {
            "task_id": task.get("task_id"),
            "state": task.get("state"),
            "try_number": task.get("try_number"),
            "start_date": task.get("start_date"),
            "end_date": task.get("end_date"),
        }
        for task in tasks.get("task_instances", [])
    ]
    record = {
        "label": args.label,
        "dag_id": DAG_ID,
        "dag_run_id": run_id,
        "conf": conf,
        "state": state,
        "duration_seconds": duration,
        "tasks": task_summary,
        "timestamp": time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime()),
    }
    EVIDENCE.mkdir(parents=True, exist_ok=True)
    history_path = EVIDENCE / "airflow_runs.json"
    history = json.loads(history_path.read_text(encoding="utf-8")) if history_path.exists() else []
    history.append(record)
    history_path.write_text(json.dumps(history, indent=2), encoding="utf-8")
    print(json.dumps({"state": state, "duration_seconds": duration,
                      "tasks": [(t["task_id"], t["state"], t["try_number"]) for t in task_summary]}, indent=1))
    if state != "success":
        for task in tasks.get("task_instances", []):
            if task.get("state") == "failed":
                log = requests.get(
                    f"{trigger_url}/{run_id}/taskInstances/{task['task_id']}/logs/1",
                    auth=AUTH, timeout=30,
                )
                text = log.text
                (EVIDENCE / f"failed_task_{task['task_id']}.log").write_text(text, encoding="utf-8")
                print(f"--- failed task {task['task_id']} log (filtered) ---")
                lines = text.splitlines()
                important = [line for line in lines if any(token in line for token in (
                    "FAIL", "ERROR", "Database Error", "assert_", "Done. PASS", "Completed", "Got "))]
                for line in important[-80:]:
                    print(line[:500])
                print("--- last 80 lines ---")
                for line in lines[-80:]:
                    print(line[:500])
        raise SystemExit(f"Airflow run {run_id} finished with state={state}")


if __name__ == "__main__":
    main()
