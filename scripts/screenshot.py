"""Capture real running WarehouseFlow dashboard and Airflow DAG screenshots (CI)."""
import os
from pathlib import Path
import time
import urllib.request

from playwright.sync_api import sync_playwright

DASHBOARD_URL = os.getenv("DASHBOARD_URL", "http://127.0.0.1:18502")
AIRFLOW_URL = os.getenv("AIRFLOW_URL", "http://127.0.0.1:18080")
OUT = Path(os.getenv("SCREENSHOT_DIR", "evidence/screenshots"))


def wait_ready(url, timeout=180):
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        try:
            with urllib.request.urlopen(url, timeout=3) as response:
                if response.status == 200:
                    return
        except Exception:
            pass
        time.sleep(2)
    raise RuntimeError(f"Service not ready: {url}")


def main():
    OUT.mkdir(parents=True, exist_ok=True)
    wait_ready(DASHBOARD_URL)
    wait_ready(AIRFLOW_URL + "/health")
    with sync_playwright() as p:
        browser = p.chromium.launch()
        page = browser.new_page(viewport={"width": 1440, "height": 1100})
        page.goto(DASHBOARD_URL, wait_until="networkidle", timeout=90000)
        page.wait_for_timeout(4000)
        page.screenshot(path=str(OUT / "warehouse_dashboard.png"), full_page=True)
        print("saved dashboard screenshot", flush=True)

        page.goto(AIRFLOW_URL + "/login/", wait_until="networkidle", timeout=90000)
        page.fill("#username", os.getenv("AIRFLOW_ADMIN_USER", "admin"))
        page.fill("#password", os.getenv("AIRFLOW_ADMIN_PASSWORD", "warehouse-admin-2026"))
        page.click("input[type=submit], button[type=submit]")
        page.wait_for_load_state("networkidle", timeout=90000)
        page.wait_for_timeout(3000)
        page.goto(AIRFLOW_URL + "/dags/warehouseflow_pipeline/grid", wait_until="networkidle", timeout=90000)
        page.wait_for_timeout(5000)
        page.screenshot(path=str(OUT / "airflow_dag_runs.png"), full_page=True)
        print("saved airflow screenshot", flush=True)
        browser.close()


if __name__ == "__main__":
    main()
