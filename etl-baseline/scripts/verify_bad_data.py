"""Verify the bad upstream data case inside the Airflow Compose service."""

from __future__ import annotations

import csv
import json
import re
import subprocess
import sys
from pathlib import Path

from generate_data import RAW_DIR
from verify_sql_failure import DAG_ID, EVENTS_DIR

TASK_ID = "dbt_test"
EXPECTED_TESTS = (
    "unique_stg_orders_order_id",
    "not_null_stg_orders_customer_id",
    "unique_fct_orders_order_id",
)


def verify_orders_csv(path: Path) -> None:
    with path.open(newline="", encoding="utf-8") as csv_file:
        orders = list(csv.DictReader(csv_file))
    duplicate_orders = [row for row in orders if row["order_id"] == "1"]
    missing_customers = [row for row in orders if row["customer_id"] == ""]
    if len(duplicate_orders) != 2 or len(missing_customers) != 1:
        raise SystemExit("Expected two rows for order_id=1 and one missing customer_id.")
    if missing_customers[0]["order_id"] != "1":
        raise SystemExit("Expected the row with a missing customer_id to have order_id=1.")


def verify_dag_failure(result: subprocess.CompletedProcess[str]) -> str:
    output = re.sub(r"\x1b\[[0-9;]*m", "", result.stdout)
    if result.returncode != 1 or "DagRun failed" not in output:
        raise SystemExit("Expected the DAG to fail after the injected bad data.")

    failed_task = re.search(
        rf"Marking task as FAILED\. dag_id={DAG_ID}, task_id={TASK_ID}, run_id=([^,\s]+)",
        output,
    )
    if not failed_task:
        raise SystemExit(f"Expected Airflow to mark {TASK_ID} as failed.")

    missing_tests = [
        test
        for test in EXPECTED_TESTS
        if not re.search(rf"\bFAIL\s+[1-9]\d*\s+{test}\b", output)
    ]
    if missing_tests:
        raise SystemExit(f"Expected dbt data-test failures for: {', '.join(missing_tests)}.")
    return failed_task.group(1)


def verify_callback(run_id: str) -> dict:
    events = list(EVENTS_DIR.glob(f"{DAG_ID}__*__*.json"))
    if len(events) != 1:
        raise SystemExit(f"Expected one new failure event, found {len(events)}.")

    event = json.loads(events[0].read_text(encoding="utf-8"))
    if (
        event.get("dag_id") != DAG_ID
        or event.get("task_id") != TASK_ID
        or event.get("run_id") != run_id
        or "Bash command failed" not in str(event.get("exception"))
    ):
        raise SystemExit(f"Unexpected {TASK_ID} failure event: {event}")
    return event


def main() -> None:
    if any(EVENTS_DIR.glob(f"{DAG_ID}__*__*.json")):
        raise SystemExit("The bad data check requires a fresh failure-events directory.")

    injector = Path(__file__).with_name("inject_failure.py")
    subprocess.run([sys.executable, str(injector), "bad_data"], check=True)
    verify_orders_csv(RAW_DIR / "raw_orders.csv")
    print("Verified duplicate order_id=1 and missing customer_id in the input CSV.", flush=True)

    subprocess.run(["airflow", "db", "migrate"], check=True)
    result = subprocess.run(
        ["airflow", "dags", "test", DAG_ID, "2026-01-02"],
        stdout=subprocess.PIPE,
        stderr=subprocess.STDOUT,
        encoding="utf-8",
        errors="replace",
    )
    print(result.stdout, end="", flush=True)
    run_id = verify_dag_failure(result)
    event = verify_callback(run_id)
    print("Verified the expected dbt data-test failures and the matching Airflow callback.")
    print(json.dumps(event, indent=2))


if __name__ == "__main__":
    main()
