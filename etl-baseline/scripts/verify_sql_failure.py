"""Run the injected SQL case inside the Airflow Compose service."""

from __future__ import annotations

import json
import subprocess
import sys
from pathlib import Path

BASE_DIR = Path(__file__).resolve().parent.parent
EVENTS_DIR = BASE_DIR / "data" / "failure_events"
DAG_ID = "ecommerce_daily_etl"
TASK_ID = "dbt_run"
EVENT_PATTERN = f"{DAG_ID}__{TASK_ID}__*.json"


def main() -> None:
    if any(EVENTS_DIR.glob(EVENT_PATTERN)):
        raise SystemExit("The SQL failure check requires a fresh failure-events directory.")

    subprocess.run(
        [sys.executable, str(BASE_DIR / "scripts" / "inject_failure.py"), "sql_bug"],
        check=True,
    )
    subprocess.run(["airflow", "db", "migrate"], check=True)

    result = subprocess.run(
        ["airflow", "dags", "test", DAG_ID, "2026-01-02"],
        stdout=subprocess.PIPE,
        stderr=subprocess.STDOUT,
        encoding="utf-8",
        errors="replace",
    )
    print(result.stdout, end="", flush=True)
    expected_output = (
        "DagRun failed",
        "Database Error in model fct_orders",
        "column o.ordr_id does not exist",
    )
    if result.returncode != 1 or not all(line in result.stdout for line in expected_output):
        raise SystemExit("Expected the DAG to fail with the injected fct_orders database error.")

    events = list(EVENTS_DIR.glob(EVENT_PATTERN))
    if len(events) != 1:
        raise SystemExit(f"Expected one new dbt_run failure event, found {len(events)}.")

    event = json.loads(events[0].read_text(encoding="utf-8"))
    if (
        event.get("dag_id") != DAG_ID
        or event.get("task_id") != TASK_ID
        or not event.get("run_id")
        or "Bash command failed" not in event.get("exception", "")
    ):
        raise SystemExit(f"Unexpected dbt_run failure event: {event}")

    print("Verified the injected fct_orders database error and the Airflow dbt_run failure event.")
    print(json.dumps(event, indent=2))


if __name__ == "__main__":
    main()
