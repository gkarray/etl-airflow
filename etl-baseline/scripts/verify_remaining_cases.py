"""Verify the remaining injected incidents or replay an applied candidate fix."""

from __future__ import annotations

import argparse
import json
import re
import subprocess
import sys
from pathlib import Path

from generate_data import RAW_DIR, generate_csvs
from verify_sql_failure import DAG_ID, EVENTS_DIR

CASES = {
    "python_error": ("extract_and_load_raw", "simulated_missing_key", ("KeyError: 'simulated_missing_key'",)),
    "schema_change": ("dbt_run", "Bash command failed", ("Database Error in model stg_orders", 'column "customer_id" does not exist')),
    "infra_error": ("dbt_run", "Bash command failed", ("password authentication failed for user",)),
    "failing_test": ("dbt_test", "Bash command failed", ("FAIL 1 accepted_values_stg_payments_payment_method", "PASS=14 WARN=0 ERROR=1 SKIP=0 TOTAL=15")),
}
CLEAN_SUMMARIES = (
    "PASS=5 WARN=0 ERROR=0 SKIP=0 TOTAL=5",
    "PASS=15 WARN=0 ERROR=0 SKIP=0 TOTAL=15",
    "state=success",
)


def run_dag(logical_date: str) -> tuple[int, str]:
    result = subprocess.run(
        ["airflow", "dags", "test", DAG_ID, logical_date],
        stdout=subprocess.PIPE,
        stderr=subprocess.STDOUT,
        encoding="utf-8",
        errors="replace",
    )
    print(result.stdout, end="", flush=True)
    return result.returncode, re.sub(r"\x1b\[[0-9;]*m", "", result.stdout)


def verify_incident(case: str) -> None:
    injector = Path(__file__).with_name("inject_failure.py")
    subprocess.run([sys.executable, str(injector), case], check=True)
    subprocess.run(["airflow", "db", "migrate"], check=True)
    returncode, output = run_dag("2026-01-02")

    task, exception, messages = CASES[case]
    failed_task = re.search(
        rf"Marking task as FAILED\. dag_id={DAG_ID}, task_id={task}, run_id=([^,\s]+)", output
    )
    if returncode != 1 or not failed_task or "DagRun failed" not in output:
        raise SystemExit(f"Expected {task} to fail for {case}.")
    missing = [message for message in messages if message not in output]
    if missing:
        raise SystemExit(f"Missing expected log evidence for {case}: {missing}")

    events = list(EVENTS_DIR.glob(f"{DAG_ID}__*__*.json"))
    if len(events) != 1:
        raise SystemExit(f"Expected one fresh failure event, found {len(events)}.")
    event = json.loads(events[0].read_text(encoding="utf-8"))
    if (
        event.get("dag_id") != DAG_ID
        or event.get("task_id") != task
        or event.get("run_id") != failed_task.group(1)
        or exception not in str(event.get("exception"))
    ):
        raise SystemExit(f"Unexpected callback for {case}: {event}")
    print(f"Verified incident and matching callback for {case}.")
    print(json.dumps(event, indent=2))


def verify_replay(case: str) -> None:
    subprocess.run(["airflow", "db", "migrate"], check=True)
    fixtures = [("injected", "2026-01-02")]
    if case == "schema_change":
        fixtures.append(("original schema", "2026-01-03"))

    for fixture, logical_date in fixtures:
        if fixture == "original schema":
            generate_csvs(RAW_DIR)
        returncode, output = run_dag(logical_date)
        if returncode != 0 or not all(summary in output for summary in CLEAN_SUMMARIES):
            raise SystemExit(f"The candidate replay failed for {case} ({fixture}).")
        if any(EVENTS_DIR.glob(f"{DAG_ID}__*__*.json")):
            raise SystemExit(f"The candidate replay produced a failure callback for {case} ({fixture}).")
        print(f"Verified candidate replay for {case} ({fixture}).")


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("mode", choices=("incident", "replay"))
    parser.add_argument("case", choices=CASES)
    args = parser.parse_args()
    if any(EVENTS_DIR.glob(f"{DAG_ID}__*__*.json")):
        raise SystemExit("The check requires a fresh failure-events directory.")
    if args.mode == "replay":
        if args.case not in ("python_error", "schema_change"):
            parser.error("Only code repair cases support replay.")
        verify_replay(args.case)
    else:
        verify_incident(args.case)


if __name__ == "__main__":
    main()
