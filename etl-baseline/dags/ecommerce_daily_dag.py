"""Daily e-commerce ETL DAG: extract/load synthetic CSVs -> dbt run -> dbt test."""

from __future__ import annotations

import json
import sys
from datetime import datetime, timedelta
from pathlib import Path

from airflow import DAG
from airflow.operators.bash import BashOperator
from airflow.operators.python import PythonOperator

SCRIPTS_DIR = Path("/opt/airflow/scripts")
DBT_DIR = Path("/opt/airflow/dbt_project")
EVENTS_DIR = Path("/opt/airflow/data/failure_events")

if str(SCRIPTS_DIR) not in sys.path:
    sys.path.insert(0, str(SCRIPTS_DIR))


def on_task_failure(context: dict) -> None:
    """Capture structured failure context for AI auto-remediation triggers."""
    EVENTS_DIR.mkdir(parents=True, exist_ok=True)
    ti = context["task_instance"]
    payload = {
        "dag_id": ti.dag_id,
        "task_id": ti.task_id,
        "run_id": context.get("run_id"),
        "execution_date": str(context.get("logical_date")),
        "try_number": ti.try_number,
        "exception": str(context.get("exception")),
        "log_filepath": getattr(ti, "log_filepath", None),
        "timestamp": datetime.utcnow().isoformat() + "Z",
    }
    out_file = EVENTS_DIR / f"{ti.dag_id}__{ti.task_id}__{ti.try_number}.json"
    out_file.write_text(json.dumps(payload, indent=2), encoding="utf-8")


def extract_and_load(**context) -> dict:
    """Generate synthetic CSVs if missing and load them into Postgres raw schema."""
    from generate_data import RAW_DIR, generate_csvs, load_csvs_to_postgres

    if not (RAW_DIR / "raw_orders.csv").exists():
        generate_csvs(RAW_DIR)
    load_csvs_to_postgres(RAW_DIR)
    return {"loaded_from": str(RAW_DIR)}


default_args = {
    "owner": "data-eng",
    "retries": 0,
    "retry_delay": timedelta(minutes=1),
    "on_failure_callback": on_task_failure,
}

with DAG(
    dag_id="ecommerce_daily_etl",
    default_args=default_args,
    description="Synthetic e-commerce ETL pipeline (Postgres + dbt) for auto-remediation benchmarking",
    start_date=datetime(2026, 1, 1),
    schedule="@daily",
    catchup=False,
    tags=["benchmark", "dbt", "synthetic"],
) as dag:
    t_load = PythonOperator(
        task_id="extract_and_load_raw",
        python_callable=extract_and_load,
    )

    t_dbt_run = BashOperator(
        task_id="dbt_run",
        bash_command=f"cd {DBT_DIR} && dbt run --profiles-dir {DBT_DIR}",
    )

    t_dbt_test = BashOperator(
        task_id="dbt_test",
        bash_command=f"cd {DBT_DIR} && dbt test --profiles-dir {DBT_DIR}",
    )

    t_load >> t_dbt_run >> t_dbt_test
