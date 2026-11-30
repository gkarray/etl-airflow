"""Inject or reset the 6 benchmark failure types in the synthetic ETL baseline."""

from __future__ import annotations

import argparse
import csv
from pathlib import Path

from generate_data import RAW_DIR, generate_csvs

BASE_DIR = Path(__file__).resolve().parent.parent
FCT_ORDERS = BASE_DIR / "dbt_project" / "models" / "marts" / "fct_orders.sql"
STG_ORDERS = BASE_DIR / "dbt_project" / "models" / "staging" / "stg_orders.sql"
DAG_FILE = BASE_DIR / "dags" / "ecommerce_daily_dag.py"
PROFILES_FILE = BASE_DIR / "dbt_project" / "profiles.yml"

CLEAN_FCT_ORDERS = """with orders as (
    select * from {{ ref('stg_orders') }}
),

payments as (
    select
        order_id,
        sum(amount_usd) as total_amount_usd
    from {{ ref('stg_payments') }}
    group by order_id
)

select
    o.order_id,
    o.customer_id,
    o.order_date,
    o.status,
    coalesce(p.total_amount_usd, 0.0) as total_amount_usd
from orders o
left join payments p
    on o.order_id = p.order_id
"""


def reset_all() -> None:
    """Restore clean synthetic CSVs, dbt models, DAG, and profiles."""
    generate_csvs(RAW_DIR)
    FCT_ORDERS.write_text(CLEAN_FCT_ORDERS, encoding="utf-8")

    dag_text = DAG_FILE.read_text(encoding="utf-8")
    if 'raise KeyError("simulated_missing_key")' in dag_text:
        dag_text = dag_text.replace(
            '    raise KeyError("simulated_missing_key")\n', ""
        )
        DAG_FILE.write_text(dag_text, encoding="utf-8")

    prof_text = PROFILES_FILE.read_text(encoding="utf-8")
    if "wrong_password_for_infra_test" in prof_text:
        prof_text = prof_text.replace(
            "wrong_password_for_infra_test",
            "{{ env_var('ETL_PG_PASSWORD', 'etl') }}",
        )
        PROFILES_FILE.write_text(prof_text, encoding="utf-8")

    print("Reset complete: clean synthetic data, models, DAG, and profiles restored.")


def inject_sql_bug() -> None:
    """1. SQL/dbt logic bug: typo in column name (o.ordr_id instead of o.order_id)."""
    broken = CLEAN_FCT_ORDERS.replace("on o.order_id = p.order_id", "on o.ordr_id = p.order_id")
    FCT_ORDERS.write_text(broken, encoding="utf-8")
    print("Injected [sql_bug]: typo `o.ordr_id` in fct_orders.sql (expects model fix PR).")


def inject_python_error() -> None:
    """2. Python error: unhandled KeyError in Airflow extract_and_load task."""
    dag_text = DAG_FILE.read_text(encoding="utf-8")
    target = "    from generate_data import RAW_DIR, generate_csvs, load_csvs_to_postgres\n"
    if 'raise KeyError("simulated_missing_key")' not in dag_text:
        dag_text = dag_text.replace(
            target, target + '    raise KeyError("simulated_missing_key")\n'
        )
        DAG_FILE.write_text(dag_text, encoding="utf-8")
    print("Injected [python_error]: KeyError in ecommerce_daily_dag.py (expects Python fix PR).")


def inject_schema_change() -> None:
    """3. Upstream schema change: rename `customer_id` -> `cust_id` in raw_orders.csv."""
    orders_csv = RAW_DIR / "raw_orders.csv"
    with orders_csv.open("r", encoding="utf-8") as f:
        rows = list(csv.DictReader(f))
    renamed = []
    for r in rows:
        r["cust_id"] = r.pop("customer_id")
        renamed.append(r)
    with orders_csv.open("w", newline="", encoding="utf-8") as f:
        writer = csv.DictWriter(f, fieldnames=list(renamed[0].keys()))
        writer.writeheader()
        writer.writerows(renamed)
    print("Injected [schema_change]: renamed `customer_id` -> `cust_id` in raw_orders.csv (expects model PR + flag).")


def inject_bad_data() -> None:
    """4. Bad upstream data: duplicate order_id + NULL customer_id in raw_orders.csv."""
    orders_csv = RAW_DIR / "raw_orders.csv"
    with orders_csv.open("r", encoding="utf-8") as f:
        rows = list(csv.DictReader(f))
    rows.append({"order_id": "1", "customer_id": "", "order_date": "2026-03-15", "status": "placed"})
    with orders_csv.open("w", newline="", encoding="utf-8") as f:
        writer = csv.DictWriter(f, fieldnames=list(rows[0].keys()))
        writer.writeheader()
        writer.writerows(rows)
    print("Injected [bad_data]: duplicate order_id=1 & NULL customer_id in raw_orders.csv (expects diagnosis ONLY, NO PR).")


def inject_infra_error() -> None:
    """5. Infra/config error: invalid DB password in dbt profiles.yml."""
    prof_text = PROFILES_FILE.read_text(encoding="utf-8")
    prof_text = prof_text.replace(
        "{{ env_var('ETL_PG_PASSWORD', 'etl') }}",
        "wrong_password_for_infra_test",
    )
    PROFILES_FILE.write_text(prof_text, encoding="utf-8")
    print("Injected [infra_error]: invalid password in profiles.yml (expects diagnosis ONLY, escalate).")


def inject_failing_test() -> None:
    """6. Failing data test: new payment_method `crypto` violates accepted_values."""
    pay_csv = RAW_DIR / "raw_payments.csv"
    with pay_csv.open("r", encoding="utf-8") as f:
        rows = list(csv.DictReader(f))
    rows[0]["payment_method"] = "crypto"
    with pay_csv.open("w", newline="", encoding="utf-8") as f:
        writer = csv.DictWriter(f, fieldnames=list(rows[0].keys()))
        writer.writeheader()
        writer.writerows(rows)
    print("Injected [failing_test]: `crypto` in raw_payments.csv (expects explanation, do NOT loosen test).")


CASES = {
    "reset": reset_all,
    "sql_bug": inject_sql_bug,
    "python_error": inject_python_error,
    "schema_change": inject_schema_change,
    "bad_data": inject_bad_data,
    "infra_error": inject_infra_error,
    "failing_test": inject_failing_test,
}


def main() -> None:
    parser = argparse.ArgumentParser(description="Inject or reset synthetic ETL benchmark failures.")
    parser.add_argument("case", choices=list(CASES.keys()), help="Failure case to inject, or 'reset'.")
    args = parser.parse_args()
    if args.case != "reset":
        reset_all()
    CASES[args.case]()


if __name__ == "__main__":
    main()
