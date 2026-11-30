# Stage 1 Synthetic ETL Baseline (Airflow + dbt + Postgres + GitHub)

Synthetic e-commerce ETL pipeline designed for benchmarking AI auto-remediation tools (both **Build-It-Yourself** and **Hosted Trials**) across all 6 failure categories.

## Stack
- **Orchestrator:** Apache Airflow 2.10 (`dags/ecommerce_daily_dag.py`)
- **Transformation:** dbt-core + dbt-postgres (`dbt_project/`)
- **Warehouse:** Local Postgres 16 (`docker-compose.yml`), or cloud-reachable Postgres (`dev_cloud` target in `dbt_project/profiles.yml`)
- **Synthetic Data & Failure Injector:** `scripts/generate_data.py` & `scripts/inject_failure.py`

## Quick Start (Local Docker)

```bash
cd etl-baseline
docker compose up -d --build
```

- **Airflow UI:** `http://localhost:8080` (standalone prints generated admin password in `docker compose logs airflow`)
- **Postgres:** `localhost:5432` (`user=etl`, `password=etl`, `db=warehouse`)

## Generate Data & Inject Failures

```bash
# Generate clean synthetic CSVs
python scripts/generate_data.py

# Inject one of the 6 benchmark failure types
python scripts/inject_failure.py sql_bug
python scripts/inject_failure.py python_error
python scripts/inject_failure.py schema_change
python scripts/inject_failure.py bad_data
python scripts/inject_failure.py infra_error
python scripts/inject_failure.py failing_test

# Restore clean state
python scripts/inject_failure.py reset
```

When a task fails in Airflow, `on_task_failure` writes a structured JSON event to `data/failure_events/` for automated agent triggers.
