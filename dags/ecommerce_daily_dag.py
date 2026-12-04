"""Daily e-commerce ETL DAG: extract/load raw CSVs to Neon Postgres -> dbt run -> dbt test."""

from __future__ import annotations

import json
import os
import sys
from datetime import datetime, timedelta, timezone
from pathlib import Path

from airflow import DAG
from airflow.operators.bash import BashOperator
from airflow.operators.python import PythonOperator

REPO_ROOT = Path(__file__).resolve().parent.parent
SCRIPTS_DIR = Path(os.environ.get("AIRFLOW_SCRIPTS_DIR", str(REPO_ROOT / "scripts")))
DBT_DIR = Path(os.environ.get("DBT_PROJECT_DIR", str(REPO_ROOT.parent / "etl-dbt-demo")))
EVENTS_DIR = Path(os.environ.get("FAILURE_EVENTS_DIR", str(REPO_ROOT / "artifacts" / "failure_events")))
DBT_TARGET = os.environ.get("DBT_TARGET", "neon")

if str(SCRIPTS_DIR) not in sys.path:
    sys.path.insert(0, str(SCRIPTS_DIR))


def on_task_failure(context: dict) -> None:
    """Capture structured failure context for the DIY auto-remediation agent."""
    EVENTS_DIR.mkdir(parents=True, exist_ok=True)
    ti = context["task_instance"]

    run_results_path = DBT_DIR / "target" / "run_results.json"
    dbt_failures = []
    if run_results_path.exists():
        try:
            rr = json.loads(run_results_path.read_text(encoding="utf-8"))
            for r in rr.get("results", []):
                if r.get("status") not in ("success", "pass"):
                    dbt_failures.append(
                        {
                            "unique_id": r.get("unique_id"),
                            "status": r.get("status"),
                            "message": r.get("message"),
                            "execution_time": r.get("execution_time"),
                        }
                    )
        except Exception:
            pass

    payload = {
        "dag_id": ti.dag_id,
        "task_id": ti.task_id,
        "run_id": context.get("run_id"),
        "logical_date": str(context.get("logical_date")),
        "try_number": ti.try_number,
        "exception": str(context.get("exception")),
        "dbt_target": DBT_TARGET,
        "dbt_failures": dbt_failures,
        "timestamp": datetime.now(timezone.utc).isoformat(),
    }
    out_file = EVENTS_DIR / f"{ti.dag_id}__{ti.task_id}__try{ti.try_number}.json"
    out_file.write_text(json.dumps(payload, indent=2), encoding="utf-8")


def extract_and_load(**context) -> dict:
    """Generate synthetic CSVs if missing and load them into Neon Postgres raw schema."""
    from generate_data import RAW_DIR, generate_csvs, load_csvs_to_postgres

    if not (RAW_DIR / "raw_orders.csv").exists():
        generate_csvs(RAW_DIR)
    stats = load_csvs_to_postgres(RAW_DIR)
    return {"loaded_from": str(RAW_DIR), "tables": stats}


default_args = {
    "owner": "data-platform",
    "retries": 0,
    "retry_delay": timedelta(minutes=1),
    "on_failure_callback": on_task_failure,
}

with DAG(
    dag_id="ecommerce_daily_etl",
    default_args=default_args,
    description="Daily synthetic e-commerce ETL (Airflow -> Neon Postgres -> dbt)",
    start_date=datetime(2026, 1, 1),
    schedule="@daily",
    catchup=False,
    tags=["diy-demo", "dbt", "neon", "synthetic"],
) as dag:
    t_load = PythonOperator(
        task_id="extract_and_load_raw",
        python_callable=extract_and_load,
    )

    t_dbt_run = BashOperator(
        task_id="dbt_run",
        bash_command=f'cd "{DBT_DIR}" && dbt run --profiles-dir "{DBT_DIR}" --target {DBT_TARGET}',
    )

    t_dbt_test = BashOperator(
        task_id="dbt_test",
        bash_command=f'cd "{DBT_DIR}" && dbt test --profiles-dir "{DBT_DIR}" --target {DBT_TARGET}',
    )

    t_load >> t_dbt_run >> t_dbt_test )
