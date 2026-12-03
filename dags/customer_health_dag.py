"""Customer Health Daily DAG: checks source freshness, builds customer mart, and runs customer tests."""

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
    EVENTS_DIR.mkdir(parents=True, exist_ok=True)
    ti = context["task_instance"]
    payload = {
        "dag_id": ti.dag_id,
        "task_id": ti.task_id,
        "run_id": context.get("run_id"),
        "logical_date": str(context.get("logical_date")),
        "try_number": ti.try_number,
        "exception": str(context.get("exception")),
        "dbt_target": DBT_TARGET,
        "timestamp": datetime.now(timezone.utc).isoformat(),
    }
    out_file = EVENTS_DIR / f"{ti.dag_id}__{ti.task_id}__try{ti.try_number}.json"
    out_file.write_text(json.dumps(payload, indent=2), encoding="utf-8")


def check_source_freshness(**context) -> dict:
    """Verify raw_customers and raw_orders are populated in Neon Postgres."""
    from generate_data import _connect_postgres

    conn = _connect_postgres()
    try:
        with conn.cursor() as cur:
            cur.execute("SELECT count(*) FROM raw.raw_customers;")
            c_cnt = cur.fetchone()[0]
            cur.execute("SELECT count(*) FROM raw.raw_orders;")
            o_cnt = cur.fetchone()[0]
            if c_cnt == 0 or o_cnt == 0:
                raise ValueError(f"Empty upstream table detected: raw_customers={c_cnt}, raw_orders={o_cnt}")
            return {"raw_customers": c_cnt, "raw_orders": o_cnt}
    finally:
        conn.close()


default_args = {
    "owner": "analytics-eng",
    "retries": 0,
    "retry_delay": timedelta(minutes=1),
    "on_failure_callback": on_task_failure,
}

with DAG(
    dag_id="customer_health_daily",
    default_args=default_args,
    description="Daily customer cohort freshness & mart health checks on Neon Postgres",
    start_date=datetime(2026, 1, 1),
    schedule="0 3 * * *",
    catchup=False,
    tags=["diy-demo", "customers", "neon"],
) as dag:
    t_fresh = PythonOperator(
        task_id="check_source_freshness",
        python_callable=check_source_freshness,
    )

    t_dbt_run = BashOperator(
        task_id="dbt_run",
        bash_command=f'cd "{DBT_DIR}" && dbt run --select stg_customers dim_customers --profiles-dir "{DBT_DIR}" --target {DBT_TARGET}',
    )

    t_dbt_test = BashOperator(
        task_id="dbt_test",
        bash_command=f'cd "{DBT_DIR}" && dbt test --select stg_customers dim_customers --profiles-dir "{DBT_DIR}" --target {DBT_TARGET}',
    )

    t_fresh >> t_dbt_run >> t_dbt_test
