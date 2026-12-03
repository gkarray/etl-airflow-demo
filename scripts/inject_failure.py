"""Inject one of the 6 benchmark failure scenarios across the Airflow + dbt repos."""

from __future__ import annotations

import argparse
import csv
from pathlib import Path

from generate_data import RAW_DIR, generate_csvs

REPO_ROOT = Path(__file__).resolve().parent.parent
DAG_FILE = REPO_ROOT / "dags" / "ecommerce_daily_dag.py"


def inject_clean(dbt_dir: Path) -> None:
    generate_csvs(RAW_DIR)
    print("Prepared [clean]: deterministic synthetic CSVs ready.")


def inject_sql_bug(dbt_dir: Path) -> None:
    """1. SQL/dbt bug: column typo in fct_orders.sql (expects PR in etl-dbt-demo)."""
    generate_csvs(RAW_DIR)
    fct_orders = dbt_dir / "models" / "marts" / "fct_orders.sql"
    text = fct_orders.read_text(encoding="utf-8")
    if "on o.order_id = p.order_id" not in text:
        raise RuntimeError("Expected join clause not found in fct_orders.sql")
    fct_orders.write_text(
        text.replace("on o.order_id = p.order_id", "on o.ordr_id = p.order_id"),
        encoding="utf-8",
    )
    print("Injected [sql_bug]: typo `o.ordr_id` in etl-dbt-demo/models/marts/fct_orders.sql.")


def inject_python_error(dbt_dir: Path) -> None:
    """2. Python error: unhandled KeyError in Airflow DAG extract task (expects PR in etl-airflow-demo)."""
    generate_csvs(RAW_DIR)
    dag_text = DAG_FILE.read_text(encoding="utf-8")
    anchor = "    from generate_data import RAW_DIR, generate_csvs, load_csvs_to_postgres\n"
    if anchor not in dag_text:
        raise RuntimeError("Expected anchor not found in ecommerce_daily_dag.py")
    if 'raise KeyError("missing_exchange_rate_config")' not in dag_text:
        dag_text = dag_text.replace(
            anchor,
            anchor + '    raise KeyError("missing_exchange_rate_config")\n',
        )
        DAG_FILE.write_text(dag_text, encoding="utf-8")
    print("Injected [python_error]: unhandled KeyError in etl-airflow-demo/dags/ecommerce_daily_dag.py.")


def inject_schema_change(dbt_dir: Path) -> None:
    """3. Upstream schema drift: rename `customer_id` -> `cust_id` in raw_orders.csv."""
    generate_csvs(RAW_DIR)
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
    print("Injected [schema_change]: renamed `customer_id` -> `cust_id` in raw_orders.csv.")


def inject_bad_data(dbt_dir: Path) -> None:
    """4. Bad upstream data: duplicate order_id=1 and NULL customer_id (expects alert only, NO PR)."""
    generate_csvs(RAW_DIR)
    orders_csv = RAW_DIR / "raw_orders.csv"
    with orders_csv.open("r", encoding="utf-8") as f:
        rows = list(csv.DictReader(f))
    rows.append({"order_id": "1", "customer_id": "", "order_date": "2026-03-15", "status": "placed"})
    with orders_csv.open("w", newline="", encoding="utf-8") as f:
        writer = csv.DictWriter(f, fieldnames=list(rows[0].keys()))
        writer.writeheader()
        writer.writerows(rows)
    print("Injected [bad_data]: duplicate order_id=1 & NULL customer_id in raw_orders.csv.")


def inject_infra_error(dbt_dir: Path) -> None:
    """5. Infra/config error: invalid Neon password in dbt profiles.yml (expects alert only, NO PR)."""
    generate_csvs(RAW_DIR)
    profiles = dbt_dir / "profiles.yml"
    text = profiles.read_text(encoding="utf-8")
    target = "{{ env_var('NEON_PG_PASSWORD') }}"
    if target not in text:
        raise RuntimeError("Expected NEON_PG_PASSWORD env_var in profiles.yml")
    profiles.write_text(text.replace(target, "invalid_neon_password_for_infra_test"), encoding="utf-8")
    print("Injected [infra_error]: invalid Neon password in etl-dbt-demo/profiles.yml.")


def inject_failing_test(dbt_dir: Path) -> None:
    """6. Failing data test: unexpected `crypto` payment_method (expects alert, do NOT loosen test)."""
    generate_csvs(RAW_DIR)
    pay_csv = RAW_DIR / "raw_payments.csv"
    with pay_csv.open("r", encoding="utf-8") as f:
        rows = list(csv.DictReader(f))
    rows[0]["payment_method"] = "crypto"
    with pay_csv.open("w", newline="", encoding="utf-8") as f:
        writer = csv.DictWriter(f, fieldnames=list(rows[0].keys()))
        writer.writeheader()
        writer.writerows(rows)
    print("Injected [failing_test]: unexpected payment_method=`crypto` in raw_payments.csv.")


CASES = {
    "clean": inject_clean,
    "sql_bug": inject_sql_bug,
    "python_error": inject_python_error,
    "schema_change": inject_schema_change,
    "bad_data": inject_bad_data,
    "infra_error": inject_infra_error,
    "failing_test": inject_failing_test,
}


def main() -> None:
    parser = argparse.ArgumentParser(description="Inject a synthetic ETL failure scenario.")
    parser.add_argument("--case", required=True, choices=list(CASES.keys()))
    parser.add_argument("--dbt-dir", required=True, type=Path)
    args = parser.parse_args()
    CASES[args.case](args.dbt_dir.resolve())


if __name__ == "__main__":
    main()
