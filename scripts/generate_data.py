"""Deterministic synthetic e-commerce dataset generator and Neon Postgres loader."""

from __future__ import annotations

import csv
import os
import random
from datetime import datetime, timedelta
from pathlib import Path

REPO_ROOT = Path(__file__).resolve().parent.parent
RAW_DIR = Path(os.environ.get("RAW_DATA_DIR", str(REPO_ROOT / "data" / "raw")))

COUNTRIES = ["CH", "FR", "DE", "GB", "US"]
STATUSES = ["placed", "shipped", "completed", "returned"]
PAYMENT_METHODS = ["credit_card", "bank_transfer", "paypal", "gift_card"]


def generate_csvs(
    output_dir: Path = RAW_DIR,
    num_customers: int = 50,
    num_orders: int = 200,
    seed: int = 42,
) -> None:
    """Generate clean deterministic synthetic CSV files for customers, orders, and payments."""
    rng = random.Random(seed)
    output_dir.mkdir(parents=True, exist_ok=True)
    base_time = datetime(2026, 1, 1, 9, 0, 0)

    customers = []
    for cid in range(1, num_customers + 1):
        created = base_time + timedelta(days=rng.randint(0, 60))
        customers.append(
            {
                "customer_id": cid,
                "full_name": f"Customer {cid:03d}",
                "email": f"customer{cid:03d}@example.com",
                "country": rng.choice(COUNTRIES),
                "created_at": created.isoformat(),
            }
        )

    orders = []
    payments = []
    for oid in range(1, num_orders + 1):
        cid = rng.randint(1, num_customers)
        odate = base_time + timedelta(days=rng.randint(61, 150))
        orders.append(
            {
                "order_id": oid,
                "customer_id": cid,
                "order_date": odate.date().isoformat(),
                "status": rng.choice(STATUSES),
            }
        )
        payments.append(
            {
                "payment_id": oid,
                "order_id": oid,
                "payment_method": rng.choice(PAYMENT_METHODS),
                "amount_cents": rng.randint(1000, 25000),
                "paid_at": (odate + timedelta(minutes=15)).isoformat(),
            }
        )

    _write_csv(output_dir / "raw_customers.csv", customers)
    _write_csv(output_dir / "raw_orders.csv", orders)
    _write_csv(output_dir / "raw_payments.csv", payments)


def _write_csv(path: Path, rows: list[dict]) -> None:
    if not rows:
        return
    with path.open("w", newline="", encoding="utf-8") as f:
        writer = csv.DictWriter(f, fieldnames=list(rows[0].keys()))
        writer.writeheader()
        writer.writerows(rows)


def _connect_postgres():
    import psycopg2

    db_url = os.environ.get("NEON_DATABASE_URL")
    if db_url:
        return psycopg2.connect(db_url, connect_timeout=15)

    return psycopg2.connect(
        host=os.environ.get("NEON_PG_HOST", os.environ.get("ETL_PG_HOST", "localhost")),
        port=int(os.environ.get("NEON_PG_PORT", os.environ.get("ETL_PG_PORT", "5432"))),
        user=os.environ.get("NEON_PG_USER", os.environ.get("ETL_PG_USER", "etl")),
        password=os.environ.get("NEON_PG_PASSWORD", os.environ.get("ETL_PG_PASSWORD", "etl")),
        dbname=os.environ.get("NEON_PG_DB", os.environ.get("ETL_PG_DB", "neondb")),
        sslmode=os.environ.get("NEON_PG_SSLMODE", "require"),
        connect_timeout=15,
    )


def load_csvs_to_postgres(input_dir: Path = RAW_DIR) -> dict[str, int]:
    """Load raw CSV files into Postgres `raw` schema, replacing existing tables."""
    from psycopg2.extras import execute_values

    conn = _connect_postgres()
    conn.autocommit = True
    counts: dict[str, int] = {}
    try:
        with conn.cursor() as cur:
            cur.execute("CREATE SCHEMA IF NOT EXISTS raw;")
            for table_name in ("raw_customers", "raw_orders", "raw_payments"):
                csv_path = input_dir / f"{table_name}.csv"
                with csv_path.open("r", encoding="utf-8") as f:
                    reader = csv.reader(f)
                    headers = next(reader)
                    rows = list(reader)

                cols_ddl = ", ".join(f'"{col}" TEXT' for col in headers)
                cur.execute(f'DROP TABLE IF EXISTS raw."{table_name}" CASCADE;')
                cur.execute(f'CREATE TABLE raw."{table_name}" ({cols_ddl});')

                cleaned_rows = [
                    [None if val == "" else val for val in row] for row in rows
                ]
                execute_values(
                    cur,
                    f'INSERT INTO raw."{table_name}" VALUES %s',
                    cleaned_rows,
                )
                counts[table_name] = len(cleaned_rows)
    finally:
        conn.close()
    return counts


if __name__ == "__main__":
    generate_csvs()
    print(f"Generated synthetic CSVs in {RAW_DIR}")
    if os.environ.get("LOAD_POSTGRES", "0") == "1":
        loaded = load_csvs_to_postgres()
        print(f"Loaded synthetic CSVs into Postgres raw schema: {loaded}")
