"""
load_reference.py  -  Loads the dimension tables (accounts, merchants, calendar).

These change rarely, so they are loaded once, separately from the nightly
transaction batches.

Usage:  python src/load_reference.py
"""
import io
import os
from datetime import date, timedelta
from pathlib import Path

import pandas as pd
import psycopg2

PROJECT_DIR = Path(__file__).resolve().parent.parent
REF_DIR = PROJECT_DIR / "data" / "reference"
DB_URL = os.environ.get("AIRFLOW_CONN_FINANCE_DB", "postgresql://postgres@localhost:5432/finance")


def copy_df(cur, df: pd.DataFrame, table: str) -> None:
    """Bulk-load a DataFrame with PostgreSQL's COPY (much faster than row-by-row INSERTs)."""
    buf = io.StringIO()
    df.to_csv(buf, index=False, header=False)
    buf.seek(0)
    cur.copy_expert(f"COPY {table} ({', '.join(df.columns)}) FROM STDIN WITH CSV", buf)


def build_calendar(start: date, end: date) -> pd.DataFrame:
    days = [start + timedelta(days=i) for i in range((end - start).days + 1)]
    return pd.DataFrame({
        "date_key": [int(d.strftime("%Y%m%d")) for d in days],
        "full_date": days,
        "day_name": [d.strftime("%A") for d in days],
        "day_of_month": [d.day for d in days],
        "month_no": [d.month for d in days],
        "month_name": [d.strftime("%B") for d in days],
        "quarter": [(d.month - 1) // 3 + 1 for d in days],
        "year": [d.year for d in days],
        "is_weekend": [d.weekday() >= 5 for d in days],
    })


def main() -> None:
    accounts = pd.read_csv(REF_DIR / "accounts.csv")
    merchants = pd.read_csv(REF_DIR / "merchants.csv")
    calendar = build_calendar(date(2026, 1, 1), date(2027, 12, 31))

    with psycopg2.connect(DB_URL) as conn, conn.cursor() as cur:
        cur.execute("TRUNCATE core.dim_account, core.dim_merchant, core.dim_date CASCADE")
        copy_df(cur, accounts, "core.dim_account")
        copy_df(cur, merchants, "core.dim_merchant")
        copy_df(cur, calendar, "core.dim_date")
    print(f"Loaded {len(accounts):,} accounts, {len(merchants):,} merchants, "
          f"{len(calendar):,} calendar days")


if __name__ == "__main__":
    main()
