"""
publish.py  -  Moves an APPROVED batch from the loading dock (staging) into the
pantry (core.fact_transactions), which is what Power BI reads.

It refuses to run unless reconciliation passed (status = RECONCILED), and it
does the whole move in ONE transaction: the dashboard sees either none of the
batch or all of it - never part of it.

Re-running it is safe (idempotent): it first removes any earlier copy of the
same batch, so a batch can never be counted twice.

Usage:  python src/publish.py BATCH-20261201
"""
import os
import sys

import psycopg2

DB_URL = os.environ.get("AIRFLOW_CONN_FINANCE_DB", "postgresql://postgres@localhost:5432/finance")


class NotApproved(Exception):
    pass


def publish_batch(batch_id: str, db_url: str = DB_URL, quiet: bool = False) -> int:
    log = (lambda *a: None) if quiet else print
    with psycopg2.connect(db_url) as conn, conn.cursor() as cur:
        cur.execute("SELECT status FROM etl.batch_runs WHERE batch_id = %s FOR UPDATE", (batch_id,))
        row = cur.fetchone()
        if row is None or row[0] not in ("RECONCILED", "PUBLISHED"):
            raise NotApproved(f"{batch_id} is {row[0] if row else 'unknown'} - only RECONCILED "
                              "batches may be published")
        cur.execute("DELETE FROM core.fact_transactions WHERE batch_id = %s", (batch_id,))
        cur.execute("""
            INSERT INTO core.fact_transactions
                (transaction_id, batch_id, date_key, account_id, merchant_id, txn_timestamp,
                 amount, currency, txn_type, channel, status)
            SELECT transaction_id, batch_id, to_char(txn_timestamp, 'YYYYMMDD')::int,
                   account_id, merchant_id, txn_timestamp, amount, currency, txn_type,
                   channel, status
            FROM staging.transactions WHERE batch_id = %s
        """, (batch_id,))
        published = cur.rowcount
        cur.execute("UPDATE etl.batch_runs SET status = 'PUBLISHED', published_at = now() "
                    "WHERE batch_id = %s", (batch_id,))
    # Leaving the "with" block commits everything at once.
    log(f"{batch_id}: PUBLISHED {published:,} rows to core.fact_transactions")
    return published


if __name__ == "__main__":
    try:
        publish_batch(sys.argv[1])
    except NotApproved as e:
        print(e)
        sys.exit(1)
