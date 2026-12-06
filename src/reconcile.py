"""
reconcile.py  -  The "quality inspector". Proves a loaded batch is complete and
correct BEFORE anyone is allowed to see it.

Two kinds of checks:

  reconcile_batch()  - SOURCE vs STAGING, run after loading, before publishing.
                       Compares what the bank said it sent (control file) with
                       what landed in the database. Any failure -> batch BLOCKED,
                       nothing reaches the dashboard.

  verify_report()    - STAGING vs REPORT, run after publishing. Confirms the
                       tables Power BI reads contain exactly the approved rows.

Every check is saved to etl.reconciliation_results (pass or fail, expected vs
actual) so there is an audit trail of why a batch was approved or blocked.

Usage:  python src/reconcile.py BATCH-20261201
"""
import os
import sys
from decimal import Decimal

import psycopg2

DB_URL = os.environ.get("AIRFLOW_CONN_FINANCE_DB", "postgresql://postgres@localhost:5432/finance")
MAX_REJECT_RATE = Decimal("0.01")   # more than 1% bad rows = something is wrong upstream

# Amount of a rejected row, if its amount text is a readable number (else 0).
REJECTED_AMOUNT_SQL = """
    CASE WHEN raw_record->>'amount' ~ '^-?[0-9]+(\\.[0-9]+)?$'
         THEN (raw_record->>'amount')::numeric ELSE 0 END
"""


class ReconciliationFailed(Exception):
    pass


def _one(cur, sql, params):
    cur.execute(sql, params)
    return cur.fetchone()


def reconcile_batch(batch_id: str, db_url: str = DB_URL, quiet: bool = False) -> bool:
    log = (lambda *a: None) if quiet else print
    with psycopg2.connect(db_url) as conn, conn.cursor() as cur:
        batch = _one(cur, """SELECT expected_rows, expected_amount, total_chunks, status
                             FROM etl.batch_runs WHERE batch_id = %s""", (batch_id,))
        if batch is None:
            raise ReconciliationFailed(f"{batch_id} was never registered")
        expected_rows, expected_amount, total_chunks, status = batch
        if status not in ("LOADED", "RECONCILED", "BLOCKED"):
            raise ReconciliationFailed(f"{batch_id} is {status}; it must finish loading first")

        # Facts about what is actually in the database (counted from the tables
        # themselves, not from the loader's own notes).
        staged_rows, staged_amount, distinct_ids = _one(cur, """
            SELECT count(*), coalesce(sum(amount), 0), count(DISTINCT transaction_id)
            FROM staging.transactions WHERE batch_id = %s""", (batch_id,))
        rejected_rows, rejected_amount = _one(cur, f"""
            SELECT count(*), coalesce(sum({REJECTED_AMOUNT_SQL}), 0)
            FROM staging.rejected_rows WHERE batch_id = %s""", (batch_id,))
        chunks_done, chunk_min, chunk_max, ckpt_loaded, ckpt_rejected = _one(cur, """
            SELECT count(*), min(chunk_no), max(chunk_no),
                   coalesce(sum(rows_loaded), 0), coalesce(sum(rows_rejected), 0)
            FROM etl.chunk_checkpoints WHERE batch_id = %s""", (batch_id,))
        covered_rows, first_row, last_row = _one(cur, """
            SELECT count(DISTINCT source_row), min(source_row), max(source_row) FROM (
                SELECT source_row FROM staging.transactions WHERE batch_id = %s
                UNION ALL
                SELECT source_row FROM staging.rejected_rows WHERE batch_id = %s) s""",
            (batch_id, batch_id))
        orphan_accounts = _one(cur, """
            SELECT count(*) FROM staging.transactions t
            LEFT JOIN core.dim_account a USING (account_id)
            WHERE t.batch_id = %s AND a.account_id IS NULL""", (batch_id,))[0]

        total_rows = staged_rows + rejected_rows
        reject_rate = Decimal(rejected_rows) / Decimal(expected_rows) if expected_rows else Decimal(0)

        checks = [
            # name, expected, actual, passed
            ("ALL_CHUNKS_CHECKPOINTED", f"{total_chunks} chunks (1..{total_chunks})",
             f"{chunks_done} chunks ({chunk_min}..{chunk_max})",
             chunks_done == total_chunks and chunk_min == 1 and chunk_max == total_chunks),
            ("ROW_COUNT_MATCH", expected_rows, f"{staged_rows} loaded + {rejected_rows} rejected = {total_rows}",
             total_rows == expected_rows),
            ("AMOUNT_TOTAL_MATCH", f"{expected_amount}",
             f"{staged_amount} loaded + {rejected_amount} rejected = {staged_amount + rejected_amount}",
             staged_amount + rejected_amount == expected_amount),
            ("EVERY_SOURCE_ROW_ACCOUNTED", f"rows 1..{expected_rows}, each once",
             f"{covered_rows} distinct rows ({first_row}..{last_row}), {total_rows} records",
             covered_rows == expected_rows == total_rows and first_row == 1 and last_row == expected_rows),
            ("NO_DUPLICATE_TRANSACTIONS", staged_rows, distinct_ids, distinct_ids == staged_rows),
            ("CHECKPOINTS_MATCH_TABLES", f"{ckpt_loaded} loaded / {ckpt_rejected} rejected (checkpoints)",
             f"{staged_rows} loaded / {rejected_rows} rejected (tables)",
             ckpt_loaded == staged_rows and ckpt_rejected == rejected_rows),
            ("REJECT_RATE_WITHIN_LIMIT", f"<= {MAX_REJECT_RATE:.2%}", f"{reject_rate:.3%}",
             reject_rate <= MAX_REJECT_RATE),
            ("ALL_ACCOUNTS_KNOWN", 0, orphan_accounts, orphan_accounts == 0),
        ]

        cur.execute("DELETE FROM etl.reconciliation_results WHERE batch_id = %s "
                    "AND check_name NOT LIKE 'REPORT_%%'", (batch_id,))
        for name, expected, actual, passed in checks:
            cur.execute("""INSERT INTO etl.reconciliation_results
                           (batch_id, check_name, expected, actual, passed)
                           VALUES (%s, %s, %s, %s, %s)""",
                        (batch_id, name, str(expected), str(actual), bool(passed)))
            log(f"  {'PASS' if passed else 'FAIL'}  {name:<28} expected {expected} | actual {actual}")

        all_passed = all(c[3] for c in checks)
        failed = [c[0] for c in checks if not c[3]]
        cur.execute("""UPDATE etl.batch_runs SET status = %s, error_message = %s
                       WHERE batch_id = %s""",
                    ("RECONCILED" if all_passed else "BLOCKED",
                     None if all_passed else "Reconciliation failed: " + ", ".join(failed), batch_id))

    if not all_passed:
        log(f"{batch_id}: BLOCKED - failed checks: {', '.join(failed)}")
        raise ReconciliationFailed(f"{batch_id} blocked: {', '.join(failed)}")
    log(f"{batch_id}: RECONCILED - all {len(checks)} checks passed")
    return True


def verify_report(batch_id: str, db_url: str = DB_URL, quiet: bool = False) -> bool:
    """After publishing: does the report layer hold exactly the approved rows?"""
    log = (lambda *a: None) if quiet else print
    with psycopg2.connect(db_url) as conn, conn.cursor() as cur:
        staged = _one(cur, "SELECT count(*), coalesce(sum(amount),0) FROM staging.transactions "
                           "WHERE batch_id = %s", (batch_id,))
        report = _one(cur, "SELECT count(*), coalesce(sum(amount),0) FROM core.fact_transactions "
                           "WHERE batch_id = %s", (batch_id,))
        checks = [
            ("REPORT_ROW_COUNT_MATCH", staged[0], report[0], staged[0] == report[0]),
            ("REPORT_AMOUNT_MATCH", staged[1], report[1], staged[1] == report[1]),
        ]
        cur.execute("DELETE FROM etl.reconciliation_results WHERE batch_id = %s "
                    "AND check_name LIKE 'REPORT_%%'", (batch_id,))
        for name, expected, actual, passed in checks:
            cur.execute("""INSERT INTO etl.reconciliation_results
                           (batch_id, check_name, expected, actual, passed)
                           VALUES (%s, %s, %s, %s, %s)""",
                        (batch_id, name, str(expected), str(actual), passed))
            log(f"  {'PASS' if passed else 'FAIL'}  {name:<28} expected {expected} | actual {actual}")
        if not all(c[3] for c in checks):
            raise ReconciliationFailed(f"{batch_id}: report layer does not match approved data")
    log(f"{batch_id}: report verified")
    return True


if __name__ == "__main__":
    try:
        reconcile_batch(sys.argv[1])
    except ReconciliationFailed:
        sys.exit(1)
