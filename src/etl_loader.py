"""
etl_loader.py  -  Loads one nightly transaction file into PostgreSQL, chunk by chunk,
with checkpoints so an interrupted load can resume without reprocessing.

The three ETL steps, per chunk of 50,000 rows:
  EXTRACT   - read the next 50,000 rows from the CSV file
  TRANSFORM - validate and clean them; bad rows are set aside with a reason
  LOAD      - in ONE database transaction:
                1. insert the good rows into staging.transactions
                2. insert the bad rows into staging.rejected_rows
                3. write the checkpoint row ("chunk N is done")
              then COMMIT. Either all three happen or none do, so a chunk is
              never half-saved and never saved twice.

On a re-run (RESUME mode) it reads the checkpoint table, skips every chunk that
is already done and continues with the first missing one.

Usage:
  python src/etl_loader.py --file data/incoming/transactions_2026-12-01.csv
  python src/etl_loader.py --file ... --mode full          # start over from zero
  python src/etl_loader.py --file ... --fail-at-chunk 6    # simulate a crash in chunk 6
"""
import argparse
import hashlib
import io
import json
import os
import sys
import time
from dataclasses import dataclass
from pathlib import Path

import pandas as pd
import psycopg2

DB_URL = os.environ.get("AIRFLOW_CONN_FINANCE_DB", "postgresql://postgres@localhost:5432/finance")
DEFAULT_CHUNK_SIZE = 50_000

VALID_CURRENCIES = {"USD", "EUR", "GBP"}
VALID_TYPES = {"PAYMENT", "TRANSFER", "DEPOSIT", "WITHDRAWAL", "REFUND"}
VALID_CHANNELS = {"ONLINE", "POS", "MOBILE", "ATM", "BRANCH"}
VALID_STATUSES = {"COMPLETED", "PENDING", "DECLINED"}

STAGING_COLUMNS = ["transaction_id", "batch_id", "chunk_no", "source_row", "account_id",
                   "txn_timestamp", "amount", "currency", "txn_type", "merchant_id",
                   "channel", "status"]


class SimulatedCrash(Exception):
    """Raised on purpose to test recovery (the --fail-at-chunk option)."""


@dataclass
class LoadResult:
    batch_id: str
    attempt_no: int
    mode: str
    chunks_skipped: int
    chunks_loaded: int
    rows_loaded: int
    rows_rejected: int
    seconds: float


# ---------------------------------------------------------------------------
# Small helpers
# ---------------------------------------------------------------------------
def file_md5(path: Path) -> str:
    h = hashlib.md5()
    with open(path, "rb") as f:
        for block in iter(lambda: f.read(1 << 20), b""):
            h.update(block)
    return h.hexdigest()


def copy_rows(cur, df: pd.DataFrame, table: str) -> None:
    """Bulk insert with PostgreSQL COPY - far faster than one INSERT per row."""
    if df.empty:
        return
    buf = io.StringIO()
    df.to_csv(buf, index=False, header=False)
    buf.seek(0)
    cur.copy_expert(f"COPY {table} ({', '.join(df.columns)}) FROM STDIN WITH CSV", buf)


# ---------------------------------------------------------------------------
# TRANSFORM: validate one chunk
# ---------------------------------------------------------------------------
def transform(chunk: pd.DataFrame, accounts: set, merchants: set):
    """Split a raw chunk into (good rows, rejected rows).

    Every rule writes a reason; a row is rejected for the FIRST rule it breaks.
    Nothing is silently dropped: every source row ends up in exactly one of the
    two outputs. That is what lets reconciliation account for every row later.
    """
    df = chunk.copy()
    amount_num = pd.to_numeric(df["amount"], errors="coerce")
    ts = pd.to_datetime(df["txn_timestamp"], format="%Y-%m-%d %H:%M:%S", errors="coerce")

    reason = pd.Series("", index=df.index, dtype=object)

    def flag(mask, why):
        reason[(reason == "") & mask] = why

    flag(df["transaction_id"] == "", "MISSING_TRANSACTION_ID")
    flag(df["account_id"] == "", "MISSING_ACCOUNT")
    flag(~df["account_id"].isin(accounts), "UNKNOWN_ACCOUNT")
    flag(amount_num.isna(), "INVALID_AMOUNT")
    flag(amount_num <= 0, "NON_POSITIVE_AMOUNT")
    flag(ts.isna(), "INVALID_TIMESTAMP")
    flag(~df["currency"].isin(VALID_CURRENCIES), "INVALID_CURRENCY")
    flag(~df["txn_type"].isin(VALID_TYPES), "INVALID_TXN_TYPE")
    flag(~df["channel"].isin(VALID_CHANNELS), "INVALID_CHANNEL")
    flag(~df["status"].isin(VALID_STATUSES), "INVALID_STATUS")
    flag((df["merchant_id"] != "") & ~df["merchant_id"].isin(merchants), "UNKNOWN_MERCHANT")
    # Same transaction twice inside this chunk: keep the first, reject the repeat.
    flag(df["transaction_id"].duplicated(keep="first"), "DUPLICATE_TRANSACTION")

    bad = reason != ""
    good = df[~bad].copy()
    good["amount"] = amount_num[~bad].map(lambda x: f"{x:.2f}")
    good["txn_timestamp"] = ts[~bad].dt.strftime("%Y-%m-%d %H:%M:%S")
    good["merchant_id"] = good["merchant_id"].replace("", None)

    rejected = df[bad].copy()
    rejected["reason"] = reason[bad]
    rejected["amount_num"] = amount_num[bad].fillna(0.0)
    return good, rejected


def rejected_frame(rejected: pd.DataFrame, batch_id: str, chunk_no: int) -> pd.DataFrame:
    raw_cols = [c for c in rejected.columns if c not in ("reason", "amount_num", "source_row")]
    return pd.DataFrame({
        "batch_id": batch_id,
        "chunk_no": chunk_no,
        "source_row": rejected["source_row"],
        "reason": rejected["reason"],
        # fillna: empty values (e.g. no merchant) must become "" - JSON has no NaN.
        "raw_record": [json.dumps(r) for r in rejected[raw_cols].fillna("").to_dict("records")],
    })


# ---------------------------------------------------------------------------
# LOAD: one chunk, atomically
# ---------------------------------------------------------------------------
def load_chunk(conn, batch_id, chunk_no, good, rejected, attempt_no, crash_here=False):
    """Write a chunk's rows AND its checkpoint in a single transaction."""
    with conn.cursor() as cur:
        # 0. Self-cleaning: remove anything an earlier attempt left for THIS chunk
        #    (normally nothing - only possible if a checkpoint row was lost). This
        #    makes re-doing a chunk always safe: the result is the same however
        #    many times it runs (idempotent).
        cur.execute("DELETE FROM staging.transactions WHERE batch_id = %s AND chunk_no = %s",
                    (batch_id, chunk_no))
        cur.execute("DELETE FROM staging.rejected_rows WHERE batch_id = %s AND chunk_no = %s",
                    (batch_id, chunk_no))

        # 1. Good rows go through a temporary table so that a transaction that was
        #    already loaded in an EARLIER chunk (a duplicate across chunks) is caught
        #    by the primary key instead of crashing the load.
        cur.execute("CREATE TEMP TABLE tmp_chunk (LIKE staging.transactions) ON COMMIT DROP")
        good = good.assign(batch_id=batch_id, chunk_no=chunk_no)[STAGING_COLUMNS]
        copy_rows(cur, good, "tmp_chunk")
        cur.execute("""
            INSERT INTO staging.transactions SELECT * FROM tmp_chunk
            ON CONFLICT (batch_id, transaction_id) DO NOTHING
            RETURNING source_row
        """)
        inserted = {r[0] for r in cur.fetchall()}
        cross_dupes = good[~good["source_row"].isin(inserted)]
        if not cross_dupes.empty:
            extra = cross_dupes.drop(columns=["batch_id", "chunk_no"]).copy()
            extra["reason"] = "DUPLICATE_TRANSACTION"
            extra["amount_num"] = extra["amount"].astype(float)
            rejected = pd.concat([rejected, extra], ignore_index=True)
            good = good[good["source_row"].isin(inserted)]

        # 2. Bad rows, with the reason they were refused.
        copy_rows(cur, rejected_frame(rejected, batch_id, chunk_no), "staging.rejected_rows")

        if crash_here:
            # Rows are written but NOT committed yet - the worst moment to crash.
            raise SimulatedCrash(f"Simulated crash while loading chunk {chunk_no}")

        # 3. The checkpoint itself.
        cur.execute("""
            INSERT INTO etl.chunk_checkpoints
              (batch_id, chunk_no, first_row, last_row, rows_loaded, rows_rejected,
               amount_loaded, amount_rejected, attempt_no)
            VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s)
        """, (batch_id, chunk_no,
              int(min(good["source_row"].min(), rejected["source_row"].min() if len(rejected) else 10**9)),
              int(max(good["source_row"].max(), rejected["source_row"].max() if len(rejected) else 0)),
              len(good), len(rejected),
              round(float(good["amount"].astype(float).sum()), 2),
              round(float(rejected["amount_num"].sum()), 2) if len(rejected) else 0.0,
              attempt_no))
    conn.commit()  # <- the moment the chunk becomes permanent
    return len(good), len(rejected)


# ---------------------------------------------------------------------------
# The whole batch
# ---------------------------------------------------------------------------
def register_batch(conn, control: dict, md5: str, chunk_size: int, total_chunks: int, mode: str) -> int:
    """Create or update the batch's row in etl.batch_runs and return this attempt number."""
    with conn.cursor() as cur:
        cur.execute("SELECT status, file_md5, chunk_size FROM etl.batch_runs WHERE batch_id = %s",
                    (control["batch_id"],))
        existing = cur.fetchone()
        if existing:
            status, old_md5, old_chunk_size = existing
            if status == "PUBLISHED" and mode == "RESUME":
                raise RuntimeError(f"{control['batch_id']} is already PUBLISHED - nothing to do. "
                                   "Use --mode full to deliberately reload it.")
            if mode == "RESUME" and (old_md5 != md5 or old_chunk_size != chunk_size):
                raise RuntimeError("The file or chunk size changed since the last attempt, so old "
                                   "checkpoints can't be trusted. Re-run with --mode full.")
        cur.execute("""
            INSERT INTO etl.batch_runs (batch_id, batch_date, file_name, file_md5, expected_rows,
                                        expected_amount, chunk_size, total_chunks, status, attempts,
                                        first_started_at, last_started_at)
            VALUES (%s, %s, %s, %s, %s, %s, %s, %s, 'LOADING', 1, now(), now())
            ON CONFLICT (batch_id) DO UPDATE SET
                status = 'LOADING', attempts = etl.batch_runs.attempts + 1,
                last_started_at = now(), finished_at = NULL, error_message = NULL,
                file_md5 = EXCLUDED.file_md5, chunk_size = EXCLUDED.chunk_size,
                total_chunks = EXCLUDED.total_chunks
            RETURNING attempts
        """, (control["batch_id"], control["batch_date"], control["file_name"], md5,
              control["row_count"], control["total_amount"], chunk_size, total_chunks))
        attempt_no = cur.fetchone()[0]

        if mode == "FULL_RELOAD":  # throw away earlier progress and start from row 1
            # Unpublish first (fact rows point at the batch), then clear everything else.
            cur.execute("DELETE FROM core.fact_transactions WHERE batch_id = %s", (control["batch_id"],))
            for table in ("etl.chunk_checkpoints", "etl.reconciliation_results",
                          "staging.transactions", "staging.rejected_rows"):
                cur.execute(f"DELETE FROM {table} WHERE batch_id = %s", (control["batch_id"],))
    conn.commit()
    return attempt_no


def load_batch(data_path, chunk_size=DEFAULT_CHUNK_SIZE, mode="RESUME",
               fail_at_chunk=None, db_url=DB_URL, quiet=False) -> LoadResult:
    log = (lambda *a: None) if quiet else print
    mode = mode.upper()
    data_path = Path(data_path)
    control = json.loads(data_path.with_suffix(".ctl.json").read_text())
    batch_id = control["batch_id"]
    started = time.perf_counter()

    # Integrity check before touching anything: is this the exact file the bank sent?
    md5 = file_md5(data_path)
    if md5 != control["file_md5"]:
        raise RuntimeError(f"File fingerprint mismatch for {data_path.name}: the file is damaged "
                           "or was changed after the control file was written.")

    total_chunks = -(-control["row_count"] // chunk_size)  # ceiling division
    conn = psycopg2.connect(db_url)
    attempt_id = None
    try:
        attempt_no = register_batch(conn, control, md5, chunk_size, total_chunks, mode)
        with conn.cursor() as cur:
            cur.execute("SELECT chunk_no FROM etl.chunk_checkpoints WHERE batch_id = %s", (batch_id,))
            done = {r[0] for r in cur.fetchall()}
            cur.execute("INSERT INTO etl.run_attempts (batch_id, attempt_no, mode) "
                        "VALUES (%s, %s, %s) RETURNING attempt_id", (batch_id, attempt_no, mode))
            attempt_id = cur.fetchone()[0]
            cur.execute("SELECT account_id FROM core.dim_account")
            accounts = {r[0] for r in cur.fetchall()}
            cur.execute("SELECT merchant_id FROM core.dim_merchant")
            merchants = {r[0] for r in cur.fetchall()}
        conn.commit()

        log(f"{batch_id}: attempt {attempt_no}, mode {mode}, {total_chunks} chunks of {chunk_size:,}. "
            f"Already done: {sorted(done) if done else 'none'}")

        loaded_chunks = rows_loaded = rows_rejected = 0
        # EXTRACT: stream the file in chunks; never hold all 500K rows in memory.
        reader = pd.read_csv(data_path, dtype=str, keep_default_na=False, chunksize=chunk_size)
        for chunk_no, chunk in enumerate(reader, start=1):
            if chunk_no in done:
                log(f"  chunk {chunk_no:>2}: skipped (checkpoint found)")
                continue
            t0 = time.perf_counter()
            chunk["source_row"] = chunk.index + 1          # row number in the file, 1-based
            good, rejected = transform(chunk, accounts, merchants)
            try:
                n_good, n_bad = load_chunk(conn, batch_id, chunk_no, good, rejected, attempt_no,
                                           crash_here=(chunk_no == fail_at_chunk))
            except Exception:
                conn.rollback()  # undo the half-written chunk
                raise
            loaded_chunks += 1
            rows_loaded += n_good
            rows_rejected += n_bad
            log(f"  chunk {chunk_no:>2}: loaded {n_good:,} rows, rejected {n_bad:,} "
                f"({time.perf_counter() - t0:.1f}s)  -> checkpoint saved")

        with conn.cursor() as cur:
            cur.execute("UPDATE etl.batch_runs SET status = 'LOADED', finished_at = now() "
                        "WHERE batch_id = %s", (batch_id,))
            cur.execute("""UPDATE etl.run_attempts SET ended_at = now(), outcome = 'SUCCESS',
                           chunks_skipped = %s, chunks_loaded = %s WHERE attempt_id = %s""",
                        (len(done), loaded_chunks, attempt_id))
        conn.commit()
        seconds = time.perf_counter() - started
        log(f"{batch_id}: LOADED in {seconds:.1f}s ({len(done)} chunks skipped, "
            f"{loaded_chunks} loaded, {rows_loaded:,} rows in, {rows_rejected:,} rejected)")
        return LoadResult(batch_id, attempt_no, mode, len(done), loaded_chunks,
                          rows_loaded, rows_rejected, seconds)

    except Exception as exc:
        conn.rollback()
        with conn.cursor() as cur:
            cur.execute("UPDATE etl.batch_runs SET status = 'FAILED', error_message = %s "
                        "WHERE batch_id = %s", (str(exc), batch_id))
            if attempt_id:
                cur.execute("""UPDATE etl.run_attempts SET ended_at = now(), outcome = 'FAILED',
                               error_message = %s,
                               chunks_loaded = (SELECT count(*) FROM etl.chunk_checkpoints
                                                WHERE batch_id = %s AND attempt_no =
                                                  (SELECT attempt_no FROM etl.run_attempts WHERE attempt_id = %s))
                               WHERE attempt_id = %s""", (str(exc), batch_id, attempt_id, attempt_id))
        conn.commit()
        log(f"{batch_id}: FAILED - {exc}")
        raise
    finally:
        conn.close()


def main() -> None:
    p = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    p.add_argument("--file", required=True)
    p.add_argument("--mode", choices=["resume", "full"], default="resume",
                   help="resume = skip finished chunks (default); full = start over")
    p.add_argument("--chunk-size", type=int, default=DEFAULT_CHUNK_SIZE)
    p.add_argument("--fail-at-chunk", type=int, help="simulate a crash while loading this chunk")
    a = p.parse_args()
    try:
        load_batch(a.file, a.chunk_size, "FULL_RELOAD" if a.mode == "full" else "RESUME", a.fail_at_chunk)
    except Exception:
        sys.exit(1)


if __name__ == "__main__":
    main()
