"""
failure_scenarios.py  -  Breaks the pipeline 20 different ways and checks the
GOLDEN RULE after each one:

    The report table (core.fact_transactions) must end up holding either the
    complete, correct batch or nothing at all - never partial, duplicated or
    wrong data.

Two kinds of scenario:
  RECOVER - an infrastructure failure (crash, kill, lost connection, re-run).
            Expected: the pipeline recovers by itself and publishes exactly
            the correct data.
  BLOCK   - a data integrity problem (tampered file, wrong totals, edited
            rows, too many bad rows, missing file). Expected: nothing is
            published, and publish refuses to run.

The tests use their own batches (dates in November 2026) and files under
data/test/, so the real December data is never touched.

Usage:  python tests/failure_scenarios.py
"""
import hashlib
import json
import os
import shutil
import signal
import subprocess
import sys
import threading
import time
from datetime import date
from decimal import Decimal
from pathlib import Path

import psycopg2

PROJECT_DIR = Path(__file__).resolve().parent.parent
sys.path.insert(0, str(PROJECT_DIR / "src"))

from etl_loader import SimulatedCrash, load_batch          # noqa: E402
from generate_data import make_batch                       # noqa: E402
from publish import NotApproved, publish_batch             # noqa: E402
from reconcile import ReconciliationFailed, reconcile_batch, verify_report  # noqa: E402

DB_URL = os.environ.get("AIRFLOW_CONN_FINANCE_DB", "postgresql://postgres@localhost:5432/finance")
TEST_DIR = PROJECT_DIR / "data" / "test"
PRISTINE_DIR = TEST_DIR / "pristine"
WORK_DIR = TEST_DIR / "work"
RESULTS_JSON = PROJECT_DIR / "docs" / "failure_results.json"

MAIN_DATE = date(2026, 11, 1)        # normal test batch (0.3% bad rows)
DIRTY_DATE = date(2026, 11, 2)       # batch with 2% bad rows (scenario 19)
MAIN_BATCH = "BATCH-20261101"
DIRTY_BATCH = "BATCH-20261102"
MAX_LOAD_ATTEMPTS = 4                # same as Airflow: 1 try + 3 retries


# ---------------------------------------------------------------------------
# Helpers
# ---------------------------------------------------------------------------
def db():
    conn = psycopg2.connect(DB_URL)
    conn.autocommit = True
    return conn


def sql(query, params=()):
    conn = db()
    try:
        with conn.cursor() as cur:
            cur.execute(query, params)
            return cur.fetchall() if cur.description else None
    finally:
        conn.close()


def reset_batch(batch_id):
    """Remove every trace of a test batch so each scenario starts clean."""
    for table in ("core.fact_transactions", "etl.reconciliation_results", "etl.chunk_checkpoints",
                  "etl.run_attempts", "staging.transactions", "staging.rejected_rows",
                  "etl.batch_runs"):
        sql(f"DELETE FROM {table} WHERE batch_id = %s", (batch_id,))


def fresh_files(batch_date) -> Path:
    """Copy the untouched test files into a work folder the scenario may damage."""
    WORK_DIR.mkdir(parents=True, exist_ok=True)
    name = f"transactions_{batch_date.isoformat()}"
    for suffix in (".csv", ".ctl.json"):
        shutil.copy(PRISTINE_DIR / f"{name}{suffix}", WORK_DIR / f"{name}{suffix}")
    return WORK_DIR / f"{name}.csv"


def set_control(path: Path, **changes):
    ctl_path = path.with_suffix(".ctl.json")
    ctl = json.loads(ctl_path.read_text())
    ctl.update(changes)
    ctl_path.write_text(json.dumps(ctl, indent=2))


def md5_of(path: Path) -> str:
    return hashlib.md5(path.read_bytes()).hexdigest()


def checkpoints(batch_id) -> int:
    return sql("SELECT count(*) FROM etl.chunk_checkpoints WHERE batch_id = %s", (batch_id,))[0][0]


def report_state(batch_id):
    """What the dashboard would see for this batch: (rows, total amount, distinct ids)."""
    rows, amount, ids = sql("""SELECT count(*), coalesce(sum(amount), 0), count(DISTINCT transaction_id)
                               FROM core.fact_transactions WHERE batch_id = %s""", (batch_id,))[0]
    return rows, Decimal(amount), ids


def recover(path: Path) -> str:
    """Do what Airflow does: retry the load (resume mode), then reconcile, publish, verify.

    Returns the final outcome as text. Never raises."""
    last_error = None
    for _ in range(MAX_LOAD_ATTEMPTS):
        try:
            load_batch(path, mode="RESUME", quiet=True)
            break
        except Exception as e:  # noqa: BLE001 - we want to record any failure
            last_error = e
    else:
        return f"LOAD FAILED x{MAX_LOAD_ATTEMPTS}: {type(last_error).__name__}: {str(last_error)[:80]}"
    batch_id = json.loads(path.with_suffix(".ctl.json").read_text())["batch_id"]
    try:
        reconcile_batch(batch_id, quiet=True)
    except ReconciliationFailed as e:
        return f"BLOCKED: {str(e).split('blocked: ')[-1]}"
    publish_batch(batch_id, quiet=True)
    verify_report(batch_id, quiet=True)
    return "PUBLISHED"


def publish_refused(batch_id) -> bool:
    """Try to force-publish a batch that should not be publishable."""
    try:
        publish_batch(batch_id, quiet=True)
        return False
    except NotApproved:
        return True


# ---------------------------------------------------------------------------
# The 20 scenarios. Each returns (expected, outcome_text). expected is
# "RECOVER" or "BLOCK"; the golden rule check happens in run_all().
# ---------------------------------------------------------------------------
def crash_at(k):
    def scenario():
        p = fresh_files(MAIN_DATE)
        try:
            load_batch(p, fail_at_chunk=k, quiet=True)
        except SimulatedCrash:
            pass
        saved = checkpoints(MAIN_BATCH)
        return "RECOVER", f"crashed with {saved} chunks saved -> {recover(p)}"
    scenario.__doc__ = f"Crash while writing chunk {k}"
    return scenario


def hard_kill():
    """Process killed instantly (kill -9) mid-load"""
    p = fresh_files(MAIN_DATE)
    proc = subprocess.Popen([sys.executable, str(PROJECT_DIR / "src" / "etl_loader.py"), "--file", str(p)],
                            stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL)
    while checkpoints(MAIN_BATCH) < 3 and proc.poll() is None:
        time.sleep(0.02)
    if proc.poll() is not None:
        return "RECOVER", "INVALID: load finished before it could be killed"
    os.kill(proc.pid, signal.SIGKILL)
    proc.wait()
    status = sql("SELECT status FROM etl.batch_runs WHERE batch_id = %s", (MAIN_BATCH,))[0][0]
    return "RECOVER", (f"killed with {checkpoints(MAIN_BATCH)} chunks saved, status left as {status} "
                       f"-> {recover(p)}")


def connection_cut():
    """Database connection terminated mid-load"""
    p = fresh_files(MAIN_DATE)
    errors = []

    def victim():
        try:
            load_batch(p, quiet=True, db_url=DB_URL + "?application_name=etl_victim")
        except Exception as e:  # noqa: BLE001
            errors.append(e)

    t = threading.Thread(target=victim)
    t.start()
    while checkpoints(MAIN_BATCH) < 4 and t.is_alive():
        time.sleep(0.02)
    sql("SELECT pg_terminate_backend(pid) FROM pg_stat_activity WHERE application_name = 'etl_victim'")
    t.join()
    if not errors:
        return "RECOVER", "INVALID: load finished before the connection was cut"
    return "RECOVER", (f"connection cut ({type(errors[0]).__name__}) with {checkpoints(MAIN_BATCH)} "
                       f"chunks saved -> {recover(p)}")


def two_crashes():
    """Two crashes in a row (chunk 3, then chunk 7)"""
    p = fresh_files(MAIN_DATE)
    for k in (3, 7):
        try:
            load_batch(p, fail_at_chunk=k, quiet=True)
        except SimulatedCrash:
            pass
    return "RECOVER", f"after 2 crashes {checkpoints(MAIN_BATCH)} chunks saved -> {recover(p)}"


def crash_before_marked_done():
    """Crash after the last chunk, before the batch is marked LOADED"""
    p = fresh_files(MAIN_DATE)
    load_batch(p, quiet=True)
    sql("UPDATE etl.batch_runs SET status = 'LOADING', finished_at = NULL WHERE batch_id = %s", (MAIN_BATCH,))
    try:
        reconcile_batch(MAIN_BATCH, quiet=True)
        early = "reconcile ACCEPTED an unfinished batch"
    except ReconciliationFailed:
        early = "reconcile refused the unfinished batch"
    return "RECOVER", f"{early} -> {recover(p)}"


def run_twice():
    """Whole batch processed twice (full reload of a published batch)"""
    p = fresh_files(MAIN_DATE)
    first = recover(p)
    load_batch(p, mode="FULL_RELOAD", quiet=True)
    reconcile_batch(MAIN_BATCH, quiet=True)
    publish_batch(MAIN_BATCH, quiet=True)
    verify_report(MAIN_BATCH, quiet=True)
    return "RECOVER", f"first run {first}, then full re-run -> PUBLISHED"


def publish_twice():
    """Publish step run twice"""
    p = fresh_files(MAIN_DATE)
    first = recover(p)
    publish_batch(MAIN_BATCH, quiet=True)
    verify_report(MAIN_BATCH, quiet=True)
    return "RECOVER", f"first run {first}, then publish repeated -> PUBLISHED"


def file_altered():
    """File altered after the bank sent it (one amount changed)"""
    p = fresh_files(MAIN_DATE)
    lines = p.read_text().splitlines(keepends=True)
    parts = lines[1].split(",")
    parts[3] = f"{Decimal(parts[3]) + 1000:.2f}"          # +$1,000 on row 1
    lines[1] = ",".join(parts)
    p.write_text("".join(lines))
    return "BLOCK", recover(p)


def file_truncated():
    """File cut short (last 1,000 rows missing; fingerprint updated to match)"""
    p = fresh_files(MAIN_DATE)
    lines = p.read_text().splitlines(keepends=True)
    p.write_text("".join(lines[:-1000]))
    set_control(p, file_md5=md5_of(p))                    # so only reconciliation can catch it
    return "BLOCK", recover(p)


def control_total_wrong():
    """Bank's control file reports a different dollar total (+$100)"""
    p = fresh_files(MAIN_DATE)
    ctl = json.loads(p.with_suffix(".ctl.json").read_text())
    set_control(p, total_amount=round(ctl["total_amount"] + 100, 2))
    return "BLOCK", recover(p)


def _load_then_tamper(tamper_sql, params=()):
    p = fresh_files(MAIN_DATE)
    load_batch(p, quiet=True)
    sql(tamper_sql, params)
    try:
        reconcile_batch(MAIN_BATCH, quiet=True)
        return "reconcile PASSED tampered data"
    except ReconciliationFailed as e:
        return f"BLOCKED: {str(e).split('blocked: ')[-1]}"


def row_deleted():
    """A loaded row deleted behind the pipeline's back"""
    return "BLOCK", _load_then_tamper("""DELETE FROM staging.transactions WHERE batch_id = %s AND
        transaction_id = (SELECT max(transaction_id) FROM staging.transactions WHERE batch_id = %s)""",
                                      (MAIN_BATCH, MAIN_BATCH))


def amount_changed():
    """A loaded row's amount changed by one cent"""
    return "BLOCK", _load_then_tamper("""UPDATE staging.transactions SET amount = amount + 0.01
        WHERE batch_id = %s AND transaction_id = (SELECT min(transaction_id) FROM staging.transactions
        WHERE batch_id = %s)""", (MAIN_BATCH, MAIN_BATCH))


def fake_row_added():
    """A fake extra transaction slipped into the loaded data"""
    return "BLOCK", _load_then_tamper("""INSERT INTO staging.transactions VALUES
        ('TXN-FAKE-0000001', %s, 5, 999999, 'ACC-100000', '2026-11-01 12:00:00', 9999.00, 'USD',
         'TRANSFER', NULL, 'ONLINE', 'COMPLETED')""", (MAIN_BATCH,))


def checkpoint_lost():
    """A checkpoint row lost while its chunk's data is still there"""
    p = fresh_files(MAIN_DATE)
    load_batch(p, quiet=True)
    sql("DELETE FROM etl.chunk_checkpoints WHERE batch_id = %s AND chunk_no = 4", (MAIN_BATCH,))
    return "RECOVER", f"chunk 4 re-done from scratch -> {recover(p)}"


def too_many_bad_rows():
    """Source sends 2% bad rows (limit is 1%)"""
    p = fresh_files(DIRTY_DATE)
    return "BLOCK", recover(p)


def file_never_arrives():
    """Tonight's file never arrives"""
    p = fresh_files(MAIN_DATE)
    p.unlink()
    p.with_suffix(".ctl.json").unlink()
    return "BLOCK", recover(p)


SCENARIOS = [crash_at(1), crash_at(3), crash_at(5), crash_at(8), crash_at(10),
             hard_kill, connection_cut, two_crashes, crash_before_marked_done, run_twice,
             publish_twice, file_altered, file_truncated, control_total_wrong, row_deleted,
             amount_changed, fake_row_added, checkpoint_lost, too_many_bad_rows, file_never_arrives]


# ---------------------------------------------------------------------------
# Runner
# ---------------------------------------------------------------------------
def prepare():
    """Create the test files once and learn the correct answer from a clean run."""
    PRISTINE_DIR.mkdir(parents=True, exist_ok=True)
    if not (PRISTINE_DIR / f"transactions_{MAIN_DATE}.csv").exists():
        make_batch(MAIN_DATE, 500_000, out_dir=PRISTINE_DIR, quiet=True)
        make_batch(DIRTY_DATE, 500_000, dirty_rate=0.02, out_dir=PRISTINE_DIR, quiet=True)
    reset_batch(MAIN_BATCH)
    outcome = recover(fresh_files(MAIN_DATE))
    assert outcome == "PUBLISHED", f"baseline run failed: {outcome}"
    truth = report_state(MAIN_BATCH)
    print(f"Correct answer (from a clean run): {truth[0]:,} rows, ${truth[1]:,} in the report table\n")
    return truth


def run_all():
    truth = prepare()
    results = []
    for i, scenario in enumerate(SCENARIOS, start=1):
        reset_batch(MAIN_BATCH)
        reset_batch(DIRTY_BATCH)
        t0 = time.perf_counter()
        try:
            expected, outcome = scenario()
        except Exception as e:  # noqa: BLE001 - an unexpected error is itself a result
            expected, outcome = "?", f"UNEXPECTED {type(e).__name__}: {e}"
        batch = DIRTY_BATCH if scenario is too_many_bad_rows else MAIN_BATCH
        rows, amount, ids = report_state(batch)

        if expected == "RECOVER":
            passed = (rows, amount, ids) == truth and outcome.endswith("PUBLISHED") \
                     and "INVALID" not in outcome and "ACCEPTED" not in outcome
            report = "complete & correct" if (rows, amount, ids) == truth else f"{rows:,} rows (WRONG)"
        elif expected == "BLOCK":
            refused = publish_refused(batch)
            rows, amount, ids = report_state(batch)       # re-check after the forced publish attempt
            passed = rows == 0 and refused and "PASSED tampered" not in outcome
            report = "empty (nothing published)" if rows == 0 else f"{rows:,} rows (LEAKED)"
        else:
            passed, report = False, "n/a"

        results.append({"no": i, "scenario": scenario.__doc__, "expected": expected,
                        "outcome": outcome, "report_table": report, "passed": passed,
                        "seconds": round(time.perf_counter() - t0, 1)})
        print(f"{i:>2}. {'PASS' if passed else 'FAIL'}  [{expected:<7}] {scenario.__doc__}")
        print(f"      {outcome}")
        print(f"      report table: {report}")

    reset_batch(MAIN_BATCH)
    reset_batch(DIRTY_BATCH)
    passed = sum(r["passed"] for r in results)
    print(f"\n{passed}/{len(results)} scenarios passed the golden rule")
    RESULTS_JSON.parent.mkdir(exist_ok=True)
    RESULTS_JSON.write_text(json.dumps({"truth_rows": truth[0], "truth_amount": str(truth[1]),
                                        "results": results}, indent=2))
    return passed == len(results)


if __name__ == "__main__":
    sys.exit(0 if run_all() else 1)
