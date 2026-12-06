"""
measure_recovery.py  -  Measures how much faster checkpoint RESUME recovers from a
crash than a FULL RELOAD (starting over from row 1).

For each crash position (chunk 1 .. 10):
    1. crash the load while it writes chunk k
    2. time the recovery attempt, two ways:
         FULL RELOAD - throw away progress and reload all 10 chunks
         RESUME      - skip the k-1 checkpointed chunks, load the rest
    3. repeat 5 times and keep the median (so one slow run can't skew it)

The headline number assumes a crash is equally likely at any chunk, so it
averages over all 10 positions. Only the recovery attempt is timed; the
time spent before the crash is lost either way.

Usage:  python tests/measure_recovery.py
"""
import json
import statistics
import sys
import time
from pathlib import Path

PROJECT_DIR = Path(__file__).resolve().parent.parent
sys.path.insert(0, str(PROJECT_DIR / "src"))
sys.path.insert(0, str(PROJECT_DIR / "tests"))

import psycopg2                                                    # noqa: E402

from etl_loader import SimulatedCrash, load_batch                  # noqa: E402
from failure_scenarios import (DB_URL, MAIN_BATCH, MAIN_DATE,       # noqa: E402
                               fresh_files, prepare, reset_batch)
from publish import publish_batch                                   # noqa: E402
from reconcile import reconcile_batch                               # noqa: E402

REPEATS = 5
RESULTS_JSON = PROJECT_DIR / "docs" / "recovery_results.json"


def tidy_tables() -> None:
    """The test resets delete 500K rows again and again. VACUUM clears those deleted
    rows so leftover clean-up work doesn't randomly slow down a timed run."""
    conn = psycopg2.connect(DB_URL)
    conn.autocommit = True
    with conn.cursor() as cur:
        for table in ("staging.transactions", "staging.rejected_rows", "etl.chunk_checkpoints",
                      "core.fact_transactions"):
            cur.execute(f"VACUUM ANALYZE {table}")
    conn.close()


def crash_then_recover(k: int, mode: str) -> float:
    reset_batch(MAIN_BATCH)
    tidy_tables()
    path = fresh_files(MAIN_DATE)
    try:
        load_batch(path, fail_at_chunk=k, quiet=True)
    except SimulatedCrash:
        pass
    t0 = time.perf_counter()
    load_batch(path, mode=mode, quiet=True)
    return time.perf_counter() - t0


def downstream_seconds() -> float:
    """Reconcile + publish time. The same for both recovery methods."""
    times = []
    for _ in range(REPEATS):
        reset_batch(MAIN_BATCH)
        tidy_tables()
        load_batch(fresh_files(MAIN_DATE), quiet=True)
        t0 = time.perf_counter()
        reconcile_batch(MAIN_BATCH, quiet=True)
        publish_batch(MAIN_BATCH, quiet=True)
        times.append(time.perf_counter() - t0)
    return statistics.median(times)


def main() -> None:
    prepare()
    rows = []
    print(f"{'crash at':>9} | {'full reload':>11} | {'resume':>7} | {'saved':>6}")
    for k in range(1, 11):
        full = statistics.median(crash_then_recover(k, "FULL_RELOAD") for _ in range(REPEATS))
        resume = statistics.median(crash_then_recover(k, "RESUME") for _ in range(REPEATS))
        saved = 1 - resume / full
        rows.append({"crash_at_chunk": k, "chunks_skipped": k - 1, "full_reload_s": round(full, 2),
                     "resume_s": round(resume, 2), "saved_pct": round(saved * 100, 1)})
        print(f"{'chunk ' + str(k):>9} | {full:>10.2f}s | {resume:>6.2f}s | {saved:>6.1%}")

    avg_full = statistics.mean(r["full_reload_s"] for r in rows)
    avg_resume = statistics.mean(r["resume_s"] for r in rows)
    load_saving = 1 - avg_resume / avg_full
    down = downstream_seconds()
    e2e_saving = 1 - (avg_resume + down) / (avg_full + down)
    reset_batch(MAIN_BATCH)

    print(f"\nAverage over all crash points: full reload {avg_full:.2f}s vs resume {avg_resume:.2f}s")
    print(f"  -> load recovery time reduced by {load_saving:.1%}")
    print(f"  -> including reconcile + publish ({down:.2f}s, same either way): "
          f"reduced by {e2e_saving:.1%}")

    RESULTS_JSON.parent.mkdir(exist_ok=True)
    RESULTS_JSON.write_text(json.dumps({
        "repeats_per_point": REPEATS, "rows_per_batch": 500_000, "chunks": 10, "per_crash_point": rows,
        "avg_full_reload_s": round(avg_full, 2), "avg_resume_s": round(avg_resume, 2),
        "load_recovery_saving_pct": round(load_saving * 100, 1),
        "downstream_s": round(down, 2), "end_to_end_saving_pct": round(e2e_saving * 100, 1),
    }, indent=2))


if __name__ == "__main__":
    main()
