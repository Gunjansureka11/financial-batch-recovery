"""
financial_batch_pipeline  -  The Airflow workflow ("DAG") that runs the whole
nightly process, in order, with automatic retries.

    wait_for_file  ->  load_with_checkpoints  ->  reconcile  ->  publish  ->  verify_report

  wait_for_file          Waits until tonight's CSV and its control file exist.
  load_with_checkpoints  Runs etl_loader in RESUME mode. If it crashes, Airflow
                         retries it automatically; each retry skips the chunks
                         that are already checkpointed.
  reconcile              The inspector. If any check fails the batch is BLOCKED,
                         this task fails, and publish never runs.
  publish                Moves the approved batch into the table Power BI reads.
  verify_report          Confirms the report table matches the approved data.

Schedule: every night at 02:00 it processes the previous day's file.
Manual run for a specific day (from the Airflow UI "Trigger" button, or CLI):
    airflow dags trigger financial_batch_pipeline --conf '{"batch_date": "2026-12-01"}'
Add "simulate_crash_at_chunk": 6 to make the FIRST load attempt crash on purpose.
"""
import logging
import sys
from datetime import date, datetime, timedelta
from pathlib import Path

from airflow.sdk import Param, dag, get_current_context, task

PROJECT_DIR = Path(__file__).resolve().parent.parent
sys.path.insert(0, str(PROJECT_DIR / "src"))   # so we can import our own modules

INCOMING_DIR = PROJECT_DIR / "data" / "incoming"
log = logging.getLogger(__name__)


def _batch_date() -> str:
    """The business day to process: the 'batch_date' param if given, else yesterday."""
    ctx = get_current_context()
    if ctx["params"].get("batch_date"):
        return ctx["params"]["batch_date"]
    return (ctx["dag_run"].run_after - timedelta(days=1)).date().isoformat()


def _alert(context) -> None:
    """Called when a task gives up. In a real bank this would page the on-call engineer."""
    ti = context["ti"]
    log.error("ALERT: %s failed for run %s after %s attempt(s). Batch held back from reports.",
              ti.task_id, ti.run_id, ti.try_number)


@dag(
    dag_id="financial_batch_pipeline",
    description="Nightly financial batch: checkpointed load, reconciliation, publish",
    schedule="0 2 * * *",
    start_date=datetime(2026, 12, 1),
    catchup=False,
    max_active_runs=1,               # never run two loads of the same pipeline at once
    tags=["finance", "etl"],
    params={
        "batch_date": Param(None, type=["null", "string"], format="date",
                            description="Business date to load (YYYY-MM-DD). Empty = yesterday."),
        "simulate_crash_at_chunk": Param(0, type="integer", minimum=0,
                                         description="Testing only: crash the FIRST load attempt in this chunk."),
    },
    default_args={"on_failure_callback": _alert},
)
def financial_batch_pipeline():

    @task.sensor(poke_interval=60, timeout=60 * 60, mode="reschedule", soft_fail=True)
    def wait_for_file() -> bool:
        """Succeed once the data file and control file have both arrived."""
        d = _batch_date()
        data = INCOMING_DIR / f"transactions_{d}.csv"
        ready = data.exists() and data.with_suffix(".ctl.json").exists()
        log.info("Looking for %s: %s", data.name, "found" if ready else "not yet")
        return ready

    @task(retries=3, retry_delay=timedelta(seconds=20))
    def load_with_checkpoints() -> str:
        from etl_loader import load_batch
        ctx = get_current_context()
        d = _batch_date()
        crash_at = ctx["params"].get("simulate_crash_at_chunk") or None
        try_number = ctx["ti"].try_number
        if crash_at and try_number > 1:
            crash_at = None            # only the first attempt crashes; retries run normally
        log.info("Attempt %s: loading %s (simulated crash at chunk: %s)", try_number, d, crash_at)
        result = load_batch(INCOMING_DIR / f"transactions_{d}.csv", mode="RESUME",
                            fail_at_chunk=crash_at)
        log.info("Skipped %s chunks, loaded %s chunks, %s rows in, %s rejected",
                 result.chunks_skipped, result.chunks_loaded, result.rows_loaded, result.rows_rejected)
        return result.batch_id

    @task(retries=0)   # a failed reconciliation is a data problem: retrying won't fix it
    def reconcile(batch_id: str) -> str:
        from reconcile import reconcile_batch
        reconcile_batch(batch_id)
        return batch_id

    @task(retries=2, retry_delay=timedelta(seconds=20))
    def publish(batch_id: str) -> str:
        from publish import publish_batch
        publish_batch(batch_id)
        return batch_id

    @task(retries=0)
    def verify_report(batch_id: str) -> None:
        from reconcile import verify_report as verify
        verify(batch_id)

    batch_id = load_with_checkpoints()
    wait_for_file() >> batch_id
    verify_report(publish(reconcile(batch_id)))


financial_batch_pipeline()
