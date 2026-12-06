-- =============================================================================
-- 02_reporting_views.sql  -  The "serving window": everything Power BI reads.
--
-- Power BI is given access to this schema ONLY. It cannot see staging (the
-- loading dock) or change anything. The transaction view additionally checks
-- that each row's batch is PUBLISHED, as a second safety net.
--
-- Business pages use:  fact_transactions + dim_account / dim_merchant / dim_date
-- Pipeline health page: pipeline_batches, reconciliation_checks, load_attempts,
--                       rejected_rows_summary
-- =============================================================================

CREATE OR REPLACE VIEW reporting.fact_transactions AS
SELECT f.transaction_id, f.batch_id, f.date_key, f.account_id,
       f.merchant_id, f.txn_timestamp,
       EXTRACT(HOUR FROM f.txn_timestamp)::int AS txn_hour,
       f.amount, f.currency, f.txn_type, f.channel, f.status
FROM core.fact_transactions f
JOIN etl.batch_runs b ON b.batch_id = f.batch_id
WHERE b.status = 'PUBLISHED';

CREATE OR REPLACE VIEW reporting.dim_account  AS SELECT * FROM core.dim_account;
CREATE OR REPLACE VIEW reporting.dim_merchant AS SELECT * FROM core.dim_merchant;
CREATE OR REPLACE VIEW reporting.dim_date     AS SELECT * FROM core.dim_date;

-- One row per nightly batch: where it got to and what it contained.
CREATE OR REPLACE VIEW reporting.pipeline_batches AS
SELECT b.batch_id, b.batch_date, b.status, b.attempts,
       b.expected_rows, b.expected_amount,
       coalesce(c.rows_loaded, 0)   AS rows_loaded,
       coalesce(c.rows_rejected, 0) AS rows_rejected,
       round(coalesce(c.rows_rejected, 0)::numeric / NULLIF(b.expected_rows, 0), 5) AS reject_rate,
       coalesce(c.chunks_done, 0)   AS chunks_done, b.total_chunks,
       b.first_started_at, b.finished_at, b.published_at,
       round(EXTRACT(EPOCH FROM (b.published_at - b.first_started_at))::numeric, 1) AS seconds_to_publish,
       b.error_message
FROM etl.batch_runs b
LEFT JOIN (SELECT batch_id, sum(rows_loaded) AS rows_loaded, sum(rows_rejected) AS rows_rejected,
                  count(*) AS chunks_done
           FROM etl.chunk_checkpoints GROUP BY batch_id) c USING (batch_id);

-- Every inspector check, pass or fail.
CREATE OR REPLACE VIEW reporting.reconciliation_checks AS
SELECT batch_id, check_name,
       CASE WHEN check_name LIKE 'REPORT_%' THEN 'Staging vs report' ELSE 'Source vs staging' END AS check_stage,
       expected, actual, passed, checked_at
FROM etl.reconciliation_results;

-- Every load attempt, including crashes and the retries that recovered them.
CREATE OR REPLACE VIEW reporting.load_attempts AS
SELECT batch_id, attempt_no, mode, chunks_skipped, chunks_loaded, outcome, error_message,
       started_at, ended_at,
       round(EXTRACT(EPOCH FROM (ended_at - started_at))::numeric, 2) AS seconds
FROM etl.run_attempts;

-- Why rows were rejected, per batch.
CREATE OR REPLACE VIEW reporting.rejected_rows_summary AS
SELECT batch_id, reason, count(*) AS rejected_rows
FROM staging.rejected_rows
GROUP BY batch_id, reason;
