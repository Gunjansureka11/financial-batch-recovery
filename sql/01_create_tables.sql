-- =============================================================================
-- 01_create_tables.sql  -  Builds every table in the "finance" database.
--
-- The database is split into 4 "schemas" (think: folders inside the drawer):
--
--   staging   - the LOADING DOCK. Rows land here first, chunk by chunk.
--               Power BI never looks here, so half-loaded data is invisible.
--   etl       - the CHECKLIST ON THE WALL. Tracks each batch, each chunk
--               (checkpoints) and every reconciliation check.
--   core      - the PANTRY. Clean, verified, permanent data in a star schema
--               (one fact table of transactions + dimension tables that
--               describe them: accounts, merchants, dates).
--   reporting - the SERVING WINDOW. Views that Power BI reads (Part 6).
--
-- Safe to re-run: it drops and recreates everything.
-- =============================================================================

DROP SCHEMA IF EXISTS reporting CASCADE;
DROP SCHEMA IF EXISTS core      CASCADE;
DROP SCHEMA IF EXISTS etl       CASCADE;
DROP SCHEMA IF EXISTS staging   CASCADE;

CREATE SCHEMA staging;
CREATE SCHEMA etl;
CREATE SCHEMA core;
CREATE SCHEMA reporting;

-- -----------------------------------------------------------------------------
-- ETL control tables (the checklist)
-- -----------------------------------------------------------------------------

-- One row per nightly file. Its status tells us where the batch is:
--   RECEIVED -> LOADING -> LOADED -> RECONCILED -> PUBLISHED
--                  \-> FAILED              \-> BLOCKED (numbers didn't match)
CREATE TABLE etl.batch_runs (
    batch_id          TEXT PRIMARY KEY,           -- e.g. BATCH-20261201
    batch_date        DATE NOT NULL,
    file_name         TEXT NOT NULL,
    file_md5          TEXT NOT NULL,              -- fingerprint of the file
    expected_rows     INTEGER NOT NULL,           -- from the control file
    expected_amount   NUMERIC(16,2) NOT NULL,     -- from the control file
    chunk_size        INTEGER NOT NULL,
    total_chunks      INTEGER NOT NULL,
    status            TEXT NOT NULL DEFAULT 'RECEIVED',
    attempts          INTEGER NOT NULL DEFAULT 0, -- how many times we tried
    first_started_at  TIMESTAMPTZ,
    last_started_at   TIMESTAMPTZ,
    finished_at       TIMESTAMPTZ,
    published_at      TIMESTAMPTZ,
    error_message     TEXT
);

-- THE CHECKPOINT TABLE. One row = "this chunk is safely saved".
-- A chunk's rows and its checkpoint row are written in ONE database
-- transaction, so either both exist or neither does. That is what makes
-- resuming safe: no chunk is ever half-saved or saved twice.
CREATE TABLE etl.chunk_checkpoints (
    batch_id        TEXT NOT NULL REFERENCES etl.batch_runs(batch_id),
    chunk_no        INTEGER NOT NULL,             -- 1, 2, 3 ...
    first_row       INTEGER NOT NULL,             -- row numbers in the file
    last_row        INTEGER NOT NULL,
    rows_loaded     INTEGER NOT NULL,
    rows_rejected   INTEGER NOT NULL,
    amount_loaded   NUMERIC(16,2) NOT NULL,
    amount_rejected NUMERIC(16,2) NOT NULL,       -- amounts of bad rows we could still read
    attempt_no      INTEGER NOT NULL,             -- which attempt saved this chunk
    completed_at    TIMESTAMPTZ NOT NULL DEFAULT now(),
    PRIMARY KEY (batch_id, chunk_no)
);

-- Every attempt to run a batch, with timings. Used to measure recovery time.
CREATE TABLE etl.run_attempts (
    attempt_id      SERIAL PRIMARY KEY,
    batch_id        TEXT NOT NULL REFERENCES etl.batch_runs(batch_id),
    attempt_no      INTEGER NOT NULL,
    mode            TEXT NOT NULL,                -- RESUME or FULL_RELOAD
    chunks_skipped  INTEGER NOT NULL DEFAULT 0,   -- already done, not redone
    chunks_loaded   INTEGER NOT NULL DEFAULT 0,
    started_at      TIMESTAMPTZ NOT NULL DEFAULT now(),
    ended_at        TIMESTAMPTZ,
    outcome         TEXT,                         -- SUCCESS / FAILED
    error_message   TEXT
);

-- Every reconciliation check and whether it passed.
CREATE TABLE etl.reconciliation_results (
    check_id     SERIAL PRIMARY KEY,
    batch_id     TEXT NOT NULL REFERENCES etl.batch_runs(batch_id),
    check_name   TEXT NOT NULL,                   -- e.g. ROW_COUNT_MATCH
    expected     TEXT,
    actual       TEXT,
    passed       BOOLEAN NOT NULL,
    checked_at   TIMESTAMPTZ NOT NULL DEFAULT now()
);

-- -----------------------------------------------------------------------------
-- Staging (the loading dock)
-- -----------------------------------------------------------------------------

-- Valid rows from the file, already cleaned and typed.
CREATE TABLE staging.transactions (
    transaction_id  TEXT NOT NULL,
    batch_id        TEXT NOT NULL,
    chunk_no        INTEGER NOT NULL,
    source_row      INTEGER NOT NULL,             -- row number in the file
    account_id      TEXT NOT NULL,
    txn_timestamp   TIMESTAMP NOT NULL,
    amount          NUMERIC(14,2) NOT NULL CHECK (amount > 0),
    currency        CHAR(3) NOT NULL,
    txn_type        TEXT NOT NULL,
    merchant_id     TEXT,
    channel         TEXT NOT NULL,
    status          TEXT NOT NULL,
    PRIMARY KEY (batch_id, transaction_id)        -- a transaction can't land twice
);

-- Bad rows we refused to load, with the reason. Nothing is silently dropped.
CREATE TABLE staging.rejected_rows (
    batch_id     TEXT NOT NULL,
    chunk_no     INTEGER NOT NULL,
    source_row   INTEGER NOT NULL,
    reason       TEXT NOT NULL,                   -- e.g. MISSING_ACCOUNT
    raw_record   JSONB NOT NULL,                  -- the original row, as-is
    PRIMARY KEY (batch_id, source_row)
);

-- -----------------------------------------------------------------------------
-- Core (the pantry): star schema
-- -----------------------------------------------------------------------------

CREATE TABLE core.dim_account (
    account_id     TEXT PRIMARY KEY,
    customer_name  TEXT NOT NULL,
    segment        TEXT NOT NULL,
    state          CHAR(2) NOT NULL,
    opened_date    DATE NOT NULL
);

CREATE TABLE core.dim_merchant (
    merchant_id    TEXT PRIMARY KEY,
    merchant_name  TEXT NOT NULL,
    category       TEXT NOT NULL
);

CREATE TABLE core.dim_date (
    date_key       INTEGER PRIMARY KEY,           -- 20261201
    full_date      DATE NOT NULL UNIQUE,
    day_name       TEXT NOT NULL,
    day_of_month   SMALLINT NOT NULL,
    month_no       SMALLINT NOT NULL,
    month_name     TEXT NOT NULL,
    quarter        SMALLINT NOT NULL,
    year           SMALLINT NOT NULL,
    is_weekend     BOOLEAN NOT NULL
);

-- The FACT table: one row per verified transaction. Only PUBLISHED batches
-- ever reach this table.
CREATE TABLE core.fact_transactions (
    transaction_id  TEXT PRIMARY KEY,
    batch_id        TEXT NOT NULL REFERENCES etl.batch_runs(batch_id),
    date_key        INTEGER NOT NULL REFERENCES core.dim_date(date_key),
    account_id      TEXT NOT NULL REFERENCES core.dim_account(account_id),
    merchant_id     TEXT REFERENCES core.dim_merchant(merchant_id),
    txn_timestamp   TIMESTAMP NOT NULL,
    amount          NUMERIC(14,2) NOT NULL,
    currency        CHAR(3) NOT NULL,
    txn_type        TEXT NOT NULL,
    channel         TEXT NOT NULL,
    status          TEXT NOT NULL
);
CREATE INDEX ix_fact_date     ON core.fact_transactions(date_key);
CREATE INDEX ix_fact_account  ON core.fact_transactions(account_id);
CREATE INDEX ix_fact_merchant ON core.fact_transactions(merchant_id);
