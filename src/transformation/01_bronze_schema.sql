-- ============================================================================
-- Schema & Table: bronze.raw_transactions
-- Purpose:        Raw landing table for retail transaction CSV extracts.
-- Design Notes:   All business columns are stored as TEXT to prevent load
--                 failures on dirty data; type casting happens in Silver.
-- ============================================================================

CREATE SCHEMA IF NOT EXISTS bronze;

CREATE TABLE IF NOT EXISTS bronze.raw_transactions(
    invoice_no TEXT,
    stock_code TEXT,
    description TEXT,
    quantity TEXT,
    invoice_date TEXT,
    unit_price TEXT,
    customer_id TEXT,
    country TEXT,

    -- Ingestion audit metadata
    _batch_id TEXT NOT NULL,
    _source_file TEXT NOT NULL,
    _loaded_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

CREATE INDEX IF NOT EXISTS idx_raw_transactions_batch_id
    ON bronze.raw_transactions(_batch_id);
