/* ============================================================================
 * Script:      02_silver_Scheam.sql
 * Layer:       Silver (Cleansed & Typed Data)
 * Target:      silver.transactions
 * Description: Initializes the 'silver' schema and creates the cleaned
 *              transactions table with enforced data types, nullability
 *              constraints, audit metadata columns, and a batch ID index.
 * ============================================================================ */

CREATE SCHEMA IF NOT EXISTS silver;

CREATE TABLE IF NOT EXISTS silver.transactions(
    invoice_no TEXT NOT NULL,
    stock_code TEXT NOT NULL,
    description TEXT,
    quantity INT NOT NULL,
    invoice_date TIMESTAMPTZ NOT NULL,
    unit_price NUMERIC(10, 2) NOT NULL,
    customer_id INT,
    country TEXT NOT NULL,
    total_amount NUMERIC(12, 2) NOT NULL,
    transaction_type TEXT NOT NULL,
    is_merchandise BOOLEAN NOT NULL,
    _batch_id TEXT NOT NULL,
    _source_file TEXT NOT NULL,
    _bronze_loaded_at TIMESTAMPTZ NOT NULL,
    _silver_loaded_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

CREATE INDEX IF NOT EXISTS idx_silver_transactions_batch_id
    ON silver.transactions(_batch_id);
