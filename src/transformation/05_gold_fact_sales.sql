/* ============================================================================
 * Script:      05_gold_fact_sales.sql
 * Layer:       Silver -> Gold (Fact Table)
 * Sources:     silver.transactions, gold.dim_date, gold.dim_customer, gold.dim_product
 * Target:      gold.fact_sales
 * Grain:       One row per deduplicated invoice line item from silver.transactions.
 * Description: Idempotently creates and populates the central star-schema fact
 *              table with strict foreign key constraints, indexes, and guest
 *              customer mapping via COALESCE(customer_id, -1).
 * ============================================================================ */

BEGIN;

-- Create Fact Table with Strict Foreign Keys
CREATE TABLE IF NOT EXISTS gold.fact_sales (
    sales_key          BIGSERIAL PRIMARY KEY,
    date_key           INTEGER NOT NULL REFERENCES gold.dim_date(date_key),
    customer_key       INTEGER NOT NULL REFERENCES gold.dim_customer(customer_key),
    product_key        INTEGER NOT NULL REFERENCES gold.dim_product(product_key),
    invoice_no         TEXT NOT NULL,
    invoice_timestamp  TIMESTAMPTZ NOT NULL,
    transaction_type   TEXT NOT NULL,
    is_merchandise     BOOLEAN NOT NULL,
    quantity           INTEGER NOT NULL,
    unit_price         NUMERIC(10, 2) NOT NULL,
    total_amount       NUMERIC(12, 2) NOT NULL,
    _batch_id          TEXT NOT NULL,
    _gold_loaded_at    TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

-- Create Foreign Key & Lineage Indexes
CREATE INDEX IF NOT EXISTS idx_fact_sales_date_key
    ON gold.fact_sales (date_key);

CREATE INDEX IF NOT EXISTS idx_fact_sales_customer_key
    ON gold.fact_sales (customer_key);

CREATE INDEX IF NOT EXISTS idx_fact_sales_product_key
    ON gold.fact_sales (product_key);

CREATE INDEX IF NOT EXISTS idx_fact_sales_batch_id
    ON gold.fact_sales (_batch_id);

-- Idempotency: Remove existing rows for batches being re-processed
DELETE FROM gold.fact_sales
WHERE _batch_id IN (SELECT DISTINCT _batch_id FROM silver.transactions);

-- Populate Fact Table by Joining Silver to Gold Dimensions
INSERT INTO gold.fact_sales (
    date_key,
    customer_key,
    product_key,
    invoice_no,
    invoice_timestamp,
    transaction_type,
    is_merchandise,
    quantity,
    unit_price,
    total_amount,
    _batch_id
)
SELECT
    d.date_key,
    c.customer_key,
    p.product_key,
    s.invoice_no,
    s.invoice_date AS invoice_timestamp,
    s.transaction_type,
    s.is_merchandise,
    s.quantity,
    s.unit_price,
    s.total_amount,
    s._batch_id
FROM silver.transactions s
JOIN gold.dim_date d
    ON TO_CHAR(s.invoice_date, 'YYYYMMDD')::INTEGER = d.date_key
JOIN gold.dim_customer c
    ON COALESCE(s.customer_id, -1) = c.customer_id
JOIN gold.dim_product p
    ON s.stock_code = p.stock_code;

COMMIT;
