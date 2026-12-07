/* ============================================================================
 * Script:      03_transform_silver.sql
 * Layer:       Bronze -> Silver
 * Source:      bronze.raw_transactions
 * Target:      silver.transactions
 * Description: Idempotently cleans, type-casts, and deduplicates raw
 *              transaction records into the Silver layer.
 *
 * Key Transformations:
 *   1. Idempotency: Deletes existing target records matching current Bronze
 *      batches (_batch_id) before inserting.
 *   2. Cleaning & Casting: Trims whitespace, converts empty strings to NULL,
 *      and casts columns to strict data types (INTEGER, NUMERIC, TIMESTAMPTZ).
 *   3. Deduplication: Keeps the earliest ingested occurrence (row_num = 1)
 *      for identical business keys ordered by _bronze_loaded_at ASC.
 * ============================================================================ */

BEGIN;

DELETE FROM silver.transactions
WHERE _batch_id IN (SELECT DISTINCT _batch_id FROM bronze.raw_transactions);

WITH cleaned_raw AS (
    SELECT
        TRIM(invoice_no) AS invoice_no,
        TRIM(stock_code) AS stock_code,
        NULLIF(TRIM(description), '') AS description,
        TRIM(quantity)::INTEGER AS quantity,
        TO_TIMESTAMP(TRIM(invoice_date), 'MM/DD/YYYY HH24:MI') AS invoice_date,
        TRIM(unit_price)::NUMERIC(10, 2) AS unit_price,
        NULLIF(TRIM(customer_id), '')::INTEGER AS customer_id,
        TRIM(country) AS country,
        ROUND((TRIM(quantity)::INTEGER * TRIM(unit_price)::NUMERIC(10, 2)), 2) AS total_amount,
        CASE
            WHEN TRIM(invoice_no) LIKE 'C%' THEN 'cancellation'
            WHEN TRIM(invoice_no) LIKE 'A%' THEN 'adjustment'
            WHEN TRIM(quantity)::INTEGER < 0 THEN 'return'
            ELSE 'sale'
        END AS transaction_type,
        CASE
            WHEN UPPER(TRIM(stock_code)) IN (
                'POST', 'DOT', 'C2', 'M', 'BANK CHARGES',
                'D', 'CRUK', 'AMAZONFEE', 'B', 'S'
            ) THEN FALSE
            ELSE TRUE
        END AS is_merchandise,
        _batch_id,
        _source_file,
        _loaded_at AS _bronze_loaded_at
    FROM bronze.raw_transactions
),
deduplicated AS (
    SELECT
        invoice_no,
        stock_code,
        description,
        quantity,
        invoice_date,
        unit_price,
        customer_id,
        country,
        total_amount,
        transaction_type,
        is_merchandise,
        _batch_id,
        _source_file,
        _bronze_loaded_at,
        ROW_NUMBER() OVER (
            PARTITION BY
                invoice_no,
                stock_code,
                description,
                quantity,
                invoice_date,
                unit_price,
                customer_id,
                country
            ORDER BY _bronze_loaded_at ASC
        ) AS row_num
    FROM cleaned_raw
)
INSERT INTO silver.transactions (
    invoice_no,
    stock_code,
    description,
    quantity,
    invoice_date,
    unit_price,
    customer_id,
    country,
    total_amount,
    transaction_type,
    is_merchandise,
    _batch_id,
    _source_file,
    _bronze_loaded_at
)
SELECT
    invoice_no,
    stock_code,
    description,
    quantity,
    invoice_date,
    unit_price,
    customer_id,
    country,
    total_amount,
    transaction_type,
    is_merchandise,
    _batch_id,
    _source_file,
    _bronze_loaded_at
FROM deduplicated
WHERE row_num = 1;

COMMIT;
