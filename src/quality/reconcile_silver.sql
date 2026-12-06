/* ============================================================================
 * Script:      reconcile_silver.sql
 * Layer:       Bronze -> Silver Validation
 * Sources:     bronze.raw_transactions, silver.transactions
 * Description: Reconciles row counts between Bronze and Silver in a single
 *              summary row to verify that the exact number of excess duplicate
 *              records was removed during transformation.
 *
 * Output Columns:
 *   - bronze_rows:         Total raw records in Bronze.
 *   - silver_rows:         Total cleaned, unique records in Silver.
 *   - bronze_minus_silver: Actual row count reduction after transformation.
 *   - excess_duplicates:   Expected duplicate rows removed (row_num > 1).
 *   - reconciled:          TRUE if bronze_minus_silver = excess_duplicates.
 * ============================================================================ */

WITH bronze_count AS (
    SELECT COUNT(*) AS bronze_rows
    FROM bronze.raw_transactions
),
silver_count AS (
    SELECT COUNT(*) AS silver_rows
    FROM silver.transactions
),
cleaned_raw AS (
    SELECT
        TRIM(invoice_no) AS invoice_no,
        TRIM(stock_code) AS stock_code,
        NULLIF(TRIM(description), '') AS description,
        TRIM(quantity)::INTEGER AS quantity,
        TO_TIMESTAMP(TRIM(invoice_date), 'MM/DD/YYYY HH24:MI') AS invoice_date,
        TRIM(unit_price)::NUMERIC(10, 2) AS unit_price,
        NULLIF(TRIM(customer_id), '')::INTEGER AS customer_id,
        TRIM(country) AS country,
        _loaded_at
    FROM bronze.raw_transactions
),
ranked_bronze AS (
    SELECT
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
            ORDER BY _loaded_at ASC
        ) AS row_num
    FROM cleaned_raw
),
duplicate_count AS (
    SELECT COUNT(*) AS excess_duplicates
    FROM ranked_bronze
    WHERE row_num > 1
)
SELECT
    b.bronze_rows,
    s.silver_rows,
    (b.bronze_rows - s.silver_rows) AS bronze_minus_silver,
    d.excess_duplicates,
    (b.bronze_rows - s.silver_rows) = d.excess_duplicates AS reconciled
FROM bronze_count b
CROSS JOIN silver_count s
CROSS JOIN duplicate_count d;
