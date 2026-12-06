/* ============================================================================
 * Script:      silver_hygiene_checks.sql
 * Layer:       Silver Data Quality & Hygiene Proofs
 * Source:      silver.transactions
 * Description: Executes three data quality assertions on the Silver layer:
 *   1. Deduplication Proof: Confirms zero exact duplicates across the 8
 *      business columns (expected: 0).
 *   2. Whitespace & Empty String Proof: Confirms zero untrimmed descriptions
 *      or empty strings remain (expected: 0, 0).
 *   3. Date Sanity Proof: Verifies MIN and MAX invoice_date fall within the
 *      expected Dec 1, 2010 – Dec 9, 2011 range without month/day swaps.
 * ============================================================================ */

-- 1. Duplicates are gone (Expected: 0)
WITH ranked_silver AS (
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
            ORDER BY _bronze_loaded_at ASC
        ) AS row_num
    FROM silver.transactions
)
SELECT COUNT(*) AS remaining_duplicates
FROM ranked_silver
WHERE row_num > 1;

-- 2. Whitespace and empty strings are gone (Expected: 0, 0)
SELECT
    COUNT(*) FILTER (WHERE description != TRIM(description)) AS whitespace_count,
    COUNT(*) FILTER (WHERE description = '') AS empty_string_count
FROM silver.transactions;

-- 3. Date sanity check (Expected: ~2010-12-01 to ~2011-12-09)
SELECT
    MIN(invoice_date) AS min_date,
    MAX(invoice_date) AS max_date
FROM silver.transactions;
