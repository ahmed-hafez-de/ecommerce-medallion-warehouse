/* ============================================================================
 * Script:      verify_gold_dimensions.sql
 * Layer:       Gold (Data Quality & Referential Integrity Validation)
 * Targets:     gold.dim_date, gold.dim_customer, gold.dim_product
 * Description: Validates surrogate/natural key uniqueness across all Gold
 *              dimension tables, verifies the synthetic -1 guest member, and
 *              confirms 100% referential coverage against silver.transactions.
 *
 * Checks Included:
 *   1. Uniqueness Assertions: Zero duplicate surrogate keys and zero duplicate
 *      business keys across dim_date, dim_customer, and dim_product.
 *   2. Coverage Assertions: Confirms every product, non-null customer, and
 *      invoice date in silver.transactions maps cleanly to a Gold dimension.
 *   3. Synthetic Guest Check: Confirms customer_key = -1 exists with
 *      customer_id = -1 and customer_type = 'GUEST'.
 * ============================================================================ */

-- 1. Uniqueness, Coverage & Synthetic Record Assertions (Expected: 0 failed_rows)
SELECT 'Check 1a: dim_date duplicate date_key' AS check_name,
       COUNT(*) - COUNT(DISTINCT date_key) AS failed_rows
FROM gold.dim_date

UNION ALL

SELECT 'Check 1b: dim_date duplicate full_date',
       COUNT(*) - COUNT(DISTINCT full_date)
FROM gold.dim_date

UNION ALL

SELECT 'Check 2a: dim_customer duplicate customer_key',
       COUNT(*) - COUNT(DISTINCT customer_key)
FROM gold.dim_customer

UNION ALL

SELECT 'Check 2b: dim_customer duplicate customer_id',
       COUNT(*) - COUNT(DISTINCT customer_id)
FROM gold.dim_customer

UNION ALL

SELECT 'Check 3a: dim_product duplicate product_key',
       COUNT(*) - COUNT(DISTINCT product_key)
FROM gold.dim_product

UNION ALL

SELECT 'Check 3b: dim_product duplicate stock_code',
       COUNT(*) - COUNT(DISTINCT stock_code)
FROM gold.dim_product

UNION ALL

SELECT 'Check 4a: silver missing products in dim_product',
       COUNT(*)
FROM silver.transactions s
LEFT JOIN gold.dim_product p
    ON s.stock_code = p.stock_code
WHERE p.stock_code IS NULL

UNION ALL

SELECT 'Check 4b: silver missing customers in dim_customer',
       COUNT(*)
FROM silver.transactions s
LEFT JOIN gold.dim_customer c
    ON s.customer_id = c.customer_id
WHERE s.customer_id IS NOT NULL
  AND c.customer_id IS NULL

UNION ALL

SELECT 'Check 4c: silver missing dates in dim_date',
       COUNT(*)
FROM silver.transactions s
LEFT JOIN gold.dim_date d
    ON TO_CHAR(s.invoice_date, 'YYYYMMDD')::INTEGER = d.date_key
WHERE d.date_key IS NULL

UNION ALL

SELECT 'Check 5: dim_customer missing -1 GUEST record',
       CASE WHEN COUNT(*) = 1 THEN 0 ELSE 1 END
FROM gold.dim_customer
WHERE customer_key = -1
  AND customer_id = -1
  AND customer_type = 'GUEST'

ORDER BY 1;

-- 2. Check 3 Direct Inspection: Synthetic Guest Record (Expected: 1 row)
SELECT *
FROM gold.dim_customer
WHERE customer_key = -1;
