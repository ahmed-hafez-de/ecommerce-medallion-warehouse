/* ============================================================================
 * Script:      verify_business_rules.sql
 * Layer:       Silver (Data Quality & Validation)
 * Target:      silver.transactions
 * Description: Summarizes Silver layer transaction metrics and validates core
 *              business logic assertions (expected failed_rows = 0 for all).
 *
 * Checks Included:
 *   1. Distribution Summary: Row counts, total values, and min/max ranges
 *      grouped by transaction_type and is_merchandise.
 *   2. Assertion 1 (No Negative Sales): Ensures 'sale' rows have quantity > 0
 *      and total_amount >= 0.
 *   3. Assertion 2 (No Positive Cancellations): Ensures 'cancellation' rows
 *      have quantity < 0.
 *   4. Assertion 3 (No Adjustment Merchandise): Ensures 'adjustment' rows
 *      are flagged as non-merchandise (is_merchandise = FALSE).
 * ============================================================================ */

-- 1. Business Logic Summary Breakdown
SELECT
    transaction_type,
    is_merchandise,
    COUNT(*) AS row_count,
    ROUND(SUM(total_amount), 2) AS total_value,
    MIN(quantity) AS min_qty,
    MAX(quantity) AS max_qty,
    MIN(unit_price) AS min_price,
    MAX(unit_price) AS max_price
FROM silver.transactions
GROUP BY 1, 2
ORDER BY 1, 2;

-- 2. Data Quality Assertions (Expected: 0 failed_rows for each check)
SELECT 'Assertion 1: No Negative Sales' AS assertion_name, COUNT(*) AS failed_rows
FROM silver.transactions
WHERE transaction_type = 'sale' AND (quantity <= 0 OR total_amount < 0)

UNION ALL

SELECT 'Assertion 2: No Positive Cancellations', COUNT(*)
FROM silver.transactions
WHERE transaction_type = 'cancellation' AND quantity >= 0

UNION ALL

SELECT 'Assertion 3: No Adjustment Merchandise', COUNT(*)
FROM silver.transactions
WHERE transaction_type = 'adjustment' AND is_merchandise = TRUE

ORDER BY 1;
