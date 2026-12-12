/* ============================================================================
 * Script:      verify_silver.sql
 * Layer:       Silver (Data Quality, Hygiene & Business Rule Assertions)
 * Target:      silver.transactions
 * Description: Comprehensive circuit-breaker quality suite verifying deduplication,
 *              critical NOT NULLs, string hygiene, financial math precision,
 *              transaction classification, and signed revenue rules.
 * ============================================================================ */
WITH test_results (test_id, assertion_name, failed_rows, details) AS (
    VALUES
        -- SILV-01: Row count reconciliation (Bronze distinct 8-cols == Silver count)
        ('SILV-01', 'Deduplication Reconciliation',
            ABS(
                (SELECT COUNT(*) FROM silver.transactions) -
                (SELECT COUNT(*) FROM (
                    SELECT DISTINCT
                        TRIM(invoice_no),
                        TRIM(stock_code),
                        NULLIF(TRIM(description), ''),
                        TRIM(quantity)::INTEGER,
                        TO_TIMESTAMP(TRIM(invoice_date), 'MM/DD/YYYY HH24:MI'),
                        TRIM(unit_price)::NUMERIC(10, 2),
                        NULLIF(TRIM(customer_id), '')::INTEGER,
                        TRIM(country)
                    FROM bronze.raw_transactions
                    WHERE NULLIF(TRIM(invoice_no), '') IS NOT NULL
                      AND NULLIF(TRIM(stock_code), '') IS NOT NULL
                ) d)
            ),
            'Silver row count must match distinct Bronze business key records'),

        -- SILV-02: Zero exact duplicate rows remaining
        ('SILV-02', 'Zero Remaining Duplicates',
            COALESCE((
                SELECT SUM(dup_count - 1)
                FROM (
                    SELECT COUNT(*) AS dup_count
                    FROM silver.transactions
                    GROUP BY invoice_no, stock_code, description, quantity,
                             invoice_date, unit_price, customer_id, country
                    HAVING COUNT(*) > 1
                ) s
            ), 0),
            'No duplicate 8-column business records allowed in Silver'),

        -- SILV-03: Critical NOT NULL constraints
        ('SILV-03', 'Critical NOT NULLs',
            (SELECT COUNT(*) FROM silver.transactions
             WHERE invoice_no IS NULL OR stock_code IS NULL OR quantity IS NULL
                OR unit_price IS NULL OR invoice_date IS NULL OR total_amount IS NULL
                OR transaction_type IS NULL OR is_merchandise IS NULL),
            'Core business columns and flags must not be NULL'),

        -- SILV-04: Mathematical consistency: total_amount = ROUND(quantity * unit_price, 2)
        ('SILV-04', 'Monetary Line Math Precision',
            (SELECT COUNT(*) FROM silver.transactions
             WHERE total_amount != ROUND(quantity * unit_price, 2)),
            'total_amount must equal ROUND(quantity * unit_price, 2)'),

        -- SILV-05: Valid transaction_type domain
        ('SILV-05', 'Transaction Type Domain',
            (SELECT COUNT(*) FROM silver.transactions
             WHERE transaction_type NOT IN ('sale', 'cancellation', 'return', 'adjustment')),
            'transaction_type must be in (sale, cancellation, return, adjustment)'),

        -- SILV-06: Valid sale signs (sale must have positive quantity and non-negative price/amount)
        ('SILV-06', 'Sale Sign Consistency',
            (SELECT COUNT(*) FROM silver.transactions
             WHERE transaction_type = 'sale' AND (quantity <= 0 OR total_amount < 0 OR unit_price < 0)),
            'Sales must have positive quantity, non-negative unit_price and total_amount'),

        -- SILV-07: Cancellation/Return negative sign consistency
        ('SILV-07', 'Return and Cancellation Sign Consistency',
            (SELECT COUNT(*) FROM silver.transactions
             WHERE transaction_type IN ('cancellation', 'return') AND (quantity > 0 OR total_amount > 0)),
            'Returns and cancellations must have negative quantity and non-positive total_amount'),

        -- SILV-08: String hygiene (no un-trimmed whitespace)
        ('SILV-08', 'String Trimming Hygiene',
            (SELECT COUNT(*) FROM silver.transactions
             WHERE invoice_no != TRIM(invoice_no)
                OR stock_code != TRIM(stock_code)
                OR (description IS NOT NULL AND description != TRIM(description))
                OR (country IS NOT NULL AND country != TRIM(country))),
            'String columns must have leading/trailing whitespace trimmed')
)
SELECT
    test_id,
    'silver' AS layer,
    assertion_name,
    CASE WHEN failed_rows = 0 THEN 'PASSED' ELSE 'FAILED' END AS status,
    details,
    failed_rows
FROM test_results
ORDER BY test_id;
