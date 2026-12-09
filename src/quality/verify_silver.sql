/* ============================================================================
 * Script:      verify_silver.sql
 * Layer:       Silver (Automated Quality Gate)
 * Sources:     bronze.raw_transactions, silver.transactions
 * Description: Validates Bronze-to-Silver row reconciliation and Silver
 *              business logic rules using the standard assertion contract.
 * ============================================================================ */

WITH test_results (test_id, assertion_name, failed_rows, details) AS (
    VALUES
        ('SILV-01', 'Bronze-to-Silver Deduplication Reconciliation',
            ABS(
                (SELECT COUNT(*) FROM bronze.raw_transactions)
                - (SELECT COUNT(*) FROM silver.transactions)
                - (
                    SELECT COUNT(*) - COUNT(DISTINCT (
                        TRIM(invoice_no),
                        TRIM(stock_code),
                        NULLIF(TRIM(description), ''),
                        TRIM(quantity)::INTEGER,
                        TO_TIMESTAMP(TRIM(invoice_date), 'MM/DD/YYYY HH24:MI'),
                        TRIM(unit_price)::NUMERIC(10, 2),
                        NULLIF(TRIM(customer_id), '')::INTEGER,
                        TRIM(country)
                    ))
                    FROM bronze.raw_transactions
                )
            ),
            'Exact duplicates removed must match Bronze minus Silver row count'),

        ('SILV-02', 'No Negative Sales',
            (SELECT COUNT(*) FROM silver.transactions WHERE transaction_type = 'sale' AND (quantity <= 0 OR total_amount < 0)),
            'All sale rows must have quantity > 0 and total_amount >= 0'),

        ('SILV-03', 'No Positive Cancellations',
            (SELECT COUNT(*) FROM silver.transactions WHERE transaction_type = 'cancellation' AND quantity >= 0),
            'All cancellation rows must have quantity < 0'),

        ('SILV-04', 'No Adjustment Merchandise',
            (SELECT COUNT(*) FROM silver.transactions WHERE transaction_type = 'adjustment' AND is_merchandise = TRUE),
            'All adjustment rows must have is_merchandise = FALSE')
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
