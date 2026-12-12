/* ============================================================================
 * Script:      verify_gold_facts.sql
 * Layer:       Gold (Data Quality, Reconciliation & Mart Validation)
 * Targets:     gold.fact_sales, gold.mart_customer_rfm, silver.transactions
 * Description: Validates row count, net revenue, and net quantity reconciliation
 *              between Silver and Gold, verifies star-schema referential
 *              integrity, checks for critical NULLs, and validates RFM mart
 *              scores, metrics, and segments.
 * ============================================================================ */

WITH test_results (test_id, assertion_name, failed_rows, details) AS (
    VALUES
        -- Silver vs Gold Reconciliation
        ('GOLD-01', 'Row Count Reconciliation',
            ABS((SELECT COUNT(*) FROM silver.transactions) - (SELECT COUNT(*) FROM gold.fact_sales)),
            'Silver vs Gold total row count'),

        ('GOLD-02', 'Net Revenue Reconciliation',
            CASE WHEN (SELECT SUM(total_amount) FROM silver.transactions) = (SELECT SUM(total_amount) FROM gold.fact_sales) THEN 0 ELSE 1 END,
            'Silver vs Gold total revenue (£9,726,006.95)'),

        ('GOLD-03', 'Net Quantity Reconciliation',
            ABS((SELECT SUM(quantity) FROM silver.transactions) - (SELECT SUM(quantity) FROM gold.fact_sales)),
            'Silver vs Gold total quantity (5,167,812)'),

        -- 4–6: Foreign Key Referential Integrity
        ('GOLD-04', 'Orphan Date Keys in fact_sales',
            (SELECT COUNT(*) FROM gold.fact_sales f LEFT JOIN gold.dim_date d ON f.date_key = d.date_key WHERE d.date_key IS NULL),
            'Every fact row must match dim_date'),

        ('GOLD-05', 'Orphan Customer Keys in fact_sales',
            (SELECT COUNT(*) FROM gold.fact_sales f LEFT JOIN gold.dim_customer c ON f.customer_key = c.customer_key WHERE c.customer_key IS NULL),
            'Every fact row must match dim_customer'),

        ('GOLD-06', 'Orphan Product Keys in fact_sales',
            (SELECT COUNT(*) FROM gold.fact_sales f LEFT JOIN gold.dim_product p ON f.product_key = p.product_key WHERE p.product_key IS NULL),
            'Every fact row must match dim_product'),

        -- 7: Critical NULLs
        ('GOLD-07', 'Fact Critical Nulls',
            (SELECT COUNT(*) FROM gold.fact_sales WHERE date_key IS NULL OR customer_key IS NULL OR product_key IS NULL OR invoice_no IS NULL OR total_amount IS NULL),
            'Keys, invoice_no, and total_amount cannot be NULL'),

        -- 8–11: RFM Mart Checks
        ('GOLD-08', 'RFM Mart Orphan Customer Keys',
            (SELECT COUNT(*) FROM gold.mart_customer_rfm m LEFT JOIN gold.dim_customer c ON m.customer_key = c.customer_key WHERE c.customer_key IS NULL),
            'Every RFM customer must exist in dim_customer'),

        ('GOLD-09', 'RFM Score Bounds (1–5)',
            (SELECT COUNT(*) FROM gold.mart_customer_rfm WHERE r_score NOT BETWEEN 1 AND 5 OR f_score NOT BETWEEN 1 AND 5 OR m_score NOT BETWEEN 1 AND 5),
            'All R, F, M scores must be 1 to 5'),

        ('GOLD-10', 'RFM Metric Sanity',
            (SELECT COUNT(*) FROM gold.mart_customer_rfm WHERE recency_days < 0 OR frequency_orders <= 0),
            'Recency >= 0 and Frequency > 0'),

        ('GOLD-11', 'RFM Segment Completeness',
            (SELECT COUNT(*) FROM gold.mart_customer_rfm WHERE rfm_segment IS NULL OR rfm_segment NOT IN ('Champions','Loyal Customers','Potential Loyalists','New Customers','At Risk','Lost','Standard')),
            'All segments must match valid categories'),

        ('GOLD-12', 'RFM Non-Empty & Positive Monetary Value',
            CASE WHEN (SELECT COUNT(*) FROM gold.mart_customer_rfm) = 0 THEN 1 ELSE 0 END
            + (SELECT COUNT(*) FROM gold.mart_customer_rfm WHERE monetary_value <= 0),
            'RFM mart must be non-empty and all customers must have positive net spend'),

        ('GOLD-13', 'Guest Customer Mapping in Fact',
            CASE WHEN (SELECT COUNT(*) FROM gold.fact_sales WHERE customer_key = -1) > 0 THEN 0 ELSE 1 END,
            'fact_sales must contain mapped guest transactions (customer_key = -1)')

)
SELECT
    test_id,
    'gold' AS layer,
    assertion_name,
    CASE WHEN failed_rows = 0 THEN 'PASSED' ELSE 'FAILED' END AS status,
    details,
    failed_rows
FROM test_results
ORDER BY test_id;
