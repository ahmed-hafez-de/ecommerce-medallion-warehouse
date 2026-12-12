/* ============================================================================
 * Script:      06_gold_mart_rfm.sql
 * Layer:       Gold (Analytics Data Mart)
 * Sources:     gold.fact_sales, gold.dim_customer
 * Target:      gold.mart_customer_rfm
 * Grain:       One row per registered customer with at least one completed order.
 * Description: Full-rebuild RFM (Recency, Frequency, Monetary) customer
 *              segmentation mart using NTILE(5) quintiles and dynamic
 *              snapshot reference date (MAX invoice_timestamp + 1 day).
 * ============================================================================ */

BEGIN;

-- Full Rebuild of Derived Summary Mart
DROP TABLE IF EXISTS gold.mart_customer_rfm;

CREATE TABLE gold.mart_customer_rfm (
    customer_key         INTEGER PRIMARY KEY REFERENCES gold.dim_customer(customer_key),
    customer_id          INTEGER NOT NULL,
    country              TEXT NOT NULL,
    first_purchase_date  DATE NOT NULL,
    last_purchase_date   DATE NOT NULL,
    recency_days         INTEGER NOT NULL,
    frequency_orders     INTEGER NOT NULL,
    monetary_value       NUMERIC(12, 2) NOT NULL,
    r_score              INTEGER NOT NULL,
    f_score              INTEGER NOT NULL,
    m_score              INTEGER NOT NULL,
    rfm_segment          TEXT NOT NULL,
    _calculated_at       TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

-- Compute RFM Metrics, Quintile Scores, and Customer Segments
WITH snapshot_ref AS (
    SELECT (MAX(invoice_timestamp)::DATE + INTERVAL '1 day')::DATE AS ref_date
    FROM gold.fact_sales
),
customer_metrics AS (
    SELECT
        c.customer_key,
        c.customer_id,
        c.country,
        MIN(CASE WHEN f.transaction_type = 'sale' THEN f.invoice_timestamp::DATE END) AS first_purchase_date,
        MAX(CASE WHEN f.transaction_type = 'sale' THEN f.invoice_timestamp::DATE END) AS last_purchase_date,
        (s.ref_date - MAX(CASE WHEN f.transaction_type = 'sale' THEN f.invoice_timestamp::DATE END))::INTEGER AS recency_days,
        COUNT(DISTINCT CASE WHEN f.transaction_type = 'sale' THEN f.invoice_no END)::INTEGER AS frequency_orders,
        ROUND(COALESCE(SUM(f.total_amount), 0.00), 2) AS monetary_value
    FROM gold.fact_sales f
    INNER JOIN gold.dim_customer c
        ON f.customer_key = c.customer_key
    CROSS JOIN snapshot_ref s
    WHERE f.customer_key > 0
      AND f.is_merchandise = TRUE
    GROUP BY
        c.customer_key,
        c.customer_id,
        c.country,
        s.ref_date
    HAVING COUNT(DISTINCT CASE WHEN f.transaction_type = 'sale' THEN f.invoice_no END) > 0
        AND SUM(f.total_amount) > 0
),
rfm_scores AS (
    SELECT
        customer_key,
        customer_id,
        country,
        first_purchase_date,
        last_purchase_date,
        recency_days,
        frequency_orders,
        monetary_value,
        NTILE(5) OVER (ORDER BY recency_days DESC) AS r_score,
        NTILE(5) OVER (ORDER BY frequency_orders ASC) AS f_score,
        NTILE(5) OVER (ORDER BY monetary_value ASC) AS m_score
    FROM customer_metrics
)
INSERT INTO gold.mart_customer_rfm (
    customer_key,
    customer_id,
    country,
    first_purchase_date,
    last_purchase_date,
    recency_days,
    frequency_orders,
    monetary_value,
    r_score,
    f_score,
    m_score,
    rfm_segment
)
SELECT
    customer_key,
    customer_id,
    country,
    first_purchase_date,
    last_purchase_date,
    recency_days,
    frequency_orders,
    monetary_value,
    r_score,
    f_score,
    m_score,
    CASE
        WHEN r_score >= 4 AND f_score >= 4 AND m_score >= 4 THEN 'Champions'
        WHEN f_score >= 4 AND r_score >= 3 THEN 'Loyal Customers'
        WHEN r_score >= 4 AND f_score BETWEEN 2 AND 3 THEN 'Potential Loyalists'
        WHEN r_score >= 4 AND f_score = 1 THEN 'New Customers'
        WHEN r_score <= 2 AND f_score >= 3 THEN 'At Risk'
        WHEN r_score = 1 AND f_score <= 2 THEN 'Lost'
        ELSE 'Standard'
    END AS rfm_segment
FROM rfm_scores;

COMMIT;
