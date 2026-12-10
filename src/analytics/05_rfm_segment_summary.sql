/* ============================================================================
 * Script:      05_rfm_segment_summary.sql
 * Layer:       Gold (BI Analytics - RFM Segment Summary)
 * Source:      gold.mart_customer_rfm
 * Description: Executive breakdown of active registered customers by RFM
 *              segment, showing customer count share, revenue contribution
 *              share, and average spend, recency, and order frequency.
 * ============================================================================ */

WITH segment_totals AS (
    SELECT
        rfm_segment,
        COUNT(*) AS customer_count,
        ROUND(COALESCE(SUM(monetary_value), 0.00), 2) AS total_revenue_contribution,
        ROUND(AVG(monetary_value), 2) AS avg_monetary_spend,
        ROUND(AVG(recency_days), 1) AS avg_recency_days,
        ROUND(AVG(frequency_orders), 1) AS avg_frequency_orders
    FROM gold.mart_customer_rfm
    GROUP BY rfm_segment
)
SELECT
    rfm_segment,
    customer_count,
    ROUND(
        (customer_count::NUMERIC / NULLIF(SUM(customer_count) OVER (), 0)) * 100,
        2
    ) AS pct_of_customers,
    total_revenue_contribution,
    ROUND(
        (total_revenue_contribution / NULLIF(SUM(total_revenue_contribution) OVER (), 0)) * 100,
        2
    ) AS pct_of_revenue,
    avg_monetary_spend,
    avg_recency_days,
    avg_frequency_orders
FROM segment_totals
ORDER BY total_revenue_contribution DESC;
