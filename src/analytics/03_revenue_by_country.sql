/* ============================================================================
 * Script:      03_revenue_by_country.sql
 * Layer:       Gold (BI Analytics - Revenue by Country)
 * Sources:     gold.fact_sales, gold.dim_customer
 * Description: Top 10 countries ranked by net merchandise revenue, including
 *              order volume, registered customer count, percentage share of
 *              total revenue, and a UK vs International market classification.
 * ============================================================================ */

WITH country_metrics AS (
    SELECT
        c.country,
        CASE
            WHEN c.country = 'United Kingdom' THEN 'UK'
            WHEN c.country = 'UNKNOWN' THEN 'Guest / Unknown'
            ELSE 'International'
        END AS market_region,
        ROUND(COALESCE(SUM(f.total_amount), 0.00), 2) AS total_revenue,
        COUNT(DISTINCT CASE WHEN f.transaction_type = 'sale' THEN f.invoice_no END) AS order_count,
        COUNT(DISTINCT CASE WHEN c.customer_key > 0 THEN c.customer_key END) AS customer_count
    FROM gold.fact_sales f
    JOIN gold.dim_customer c
        ON f.customer_key = c.customer_key
    WHERE f.is_merchandise = TRUE
    GROUP BY c.country
)
SELECT
    country,
    market_region,
    total_revenue,
    order_count,
    customer_count,
    ROUND(
        (total_revenue / NULLIF(SUM(total_revenue) OVER (), 0)) * 100,
        2
    ) AS pct_of_total_revenue
FROM country_metrics
ORDER BY total_revenue DESC
LIMIT 10;
