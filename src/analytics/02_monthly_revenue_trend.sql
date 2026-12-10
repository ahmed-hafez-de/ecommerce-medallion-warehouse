/* ============================================================================
 * Script:      02_monthly_revenue_trend.sql
 * Layer:       Gold (BI Analytics - Monthly Revenue Trend)
 * Sources:     gold.fact_sales, gold.dim_date
 * Description: Chronological Month-over-Month (MoM) trend of net merchandise
 *              revenue, completed sale orders, and active registered customers.
 * ============================================================================ */

SELECT
    TO_CHAR(d.full_date, 'YYYY-MM') AS year_month,
    ROUND(COALESCE(SUM(f.total_amount), 0.00), 2) AS monthly_revenue,
    COUNT(DISTINCT CASE WHEN f.transaction_type = 'sale' THEN f.invoice_no END) AS monthly_orders,
    COUNT(DISTINCT CASE WHEN f.customer_key > 0 THEN f.customer_key END) AS active_customers
FROM gold.fact_sales f
JOIN gold.dim_date d
    ON f.date_key = d.date_key
WHERE f.is_merchandise = TRUE
GROUP BY
    d.year,
    EXTRACT(MONTH FROM d.full_date),
    TO_CHAR(d.full_date, 'YYYY-MM')
ORDER BY
    d.year ASC,
    EXTRACT(MONTH FROM d.full_date) ASC;
