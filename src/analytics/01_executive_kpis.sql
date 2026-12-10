/* ============================================================================
 * Script:      01_executive_kpis.sql
 * Layer:       Gold (BI Analytics - Executive KPIs)
 * Source:      gold.fact_sales
 * Description: Single-row executive summary card covering net merchandise
 *              revenue, completed sale orders, average order value (AOV),
 *              distinct registered customers, and gross merchandise units sold.
 * ============================================================================ */

SELECT
    ROUND(COALESCE(SUM(total_amount), 0.00), 2) AS total_net_revenue,
    COUNT(DISTINCT CASE WHEN transaction_type = 'sale' THEN invoice_no END) AS total_orders,
    ROUND(
        COALESCE(SUM(total_amount), 0.00)
        / NULLIF(COUNT(DISTINCT CASE WHEN transaction_type = 'sale' THEN invoice_no END), 0),
        2
    ) AS average_order_value,
    COUNT(DISTINCT CASE WHEN customer_key > 0 THEN customer_key END) AS total_customers,
    COALESCE(SUM(CASE WHEN transaction_type = 'sale' THEN quantity ELSE 0 END), 0) AS total_units_sold
FROM gold.fact_sales
WHERE is_merchandise = TRUE;
