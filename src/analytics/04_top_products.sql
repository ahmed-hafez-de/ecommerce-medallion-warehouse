/* ============================================================================
 * Script:      04_top_products.sql
 * Layer:       Gold (BI Analytics - Top Products)
 * Sources:     gold.fact_sales, gold.dim_product
 * Description: Top 10 physical merchandise items ranked by gross sale revenue,
 *              showing units sold and distinct invoice count.
 * ============================================================================ */

SELECT
    p.stock_code,
    p.description,
    SUM(f.quantity) AS units_sold,
    ROUND(SUM(f.total_amount), 2) AS total_revenue,
    COUNT(DISTINCT f.invoice_no) AS distinct_invoices
FROM gold.fact_sales f
JOIN gold.dim_product p
    ON f.product_key = p.product_key
WHERE f.is_merchandise = TRUE
  AND f.transaction_type = 'sale'
GROUP BY
    p.stock_code,
    p.description
ORDER BY total_revenue DESC
LIMIT 10;
