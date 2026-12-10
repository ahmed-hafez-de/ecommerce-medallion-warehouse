/* ============================================================================
 * Script:      06_rfm_customer_action_list.sql
 * Layer:       Gold (BI Analytics - RFM Customer Action List)
 * Source:      gold.mart_customer_rfm
 * Description: Actionable customer-level target list for marketing and
 *              retention campaigns across priority RFM segments.
 * ============================================================================ */

SELECT
    customer_id,
    country,
    rfm_segment,
    r_score,
    f_score,
    m_score,
    monetary_value,
    frequency_orders,
    recency_days,
    last_purchase_date
FROM gold.mart_customer_rfm
WHERE rfm_segment IN (
    'Champions',
    'At Risk',
    'Lost',
    'Potential Loyalists'
)
ORDER BY
    rfm_segment ASC,
    monetary_value DESC;
