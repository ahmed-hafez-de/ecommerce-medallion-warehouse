/* ============================================================================
 * Script:      04_gold_dimensions.sql
 * Layer:       Silver -> Gold (Dimension Tables)
 * Source:      silver.transactions (and calendar series)
 * Targets:     gold.dim_date, gold.dim_customer, gold.dim_product
 * Description: Idempotently creates and populates Gold star-schema dimension
 *              tables with surrogate keys and deduplicated business keys.
 *
 * Key Transformations:
 *   1. gold.dim_date: Full calendar series from 2009-01-01 to 2012-12-31
 *      with integer YYYYMMDD smart keys.
 *   2. gold.dim_customer: Deduplicated customer_id using latest country,
 *      plus synthetic unknown member (customer_key = -1, customer_id = -1).
 *   3. gold.dim_product: Deduplicated stock_code using latest non-null
 *      canonical description and is_merchandise flag.
 * ============================================================================ */

BEGIN;

CREATE SCHEMA IF NOT EXISTS gold;

-- ============================================================================
-- 1. Date Dimension
-- ============================================================================
CREATE TABLE IF NOT EXISTS gold.dim_date (
    date_key    INTEGER PRIMARY KEY,
    full_date   DATE NOT NULL UNIQUE,
    day_name    TEXT NOT NULL,
    month_name  TEXT NOT NULL,
    quarter     INTEGER NOT NULL,
    year        INTEGER NOT NULL,
    is_weekend  BOOLEAN NOT NULL
);

INSERT INTO gold.dim_date (
    date_key,
    full_date,
    day_name,
    month_name,
    quarter,
    year,
    is_weekend
)
SELECT
    TO_CHAR(d, 'YYYYMMDD')::INTEGER AS date_key,
    d::DATE AS full_date,
    TRIM(TO_CHAR(d, 'Day')) AS day_name,
    TRIM(TO_CHAR(d, 'Month')) AS month_name,
    EXTRACT(QUARTER FROM d)::INTEGER AS quarter,
    EXTRACT(YEAR FROM d)::INTEGER AS year,
    CASE
        WHEN EXTRACT(ISODOW FROM d) IN (6, 7) THEN TRUE
        ELSE FALSE
    END AS is_weekend
FROM GENERATE_SERIES(
    '2009-01-01'::DATE,
    '2012-12-31'::DATE,
    '1 day'::INTERVAL
) AS d
ON CONFLICT (date_key) DO NOTHING;

-- ============================================================================
-- 2. Customer Dimension (with synthetic -1 / 'UNKNOWN' member)
-- ============================================================================
CREATE TABLE IF NOT EXISTS gold.dim_customer (
    customer_key  SERIAL PRIMARY KEY,
    customer_id   INTEGER NOT NULL UNIQUE,
    country       TEXT NOT NULL,
    customer_type TEXT NOT null
);

-- Insert synthetic unknown member for guest/NULL customer_id transactions
INSERT INTO gold.dim_customer (customer_key, customer_id, country, customer_type)
VALUES (-1, -1, 'UNKNOWN', 'GUEST')
ON CONFLICT (customer_key) DO NOTHING;

-- Populate known customers using their most recent country (SCD Type 1)
WITH latest_customer_country AS (
    SELECT
        customer_id,
        COALESCE(country, 'UNKNOWN') AS country,
        ROW_NUMBER() OVER (
            PARTITION BY customer_id
            ORDER BY invoice_date DESC, _bronze_loaded_at DESC
        ) AS rn
    FROM silver.transactions
    WHERE customer_id IS NOT NULL
)
INSERT INTO gold.dim_customer (customer_id, country, customer_type)
SELECT
    customer_id,
    country,
    'REGISTERED' AS customer_type
FROM latest_customer_country
WHERE rn = 1
ON CONFLICT (customer_id) DO UPDATE
    SET country = EXCLUDED.country;

-- ============================================================================
-- 3. Product Dimension (with canonical latest description)
-- ============================================================================
CREATE TABLE IF NOT EXISTS gold.dim_product (
    product_key     SERIAL PRIMARY KEY,
    stock_code      TEXT NOT NULL UNIQUE,
    description     TEXT NOT NULL,
    is_merchandise  BOOLEAN NOT NULL
);

WITH latest_product_desc AS (
    SELECT
        stock_code,
        description,
        is_merchandise,
        ROW_NUMBER() OVER (
            PARTITION BY stock_code
            ORDER BY
                (description IS NOT NULL) DESC,
                invoice_date DESC,
                _bronze_loaded_at DESC
        ) AS rn
    FROM silver.transactions
)
INSERT INTO gold.dim_product (stock_code, description, is_merchandise)
SELECT
    stock_code,
    COALESCE(description, 'UNKNOWN PRODUCT') AS description,
    is_merchandise
FROM latest_product_desc
WHERE rn = 1
ON CONFLICT (stock_code) DO UPDATE
    SET description    = EXCLUDED.description,
        is_merchandise = EXCLUDED.is_merchandise;

COMMIT;
