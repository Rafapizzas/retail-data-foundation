-- Dimensions are snapshots: silver always reflects the latest delivered bronze snapshot,
-- so the result does not depend on the order in which days are (re)processed.
CREATE OR REPLACE TABLE silver.products AS
SELECT
    NULLIF(TRIM(product_id), '') AS product_id,
    title,
    LOWER(TRIM(category)) AS category,
    TRY_CAST(list_price AS DECIMAL(10, 2)) AS list_price
FROM bronze.products
WHERE _ds = (SELECT MAX(_ds) FROM bronze.products)
QUALIFY ROW_NUMBER() OVER (PARTITION BY product_id ORDER BY _ingested_at DESC) = 1;

CREATE OR REPLACE TABLE silver.customers AS
SELECT
    NULLIF(TRIM(customer_id), '') AS customer_id,
    LOWER(TRIM(email)) AS email,
    full_name,
    UPPER(TRIM(country)) AS country,
    TRY_CAST(signup_date AS DATE) AS signup_date
FROM bronze.customers
WHERE _ds = (SELECT MAX(_ds) FROM bronze.customers)
QUALIFY ROW_NUMBER() OVER (PARTITION BY customer_id ORDER BY _ingested_at DESC) = 1;
