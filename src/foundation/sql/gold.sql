-- Gold mart for one day (idempotent partition overwrite) plus a full-refresh customer mart.
DELETE FROM gold.daily_sales WHERE ds = DATE '{ds}';

INSERT INTO gold.daily_sales
SELECT
    o.ds,
    COALESCE(c.country, o.country) AS country,
    COALESCE(p.category, 'unknown') AS category,
    COUNT(DISTINCT o.order_id) AS orders,
    SUM(o.qty) AS units,
    COUNT(DISTINCT CASE WHEN o.status IN ('paid', 'shipped') THEN o.order_id END) AS paid_orders,
    CAST(SUM(CASE WHEN o.status IN ('paid', 'shipped') THEN o.qty * o.unit_price ELSE 0 END)
         AS DECIMAL(14, 2)) AS gross_revenue,
    CAST(SUM(CASE WHEN o.status IN ('paid', 'shipped') THEN o.qty * o.unit_price ELSE 0 END)
         / NULLIF(COUNT(DISTINCT CASE WHEN o.status IN ('paid', 'shipped') THEN o.order_id END), 0)
         AS DECIMAL(14, 2)) AS avg_order_value
FROM silver.orders AS o
LEFT JOIN silver.customers AS c ON c.customer_id = o.customer_id
LEFT JOIN silver.products AS p ON p.product_id = o.product_id
WHERE o.ds = DATE '{ds}'
GROUP BY 1, 2, 3;

CREATE OR REPLACE TABLE gold.customer_ltv AS
SELECT
    customer_id,
    MIN(ds) AS first_order_ds,
    MAX(ds) AS last_order_ds,
    COUNT(DISTINCT order_id) AS orders,
    CAST(SUM(qty * unit_price) AS DECIMAL(14, 2)) AS lifetime_revenue
FROM silver.orders
WHERE status IN ('paid', 'shipped')
GROUP BY customer_id;
