-- Rebuild exactly one daily partition of silver.orders (idempotent: delete + insert in one transaction).
DELETE FROM silver.orders WHERE ds = DATE '{ds}';
DELETE FROM silver.orders_rejected WHERE ds = DATE '{ds}';

CREATE OR REPLACE TEMP TABLE _typed AS
SELECT
    _ds AS ds,
    NULLIF(TRIM(order_id), '') AS order_id,
    NULLIF(TRIM(customer_id), '') AS customer_id,
    NULLIF(TRIM(product_id), '') AS product_id,
    TRY_CAST(TRIM(qty) AS INTEGER) AS qty,
    TRY_CAST(REPLACE(TRIM(unit_price), ',', '.') AS DECIMAL(12, 2)) AS unit_price,
    LOWER(TRIM(status)) AS status,
    TRY_CAST(TRIM(ordered_at) AS TIMESTAMP) AS ordered_at,
    UPPER(TRIM(country)) AS country,
    _source_file
FROM bronze.orders
WHERE _ds = DATE '{ds}';

CREATE OR REPLACE TEMP TABLE _classified AS
SELECT
    *,
    CASE
        WHEN order_id IS NULL THEN 'missing_order_id'
        WHEN customer_id IS NULL THEN 'missing_customer_id'
        WHEN qty IS NULL OR qty <= 0 THEN 'invalid_qty'
        WHEN unit_price IS NULL OR unit_price < 0 THEN 'invalid_price'
        WHEN ordered_at IS NULL THEN 'invalid_timestamp'
        WHEN status NOT IN ('placed', 'paid', 'shipped', 'cancelled', 'returned') THEN 'invalid_status'
    END AS reject_reason
FROM _typed;

CREATE OR REPLACE TEMP TABLE _ranked AS
SELECT
    *,
    ROW_NUMBER() OVER (
        PARTITION BY order_id
        ORDER BY ordered_at DESC, qty DESC, unit_price DESC, status
    ) AS rn
FROM _classified
WHERE reject_reason IS NULL;

INSERT INTO silver.orders
SELECT ds, order_id, customer_id, product_id, qty, unit_price, status, ordered_at, country, _source_file
FROM _ranked
WHERE rn = 1;

INSERT INTO silver.orders_rejected
SELECT ds, order_id, customer_id, reject_reason, _source_file
FROM _classified
WHERE reject_reason IS NOT NULL
UNION ALL
SELECT ds, order_id, customer_id, 'duplicate_order_id', _source_file
FROM _ranked
WHERE rn > 1;

DROP TABLE _typed;
DROP TABLE _classified;
DROP TABLE _ranked;
