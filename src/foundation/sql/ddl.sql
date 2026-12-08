-- Warehouse layout. Re-runnable: every statement is IF NOT EXISTS.
CREATE SCHEMA IF NOT EXISTS bronze;
CREATE SCHEMA IF NOT EXISTS silver;
CREATE SCHEMA IF NOT EXISTS gold;
CREATE SCHEMA IF NOT EXISTS dq;

-- Bronze: raw, untouched, everything as text. One partition (_ds) per delivery day.
CREATE TABLE IF NOT EXISTS bronze.orders (
    order_id VARCHAR, customer_id VARCHAR, product_id VARCHAR, qty VARCHAR,
    unit_price VARCHAR, status VARCHAR, ordered_at VARCHAR, country VARCHAR,
    _ds DATE, _ingested_at TIMESTAMP, _source_file VARCHAR
);
CREATE TABLE IF NOT EXISTS bronze.customers (
    customer_id VARCHAR, email VARCHAR, full_name VARCHAR, country VARCHAR, signup_date VARCHAR,
    _ds DATE, _ingested_at TIMESTAMP, _source_file VARCHAR
);
CREATE TABLE IF NOT EXISTS bronze.products (
    product_id VARCHAR, title VARCHAR, category VARCHAR, list_price VARCHAR,
    _ds DATE, _ingested_at TIMESTAMP, _source_file VARCHAR
);

-- Silver: typed, cleaned, deduplicated. Rejected rows are kept with a reason, never dropped.
CREATE TABLE IF NOT EXISTS silver.orders (
    ds DATE, order_id VARCHAR, customer_id VARCHAR, product_id VARCHAR, qty INTEGER,
    unit_price DECIMAL(12, 2), status VARCHAR, ordered_at TIMESTAMP, country VARCHAR,
    _source_file VARCHAR
);
CREATE TABLE IF NOT EXISTS silver.orders_rejected (
    ds DATE, order_id VARCHAR, customer_id VARCHAR, reason VARCHAR, _source_file VARCHAR
);

-- Gold: business-facing marts.
CREATE TABLE IF NOT EXISTS gold.daily_sales (
    ds DATE, country VARCHAR, category VARCHAR, orders BIGINT, units BIGINT,
    paid_orders BIGINT, gross_revenue DECIMAL(14, 2), avg_order_value DECIMAL(14, 2)
);

-- Data quality results, one row per check per run.
CREATE TABLE IF NOT EXISTS dq.results (
    ds DATE, stage VARCHAR, check_name VARCHAR, severity VARCHAR,
    failures BIGINT, passed BOOLEAN, checked_at TIMESTAMP
);
