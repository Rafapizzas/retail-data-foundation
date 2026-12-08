# Specification - retail-data-foundation

Status: implemented (v0.1.0). 11 automated tests (measured with `python -m pytest -q`: 11 passed). Behaviours that
have no dedicated test are listed explicitly in section 8; they are not claimed as verified.

## 1. Problem

An online retailer receives daily CSV extracts (orders, customers, products) from upstream systems. Real extracts are
dirty: duplicate deliveries, missing keys, invalid quantities, decimal commas, messy casing, unparsable
timestamps. Reports built directly on them are wrong, and when a load is re-run or a past day is back-filled,
numbers double or drift.

The goal is a small **medallion platform** (bronze, silver, gold) that:

* loads one day at a time and can safely re-run or back-fill **any** day;
* repairs what is repairable, **rejects with a reason** what is not, and never loses a row silently;
* stops the run **between layers** when a quality gate fails, and records every check result;
* keeps business logic in plain, tested Python/SQL, with Airflow only orchestrating it.

All data is synthetic (a fictional bookstore, "Lumen Books"). The repository contains no real data.

## 2. Scope

In scope:

* A deterministic synthetic generator for daily raw CSV partitions with injected defects.
* Bronze ingestion, silver cleaning/deduplication, gold marts, all on DuckDB.
* Declarative data quality checks with `error` and `warn` severities, persisted in a table.
* A local CLI and an Airflow DAG that call the same functions.

Out of scope (deliberate):

* Real personal data or real upstream systems.
* A distributed warehouse or a real scheduler deployment: see [DESIGN.md](DESIGN.md), section 6, for the conceptual path.
* Slowly changing dimensions (history of customers/products): dimensions are latest-snapshot only.
* Late-arriving data across partitions, streaming ingestion, CDC.
* Alert delivery (the results are stored in `dq.results`; nothing sends a notification).
* Access control, encryption and PII handling beyond "the demo contains no real data".

## 3. Data model

Raw input: `<raw>/ds=YYYY-MM-DD/{orders,customers,products}.csv`, with these headers (from `foundation/synth.py`):

| File | Columns |
|---|---|
| `orders.csv` | `order_id`, `customer_id`, `product_id`, `qty`, `unit_price`, `status`, `ordered_at`, `country` |
| `customers.csv` | `customer_id`, `email`, `full_name`, `country`, `signup_date` |
| `products.csv` | `product_id`, `title`, `category`, `list_price` |

Warehouse (DuckDB; schemas `bronze`, `silver`, `gold`, `dq`, created by `sql/ddl.sql`):

| Layer | Table | Content and key columns |
|---|---|---|
| bronze | `bronze.orders`, `bronze.customers`, `bronze.products` | Raw columns, all `VARCHAR`, plus lineage `_ds` (partition, `DATE`), `_ingested_at` (`TIMESTAMP`), `_source_file` (`ds=.../<table>.csv`). One partition per delivery day. |
| silver | `silver.orders` | `ds`, `order_id`, `customer_id`, `product_id`, `qty` (`INTEGER`), `unit_price` (`DECIMAL(12,2)`), `status`, `ordered_at` (`TIMESTAMP`), `country`, `_source_file`. One row per `order_id` per `ds`. |
| silver | `silver.orders_rejected` | `ds`, `order_id`, `customer_id`, `reason`, `_source_file`. |
| silver | `silver.products`, `silver.customers` | Latest-snapshot dimensions, rebuilt by `CREATE OR REPLACE TABLE` (not declared in `ddl.sql`). Products: `product_id`, `title`, `category`, `list_price`. Customers: `customer_id`, `email`, `full_name`, `country`, `signup_date`. |
| gold | `gold.daily_sales` | `ds`, `country`, `category`, `orders`, `units`, `paid_orders`, `gross_revenue` (`DECIMAL(14,2)`), `avg_order_value`. One row per `(ds, country, category)`. |
| gold | `gold.customer_ltv` | `customer_id`, `first_order_ds`, `last_order_ds`, `orders`, `lifetime_revenue`. Full refresh over all of silver (not declared in `ddl.sql`). |
| dq | `dq.results` | `ds`, `stage`, `check_name`, `severity`, `failures`, `passed`, `checked_at`. One row per check per stage per day. |

Silver rules (`sql/silver_orders.sql`):

* Typing and repair: `TRIM` on every column; `TRY_CAST` for `qty`, `unit_price` and `ordered_at` (a bad value becomes `NULL`, then a reject reason); `,` replaced by `.` in `unit_price`; `status` lower-cased; `country` upper-cased; empty `order_id`, `customer_id` and `product_id` become `NULL`.
* A row is rejected with the **first matching** reason, in this order: `missing_order_id`, `missing_customer_id`, `invalid_qty` (null or `<= 0`), `invalid_price` (null or `< 0`), `invalid_timestamp`, `invalid_status` (not one of `placed`, `paid`, `shipped`, `cancelled`, `returned`).
* Among valid rows with the same `order_id`, the one with the latest `ordered_at` wins (ties: higher `qty`, higher `unit_price`, then `status`). The others go to `silver.orders_rejected` with reason `duplicate_order_id`.

Gold rules (`sql/gold.sql`):

* `orders` counts distinct orders of any status; `paid_orders`, `gross_revenue` and `avg_order_value` use only `paid` and `shipped`.
* Country comes from `silver.customers`, falling back to the order's country; category from `silver.products`, falling back to `unknown`.

Quality checks (`foundation/quality.py`; each is SQL returning the number of failing rows):

| Stage | Check name | Severity |
|---|---|---|
| silver | `silver.orders.order_id_not_null`, `silver.orders.customer_id_not_null`, `silver.orders.order_id_unique`, `silver.orders.qty_positive`, `silver.orders.status_accepted`, `silver.orders.no_row_lost` | error |
| silver | `silver.orders.reject_rate_under_10pct`, `silver.orders.volume_within_50pct_of_7d_avg` | warn |
| gold | `gold.daily_sales.country_not_null`, `gold.daily_sales.country_category_unique`, `gold.daily_sales.revenue_reconciles_with_silver`, `gold.daily_sales.orders_reconcile_with_silver` | error |

The volume check only evaluates when at least 3 days of history exist in the previous 7 days; otherwise it passes.
The revenue reconciliation tolerance is 0.005.

## 4. Functional requirements

| ID | Requirement | Verified by |
|---|---|---|
| FR-1 | Bronze ingestion loads the three CSV files of a day into `bronze.*` and returns the row count per table. | `test_happy_path_loads_every_layer` |
| FR-2 | A missing raw file raises `FileNotFoundError`. | `test_missing_raw_file_is_an_error` |
| FR-3 | Schema drift in a raw file (missing or renamed columns) raises an error and rolls back the whole bronze load, leaving earlier data untouched. | `test_schema_drift_fails_loudly_and_rolls_back` |
| FR-4 | `ds` is parsed as an ISO date before it reaches SQL; anything else raises `ValueError`. | `test_invalid_ds_is_rejected_before_touching_sql` |
| FR-5 | Recoverable defects (decimal commas, messy status casing/whitespace) are repaired into silver, not rejected. | `test_recoverable_defects_are_fixed_not_rejected` |
| FR-6 | Unrecoverable rows are kept in `silver.orders_rejected` with a reason; duplicate deliveries get `duplicate_order_id`, missing keys get `missing_customer_id`. | `test_happy_path_loads_every_layer` |
| FR-7 | Every bronze row ends up in exactly one of `silver.orders` or `silver.orders_rejected`. | `test_no_row_is_lost_between_bronze_and_silver` |
| FR-8 | `gold.daily_sales` is built for the day and returns its row count; `gold.customer_ltv` is refreshed. | `test_happy_path_loads_every_layer`, `test_rerunning_is_idempotent` |
| FR-9 | A failing `error` check raises `DataQualityError` naming the check, and the failure is persisted in `dq.results` before the exception is raised. | `test_quality_gate_blocks_corrupted_silver` |
| FR-10 | Gold revenue is reconciled against silver revenue on every run; a mismatch stops the run. | `test_gold_reconciles_with_silver_revenue` |
| FR-11 | The DAG file parses, defines one task function per stage, and declares `catchup=True` and `max_active_runs=1`. | `test_dag_file_is_valid_and_declares_the_expected_contract` |

## 5. Quality requirements

| ID | Requirement | Verified by |
|---|---|---|
| QR-1 | **Idempotency:** running all days a second time leaves `silver.orders`, `silver.orders_rejected`, `gold.daily_sales` and `gold.customer_ltv` identical (load timestamps excluded). | `test_rerunning_is_idempotent` |
| QR-2 | **Back-fill order independence:** processing days in reverse order gives the same tables as forward order. | `test_backfill_order_does_not_change_the_result` |
| QR-3 | **No silent loss:** bronze count equals silver plus rejected. Also enforced at run time by `silver.orders.no_row_lost`. | `test_no_row_is_lost_between_bronze_and_silver` |
| QR-4 | **Fail loudly:** bad schema, missing file, invalid `ds` and failed error checks raise; none loads nulls or continues. | `test_schema_drift_fails_loudly_and_rolls_back`, `test_missing_raw_file_is_an_error`, `test_invalid_ds_is_rejected_before_touching_sql`, `test_quality_gate_blocks_corrupted_silver` |
| QR-5 | **Atomicity per step:** a failed bronze load leaves no partial rows. | `test_schema_drift_fails_loudly_and_rolls_back` |
| QR-6 | **Reconciliation:** gold agrees with silver on revenue every run. | `test_gold_reconciles_with_silver_revenue` |

Non-functional requirements:

| ID | Requirement | Evidence |
|---|---|---|
| NFR-1 | Reproducibility: the generator uses seeded `random.Random` instances (default seed 7), no network. | Used by every test through the `raw_dir` fixture; no dedicated determinism test. |
| NFR-2 | Portability: Python 3.10 or newer; one runtime dependency (`duckdb>=1.0`); Airflow is an optional extra. | `pyproject.toml`. CI matrix runs 3.10 and 3.12 (`.github/workflows/ci.yml`); locally only 3.12 was run. |
| NFR-3 | Speed: a 7-day local run (about 800 raw order rows) completes in seconds; the full suite took 13 to 20 s on a laptop in three runs. | Measured (`python -m pytest -q`: 11 passed each time); not a guaranteed bound. |
| NFR-4 | Style gate: `ruff check .` is clean (line length 100). | CI step and local run. |

Measured on a local 7-day run (`--generate --start 2026-01-01 --days 7`, seed 7):

| Measure | Value |
|---|---|
| Bronze order rows | 807 |
| Silver orders | 770 |
| Rejected | 37 (`duplicate_order_id` 20, `missing_customer_id` 9, `invalid_qty` 6, `invalid_timestamp` 2) |
| `gold.daily_sales` rows | 202 |
| `gold.customer_ltv` rows | 306 |
| `dq.results` rows | 84 (12 checks x 7 days) |
| Warnings raised | none |

## 6. Interfaces

CLI:

```bash
python -m foundation.pipeline [--raw data/raw] [--db data/warehouse.duckdb] \
    [--start 2026-01-01] [--days 7] [--generate]
```

* Processes `--days` consecutive days from `--start`, printing one JSON report per day (`ds`, `bronze`, `silver`, `gold_rows`, `warnings`).
* `--generate` first writes synthetic partitions (seed fixed at 7; not exposed on the command line).
* Exit code `0` on success. If an `error` check fails, the message `BLOCKED by data quality gate: ...` goes to stderr, the run stops at that day (later days are not processed) and the exit code is `1`. Other failures (missing file, schema drift, invalid `--start`) propagate as exceptions.

Python API (`foundation.pipeline`): `connect(db_path)`, `ingest_bronze(con, ds, raw_dir)`, `build_silver(con, ds)`,
`check_silver(con, ds)`, `build_gold(con, ds)`, `check_gold(con, ds)`, `run_day(con, ds, raw_dir)`.
`foundation.quality` exposes `Check`, `CheckResult`, `DataQualityError`, `SILVER_CHECKS`, `GOLD_CHECKS`, `run_stage`.

Airflow DAG (`dags/retail_daily.py`): `dag_id="retail_daily"`, schedule `0 6 * * *`, start 2026-01-01 UTC, `catchup=True`,
`max_active_runs=1`, `max_active_tasks=1`, 2 retries with a 5-minute delay. Chain:
`ingest_bronze >> build_silver >> check_silver >> build_gold >> check_gold`. Configuration through environment
variables `FOUNDATION_DB` (default `/opt/airflow/data/warehouse.duckdb`) and `FOUNDATION_RAW` (default `/opt/airflow/data/raw`).

## 7. Run it

```bash
pip install -e ".[dev]"
python -m foundation.pipeline --generate --start 2026-01-01 --days 7
python -m pytest -q
ruff check .
```

## 8. Known limitations and gaps

Not tested, or tested only indirectly:

* **Airflow was never run.** The DAG test parses the file with `ast` and looks for function names and two strings; it does not import Airflow or execute a task. `airflow` is an optional extra not installed by the tests.
* **No cloud warehouse was used.** The BigQuery/Snowflake/Databricks path is a design, not an implementation.
* `warn` checks (`reject_rate_under_10pct`, `volume_within_50pct_of_7d_avg`) have no dedicated test; neither do `qty_positive`, `status_accepted`, `customer_id_not_null`, `orders_reconcile_with_silver`.
* Reject reasons `missing_order_id`, `invalid_price` and `invalid_status` exist in the SQL, but the generator never produces them and no test covers them. Only `duplicate_order_id` and `missing_customer_id` are asserted (and `invalid_qty`, `invalid_timestamp` appear in generated data without being asserted).
* The repair test asserts that no `unit_price` is null and that statuses are in the accepted set; it does not assert exact repaired values.
* Silver dimensions (`silver.products`, `silver.customers`) have no direct test.

Design limits:

* The gold join to dimensions uses the **latest** snapshot at build time, not the snapshot of that day. The synthetic dimensions never change, so the back-fill test cannot reveal this.
* `ds` is the delivery partition, not the order date. Late or out-of-partition deliveries are not re-assigned.
* `order_id` uniqueness is enforced per `ds`; duplicates across different days are not detected.
* The quality gate runs **after** each build: a failing silver check stops gold from being built, but the silver partition is already written; a failing gold check leaves the new gold rows in place.
* `gold.customer_ltv` is a full refresh over all silver data and has no quality check.
* Returns and cancellations are not netted from revenue; `gross_revenue` counts only `paid` and `shipped`.
* Warn checks depend on what has already been processed (the volume check looks at earlier days), so their results depend on run order; they are not part of the idempotency comparison.
* DuckDB allows one writer, so the DAG is serialized (`max_active_tasks=1`).
* The `ddl.sql` and SQL files are split on `;`; a semicolon inside a SQL string or comment would break the split.
