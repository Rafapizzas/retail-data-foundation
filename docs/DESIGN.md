# Design - retail-data-foundation

## 1. Pipeline

```mermaid
flowchart LR
    RAW[(raw CSV<br/>ds=YYYY-MM-DD)] --> B[ingest_bronze<br/>all text + lineage]
    B --> S[build_silver<br/>typed, repaired, deduplicated]
    S -->|invalid or duplicate rows| R[(silver.orders_rejected<br/>with reason)]
    S --> Q1{check_silver}
    Q1 -->|error check fails| STOP1[DataQualityError<br/>run stops]
    Q1 -->|pass| G[build_gold<br/>daily_sales, customer_ltv]
    G --> Q2{check_gold}
    Q2 -->|error check fails| STOP2[DataQualityError<br/>run stops]
    Q1 --> DQ[(dq.results)]
    Q2 --> DQ
    D[silver.products and silver.customers<br/>latest snapshot] -.-> G
    S -.-> D
```

| Stage | Module / file | Input -> output |
|---|---|---|
| Generate | `synth.py` | seed + date range -> raw CSV partitions with injected defects |
| Ingest | `pipeline.ingest_bronze` | `ds=.../{orders,customers,products}.csv` -> `bronze.*` (text + `_ds`, `_ingested_at`, `_source_file`) |
| Clean | `pipeline.build_silver` with `sql/silver_orders.sql`, `sql/silver_dims.sql` | bronze partition -> `silver.orders`, `silver.orders_rejected`; latest bronze snapshot -> `silver.products`, `silver.customers` |
| Gate | `quality.run_stage` with `SILVER_CHECKS`, `GOLD_CHECKS` | checks -> `dq.results` rows, `DataQualityError` on a failed `error` check |
| Publish | `pipeline.build_gold` with `sql/gold.sql` | silver -> `gold.daily_sales` (one day), `gold.customer_ltv` (full refresh) |
| Orchestrate | `pipeline.run_day`, `pipeline.main`, `dags/retail_daily.py` | the five stages in order, by CLI or by Airflow |
| Schema | `sql/ddl.sql` | schemas and the tables declared up front (run by `pipeline.connect`) |

## 2. Decisions

Each decision lists the alternative that was rejected and why.

| # | Decision | Alternative rejected | Reason |
|---|---|---|---|
| D1 | Bronze stores everything as `VARCHAR` plus lineage columns | Type the data at ingestion | A single bad value must not fail or hide a whole file; typing happens in silver where bad rows can be classified and kept. |
| D2 | The daily tables overwrite **one partition** with `DELETE` + `INSERT` inside a transaction (the dimensions and `gold.customer_ltv` are full refreshes, see D7) | Append, or upsert by key | Append duplicates on re-run. Delete + insert is idempotent and a failure rolls back to the previous state. |
| D3 | Explicit column list when loading bronze | Auto-detected columns / `SELECT *` | A renamed or missing source column raises instead of loading nulls. |
| D4 | Rejected rows are stored with a reason | Drop them, or fail the load | Rejects stay auditable and the `no_row_lost` check can prove `bronze = silver + rejected`. |
| D5 | Repair what is unambiguous (decimal comma, casing, whitespace) | Reject every dirty row | Recoverable defects would otherwise inflate the reject rate and understate revenue. |
| D6 | Deterministic de-duplication: latest `ordered_at`, then `qty`, `unit_price`, `status` | Keep an arbitrary row | The same input always yields the same silver table, which idempotency tests rely on. |
| D7 | Dimensions are **latest-snapshot, full refresh** | History tables (SCD type 2) | Makes the result independent of the order days are processed. Cost: gold uses the current dimension, not the one valid on that day. |
| D8 | Quality checks are SQL returning the number of failing rows, with `error` and `warn` severities | Assertions inside Python, or only logging | Declarative, easy to add, results persisted in `dq.results` and trendable. `warn` allows anomaly signals without blocking. |
| D9 | Checks run between layers and raise `DataQualityError` | Continue and flag later | Stops the chain before the next layer is built. Failures are persisted before the exception is raised. |
| D10 | Gold is reconciled to silver (revenue, order count) on every run | Trust the SQL | Catches a wrong join or filter in the mart. The reconciliation test mutates a gold row and expects the gate to fire. |
| D11 | `ds` is parsed with `date.fromisoformat` before it is substituted into SQL; file paths go through a quoting helper | Interpolate raw strings | A malformed or hostile `ds` fails with `ValueError` before any SQL runs. |
| D12 | Business logic in `foundation.pipeline`; the DAG only calls it | Logic in operators / DAG file | The same code runs from the CLI and the tests without Airflow installed. |
| D13 | DAG: `catchup=True`, `max_active_runs=1`, `max_active_tasks=1` | Parallel runs | Tasks are idempotent, so back-fill is safe; DuckDB is single-writer, so the DAG is serialized. |
| D14 | One SQL file runs in one transaction (statements split on `;`) | One transaction per statement | A file's changes (delete + insert + rejects) commit together or not at all. |

## 3. Failure handling and idempotency

| Situation | Behaviour | Evidence |
|---|---|---|
| Raw file missing | `FileNotFoundError` before any write for that table; the bronze load is a single transaction, so earlier tables of that call roll back | `test_missing_raw_file_is_an_error` (error raised); rollback by design |
| Source drops or renames a column | Bronze insert raises a DuckDB error, transaction rolled back, previous bronze rows untouched | `test_schema_drift_fails_loudly_and_rolls_back` |
| Invalid `ds` | `ValueError` before SQL | `test_invalid_ds_is_rejected_before_touching_sql` |
| Error check fails | `DataQualityError`; result rows already stored in `dq.results`; CLI exits `1` and stops later days | `test_quality_gate_blocks_corrupted_silver`, `test_gold_reconciles_with_silver_revenue` |
| Run twice, or days in another order | Same business tables | `test_rerunning_is_idempotent`, `test_backfill_order_does_not_change_the_result` |
| SQL error in the middle of a silver or gold file | Rollback of that file | By design; not separately tested |
| `silver_dims.sql` fails after `silver_orders.sql` committed | Orders updated, dimensions stale until the next run | By design (two transactions); not tested |
| Gold check fails after gold was built | The run stops, but the new gold rows remain in the table until fixed and re-run | By design; not tested separately |
| Airflow task fails | Retried twice, 5 minutes apart; a deterministic quality failure is retried too | Configuration only; never executed in Airflow |

How idempotency is achieved: partition key `ds`; `DELETE ... WHERE ds = X` then `INSERT` in one transaction; temp tables rebuilt with
`CREATE OR REPLACE`; dimensions and `customer_ltv` rebuilt with `CREATE OR REPLACE TABLE`; `dq.results` rewritten per `(ds, stage)`.
The idempotency tests compare a snapshot that deliberately ignores `_ingested_at` and `checked_at`, which change on every run.

## 4. Production path (conceptual, not implemented)

The layering, the partition-overwrite contract and the checks do not depend on DuckDB. Mapping, as design only:

| Concern | Local (this repo) | Warehouse equivalent |
|---|---|---|
| Layers | DuckDB schemas | Datasets/schemas per layer in BigQuery, Snowflake or Databricks (Delta tables) |
| Landing | Local CSV folders | Object storage (GCS, S3, ADLS) with `ds=` prefixes; external tables or a load job into bronze |
| Partition overwrite | `DELETE` + `INSERT` in a transaction | BigQuery: partition-scoped load with truncate, or `MERGE`; Snowflake: delete + insert in a transaction, or `MERGE`; Databricks: `REPLACE WHERE` on the partition column or `MERGE` |
| Casting | `TRY_CAST` | `SAFE_CAST` (BigQuery), `TRY_CAST` (Snowflake, Databricks SQL) |
| De-duplication | `QUALIFY ROW_NUMBER()` | Same window function; `QUALIFY` exists in BigQuery and Snowflake, a subquery or CTE filter elsewhere |
| Orchestration | One DAG, serialized tasks | Managed Airflow (for example Cloud Composer, MWAA or Astronomer), one query-job operator per stage; the single-writer limits can be lifted because each job is partition-scoped |
| Quality results | `dq.results` table | Same table, plus alerting on `error` failures and a dashboard on `warn` trends |
| Secrets and paths | Environment variables | The platform's secret manager and connections, not files in the repo |

Things production would need that are not here: schema evolution handling instead of fail-only, SCD type 2 dimensions with point-in-time joins,
a dead-letter location for rejected rows, alert routing, access control and PII masking, and cost controls such as partition filters.

## 5. Testing strategy

* **Behavioural tests on real runs:** the fixture generates 8 days of synthetic data once, and each test runs the real pipeline on an in-memory DuckDB.
* **Properties:** idempotency and back-fill order independence compare full table snapshots; row conservation compares counts.
* **Failure injection:** duplicate a silver row, bump a gold revenue value, and feed an orders file with missing columns, expecting the specific gate or error.
* **Security-style test:** a `ds` with an injected statement must raise before any SQL runs.
* **DAG contract:** a static check (`ast` plus string match). It does not execute Airflow.
* **CI:** GitHub Actions runs `ruff check .` and `pytest -q` on Python 3.10 and 3.12.
* **Measured:** 11 tests, all passing locally on Python 3.12.

Gaps are listed in [SPECIFICATION.md](SPECIFICATION.md), section 8: warn checks, several reject reasons and the dimensions have no direct test, and
Airflow and a cloud warehouse were never used.

## 6. Risks

| Risk | Impact | Mitigation / status |
|---|---|---|
| Point-in-time dimension drift (gold joins to the latest snapshot) | Historic gold rows could differ from what was true that day | Accepted for order independence; the fix is SCD type 2. Not covered by tests because synthetic dimensions never change. |
| Gate runs after the write | Bad silver or gold data can sit in the table after a failed check | Downstream stages do not run; production would write to a staging table and swap on success. |
| Naive `;` split of SQL files | A semicolon inside a string or comment breaks execution | Current SQL contains none; a parser or one statement per file would remove the risk. |
| Retries on deterministic failures | A quality failure is retried twice before alerting | Could use a non-retryable exception type; not done. |
| Duplicate dimension keys within one delivery | `_ingested_at` is identical for all rows of a delivery, so the "latest" pick among duplicates is arbitrary | The synthetic data has unique keys; not tested. |
| Fixed-schema `ddl.sql` | Adding a column to an existing table does not migrate it | `IF NOT EXISTS` only; a migration tool would be needed. |
| Warn checks are order-dependent | The volume warning for a day depends on which earlier days were loaded | Warnings are informational; they are not part of the idempotency comparison. |
| Synthetic defects are a model of reality | Real feeds fail in ways the generator does not | The checks are the extension point; the generator should be extended with each real incident. |
