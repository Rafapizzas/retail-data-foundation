# retail-data-foundation

![ci](https://github.com/Rafapizzas/retail-data-foundation/actions/workflows/ci.yml/badge.svg)

A small but complete **medallion data platform** (bronze → silver → gold) with **idempotent daily loads**,
**data quality gates between layers**, and an **Airflow DAG**. It runs locally on DuckDB in seconds, with
fully synthetic data from a fictional online bookstore ("Lumen Books").

**Documentation:** [Specification](docs/SPECIFICATION.md) · [Design](docs/DESIGN.md).

> Everything in this repository is original work built on invented data. It is a generic
> demonstration of data platform engineering practices, not derived from any employer's code, schemas or data.

```mermaid
flowchart LR
    RAW[(raw CSV<br/>ds=YYYY-MM-DD)] --> B[bronze<br/>raw text + lineage]
    B --> S[silver<br/>typed, deduplicated]
    S -. rejected rows + reason .-> R[(silver.orders_rejected)]
    S --> Q1{quality gate}
    Q1 --> G[gold<br/>daily_sales, customer_ltv]
    G --> Q2{quality gate}
    Q1 & Q2 --> DQ[(dq.results)]
```

## Why it is built this way

| Problem in real pipelines | What this repo does |
|---|---|
| A re-run or backfill duplicates data | The daily tables (`bronze.*`, `silver.orders`, `silver.orders_rejected`, `gold.daily_sales`) overwrite **one partition** (`DELETE` + `INSERT`) inside a transaction. The dimensions and `gold.customer_ltv` are rebuilt in full from the latest snapshot. Tests prove that running twice, or in reverse order, gives identical tables. |
| Bad rows silently vanish | Invalid rows go to `silver.orders_rejected` **with a reason**. A check proves `bronze = silver + rejected` (nothing lost). |
| Bad data reaches dashboards | `error` checks stop the run **before the next layer is built** (a failed silver check means gold is not built); `warn` checks (volume anomaly, reject rate) are recorded without blocking. The layer that failed is already written, so consumers should read from the last gold run that passed. |
| A source renames a column | Explicit column lists make the load **fail loudly** and roll back, instead of loading nulls. |
| Numbers that do not add up | Gold revenue and order counts are **reconciled against silver** on every run. |
| Logic buried in the scheduler | Business logic is plain, tested Python/SQL. The DAG only orchestrates it. |
| SQL injection through parameters | `ds` is parsed as an ISO date before it is ever put in SQL (there is a test for it). |

## Quick start

```bash
pip install -e ".[dev]"
python -m foundation.pipeline --generate --start 2026-01-01 --days 7
python -m pytest
```

First line of the output (synthetic data, seed 7):

```text
{"ds": "2026-01-01", "bronze": {"orders": 104, "customers": 400, "products": 60}, "silver": {"orders": 98, "rejected": 6}, "gold_rows": 29, "warnings": []}
```

Rejected reasons found in that run: `duplicate_order_id`, `missing_customer_id`, `invalid_qty`, `invalid_timestamp`.
Recoverable defects (decimal commas like `12,50`, messy casing like `" PAID "`) are **repaired**, not rejected.

## Layout

```text
src/foundation/
  synth.py        deterministic synthetic raw data with injected defects
  pipeline.py     stages: ingest_bronze, build_silver, check_silver, build_gold, check_gold, run_day
  quality.py      declarative checks (SQL returns failing rows), persisted in dq.results
  sql/            ddl.sql, silver_orders.sql, silver_dims.sql, gold.sql
dags/retail_daily.py   Airflow DAG (import fallback for Airflow 2.x and 3.x; the tests parse it, they do not run Airflow)
tests/                 11 tests: idempotency, backfill order, DQ gates, schema drift, injection
```

## From DuckDB to BigQuery

The layering and contracts are warehouse-agnostic. On BigQuery the same design maps to:

* bronze/silver/gold → datasets; daily tables **partitioned by `ds`** with `require_partition_filter`.
* `DELETE` + `INSERT` → `MERGE`, or `INSERT` into the partition decorator with `WRITE_TRUNCATE`.
* `QUALIFY ROW_NUMBER()` and `TRY_CAST` → same syntax / `SAFE_CAST`.
* DAG tasks → one `BigQueryInsertJobOperator` per stage, still `catchup=True` and idempotent; the
  `max_active_tasks=1` limit (DuckDB is single-writer) can be removed.
* `dq.results` → a table you can chart, alert on, and trend.

## Skills demonstrated

Python · SQL · Airflow · medallion architecture · idempotent/backfillable pipelines · data quality
engineering · testing (pytest) · CI (GitHub Actions) · warehouse design (BigQuery-ready).

---

## Resumen en español

Plataforma de datos **medallón** (bronze → silver → gold) con **cargas diarias idempotentes**, **controles de
calidad entre capas** y un **DAG de Airflow**. Se ejecuta en local con DuckDB y datos 100 % sintéticos de una
librería ficticia. Los tests demuestran que reejecutar un día (o procesar en orden inverso) produce
exactamente las mismas tablas, que ninguna fila se pierde entre bronze y silver, y que un cambio de esquema en
el origen hace fallar la carga en lugar de cargar nulos.

```bash
pip install -e ".[dev]"
python -m foundation.pipeline --generate --start 2026-01-01 --days 7
python -m pytest
```

Todo el contenido es trabajo original sobre datos inventados: no procede de ningún empleador.

## License

MIT
