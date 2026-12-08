"""Daily medallion DAG.

bronze -> silver -> quality gate -> gold -> quality gate

* ``catchup=True`` + idempotent tasks: any day can be backfilled or re-run safely.
* ``max_active_runs=1`` / ``max_active_tasks=1``: DuckDB allows a single writer. On BigQuery
  these limits would be lifted and each layer would run as a partition-scoped query job.
* Business logic lives in ``foundation.pipeline`` (plain Python, unit-tested), not in the DAG.
"""

from __future__ import annotations

import os
from datetime import timedelta

import pendulum

try:  # Airflow 3
    from airflow.sdk import dag, task
except ImportError:  # Airflow 2.x
    from airflow.decorators import dag, task

from foundation import pipeline

DB_PATH = os.environ.get("FOUNDATION_DB", "/opt/airflow/data/warehouse.duckdb")
RAW_DIR = os.environ.get("FOUNDATION_RAW", "/opt/airflow/data/raw")


def _with_connection(func, ds: str, *extra):
    con = pipeline.connect(DB_PATH)
    try:
        return func(con, ds, *extra)
    finally:
        con.close()


@dag(
    dag_id="retail_daily",
    schedule="0 6 * * *",
    start_date=pendulum.datetime(2026, 1, 1, tz="UTC"),
    catchup=True,
    max_active_runs=1,
    max_active_tasks=1,
    default_args={"retries": 2, "retry_delay": timedelta(minutes=5)},
    tags=["portfolio", "medallion"],
    doc_md=__doc__,
)
def retail_daily():
    @task
    def ingest_bronze(ds=None) -> dict:
        return _with_connection(pipeline.ingest_bronze, ds, RAW_DIR)

    @task
    def build_silver(ds=None) -> dict:
        return _with_connection(pipeline.build_silver, ds)

    @task
    def check_silver(ds=None) -> int:
        return len(_with_connection(pipeline.check_silver, ds))

    @task
    def build_gold(ds=None) -> int:
        return _with_connection(pipeline.build_gold, ds)

    @task
    def check_gold(ds=None) -> int:
        return len(_with_connection(pipeline.check_gold, ds))

    ingest_bronze() >> build_silver() >> check_silver() >> build_gold() >> check_gold()


retail_daily()
