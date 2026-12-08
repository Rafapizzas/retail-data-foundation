import ast
from pathlib import Path

import duckdb
import pytest

from foundation import pipeline, quality

from .conftest import ds_list, snapshot


def test_happy_path_loads_every_layer(con, raw_dir):
    for ds in ds_list():
        report = pipeline.run_day(con, ds, raw_dir)
        assert report["silver"]["orders"] > 0
        assert report["gold_rows"] > 0
    assert con.execute("SELECT COUNT(*) FROM silver.orders_rejected").fetchone()[0] > 0
    reasons = {
        r[0] for r in con.execute("SELECT DISTINCT reason FROM silver.orders_rejected").fetchall()
    }
    assert {"duplicate_order_id", "missing_customer_id"} <= reasons


def test_no_row_is_lost_between_bronze_and_silver(con, raw_dir):
    for ds in ds_list():
        pipeline.run_day(con, ds, raw_dir)
    bronze = con.execute("SELECT COUNT(*) FROM bronze.orders").fetchone()[0]
    silver = con.execute("SELECT COUNT(*) FROM silver.orders").fetchone()[0]
    rejected = con.execute("SELECT COUNT(*) FROM silver.orders_rejected").fetchone()[0]
    assert bronze == silver + rejected


def test_recoverable_defects_are_fixed_not_rejected(con, raw_dir):
    pipeline.run_day(con, ds_list()[0], raw_dir)
    # decimal commas and messy status casing must survive into silver as clean values
    statuses = {r[0] for r in con.execute("SELECT DISTINCT status FROM silver.orders").fetchall()}
    assert statuses <= {"placed", "paid", "shipped", "cancelled", "returned"}
    assert (
        con.execute("SELECT COUNT(*) FROM silver.orders WHERE unit_price IS NULL").fetchone()[0]
        == 0
    )


def test_rerunning_is_idempotent(con, raw_dir):
    for ds in ds_list():
        pipeline.run_day(con, ds, raw_dir)
    first = snapshot(con)
    for ds in ds_list():  # run everything a second time
        pipeline.run_day(con, ds, raw_dir)
    assert snapshot(con) == first


def test_backfill_order_does_not_change_the_result(raw_dir):
    forward, backward = pipeline.connect(), pipeline.connect()
    for ds in ds_list():
        pipeline.run_day(forward, ds, raw_dir)
    for ds in reversed(ds_list()):
        pipeline.run_day(backward, ds, raw_dir)
    assert snapshot(forward) == snapshot(backward)


def test_quality_gate_blocks_corrupted_silver(con, raw_dir):
    ds = ds_list()[0]
    pipeline.ingest_bronze(con, ds, raw_dir)
    pipeline.build_silver(con, ds)
    con.execute(
        f"INSERT INTO silver.orders SELECT * FROM silver.orders WHERE ds = DATE '{ds}' LIMIT 1"
    )
    with pytest.raises(quality.DataQualityError, match="order_id_unique"):
        pipeline.check_silver(con, ds)
    failed = con.execute(
        "SELECT COUNT(*) FROM dq.results WHERE ds = CAST(? AS DATE) AND NOT passed", [ds]
    ).fetchone()[0]
    assert failed >= 1  # the failure is persisted, not just raised


def test_gold_reconciles_with_silver_revenue(con, raw_dir):
    ds = ds_list()[0]
    pipeline.run_day(con, ds, raw_dir)
    con.execute(
        f"UPDATE gold.daily_sales SET gross_revenue = gross_revenue + 1 WHERE ds = DATE '{ds}'"
    )
    with pytest.raises(quality.DataQualityError, match="revenue_reconciles"):
        pipeline.check_gold(con, ds)


def test_schema_drift_fails_loudly_and_rolls_back(con, raw_dir, tmp_path):
    ds = ds_list()[0]
    pipeline.ingest_bronze(con, ds, raw_dir)
    before = con.execute("SELECT COUNT(*) FROM bronze.orders").fetchone()[0]

    drifted = tmp_path / f"ds={ds}"
    drifted.mkdir(parents=True)
    for name in ("customers.csv", "products.csv"):
        (drifted / name).write_text(
            (raw_dir / f"ds={ds}" / name).read_text(encoding="utf-8"), encoding="utf-8"
        )
    (drifted / "orders.csv").write_text("order_id,qty\nO1,2\n", encoding="utf-8")  # columns missing

    with pytest.raises(duckdb.Error):
        pipeline.ingest_bronze(con, ds, tmp_path)
    assert con.execute("SELECT COUNT(*) FROM bronze.orders").fetchone()[0] == before


def test_missing_raw_file_is_an_error(con, tmp_path):
    with pytest.raises(FileNotFoundError):
        pipeline.ingest_bronze(con, "2026-01-01", tmp_path)


def test_invalid_ds_is_rejected_before_touching_sql(con, raw_dir):
    with pytest.raises(ValueError):
        pipeline.build_silver(con, "2026-01-01'; DROP TABLE silver.orders; --")


def test_dag_file_is_valid_and_declares_the_expected_contract():
    source = (Path(__file__).parents[1] / "dags" / "retail_daily.py").read_text(encoding="utf-8")
    tree = ast.parse(source)
    functions = {n.name for n in ast.walk(tree) if isinstance(n, ast.FunctionDef)}
    assert {
        "ingest_bronze",
        "build_silver",
        "check_silver",
        "build_gold",
        "check_gold",
    } <= functions
    assert "catchup=True" in source and "max_active_runs=1" in source
