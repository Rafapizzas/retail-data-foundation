"""Pipeline stages. Each stage is idempotent and can be re-run for any day.

Design rules:
* Partition overwrite (DELETE + INSERT) inside one transaction, so a failure leaves no half data.
* Quality gates sit *between* layers: bad data never reaches gold.
* Schema drift in the raw files fails loudly instead of loading nulls.
"""

from __future__ import annotations

import argparse
import json
import sys
from datetime import date, datetime, timedelta, timezone
from pathlib import Path

import duckdb

from . import quality, synth

SQL_DIR = Path(__file__).with_name("sql")

BRONZE_COLUMNS: dict[str, list[str]] = {
    "orders": synth.ORDER_FIELDS,
    "customers": synth.CUSTOMER_FIELDS,
    "products": synth.PRODUCT_FIELDS,
}


def connect(db_path: str | Path = ":memory:") -> duckdb.DuckDBPyConnection:
    con = duckdb.connect(str(db_path))
    ddl = (SQL_DIR / "ddl.sql").read_text(encoding="utf-8")
    for statement in (s.strip() for s in ddl.split(";")):
        if statement:
            con.execute(statement)
    return con


def _validated(ds: str) -> str:
    return date.fromisoformat(ds).isoformat()


def _literal(value: str) -> str:
    return "'" + value.replace("'", "''") + "'"


def _run_sql_file(con: duckdb.DuckDBPyConnection, name: str, ds: str) -> None:
    """Run every statement of a SQL file in a single transaction."""
    text = (SQL_DIR / name).read_text(encoding="utf-8").replace("{ds}", _validated(ds))
    statements = [s.strip() for s in text.split(";") if s.strip()]
    con.begin()
    try:
        for statement in statements:
            con.execute(statement)
        con.commit()
    except Exception:
        con.rollback()
        raise


def ingest_bronze(con: duckdb.DuckDBPyConnection, ds: str, raw_dir: str | Path) -> dict[str, int]:
    ds = _validated(ds)
    now = datetime.now(timezone.utc).strftime("%Y-%m-%d %H:%M:%S")
    counts: dict[str, int] = {}
    con.begin()
    try:
        for table, columns in BRONZE_COLUMNS.items():
            path = Path(raw_dir) / f"ds={ds}" / f"{table}.csv"
            if not path.exists():
                raise FileNotFoundError(f"missing raw file: {path}")
            con.execute(f"DELETE FROM bronze.{table} WHERE _ds = DATE '{ds}'")
            # An explicit column list makes missing/renamed columns fail instead of loading nulls.
            con.execute(
                f"INSERT INTO bronze.{table} "
                f"SELECT {', '.join(columns)}, DATE '{ds}', TIMESTAMP '{now}', "
                f"{_literal(f'ds={ds}/{table}.csv')} "
                f"FROM read_csv({_literal(path.as_posix())}, header = true, all_varchar = true)"
            )
            counts[table] = con.execute(
                f"SELECT COUNT(*) FROM bronze.{table} WHERE _ds = DATE '{ds}'"
            ).fetchone()[0]
        con.commit()
    except Exception:
        con.rollback()
        raise
    return counts


def build_silver(con: duckdb.DuckDBPyConnection, ds: str) -> dict[str, int]:
    _run_sql_file(con, "silver_orders.sql", ds)
    _run_sql_file(con, "silver_dims.sql", ds)
    ds = _validated(ds)
    return {
        "orders": con.execute(
            f"SELECT COUNT(*) FROM silver.orders WHERE ds = DATE '{ds}'"
        ).fetchone()[0],
        "rejected": con.execute(
            f"SELECT COUNT(*) FROM silver.orders_rejected WHERE ds = DATE '{ds}'"
        ).fetchone()[0],
    }


def check_silver(con: duckdb.DuckDBPyConnection, ds: str) -> list[quality.CheckResult]:
    return quality.run_stage(con, "silver", ds, quality.SILVER_CHECKS)


def build_gold(con: duckdb.DuckDBPyConnection, ds: str) -> int:
    _run_sql_file(con, "gold.sql", ds)
    return con.execute(
        f"SELECT COUNT(*) FROM gold.daily_sales WHERE ds = DATE '{_validated(ds)}'"
    ).fetchone()[0]


def check_gold(con: duckdb.DuckDBPyConnection, ds: str) -> list[quality.CheckResult]:
    return quality.run_stage(con, "gold", ds, quality.GOLD_CHECKS)


def run_day(con: duckdb.DuckDBPyConnection, ds: str, raw_dir: str | Path) -> dict:
    """Run the full chain for one day. Raises DataQualityError if a gate fails."""
    bronze = ingest_bronze(con, ds, raw_dir)
    silver = build_silver(con, ds)
    silver_checks = check_silver(con, ds)
    gold_rows = build_gold(con, ds)
    gold_checks = check_gold(con, ds)
    warnings = [
        c.name for c in silver_checks + gold_checks if c.severity == "warn" and not c.passed
    ]
    return {
        "ds": ds,
        "bronze": bronze,
        "silver": silver,
        "gold_rows": gold_rows,
        "warnings": warnings,
    }


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description="Run the retail medallion pipeline locally.")
    parser.add_argument("--raw", default="data/raw", help="raw landing folder")
    parser.add_argument("--db", default="data/warehouse.duckdb", help="DuckDB file")
    parser.add_argument("--start", default="2026-01-01", help="first ds (YYYY-MM-DD)")
    parser.add_argument("--days", type=int, default=7, help="number of consecutive days")
    parser.add_argument("--generate", action="store_true", help="create synthetic raw data first")
    args = parser.parse_args(argv)

    start = date.fromisoformat(args.start)
    Path(args.db).parent.mkdir(parents=True, exist_ok=True)
    if args.generate:
        synth.generate(args.raw, start, args.days)
    con = connect(args.db)
    exit_code = 0
    for offset in range(args.days):
        ds = (start + timedelta(days=offset)).isoformat()
        try:
            print(json.dumps(run_day(con, ds, args.raw)))
        except quality.DataQualityError as exc:
            print(f"BLOCKED by data quality gate: {exc}", file=sys.stderr)
            exit_code = 1
            break
    con.close()
    return exit_code


if __name__ == "__main__":
    raise SystemExit(main())
