"""Declarative data quality checks that gate each pipeline stage.

Every check is a SQL query that returns the number of *failing* rows (0 = pass).
Checks with severity ``error`` stop the pipeline; ``warn`` checks are recorded only.
Results are persisted to ``dq.results`` so quality is observable over time.
"""

from __future__ import annotations

from dataclasses import dataclass
from datetime import date, datetime, timezone

import duckdb


class DataQualityError(RuntimeError):
    """Raised when at least one ``error`` severity check fails."""


@dataclass(frozen=True)
class Check:
    name: str
    stage: str
    severity: str  # "error" | "warn"
    sql: str  # may use {ds}; must return a single integer = failing rows

    def __post_init__(self) -> None:
        if self.severity not in {"error", "warn"}:
            raise ValueError(f"invalid severity: {self.severity}")


@dataclass(frozen=True)
class CheckResult:
    name: str
    stage: str
    severity: str
    failures: int

    @property
    def passed(self) -> bool:
        return self.failures == 0


def _not_null(stage: str, table: str, column: str) -> Check:
    return Check(
        f"{table}.{column}_not_null",
        stage,
        "error",
        f"SELECT COUNT(*) FROM {table} WHERE ds = DATE '{{ds}}' AND {column} IS NULL",
    )


def _unique(stage: str, table: str, columns: str) -> Check:
    return Check(
        f"{table}.{columns.replace(', ', '_')}_unique",
        stage,
        "error",
        f"SELECT COUNT(*) FROM (SELECT {columns} FROM {table} WHERE ds = DATE '{{ds}}' "
        f"GROUP BY {columns} HAVING COUNT(*) > 1)",
    )


SILVER_CHECKS: list[Check] = [
    _not_null("silver", "silver.orders", "order_id"),
    _not_null("silver", "silver.orders", "customer_id"),
    _unique("silver", "silver.orders", "order_id"),
    Check(
        "silver.orders.qty_positive",
        "silver",
        "error",
        "SELECT COUNT(*) FROM silver.orders WHERE ds = DATE '{ds}' AND qty <= 0",
    ),
    Check(
        "silver.orders.status_accepted",
        "silver",
        "error",
        "SELECT COUNT(*) FROM silver.orders WHERE ds = DATE '{ds}' "
        "AND status NOT IN ('placed', 'paid', 'shipped', 'cancelled', 'returned')",
    ),
    Check(
        "silver.orders.no_row_lost",  # bronze == silver + rejected, nothing disappears silently
        "silver",
        "error",
        "SELECT ABS("
        "(SELECT COUNT(*) FROM bronze.orders WHERE _ds = DATE '{ds}') - "
        "(SELECT COUNT(*) FROM silver.orders WHERE ds = DATE '{ds}') - "
        "(SELECT COUNT(*) FROM silver.orders_rejected WHERE ds = DATE '{ds}'))",
    ),
    Check(
        "silver.orders.reject_rate_under_10pct",
        "silver",
        "warn",
        "SELECT CASE WHEN (SELECT COUNT(*) FROM silver.orders_rejected WHERE ds = DATE '{ds}') > "
        "0.10 * NULLIF((SELECT COUNT(*) FROM bronze.orders WHERE _ds = DATE '{ds}'), 0) "
        "THEN 1 ELSE 0 END",
    ),
    Check(
        "silver.orders.volume_within_50pct_of_7d_avg",
        "silver",
        "warn",
        "WITH hist AS ("
        "  SELECT ds, COUNT(*) AS n FROM silver.orders "
        "  WHERE ds < DATE '{ds}' AND ds >= DATE '{ds}' - INTERVAL 7 DAY GROUP BY ds), "
        "cur AS (SELECT COUNT(*) AS n FROM silver.orders WHERE ds = DATE '{ds}') "
        "SELECT CASE WHEN (SELECT COUNT(*) FROM hist) < 3 THEN 0 "
        "WHEN cur.n < 0.5 * (SELECT AVG(n) FROM hist) "
        "  OR cur.n > 1.5 * (SELECT AVG(n) FROM hist) THEN 1 ELSE 0 END FROM cur",
    ),
]

GOLD_CHECKS: list[Check] = [
    _not_null("gold", "gold.daily_sales", "country"),
    _unique("gold", "gold.daily_sales", "country, category"),
    Check(
        "gold.daily_sales.revenue_reconciles_with_silver",
        "gold",
        "error",
        "SELECT CASE WHEN ABS("
        "COALESCE((SELECT SUM(gross_revenue) FROM gold.daily_sales WHERE ds = DATE '{ds}'), 0) - "
        "COALESCE((SELECT SUM(qty * unit_price) FROM silver.orders "
        "WHERE ds = DATE '{ds}' AND status IN ('paid', 'shipped')), 0)) > 0.005 "
        "THEN 1 ELSE 0 END",
    ),
    Check(
        "gold.daily_sales.orders_reconcile_with_silver",
        "gold",
        "error",
        "SELECT ABS("
        "COALESCE((SELECT SUM(orders) FROM gold.daily_sales WHERE ds = DATE '{ds}'), 0) - "
        "(SELECT COUNT(*) FROM silver.orders WHERE ds = DATE '{ds}'))",
    ),
]


def _validated(ds: str) -> str:
    return date.fromisoformat(ds).isoformat()


def run_checks(con: duckdb.DuckDBPyConnection, checks: list[Check], ds: str) -> list[CheckResult]:
    ds = _validated(ds)
    results = []
    for check in checks:
        failures = int(con.execute(check.sql.format(ds=ds)).fetchone()[0] or 0)
        results.append(CheckResult(check.name, check.stage, check.severity, failures))
    return results


def persist(
    con: duckdb.DuckDBPyConnection, ds: str, stage: str, results: list[CheckResult]
) -> None:
    ds = _validated(ds)
    now = datetime.now(timezone.utc).strftime("%Y-%m-%d %H:%M:%S")
    con.execute(f"DELETE FROM dq.results WHERE ds = DATE '{ds}' AND stage = ?", [stage])
    for r in results:
        con.execute(
            f"INSERT INTO dq.results VALUES (DATE '{ds}', ?, ?, ?, ?, ?, TIMESTAMP '{now}')",
            [r.stage, r.name, r.severity, r.failures, r.passed],
        )


def run_stage(
    con: duckdb.DuckDBPyConnection, stage: str, ds: str, checks: list[Check]
) -> list[CheckResult]:
    """Run, persist and enforce the checks of one stage."""
    results = run_checks(con, checks, ds)
    persist(con, ds, stage, results)
    blocking = [r for r in results if r.severity == "error" and not r.passed]
    if blocking:
        detail = ", ".join(f"{r.name} ({r.failures} failing)" for r in blocking)
        raise DataQualityError(f"[{stage}] {ds}: {detail}")
    return results
