from datetime import date

import pytest

from foundation import pipeline, synth

START = date(2026, 1, 1)
DAYS = 8


@pytest.fixture(scope="session")
def raw_dir(tmp_path_factory):
    path = tmp_path_factory.mktemp("raw")
    synth.generate(path, START, DAYS)
    return path


@pytest.fixture()
def con():
    connection = pipeline.connect(":memory:")
    yield connection
    connection.close()


def ds_list(days: int = DAYS) -> list[str]:
    return [(START.fromordinal(START.toordinal() + i)).isoformat() for i in range(days)]


def snapshot(con) -> dict[str, list[tuple]]:
    """Deterministic content of the business tables (ignores load timestamps)."""
    return {
        "silver.orders": con.execute("SELECT * FROM silver.orders ORDER BY ALL").fetchall(),
        "silver.orders_rejected": con.execute(
            "SELECT * FROM silver.orders_rejected ORDER BY ALL"
        ).fetchall(),
        "gold.daily_sales": con.execute("SELECT * FROM gold.daily_sales ORDER BY ALL").fetchall(),
        "gold.customer_ltv": con.execute("SELECT * FROM gold.customer_ltv ORDER BY ALL").fetchall(),
    }
