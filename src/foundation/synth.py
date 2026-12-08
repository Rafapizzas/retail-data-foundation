"""Deterministic synthetic raw data for a fictional online bookstore ("Lumen Books").

Everything here is invented. The generator deliberately injects realistic data problems
(duplicates, missing keys, invalid quantities, decimal commas, messy casing, bad timestamps)
so the pipeline and its quality gates have something real to catch.
"""

from __future__ import annotations

import csv
import random
from datetime import date, timedelta
from pathlib import Path

CATEGORIES = ["fiction", "science", "history", "children", "technology", "cooking"]
COUNTRIES = ["BR", "ES", "IE", "PT", "US"]
STATUSES = ["placed", "paid", "shipped", "cancelled", "returned"]
STATUS_WEIGHTS = [10, 55, 25, 6, 4]

ORDER_FIELDS = [
    "order_id", "customer_id", "product_id", "qty", "unit_price",
    "status", "ordered_at", "country",
]  # fmt: skip
CUSTOMER_FIELDS = ["customer_id", "email", "full_name", "country", "signup_date"]
PRODUCT_FIELDS = ["product_id", "title", "category", "list_price"]


def make_products(seed: int, n: int = 60) -> list[dict[str, str]]:
    rng = random.Random(f"products-{seed}")
    return [
        {
            "product_id": f"P{i:04d}",
            "title": f"Book {i}",
            "category": CATEGORIES[i % len(CATEGORIES)],
            "list_price": f"{rng.randint(900, 6900) / 100:.2f}",
        }
        for i in range(1, n + 1)
    ]


def make_customers(seed: int, n: int = 400) -> list[dict[str, str]]:
    rng = random.Random(f"customers-{seed}")
    base = date(2024, 1, 1)
    return [
        {
            "customer_id": f"C{i:05d}",
            "email": f"user{i}@example.org",
            "full_name": f"Customer {i}",
            "country": rng.choice(COUNTRIES),
            "signup_date": (base + timedelta(days=rng.randint(0, 700))).isoformat(),
        }
        for i in range(1, n + 1)
    ]


def make_orders(
    day: date,
    seed: int,
    customers: list[dict[str, str]],
    products: list[dict[str, str]],
) -> list[dict[str, str]]:
    """One day of raw orders, including injected defects (about 11% of rows, plus 3% exact duplicate deliveries)."""
    rng = random.Random(f"orders-{seed}-{day.isoformat()}")
    rows: list[dict[str, str]] = []
    for k in range(1, rng.randint(80, 140) + 1):
        customer = rng.choice(customers)
        product = rng.choice(products)
        status = rng.choices(STATUSES, weights=STATUS_WEIGHTS)[0]
        row = {
            "order_id": f"O{day:%Y%m%d}{k:05d}",
            "customer_id": customer["customer_id"],
            "product_id": product["product_id"],
            "qty": str(rng.randint(1, 4)),
            "unit_price": product["list_price"],
            "status": status,
            "ordered_at": f"{day.isoformat()}T{rng.randint(0, 23):02d}:"
            f"{rng.randint(0, 59):02d}:{rng.randint(0, 59):02d}",
            "country": customer["country"],
        }
        roll = rng.random()
        if roll < 0.015:
            row["customer_id"] = ""  # missing key -> rejected
        elif roll < 0.025:
            row["qty"] = str(rng.choice([0, -1]))  # invalid quantity -> rejected
        elif roll < 0.030:
            row["ordered_at"] = "not-a-date"  # bad timestamp -> rejected
        elif roll < 0.070:
            row["status"] = f" {status.upper()} "  # messy but recoverable
        elif roll < 0.110:
            row["unit_price"] = row["unit_price"].replace(".", ",")  # decimal comma, recoverable
        rows.append(row)
    duplicates = rng.sample(rows, k=max(1, int(len(rows) * 0.03)))
    rows.extend(dict(r) for r in duplicates)  # exact duplicate deliveries
    rng.shuffle(rows)
    return rows


def _write(path: Path, fields: list[str], rows: list[dict[str, str]]) -> None:
    with path.open("w", newline="", encoding="utf-8") as fh:
        writer = csv.DictWriter(fh, fieldnames=fields)
        writer.writeheader()
        writer.writerows(rows)


def generate(out_dir: str | Path, start: date, days: int, seed: int = 7) -> list[str]:
    """Write ``days`` daily partitions under ``out_dir/ds=YYYY-MM-DD/`` and return the ds list."""
    out = Path(out_dir)
    products = make_products(seed)
    customers = make_customers(seed)
    partitions: list[str] = []
    for offset in range(days):
        day = start + timedelta(days=offset)
        part = out / f"ds={day.isoformat()}"
        part.mkdir(parents=True, exist_ok=True)
        _write(part / "orders.csv", ORDER_FIELDS, make_orders(day, seed, customers, products))
        _write(part / "customers.csv", CUSTOMER_FIELDS, customers)
        _write(part / "products.csv", PRODUCT_FIELDS, products)
        partitions.append(day.isoformat())
    return partitions
