"""Outdoor-retail fixture files as ``{relative_key: bytes}`` for seeding buckets."""

from __future__ import annotations

import io
import json

PRODUCTS = [
    (1, "Alpine 2P Tent", "tents", 349.0),
    (2, "Ridge 40L Pack", "packs", 189.5),
    (3, "Trail Runner GTX", "footwear", 159.99),
    (4, "Down Sleeping Bag -7C", "sleeping", 279.0),
    (5, "Titanium Stove", "cooking", 89.0),
]
STORES = [(10, "Boulder", "west"), (11, "Portland", "west"), (12, "Burlington", "east")]
ORDERS = [  # order_id, store_id, product_id, qty, amount, region, year
    (1001, 10, 1, 1, 349.0, "west", 2024),
    (1002, 11, 2, 2, 379.0, "west", 2024),
    (1003, 12, 3, 1, 159.99, "east", 2024),
    (1004, 10, 5, 3, 267.0, "west", 2025),
    (1005, 12, 4, 1, 279.0, "east", 2025),
    (1006, 12, 1, 1, 349.0, "east", 2025),
]
EXPECTED_TABLES = {"products", "stores", "customers", "feedback__reviews", "inventory", "orders"}


def _parquet(columns: dict) -> bytes:
    import pyarrow as pa
    import pyarrow.parquet as pq

    buf = io.BytesIO()
    pq.write_table(pa.table(columns), buf)
    return buf.getvalue()


def retail_files() -> dict[str, bytes]:
    """Every fixture file, keyed by path relative to the dataset root."""
    files: dict[str, bytes] = {}
    files["products.csv"] = (
        "product_id,name,category,price\n"
        + "".join(",".join(str(x) for x in p) + "\n" for p in PRODUCTS)
    ).encode()
    files["stores.tsv"] = (
        "store_id\tcity\tregion\n" + "".join("\t".join(str(x) for x in s) + "\n" for s in STORES)
    ).encode()
    files["customers.json"] = json.dumps(
        [{"customer_id": 1, "tier": "gold"}, {"customer_id": 2, "tier": "basic"}]
    ).encode()
    files["feedback/reviews.jsonl"] = "".join(
        json.dumps({"product_id": p, "stars": s}) + "\n" for p, s in [(1, 5), (2, 4), (1, 3)]
    ).encode()
    files["inventory.parquet"] = _parquet(
        {"product_id": [p[0] for p in PRODUCTS], "on_hand": [12, 30, 44, 7, 19]}
    )
    for region in ("west", "east"):
        for year in (2024, 2025):
            rows = [o for o in ORDERS if o[5] == region and o[6] == year]
            files[f"orders/region={region}/year={year}/part-0.parquet"] = _parquet({
                "order_id": [r[0] for r in rows], "store_id": [r[1] for r in rows],
                "product_id": [r[2] for r in rows], "qty": [r[3] for r in rows],
                "amount": [r[4] for r in rows],
            })
    files["_SUCCESS"] = b""
    return files


#: Files OUTSIDE the connection's root, seeded to prove they stay unreachable.
SECRET_FILES = {
    ("lake", "finance/payroll.csv"): b"employee,salary\nana,100\n",
    ("other-bucket", "retail/orders.csv"): b"order_id\n1\n",
}
