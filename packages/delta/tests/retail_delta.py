"""Seed outdoor-retail Delta tables (orders partitioned by region, 2 versions; products)."""

from __future__ import annotations

PRODUCTS = {
    "product_id": [1, 2, 3, 4, 5],
    "category": ["tents", "packs", "footwear", "sleeping", "cooking"],
    "price": [349.0, 189.5, 159.99, 279.0, 89.0],
}
ORDERS_V0 = {"order_id": [1001, 1002, 1003], "product_id": [1, 2, 3],
             "region": ["west", "west", "east"], "amount": [349.0, 379.0, 159.99]}
ORDERS_V1 = {"order_id": [1004, 1005, 1006], "product_id": [5, 4, 1],
             "region": ["west", "east", "east"], "amount": [267.0, 279.0, 349.0]}


def seed_retail(base: str, storage_options: dict | None = None) -> dict[str, str]:
    """Write the tables under ``base`` (local path or URI); return name → URI."""
    import pyarrow as pa
    from deltalake import write_deltalake

    base = base.rstrip("/")
    uris = {"orders": f"{base}/orders", "products": f"{base}/products"}
    opts = storage_options or None
    write_deltalake(uris["orders"], pa.table(ORDERS_V0), partition_by=["region"],
                    mode="overwrite", storage_options=opts)
    write_deltalake(uris["orders"], pa.table(ORDERS_V1), partition_by=["region"],
                    mode="append", storage_options=opts)
    write_deltalake(uris["products"], pa.table(PRODUCTS), mode="overwrite",
                    storage_options=opts)
    return uris
