"""Seed an outdoor-retail Iceberg namespace into any pyiceberg catalog."""

from __future__ import annotations

PRODUCTS = {
    "product_id": [1, 2, 3, 4, 5],
    "name": ["Alpine 2P Tent", "Ridge 40L Pack", "Trail Runner GTX", "Down Bag -7C", "Ti Stove"],
    "category": ["tents", "packs", "footwear", "sleeping", "cooking"],
    "price": [349.0, 189.5, 159.99, 279.0, 89.0],
}
ORDERS_2024 = {
    "order_id": [1001, 1002, 1003], "product_id": [1, 2, 3],
    "region": ["west", "west", "east"], "amount": [349.0, 379.0, 159.99],
}
ORDERS_2025 = {
    "order_id": [1004, 1005, 1006], "product_id": [5, 4, 1],
    "region": ["west", "east", "east"], "amount": [267.0, 279.0, 349.0],
}


def seed_retail(catalog) -> None:
    """Create ``retail.products`` and a region-partitioned ``retail.orders`` (2 snapshots)."""
    import pyarrow as pa
    from pyiceberg.partitioning import PartitionField, PartitionSpec
    from pyiceberg.schema import Schema
    from pyiceberg.transforms import IdentityTransform
    from pyiceberg.types import DoubleType, LongType, NestedField, StringType

    catalog.create_namespace_if_not_exists("retail")
    for ident in ("retail.orders", "retail.products"):
        if catalog.table_exists(ident):
            catalog.drop_table(ident)
    products = catalog.create_table("retail.products", schema=pa.table(PRODUCTS).schema)
    products.append(pa.table(PRODUCTS))
    schema = Schema(
        NestedField(1, "order_id", LongType(), required=False),
        NestedField(2, "product_id", LongType(), required=False),
        NestedField(3, "region", StringType(), required=False),
        NestedField(4, "amount", DoubleType(), required=False),
    )
    spec = PartitionSpec(PartitionField(3, 1000, IdentityTransform(), "region"))
    orders = catalog.create_table("retail.orders", schema=schema, partition_spec=spec)
    arrow_schema = schema.as_arrow()
    orders.append(pa.Table.from_pydict(ORDERS_2024, schema=arrow_schema))
    orders.append(pa.Table.from_pydict(ORDERS_2025, schema=arrow_schema))
