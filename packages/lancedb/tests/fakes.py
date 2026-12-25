"""A recording stand-in for LanceDB's async connection / table / query objects.

Unit tests use it to assert exactly which LanceDB methods the connector calls
(query methods only) without touching disk. ``test_live.py`` covers the real
library against a real local dataset.
"""

from __future__ import annotations

from typing import Any

import pyarrow as pa

from tests.sample_data import DIM, PRODUCTS, embed, product_text

WRITE_METHODS = ("add", "delete", "update", "merge_insert", "create_index", "optimize",
                 "restore", "add_columns", "alter_columns", "drop_columns", "checkout",
                 "create_table", "drop_table", "execute_query", "rename_table")


def products_arrow() -> pa.Table:
    rows = [{**{k: v for k, v in p.items() if k != "created_at"},
             "vector": embed(product_text(p))} for p in PRODUCTS]
    schema = pa.schema([
        ("id", pa.string()), ("name", pa.string()), ("brand", pa.string()),
        ("category", pa.string()), ("price", pa.float64()), ("rating", pa.float64()),
        ("in_stock", pa.bool_()), ("stock_qty", pa.int64()), ("tags", pa.list_(pa.string())),
        ("description", pa.string()), ("vector", pa.list_(pa.float32(), DIM)),
    ])
    return pa.Table.from_pylist(rows, schema=schema)


class FakeQuery:
    def __init__(self, table: "FakeTable") -> None:
        self.table = table
        self.calls: list[tuple[str, Any]] = []
        table.queries.append(self)

    def __getattr__(self, name: str):
        def record(*args: Any, **kwargs: Any) -> "FakeQuery":
            self.calls.append((name, args[0] if args else kwargs or None))
            return self
        return record

    async def to_arrow(self) -> pa.Table:
        data = self.table.data
        names = dict(self.calls)
        if "nearest_to" in names:
            dist = pa.array([round(0.05 * i, 3) for i in range(data.num_rows)], pa.float32())
            data = data.append_column("_distance", dist)
        if "select" in names:
            data = data.select(names["select"])
        return data.slice(int(names.get("offset") or 0), int(names.get("limit") or 10))


class FakeTable:
    def __init__(self, data: pa.Table) -> None:
        self.data = data
        self.queries: list[FakeQuery] = []
        self.count_filters: list[Any] = []

    def __getattr__(self, name: str):
        if name in WRITE_METHODS:
            raise AssertionError(f"connector called a write method: {name}")
        raise AttributeError(name)

    async def schema(self) -> pa.Schema:
        return self.data.schema

    async def count_rows(self, filter: Any = None) -> int:
        self.count_filters.append(filter)
        return self.data.num_rows

    async def list_indices(self) -> list:
        class Idx:
            columns = ["vector"]
            index_type = "IVF_PQ"
        return [Idx()]

    async def version(self) -> int:
        return 3

    def query(self) -> FakeQuery:
        return FakeQuery(self)


class FakeDB:
    def __init__(self) -> None:
        self.tables = {"products": FakeTable(products_arrow())}

    def __getattr__(self, name: str):
        if name in WRITE_METHODS:
            raise AssertionError(f"connector called a write method: {name}")
        raise AttributeError(name)

    async def list_tables(self) -> list[str]:
        return list(self.tables)

    async def open_table(self, name: str) -> FakeTable:
        if name not in self.tables:
            raise ValueError(f"Table '{name}' was not found")
        return self.tables[name]
