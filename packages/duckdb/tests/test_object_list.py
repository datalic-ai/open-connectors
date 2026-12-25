"""DuckDB object browser: SupportsObjectList via the shared SQL base.

DuckDB is embedded, so this is a real in-memory integration test (no server) —
it also verifies the dialect catalog-function SQL against the installed DuckDB.
"""

import asyncio

import pytest

from datalic_db_core import SupportsObjectList
from datalic_duckdb.connector import DuckDBConnector


def _run(coro):
    return asyncio.new_event_loop().run_until_complete(coro)


async def _seed():
    c = DuckDBConnector({"path": ":memory:", "schema": "main"})
    await c.connect()
    c._conn.execute("CREATE TABLE t (id INTEGER, name VARCHAR)")
    c._conn.execute("INSERT INTO t VALUES (1,'a'),(2,'b')")
    c._conn.execute("CREATE VIEW v AS SELECT * FROM t")
    c._conn.execute("CREATE SEQUENCE s START 1")
    c._conn.execute("CREATE INDEX idx_t_id ON t(id)")
    c._conn.execute("CREATE TYPE mood AS ENUM ('ok','sad')")
    c._conn.execute("CREATE MACRO add_one(x) AS x + 1")
    return c


def test_isinstance_supports_object_list():
    c = DuckDBConnector({"path": ":memory:"})
    assert isinstance(c, SupportsObjectList)


def test_category_keys_ordered():
    async def go():
        c = DuckDBConnector({"path": ":memory:"})
        cats = await c.list_object_categories()
        return [cat.key for cat in cats]

    assert _run(go()) == ["schemas", "tables", "views", "sequences", "functions", "indexes", "types"]


def test_functions_category_label_and_term():
    async def go():
        c = DuckDBConnector({"path": ":memory:"})
        cats = {cat.key: cat for cat in await c.list_object_categories()}
        return cats["functions"].label, cats["functions"].native_term

    label, term = _run(go())
    assert label == "Functions & macros"
    assert term == "MACRO"


def test_unknown_category_raises():
    async def go():
        c = DuckDBConnector({"path": ":memory:"})
        await c.list_objects("bogus")

    with pytest.raises(ValueError, match="unknown object category"):
        _run(go())


def test_lists_tables():
    async def go():
        c = await _seed()
        return {o.name for o in await c.list_objects("tables")}

    assert "t" in _run(go())


def test_lists_views():
    async def go():
        c = await _seed()
        return {o.name for o in await c.list_objects("views")}

    assert "v" in _run(go())


def test_lists_sequences():
    async def go():
        c = await _seed()
        return {o.name for o in await c.list_objects("sequences")}

    assert "s" in _run(go())


def test_lists_indexes_with_table_meta():
    async def go():
        c = await _seed()
        objs = await c.list_objects("indexes")
        return {o.name: o.meta.get("table") for o in objs}

    idx = _run(go())
    assert "idx_t_id" in idx
    assert idx["idx_t_id"] == "t"


def test_lists_user_functions_only():
    async def go():
        c = await _seed()
        return {o.name for o in await c.list_objects("functions")}

    names = _run(go())
    # User macro present; DuckDB's hundreds of built-ins excluded (internal=false).
    assert "add_one" in names
    assert "upper" not in names


def test_lists_user_types_only():
    async def go():
        c = await _seed()
        return {o.name for o in await c.list_objects("types")}

    names = _run(go())
    # User enum present; built-in scalar types excluded (internal=false).
    assert "mood" in names
    assert "varchar" not in names


def test_lists_schemas():
    async def go():
        c = await _seed()
        return {o.name for o in await c.list_objects("schemas")}

    names = _run(go())
    assert "main" in names
    assert "information_schema" not in names
