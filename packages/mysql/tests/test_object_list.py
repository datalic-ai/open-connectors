"""Tests for MySQLConnector's SupportsObjectList — mixed in from
MySQLObjectListMixin (shared ANSI base + MySQL databases/indexes/events).

Pins the MySQL taxonomy (no sequences, no matviews; databases is the top-level
container), the unknown-category guard, and that the inherited ANSI
handlers scope to the connection's database while the MySQL-only handlers hit
information_schema.events / .statistics. A fake _execute_stats_query records the
composed SQL and returns canned rows, so no live MySQL is needed.
"""

from __future__ import annotations

import asyncio

import pytest

from datalic_db_core import DbObject, SupportsObjectList
from datalic_mysql import MySQLConnector


def _run(coro):
    return asyncio.new_event_loop().run_until_complete(coro)


def _conn(rows_by_marker: dict[str, list[dict]] | None = None) -> MySQLConnector:
    """A MySQLConnector whose _execute_stats_query is faked: it records each
    composed query and returns canned rows keyed by a substring match."""
    c = MySQLConnector({"database": "shop"})
    c.calls = []
    rows = rows_by_marker or {}

    async def _fake(query: str, params=None):
        c.calls.append(query)
        for marker, result in rows.items():
            if marker in query:
                return result
        return []

    c._execute_stats_query = _fake  # type: ignore[method-assign]
    return c


def test_satisfies_protocol():
    assert isinstance(_conn(), SupportsObjectList)


def test_categories_returned_in_mysql_order():
    cats = _run(_conn().list_object_categories())
    assert [c.key for c in cats] == [
        "databases", "tables", "views", "procedures",
        "functions", "triggers", "indexes", "events",
    ]


def test_unknown_category_raises():
    with pytest.raises(ValueError, match="unknown object category: bogus"):
        _run(_conn().list_objects("bogus"))


def test_tables_compose_ansi_sql_scoped_to_connection_database():
    c = _conn({"information_schema.tables": [{"table_name": "orders"}]})
    objs = _run(c.list_objects("tables"))
    assert c.calls[0] == (
        "SELECT table_name FROM information_schema.tables "
        "WHERE table_schema = 'shop' AND table_type = 'BASE TABLE' "
        "ORDER BY table_name"
    )
    assert objs == [DbObject("orders", "tables", namespace="shop", native_type="BASE TABLE")]


def test_views_use_information_schema_views():
    c = _conn({"information_schema.views": [{"table_name": "v_sales"}]})
    objs = _run(c.list_objects("views"))
    assert "FROM information_schema.views" in c.calls[0]
    assert objs[0].category == "views" and objs[0].native_type == "VIEW"


def test_procedures_filter_routine_type():
    c = _conn({"information_schema.routines": [{"routine_name": "sp_reorder"}]})
    objs = _run(c.list_objects("procedures"))
    assert "routine_type = 'PROCEDURE'" in c.calls[0]
    assert objs[0].category == "procedures" and objs[0].native_type == "PROCEDURE"


def test_triggers_use_trigger_schema():
    c = _conn({"information_schema.triggers": [
        {"trigger_name": "trg_audit", "event_object_table": "orders"},
    ]})
    objs = _run(c.list_objects("triggers"))
    assert "trigger_schema = 'shop'" in c.calls[0]
    assert objs[0].category == "triggers" and objs[0].meta == {"table": "orders"}


def test_databases_skip_system_schemas():
    c = _conn({"information_schema.schemata": [
        {"schema_name": "shop"},
        {"schema_name": "information_schema"},
        {"schema_name": "mysql"},
        {"schema_name": "performance_schema"},
        {"schema_name": "sys"},
    ]})
    objs = _run(c.list_objects("databases"))
    assert [o.name for o in objs] == ["shop"]
    assert objs[0].category == "databases" and objs[0].native_type == "DATABASE"


def test_indexes_hit_information_schema_statistics():
    c = _conn({"information_schema.statistics": [
        {"index_name": "idx_customer", "table_name": "orders"},
    ]})
    objs = _run(c.list_objects("indexes"))
    assert "FROM information_schema.statistics" in c.calls[0]
    assert "table_schema = 'shop'" in c.calls[0]
    assert objs[0].category == "indexes" and objs[0].native_type == "INDEX"
    assert objs[0].meta == {"table": "orders"} and objs[0].namespace == "shop"


def test_events_hit_information_schema_events():
    c = _conn({"information_schema.events": [{"event_name": "nightly_rollup"}]})
    objs = _run(c.list_objects("events"))
    assert "FROM information_schema.events" in c.calls[0]
    assert "event_schema = 'shop'" in c.calls[0]
    assert objs[0].category == "events" and objs[0].native_type == "EVENT"
    assert objs[0].namespace == "shop"


# ── Server column-name casing ────────────────────────────────────────────────
# Some MySQL/MariaDB builds return information_schema column names UPPERCASE.
# _execute_stats_query lowercases result keys so the catalog handlers (which
# index lowercase) work regardless. Driven through the real _execute_stats_query
# (a stub pool), not the faked one, so the normalization is actually exercised.
# Symptom that motivated this: KeyError: 'schema_name' → the navigator listed
# nothing for a MySQL connection.
from contextlib import asynccontextmanager  # noqa: E402


class _StubCursor:
    def __init__(self, rows):
        self._rows = rows
        self.queries = []

    async def __aenter__(self):
        return self

    async def __aexit__(self, *a):
        return None

    async def execute(self, query, params=None):
        self.queries.append(query)

    async def fetchall(self):
        return list(self._rows)


class _StubConn:
    def __init__(self, cursor):
        self._cursor = cursor

    def cursor(self, cursor_class=None):
        return self._cursor


class _StubPool:
    def __init__(self, conn):
        self._conn = conn

    @asynccontextmanager
    async def acquire(self):
        yield self._conn


def _conn_with_rows(rows) -> MySQLConnector:
    c = MySQLConnector({"database": "shop"})
    c._pool = _StubPool(_StubConn(_StubCursor(rows)))  # type: ignore[assignment]
    return c


def test_uppercase_information_schema_keys_are_normalized():
    # Server returns UPPERCASE column names; the databases handler must still
    # find them and skip system schemas.
    c = _conn_with_rows([
        {"SCHEMA_NAME": "shop"},
        {"SCHEMA_NAME": "information_schema"},
        {"SCHEMA_NAME": "mysql"},
    ])
    objs = _run(c.list_objects("databases"))
    assert [o.name for o in objs] == ["shop"]


def test_uppercase_keys_normalized_for_inherited_tables_handler():
    # The shared ANSI tables handler also indexes lowercase keys.
    c = _conn_with_rows([{"TABLE_NAME": "orders"}, {"TABLE_NAME": "customers"}])
    objs = _run(c.list_objects("tables"))
    assert [o.name for o in objs] == ["orders", "customers"]
