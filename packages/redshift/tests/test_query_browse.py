"""Grid contract: execute() sort/page, read_rows() sort, and count_rows().

The cross-dialect query router must not compose ORDER BY / LIMIT / OFFSET or
COUNT(*) itself — identifier quoting (ANSI double-quote) and the
``LIMIT n OFFSET m`` spelling are Redshift dialect (Postgres-derived) and live
in this driver. These pin that:
  - execute() with order_by / order_dir / offset wraps and quotes the column;
  - the default execute() path (no params) is unchanged;
  - an out-of-vocabulary sort direction raises rather than passing a bogus
    token into the SQL;
  - read_rows() with order_by emits a quoted ORDER BY before LIMIT/OFFSET;
  - count_rows() emits an exact COUNT(*) over the quoted schema.table.
"""

from __future__ import annotations

import asyncio
from contextlib import asynccontextmanager

import pytest

from datalic_db_core import SupportsRowCount, SupportsRowRead
from datalic_redshift import CAPABILITIES  # noqa: F401  (importable contract)
from datalic_redshift.connector import RedshiftConnector


class _StubConn:
    def __init__(self):
        self.fetched: list[str] = []
        self.fetchvals: list[str] = []

    async def execute(self, sql, *args):  # SET / RESET statement_timeout
        return None

    async def fetch(self, query):
        self.fetched.append(query)
        return []  # empty result — we only care about the composed SQL

    async def fetchval(self, query):
        self.fetchvals.append(query)
        return 0


class _StubPool:
    def __init__(self, conn):
        self._conn = conn

    @asynccontextmanager
    async def acquire(self):
        yield self._conn


def _make(schema: str = "public") -> tuple[RedshiftConnector, _StubConn]:
    conn = _StubConn()
    c = RedshiftConnector.__new__(RedshiftConnector)
    c._pool = _StubPool(conn)
    c._schema = schema
    return c, conn


def _execute_sql(**kwargs) -> str:
    c, conn = _make()
    asyncio.run(c.execute("SELECT * FROM t", **kwargs))
    return conn.fetched[0]


def test_execute_sort_and_page_wraps_and_quotes():
    sql = _execute_sql(max_rows=50, order_by="created_at", order_dir="desc", offset=100)
    assert sql == (
        'SELECT * FROM (SELECT * FROM t) ORDER BY "created_at" DESC LIMIT 51 OFFSET 100'
    )


def test_execute_default_path_has_no_order_by():
    """No sort/offset → same wrapper as before (byte-for-byte unchanged)."""
    sql = _execute_sql(max_rows=1000)
    assert sql == "SELECT * FROM t\nLIMIT 1001"
    assert "ORDER BY" not in sql


def test_execute_unknown_sort_direction_raises():
    with pytest.raises(ValueError, match="unknown sort direction"):
        _execute_sql(max_rows=50, order_by="created_at", order_dir="sideways")


def test_read_rows_sorts_and_pages():
    c, conn = _make()
    asyncio.run(c.read_rows("orders", limit=20, offset=40, order_by="total"))
    sql = conn.fetched[0]
    assert 'ORDER BY "total" ASC' in sql
    assert "LIMIT 20 OFFSET 40" in sql


def test_count_rows_exact_count_over_quoted_table():
    c, conn = _make(schema="analytics")
    n = asyncio.run(c.count_rows("orders"))
    assert n == 0
    assert conn.fetchvals[0] == 'SELECT COUNT(*) FROM "analytics"."orders"'


def test_connector_satisfies_row_protocols():
    assert isinstance(RedshiftConnector.__new__(RedshiftConnector), SupportsRowCount)
    assert isinstance(RedshiftConnector.__new__(RedshiftConnector), SupportsRowRead)
