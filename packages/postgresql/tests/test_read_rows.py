"""read_rows pages with offset (datalic_db_core.SupportsRowRead).

Pins that the data-preview grid can page past the first page. The bug this
prevents: the preview re-showed the first rows on every Next click because
the driver had no read_rows and fell back to sample() (no OFFSET).
"""

import asyncio
from contextlib import asynccontextmanager

import pytest

from datalic_postgresql.connector import PostgreSQLConnector


def _read_rows_sql(read_kwargs=None, **attrs) -> str:
    captured: list[str] = []

    class _Fake(PostgreSQLConnector):
        async def execute(self, query, max_rows=1000, **_):  # type: ignore[override]
            captured.append(query)
            return None

    conn = _Fake.__new__(_Fake)
    for k, v in attrs.items():
        setattr(conn, k, v)
    asyncio.run(conn.read_rows("orders", limit=50, offset=100, **(read_kwargs or {})))
    return captured[0]


def test_read_rows_pages_with_offset():
    sql = _read_rows_sql(_schema="public")
    assert "orders" in sql
    assert "LIMIT 50 OFFSET 100" in sql


def test_read_rows_sorts_when_order_by_given():
    sql = _read_rows_sql(read_kwargs={"order_by": "amount", "order_dir": "desc"},
                         _schema="public")
    assert 'ORDER BY "amount" DESC' in sql
    # paging clause still follows the sort.
    assert "LIMIT 50 OFFSET 100" in sql


def test_read_rows_unknown_direction_raises():
    with pytest.raises(ValueError, match="unknown sort direction"):
        _read_rows_sql(read_kwargs={"order_by": "amount", "order_dir": "up"},
                       _schema="public")


def test_count_rows_exact_count():
    class _Conn:
        async def fetchval(self, sql):
            self.sql = sql
            return 4242

    captured = {}

    class _Pool:
        def __init__(self, conn):
            self._conn = conn

        @asynccontextmanager
        async def acquire(self):
            captured["conn"] = self._conn
            yield self._conn

    conn = PostgreSQLConnector.__new__(PostgreSQLConnector)
    conn._schema = "public"
    conn._pool = _Pool(_Conn())
    total = asyncio.run(conn.count_rows("orders"))
    assert total == 4242
    assert 'COUNT(*)' in captured["conn"].sql
    assert '"public"."orders"' in captured["conn"].sql
