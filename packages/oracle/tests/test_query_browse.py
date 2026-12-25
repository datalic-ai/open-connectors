"""Oracle grid contract: execute sort/page, read_rows sort, count_rows.

No live database — a fake async pool/cursor records the composed SQL so we can
pin Oracle's ANSI double-quote quoting + OFFSET … FETCH paging (12c+) without a
server. Oracle has no LIMIT: the row-limiting clause is
``OFFSET m ROWS FETCH NEXT n ROWS ONLY`` and comes after any ORDER BY.
"""

import asyncio
from contextlib import asynccontextmanager

import pytest

from datalic_db_core import SupportsRowCount, SupportsRowRead
from datalic_oracle import CAPABILITIES
from datalic_oracle.connector import OracleConnector


class _Cursor:
    def __init__(self, rows, columns):
        self._rows = rows
        self.description = [(c,) for c in columns] if columns else None
        self.calls: list[str] = []

    def __enter__(self):
        return self

    def __exit__(self, exc_type, exc, tb):
        return False

    def execute(self, sql, params=None):
        self.calls.append(sql)

    def fetchall(self):
        return list(self._rows)

    def fetchone(self):
        return self._rows[0] if self._rows else None


class _Conn:
    def __init__(self, cursor: _Cursor):
        self._cursor = cursor
        self.rollbacks = 0

    def cursor(self):
        return self._cursor

    def rollback(self):
        self.rollbacks += 1


class _Pool:
    def __init__(self, conn: _Conn):
        self._conn = conn

    @asynccontextmanager
    async def acquire(self):
        yield self._conn


def _connector(rows=None, columns=None, *, schema="APP") -> OracleConnector:
    c = OracleConnector.__new__(OracleConnector)
    c.config = {}
    c._schema = schema
    c._cursor = _Cursor(rows or [], columns or [])
    c._pool = _Pool(_Conn(c._cursor))
    return c


def test_connector_satisfies_protocols():
    c = _connector()
    assert isinstance(c, SupportsRowRead)
    assert isinstance(c, SupportsRowCount)


def test_capabilities_exported():
    assert CAPABILITIES.sample is True


def test_execute_wraps_subquery_for_sort_and_page():
    c = _connector(rows=[("a",)], columns=["x"])
    asyncio.run(c.execute(
        "SELECT * FROM t", max_rows=50,
        order_by="created_at", order_dir="desc", offset=100,
    ))
    sql = c._cursor.calls[1]
    assert sql == (
        'SELECT * FROM (SELECT * FROM t) ORDER BY "created_at" DESC '
        "OFFSET 100 ROWS FETCH NEXT 51 ROWS ONLY"
    )


def test_execute_default_path_unchanged():
    """The no-sort/no-offset path keeps Oracle's existing ROWNUM wrap.

    Pins that adding sort/page kwargs did not perturb the default branch.
    """
    c = _connector(rows=[], columns=["x"])
    asyncio.run(c.execute("SELECT * FROM t", max_rows=50))
    assert c._cursor.calls[1] == "SELECT * FROM (SELECT * FROM t) WHERE ROWNUM <= 51"


def test_execute_rejects_unknown_direction():
    c = _connector()
    with pytest.raises(ValueError, match="unknown sort direction"):
        asyncio.run(c.execute("SELECT 1", order_by="x", order_dir="sideways"))


def test_read_rows_sorts_with_quoted_column():
    c = _connector(rows=[], columns=["x"])
    asyncio.run(c.read_rows("orders", limit=20, offset=40, order_by="total", order_dir="asc"))
    sql = c._cursor.calls[1]
    assert '"APP"."orders"' in sql
    assert 'ORDER BY "total" ASC' in sql
    assert "OFFSET 40 ROWS FETCH NEXT 20 ROWS ONLY" in sql
    assert sql.index('ORDER BY "total" ASC') < sql.index("OFFSET 40 ROWS")


def test_count_rows_uses_count_star():
    c = _connector(rows=[(7,)], columns=["count"])
    n = asyncio.run(c.count_rows("orders"))
    assert n == 7
    assert c._cursor.calls[0] == 'SELECT COUNT(*) FROM "APP"."orders"'


def test_every_read_runs_inside_a_read_only_transaction():
    """Defence in depth behind the parser guard: Oracle itself refuses a write
    the guard missed, because each read opens ``SET TRANSACTION READ ONLY``
    as the first statement of a fresh transaction and ends it afterwards."""
    c = _connector(rows=[("a",)], columns=["x"])
    asyncio.run(c.execute("SELECT x FROM t", max_rows=10))
    assert c._cursor.calls[0] == "SET TRANSACTION READ ONLY"
    assert c._pool._conn.rollbacks == 2  # before (fresh txn) and after (end it)


def test_read_only_transaction_is_ended_even_when_the_query_fails():
    c = _connector()

    def boom(sql, params=None):
        c._cursor.calls.append(sql)
        if sql != "SET TRANSACTION READ ONLY":
            raise RuntimeError("ORA-00942")

    c._cursor.execute = boom
    with pytest.raises(RuntimeError):
        asyncio.run(c.execute("SELECT x FROM t", max_rows=10))
    assert c._pool._conn.rollbacks == 2


def test_async_driver_calls_are_awaited():
    """The real pool (``oracledb.create_pool_async``) returns coroutines."""

    class _AsyncCursor(_Cursor):
        async def execute(self, sql, params=None):
            self.calls.append(sql)

        async def fetchall(self):
            return list(self._rows)

    class _AsyncConn(_Conn):
        async def rollback(self):
            self.rollbacks += 1

    c = _connector()
    c._cursor = _AsyncCursor([("a",)], ["x"])
    c._pool = _Pool(_AsyncConn(c._cursor))
    resp = asyncio.run(c.execute("SELECT x FROM t", max_rows=10))
    assert resp.rows == [{"x": "a"}]
    assert c._pool._conn.rollbacks == 2
