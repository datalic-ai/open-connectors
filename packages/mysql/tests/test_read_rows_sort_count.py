"""read_rows/execute sort+paging and count_rows (SupportsRowRead/RowCount).

Pins the table-browse grid contract for MySQL: page with LIMIT/OFFSET, sort by
a backtick-quoted column, reject a bogus direction, and report an exact count.
The cross-dialect router must not compose this SQL — backtick quoting is
MySQL-specific, so it's pinned here in the driver.
"""

from __future__ import annotations

import asyncio
from contextlib import asynccontextmanager

import pytest

from datalic_mysql.connector import MySQLConnector


# ─── read_rows: capture the SQL it hands to execute ──────────────────────────

def _read_rows_sql(read_kwargs=None) -> str:
    captured: list[str] = []

    class _Fake(MySQLConnector):
        async def execute(self, query, max_rows=1000, **_):  # type: ignore[override]
            captured.append(query)
            return None

    conn = _Fake.__new__(_Fake)
    asyncio.run(conn.read_rows("orders", limit=50, offset=100, **(read_kwargs or {})))
    return captured[0]


def test_read_rows_pages_with_offset():
    sql = _read_rows_sql()
    assert "`orders`" in sql
    assert "LIMIT 50 OFFSET 100" in sql


def test_read_rows_sorts_when_order_by_given():
    sql = _read_rows_sql({"order_by": "amount", "order_dir": "desc"})
    assert "ORDER BY `amount` DESC" in sql
    assert "LIMIT 50 OFFSET 100" in sql


def test_read_rows_unknown_direction_raises():
    with pytest.raises(ValueError, match="unknown sort direction"):
        _read_rows_sql({"order_by": "amount", "order_dir": "up"})


# ─── execute + count_rows: stub aiomysql pool/cursor ─────────────────────────

class _Cur:
    def __init__(self, cap):
        self.cap = cap
        self.description = [("id",)]

    async def execute(self, q):
        if q == "START TRANSACTION READ ONLY":
            self.cap["read_only"] = True
            return
        self.cap["q"] = q

    async def fetchall(self):
        return []

    async def fetchone(self):
        return (4242,)


class _Conn:
    def __init__(self, cap):
        self.cap = cap

    @asynccontextmanager
    async def cursor(self):
        yield _Cur(self.cap)

    async def rollback(self):
        # Every read runs in START TRANSACTION READ ONLY and ends in ROLLBACK.
        self.rolled_back = True


class _Pool:
    def __init__(self, cap):
        self.cap = cap

    @asynccontextmanager
    async def acquire(self):
        yield _Conn(self.cap)


def _execute_sql(**kwargs) -> str:
    cap: dict = {}
    conn = MySQLConnector.__new__(MySQLConnector)
    conn._pool = _Pool(cap)
    asyncio.run(conn.execute("SELECT * FROM orders", **kwargs))
    return cap["q"]


def test_execute_default_path_appends_limit():
    # No sort/offset, no LIMIT in query → unchanged bare append.
    assert _execute_sql(max_rows=1000) == "SELECT * FROM orders LIMIT 1001"


def test_execute_runs_in_a_read_only_transaction():
    """If the parser ever misses a write, MySQL itself refuses it."""
    cap: dict = {}
    conn = MySQLConnector.__new__(MySQLConnector)
    conn._pool = _Pool(cap)
    asyncio.run(conn.execute("SELECT * FROM orders", max_rows=10))
    assert cap["read_only"] is True


@pytest.mark.parametrize("sql", [
    "SELECT * FROM orders WHERE note = 'LIMIT'",
    "SELECT * FROM (SELECT * FROM orders LIMIT 5) s",
])
def test_execute_caps_rows_unless_the_top_level_has_a_limit(sql):
    """The old ``"LIMIT" in sql`` test skipped the row cap when the word
    appeared in a literal or a subquery."""
    cap: dict = {}
    conn = MySQLConnector.__new__(MySQLConnector)
    conn._pool = _Pool(cap)
    asyncio.run(conn.execute(sql, max_rows=10))
    assert cap["q"].endswith("LIMIT 11")


def test_execute_sort_offset_wraps_and_quotes():
    sql = _execute_sql(max_rows=50, order_by="amount", order_dir="desc", offset=10)
    assert "SELECT * FROM (SELECT * FROM orders) AS _q" in sql
    assert "ORDER BY `amount` DESC" in sql
    assert "LIMIT 51" in sql
    assert "OFFSET 10" in sql


def test_execute_unknown_direction_raises():
    with pytest.raises(ValueError, match="unknown sort direction"):
        _execute_sql(max_rows=50, order_by="amount", order_dir="sideways")


def test_count_rows_exact():
    cap: dict = {}
    conn = MySQLConnector.__new__(MySQLConnector)
    conn._pool = _Pool(cap)
    total = asyncio.run(conn.count_rows("orders"))
    assert total == 4242
    assert "COUNT(*)" in cap["q"]
    assert "`orders`" in cap["q"]


def test_execute_strips_trailing_semicolon_before_limit_append():
    """A trailing ';' on LLM-generated SQL used to become
    "...; LIMIT 1001" — MySQL/MariaDB reject that with error 1064 near
    'LIMIT'. The terminator is stripped before the cap is appended."""
    cap: dict = {}
    conn = MySQLConnector.__new__(MySQLConnector)
    conn._pool = _Pool(cap)
    asyncio.run(conn.execute("SELECT COUNT(*) FROM orders;", max_rows=1000))
    assert cap["q"] == "SELECT COUNT(*) FROM orders LIMIT 1001"
