"""execute sort/paging, read_rows sort, and count_rows (the browse-grid contract).

Pins the table-browse grid contract for ClickHouse: page with LIMIT/OFFSET,
sort by an ANSI double-quoted column, reject a bogus direction, and report an
exact count. The cross-dialect router must not compose this SQL — identifier
quoting and the LIMIT n OFFSET m spelling are ClickHouse-dialect, so
they are pinned here in the driver.
"""

from __future__ import annotations

import asyncio

import pytest

from datalic_db_core import SupportsRowCount, SupportsRowRead
from datalic_clickhouse import ClickHouseConnector, CAPABILITIES


def _run(coro):
    return asyncio.run(coro)


class _FakeClient:
    """Records execute() calls and returns a queued tabular response."""

    def __init__(self, response):
        self._response = response
        self.calls: list[tuple] = []

    def execute(self, query, *args, **kwargs):
        self.calls.append((query, args, kwargs))
        return self._response


def _empty_client() -> _FakeClient:
    # (rows, col_types) — empty tabular result.
    return _FakeClient(([], []))


# ─── execute: sort + paging wraps and quotes ─────────────────────────────────

def test_execute_sort_offset_wraps_and_quotes():
    c = ClickHouseConnector({"database": "d"})
    c._client = _empty_client()
    _run(c.execute("SELECT * FROM t", max_rows=50, order_by="created_at",
                   order_dir="desc", offset=100))
    sent = c._client.calls[0][0]
    assert sent == (
        'SELECT * FROM (SELECT * FROM t) '
        'ORDER BY "created_at" DESC LIMIT 51 OFFSET 100'
    )


def test_execute_default_path_unchanged():
    """No sort/offset → the user's query is forwarded verbatim (no ORDER BY)."""
    c = ClickHouseConnector({"database": "d"})
    c._client = _empty_client()
    _run(c.execute("SELECT * FROM t", max_rows=50))
    sent = c._client.calls[0][0]
    assert sent == "SELECT * FROM t"
    assert "ORDER BY" not in sent


def test_execute_unknown_direction_raises():
    c = ClickHouseConnector({"database": "d"})
    c._client = _empty_client()
    with pytest.raises(ValueError, match="unknown sort direction"):
        _run(c.execute("SELECT * FROM t", max_rows=50, order_dir="sideways"))


# ─── read_rows: sort + paging ────────────────────────────────────────────────

def test_read_rows_sorts_and_pages():
    captured: list[str] = []

    class _Fake(ClickHouseConnector):
        async def execute(self, query, max_rows=1000, **_):  # type: ignore[override]
            captured.append(query)
            return None

    conn = _Fake.__new__(_Fake)
    _run(conn.read_rows("orders", limit=20, offset=40, order_by="total"))
    sql = captured[0]
    assert 'ORDER BY "total" ASC' in sql
    assert "LIMIT 20 OFFSET 40" in sql


def test_read_rows_unknown_direction_raises():
    conn = ClickHouseConnector.__new__(ClickHouseConnector)
    with pytest.raises(ValueError, match="unknown sort direction"):
        _run(conn.read_rows("orders", limit=20, order_by="total", order_dir="up"))


# ─── count_rows: exact COUNT(*) ──────────────────────────────────────────────

def test_count_rows_exact():
    c = ClickHouseConnector({"database": "d"})
    c._client = _FakeClient([(4242,)])
    total = _run(c.count_rows("orders"))
    assert total == 4242
    assert c._client.calls[0][0] == 'SELECT COUNT(*) FROM "orders"'


# ─── protocol compliance + capability import ─────────────────────────────────

def test_supports_row_count_and_row_read():
    c = ClickHouseConnector({"database": "d"})
    assert isinstance(c, SupportsRowCount)
    assert isinstance(c, SupportsRowRead)


def test_capabilities_importable():
    assert CAPABILITIES is not None


# ─── execute: the server is asked to refuse writes too ──────────────────────

def test_every_read_is_sent_with_readonly_1():
    """Defence in depth behind the parser guard: each read carries the
    ``readonly=1`` setting, so ClickHouse itself refuses any write, DDL or
    setting change the guard missed."""
    c = ClickHouseConnector({"database": "d"})
    c._client = _empty_client()
    _run(c.execute("SELECT 1", max_rows=10))
    assert c._client.calls[0][2]["settings"] == {"readonly": 1}


def test_readonly_is_sent_alongside_the_timeout():
    c = ClickHouseConnector({"database": "d"})
    c._client = _empty_client()
    _run(c.execute("SELECT 1", max_rows=10, timeout_seconds=30))
    assert c._client.calls[0][2]["settings"] == {
        "max_execution_time": 30, "readonly": 1,
    }
