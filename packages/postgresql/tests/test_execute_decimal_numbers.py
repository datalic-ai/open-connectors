"""execute() returns NUMERIC / DECIMAL values as JSON numbers.

Symptom that motivated this: asyncpg returns ``NUMERIC`` columns and every
``SUM`` / ``AVG`` over them as ``Decimal``; the SDK serialised those to the
wire as strings, so an aggregate came back as ``"2698.00"`` instead of a
number. The type-inference regression pinned elsewhere (a ``Decimal`` must
count as numeric) still holds: the value is now a float, which is numeric.
"""

from __future__ import annotations

import asyncio
from contextlib import asynccontextmanager
from decimal import Decimal

from datalic_postgresql.connector import PostgreSQLConnector


class _StubConn:
    def __init__(self, rows):
        self.rows = rows

    async def execute(self, sql, *args):
        return None

    async def fetch(self, query):
        return self.rows

    def transaction(self, **kwargs):
        @asynccontextmanager
        async def _tx():
            yield

        return _tx()


class _StubPool:
    def __init__(self, conn):
        self._conn = conn

    @asynccontextmanager
    async def acquire(self):
        yield self._conn


def _execute(rows):
    c = PostgreSQLConnector.__new__(PostgreSQLConnector)
    c._pool = _StubPool(_StubConn(rows))
    return asyncio.run(c.execute("SELECT 1", max_rows=100))


def test_numeric_aggregate_is_a_number_not_a_string():
    resp = _execute([{"total": Decimal("2698.00"), "n": 3, "label": "x"}])
    assert resp.rows == [{"total": 2698.0, "n": 3, "label": "x"}]
    assert isinstance(resp.rows[0]["total"], float)


def test_decimal_beyond_float_precision_keeps_every_digit_as_text():
    big = Decimal("12345678901234567890.12")
    resp = _execute([{"v": big}, {"v": Decimal("NaN")}])
    assert resp.rows == [{"v": "12345678901234567890.12"}, {"v": "NaN"}]
