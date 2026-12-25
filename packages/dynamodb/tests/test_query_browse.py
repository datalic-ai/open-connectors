"""count_rows sums a paginated COUNT Scan for the browse-grid total.

DynamoDB Scan returns items in unspecified order and there is no numeric
OFFSET, so the connector deliberately does NOT add server-side sort/paging to
execute()/read_rows() — count_rows only provides the exact full-table total.
"""
from __future__ import annotations
import asyncio

from datalic_db_core.interfaces import SupportsRowCount, SupportsRowRead
from datalic_dynamodb import CAPABILITIES  # noqa: F401  (importability pinned)
from datalic_dynamodb.connector import DynamoDBConnector


class _FakeCountDynamo:
    """Fake .scan returning per-page Count + optional LastEvaluatedKey."""

    def __init__(self, pages):
        self._pages = list(pages)
        self._i = 0
        self.calls: list[dict] = []

    async def scan(self, **kw):
        self.calls.append(kw)
        count = self._pages[self._i] if self._i < len(self._pages) else 0
        last = self._i >= len(self._pages) - 1
        self._i += 1
        out = {"Count": count}
        if not last:
            out["LastEvaluatedKey"] = {"k": {"S": "x"}}
        return out


def _conn(pages):
    c = DynamoDBConnector.__new__(DynamoDBConnector)
    c._client = _FakeCountDynamo(pages)

    async def _noop():
        return None

    c.connect = _noop
    return c


def test_count_rows_sums_paginated_count_scan():
    c = _conn([7, 5])
    total = asyncio.run(c.count_rows("orders"))
    assert total == 12
    # First call selects COUNT on the named table.
    assert c._client.calls[0]["Select"] == "COUNT"
    assert c._client.calls[0]["TableName"] == "orders"
    # Two pages followed via LastEvaluatedKey.
    assert len(c._client.calls) == 2
    assert "ExclusiveStartKey" in c._client.calls[1]


def test_connector_satisfies_row_count_and_row_read_protocols():
    c = _conn([1])
    assert isinstance(c, SupportsRowCount)
    assert isinstance(c, SupportsRowRead)
