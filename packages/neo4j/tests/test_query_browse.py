"""Grid contract for the browse pane: read_rows sort + offset, count_rows.

Pins that the data-preview grid can sort by a node property and page past the
first page, and that the full label total is available alongside the current
page. The bug this prevents: the preview re-showed the first nodes on every
Next click and could not order by a chosen column, because the driver only
composed a LIMIT (no ORDER BY / SKIP) and exposed no exact count.
"""

import asyncio

import pytest

from datalic_db_core import SupportsRowCount, SupportsRowRead
from datalic_neo4j import CAPABILITIES  # noqa: F401  (importability is the assertion)
from datalic_neo4j.connector import Neo4jConnector


class _Fake(Neo4jConnector):
    """Bypasses the live driver: captures composed Cypher and fakes counts."""

    def __init__(self):
        self.captured: list[str] = []
        self._count_value = 0

    async def execute(self, query, max_rows=1000):  # type: ignore[override]
        self.captured.append(query)
        return None

    async def _run_query(self, cypher, **params):  # type: ignore[override]
        self.captured.append(cypher)
        return [{"c": self._count_value}]

    def _validate_label(self, table):  # type: ignore[override]
        return table  # bypass live db.labels() whitelist for the unit test


def test_read_rows_sorts_and_pages():
    conn = _Fake()
    asyncio.run(
        conn.read_rows("Customer", limit=20, offset=40, order_by="total", order_dir="desc")
    )
    cypher = conn.captured[0]
    assert "ORDER BY n.`total` DESC" in cypher
    assert "SKIP 40 LIMIT 20" in cypher


def test_read_rows_without_sort_is_unchanged():
    conn = _Fake()
    asyncio.run(conn.read_rows("Customer", limit=10, offset=0))
    cypher = conn.captured[0]
    assert cypher == "MATCH (n:`Customer`) RETURN n SKIP 0 LIMIT 10"
    assert "ORDER BY" not in cypher


def test_read_rows_rejects_unknown_sort_direction():
    conn = _Fake()
    with pytest.raises(ValueError, match="unknown sort direction"):
        asyncio.run(
            conn.read_rows("Customer", limit=10, offset=0, order_by="x", order_dir="sideways")
        )


def test_count_rows_composes_count_and_returns_int():
    conn = _Fake()
    conn._count_value = 4242
    result = asyncio.run(conn.count_rows("Customer"))
    assert result == 4242
    assert "count(n)" in conn.captured[0]
    assert isinstance(result, int)


def test_connector_satisfies_row_protocols():
    conn = _Fake()
    assert isinstance(conn, SupportsRowCount)
    assert isinstance(conn, SupportsRowRead)
