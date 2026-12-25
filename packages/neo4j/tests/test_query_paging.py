"""execute() pages a query result with SKIP/LIMIT and count_query totals it.

Neo4j has no numeric OFFSET, so paging the result grid through a full result
set rides on Cypher's SKIP (offset-equivalent). The user's read query is wrapped
in a CALL subquery so SKIP/LIMIT/ORDER BY apply to its returned rows without
rewriting the query text. These tests capture the composed Cypher (no live DB)
so a refactor that drops the wrap, the over-fetch, or the sort guard fails here.
"""
from __future__ import annotations

import asyncio

import pytest

from datalic_db_core import SupportsQueryCount
from datalic_neo4j import CAPABILITIES
from datalic_neo4j.connector import Neo4jConnector


class _Fake(Neo4jConnector):
    """Real execute()/count_query(); fakes the driver via _run_query capture."""

    def __init__(self, records=None):
        self.captured: list[str] = []
        self._records = records if records is not None else []

    async def _run_query(self, cypher, **params):  # type: ignore[override]
        self.captured.append(cypher)
        return self._records


def test_execute_pages_with_skip_limit():
    conn = _Fake()
    asyncio.run(conn.execute("MATCH (n) RETURN n", max_rows=20, offset=40))
    cypher = conn.captured[0]
    assert "CALL {" in cypher  # user query wrapped, not appended-to
    assert "MATCH (n) RETURN n" in cypher
    # Over-fetch one row past the page so `truncated`/has_more is detectable.
    assert "SKIP 40 LIMIT 21" in cypher


def test_execute_sorts_when_order_by_given():
    conn = _Fake()
    asyncio.run(
        conn.execute("MATCH (n) RETURN n.name AS name", order_by="name", order_dir="desc")
    )
    cypher = conn.captured[0]
    assert "CALL {" in cypher
    assert "ORDER BY `name` DESC" in cypher
    assert "SKIP 0 LIMIT 1001" in cypher  # default max_rows 1000 + 1


def test_execute_default_path_runs_query_verbatim():
    # No sort, first page → byte-for-byte unchanged (no CALL wrap, no SKIP).
    conn = _Fake()
    asyncio.run(conn.execute("MATCH (n) RETURN n"))
    assert conn.captured[0] == "MATCH (n) RETURN n"


def test_execute_rejects_unknown_sort_direction():
    conn = _Fake()
    with pytest.raises(ValueError, match="unknown sort direction"):
        asyncio.run(conn.execute("MATCH (n) RETURN n", order_by="name", order_dir="sideways"))


def test_execute_marks_truncated_when_extra_row_present():
    # Page of 2 requested; driver hands back 3 (the over-fetched probe row) →
    # the page is trimmed to 2 and truncated signals a further page exists.
    conn = _Fake(records=[{"n": 1}, {"n": 2}, {"n": 3}])
    resp = asyncio.run(conn.execute("MATCH (n) RETURN n", max_rows=2, offset=0))
    assert resp.row_count == 2
    assert resp.truncated is True
    assert resp.next_cursor is None  # Neo4j pages by offset, not a cursor token


def test_execute_not_truncated_when_page_fits():
    conn = _Fake(records=[{"n": 1}, {"n": 2}])
    resp = asyncio.run(conn.execute("MATCH (n) RETURN n", max_rows=5, offset=10))
    assert resp.row_count == 2
    assert resp.truncated is False


def test_count_query_wraps_and_returns_int():
    conn = _Fake(records=[{"c": 4242}])
    total = asyncio.run(conn.count_query("MATCH (n) RETURN n"))
    assert total == 4242
    assert isinstance(total, int)
    cypher = conn.captured[0]
    assert "CALL {" in cypher
    assert "count(*)" in cypher


def test_count_query_zero_when_no_records():
    conn = _Fake(records=[])
    assert asyncio.run(conn.count_query("MATCH (n) RETURN n")) == 0


def test_connector_satisfies_query_count_protocol():
    assert isinstance(_Fake(), SupportsQueryCount)


def test_capabilities_declare_paging():
    assert CAPABILITIES.paging is True
