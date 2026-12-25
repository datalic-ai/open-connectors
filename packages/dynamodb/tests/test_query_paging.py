"""Cursor paging in execute() + count_query for the result grid.

DynamoDB has no numeric offset: a Scan hands back a LastEvaluatedKey and PartiQL
a NextToken. The grid threads that opaque token to page the full result set.
These tests drive execute()/count_query against an in-memory fake client (no
boto3 / AWS), asserting the token is threaded in, surfaced as next_cursor, and
that its absence ends paging. count_query sums a paginated COUNT Scan (dict) or
NextToken pages (PartiQL).
"""
from __future__ import annotations

import asyncio
import json

from datalic_db_core import SupportsQueryCount
from datalic_dynamodb import CAPABILITIES
from datalic_dynamodb.connector import DynamoDBConnector


class _FakeClient:
    """Records calls; returns queued Scan / ExecuteStatement responses in order."""

    def __init__(self, scan_resps=None, stmt_resps=None):
        self.scan_calls: list[dict] = []
        self.stmt_calls: list[dict] = []
        self._scan = list(scan_resps or [])
        self._stmt = list(stmt_resps or [])

    async def scan(self, **kw):
        self.scan_calls.append(kw)
        return self._scan.pop(0)

    async def execute_statement(self, **kw):
        self.stmt_calls.append(kw)
        return self._stmt.pop(0)


def _conn(scan_resps=None, stmt_resps=None) -> DynamoDBConnector:
    c = DynamoDBConnector.__new__(DynamoDBConnector)
    c._client = _FakeClient(scan_resps, stmt_resps)

    async def _noop():
        return None

    c.connect = _noop
    return c


def test_scan_first_page_surfaces_lastevaluatedkey_as_cursor():
    lek = {"id": {"S": "2"}}
    conn = _conn(scan_resps=[{"Items": [{"id": {"S": "1"}}, {"id": {"S": "2"}}], "LastEvaluatedKey": lek}])
    resp = asyncio.run(conn.execute({"TableName": "orders"}, max_rows=2))
    assert [r["id"] for r in resp.rows] == ["1", "2"]
    # The first page sends no ExclusiveStartKey...
    assert "ExclusiveStartKey" not in conn._client.scan_calls[0]
    # ...and the LastEvaluatedKey comes back as the opaque next cursor.
    assert resp.next_cursor == json.dumps(lek)
    assert resp.truncated is True


def test_scan_threads_cursor_and_ends_when_no_lek():
    cursor = json.dumps({"id": {"S": "2"}})
    conn = _conn(scan_resps=[{"Items": [{"id": {"S": "3"}}]}])  # no LastEvaluatedKey
    resp = asyncio.run(conn.execute({"TableName": "orders"}, max_rows=2, cursor=cursor))
    # The threaded cursor decodes back into ExclusiveStartKey.
    assert conn._client.scan_calls[0]["ExclusiveStartKey"] == {"id": {"S": "2"}}
    # No LastEvaluatedKey → last page.
    assert resp.next_cursor is None
    assert resp.truncated is False


def test_partiql_surfaces_and_threads_nexttoken():
    conn = _conn(stmt_resps=[{"Items": [{"id": {"S": "1"}}], "NextToken": "tok-abc"}])
    resp = asyncio.run(conn.execute('SELECT * FROM "orders"', max_rows=1))
    assert resp.next_cursor == "tok-abc"
    assert resp.truncated is True

    conn2 = _conn(stmt_resps=[{"Items": [{"id": {"S": "2"}}]}])  # no NextToken
    resp2 = asyncio.run(conn2.execute('SELECT * FROM "orders"', max_rows=1, cursor="tok-abc"))
    assert conn2._client.stmt_calls[0]["NextToken"] == "tok-abc"
    assert resp2.next_cursor is None
    assert resp2.truncated is False


def test_count_query_dict_sums_paginated_count_scan():
    conn = _conn(scan_resps=[
        {"Count": 7, "LastEvaluatedKey": {"id": {"S": "x"}}},
        {"Count": 5},
    ])
    total = asyncio.run(conn.count_query({"TableName": "orders"}))
    assert total == 12
    assert conn._client.scan_calls[0]["Select"] == "COUNT"
    assert "ExclusiveStartKey" in conn._client.scan_calls[1]


def test_count_query_dict_passes_filter_expression():
    conn = _conn(scan_resps=[{"Count": 3}])
    asyncio.run(conn.count_query({
        "TableName": "orders",
        "FilterExpression": "#s = :s",
        "ExpressionAttributeValues": {":s": {"S": "open"}},
    }))
    call = conn._client.scan_calls[0]
    assert call["FilterExpression"] == "#s = :s"
    assert call["ExpressionAttributeValues"] == {":s": {"S": "open"}}


def test_count_query_partiql_sums_item_counts_across_nexttoken():
    conn = _conn(stmt_resps=[
        {"Items": [{"id": {"S": "1"}}, {"id": {"S": "2"}}], "NextToken": "t"},
        {"Items": [{"id": {"S": "3"}}]},
    ])
    total = asyncio.run(conn.count_query('SELECT * FROM "orders"'))
    assert total == 3
    assert conn._client.stmt_calls[1]["NextToken"] == "t"


def test_count_query_dict_without_table_raises():
    conn = _conn()
    try:
        asyncio.run(conn.count_query({"FilterExpression": "#s = :s"}))
        raise AssertionError("expected ValueError for a missing TableName")
    except ValueError as exc:
        assert "table" in str(exc).lower()


def test_connector_satisfies_query_count_protocol():
    assert isinstance(_conn(), SupportsQueryCount)


def test_capabilities_declare_paging():
    assert CAPABILITIES.paging is True


def test_a_short_page_is_filled_to_max_rows_by_following_the_token():
    """Symptom: "how many items per status" was computed from the first page only.
    DynamoDB ends a page at 1 MB read (and a filtered statement can return a page
    with few matches yet more to read), so one call held far fewer items than
    asked for while more matched — the caller counted that page as if it were all."""
    conn = _conn(stmt_resps=[
        {"Items": [{"id": {"S": "1"}}], "NextToken": "t1"},
        {"Items": [], "NextToken": "t2"},
        {"Items": [{"id": {"S": "2"}}, {"id": {"S": "3"}}]},
    ])
    resp = asyncio.run(conn.execute('SELECT * FROM "t"', max_rows=10))
    assert [r["id"] for r in resp.rows] == ["1", "2", "3"]
    assert resp.next_cursor is None and resp.truncated is False
    calls = conn._client.stmt_calls
    assert [c.get("NextToken") for c in calls] == [None, "t1", "t2"]
    assert [c["Limit"] for c in calls] == [10, 9, 9]


def test_filling_stops_at_max_rows_and_keeps_the_cursor():
    lek = {"id": {"S": "2"}}
    conn = _conn(scan_resps=[
        {"Items": [{"id": {"S": "1"}}], "LastEvaluatedKey": {"id": {"S": "1"}}},
        {"Items": [{"id": {"S": "2"}}], "LastEvaluatedKey": lek},
    ])
    resp = asyncio.run(conn.execute({"TableName": "t"}, max_rows=2))
    assert [r["id"] for r in resp.rows] == ["1", "2"]
    assert conn._client.scan_calls[1]["ExclusiveStartKey"] == {"id": {"S": "1"}}
    assert conn._client.scan_calls[1]["Limit"] == 1
    assert resp.next_cursor == json.dumps(lek) and resp.truncated is True


def test_filling_is_bounded_by_the_page_budget():
    from datalic_dynamodb.connector import MAX_FILL_PAGES

    conn = _conn(stmt_resps=[{"Items": [], "NextToken": f"t{i}"} for i in range(MAX_FILL_PAGES + 5)])
    resp = asyncio.run(conn.execute('SELECT * FROM "t" WHERE "x" = 1', max_rows=10))
    assert len(conn._client.stmt_calls) == MAX_FILL_PAGES
    assert resp.rows == [] and resp.truncated is True
