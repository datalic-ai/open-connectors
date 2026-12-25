"""execute_query is a thin alias for the db-core standard execute.

Both names must return the same result and forward the same arguments, so a
caller using either name keeps working. If a refactor drops the alias, this
fails before the change lands.
"""

from __future__ import annotations

import asyncio

from datalic_elasticsearch import ElasticsearchConnector


def _run(coro):
    return asyncio.run(coro)


def test_execute_query_delegates_to_execute():
    seen = []

    class _Conn(ElasticsearchConnector):
        async def execute(self, *args, **kwargs):  # type: ignore[override]
            seen.append((args, kwargs))
            return "SENTINEL"

    conn = _Conn.__new__(_Conn)
    out = _run(conn.execute_query("QUERY-A", max_rows=7))

    assert out == "SENTINEL"
    assert seen == [(("QUERY-A",), {"max_rows": 7})]
