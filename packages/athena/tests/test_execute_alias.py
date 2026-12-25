"""execute_query is a thin alias for the db-core standard execute.

Some callers still use the older ``execute_query`` name; the alias must
delegate verbatim — same args, same result object.
"""

import asyncio

from datalic_db_core import QueryResponse

from datalic_athena import AthenaConnector


def test_execute_query_delegates_to_execute():
    c = AthenaConnector({})
    seen = {}

    async def fake_execute(*args, **kwargs):
        seen["args"] = args
        seen["kwargs"] = kwargs
        return QueryResponse(columns=["x"], rows=[{"x": 1}], row_count=1)

    c.execute = fake_execute
    out = asyncio.run(c.execute_query("SELECT 1", max_rows=7))
    assert seen["args"] == ("SELECT 1",)
    assert seen["kwargs"] == {"max_rows": 7}
    assert out.rows == [{"x": 1}]
