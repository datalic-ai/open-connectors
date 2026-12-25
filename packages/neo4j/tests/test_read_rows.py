"""read_rows pages with SKIP (datalic_db_core.SupportsRowRead).

Pins that the data-preview grid can page past the first page. The bug this
prevents: the preview re-showed the first nodes on every Next click because
the driver had no read_rows and fell back to sample() (LIMIT only, no SKIP).
"""

import asyncio

from datalic_neo4j.connector import Neo4jConnector


def test_read_rows_pages_with_skip():
    captured: list[str] = []

    class _Fake(Neo4jConnector):
        async def execute(self, query, max_rows=1000):  # type: ignore[override]
            captured.append(query)
            return None

        def _validate_label(self, table):  # type: ignore[override]
            return table  # bypass live db.labels() whitelist for the unit test

    conn = _Fake.__new__(_Fake)
    asyncio.run(conn.read_rows("Customer", limit=50, offset=100))
    cypher = captured[0]
    assert "Customer" in cypher
    assert "SKIP 100" in cypher
    assert "LIMIT 50" in cypher
