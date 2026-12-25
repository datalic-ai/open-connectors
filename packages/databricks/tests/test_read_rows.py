"""read_rows pages with offset (datalic_db_core.SupportsRowRead).

Pins that the data-preview grid can page past the first page. The bug this
prevents: the preview re-showed the first rows on every Next click because
the driver had no read_rows and fell back to sample() (no OFFSET).
"""

import asyncio

from datalic_databricks.connector import DatabricksConnector


def _read_rows_sql(**attrs) -> str:
    captured: list[str] = []

    class _Fake(DatabricksConnector):
        async def execute(self, query, max_rows=1000):  # type: ignore[override]
            captured.append(query)
            return None

    conn = _Fake.__new__(_Fake)
    for k, v in attrs.items():
        setattr(conn, k, v)
    asyncio.run(conn.read_rows("orders", limit=50, offset=100))
    return captured[0]


def test_read_rows_pages_with_offset():
    sql = _read_rows_sql(_catalog="cat", _schema="public")
    assert "orders" in sql
    assert "LIMIT 50 OFFSET 100" in sql
