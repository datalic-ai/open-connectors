"""read_rows pages with offset (datalic_db_core.SupportsRowRead).

Pins that the data-preview grid can page past the first page. The bug this
prevents: the preview re-showed the first rows on every Next click because
the driver had no read_rows and fell back to sample() (TOP, no OFFSET).

SQL Server's OFFSET/FETCH paging requires an ORDER BY, so read_rows uses the
standard ``ORDER BY (SELECT NULL)`` stable no-op.
"""

import asyncio

from datalic_sqlserver.connector import SQLServerConnector


def _read_rows_sql(**attrs) -> str:
    captured: list[str] = []

    class _Fake(SQLServerConnector):
        async def execute(self, query, max_rows=1000):  # type: ignore[override]
            captured.append(query)
            return None

    conn = _Fake.__new__(_Fake)
    for k, v in attrs.items():
        setattr(conn, k, v)
    asyncio.run(conn.read_rows("orders", limit=50, offset=100))
    return captured[0]


def test_read_rows_pages_with_offset():
    sql = _read_rows_sql(_schema="dbo")
    assert "orders" in sql
    assert "ORDER BY (SELECT NULL)" in sql
    assert "OFFSET 100 ROWS FETCH NEXT 50 ROWS ONLY" in sql
