"""Browse-grid contract: execute sort/page, read_rows sort, count_rows.

Pins the exact BigQuery SQL the grid composes when it sorts or pages, and
that the default no-sort/no-offset execute path is unchanged. BigQuery uses
backtick identifier quoting and ``LIMIT n OFFSET m``.
"""

import asyncio

import pytest

from datalic_db_core import SupportsRowCount, SupportsRowRead
from datalic_bigquery import BigQueryConnector, CAPABILITIES

BT = "`"


def _execute_sql(*args, **kwargs) -> str:
    """Capture the SQL string the real execute() composes before it runs.

    Subclass execute only to intercept the client query — we want the real
    clause-building code path, so we drive the unmodified method and capture
    via a fake client.
    """
    captured: list[str] = []

    class _FakeJob:
        def result(self, timeout=None):
            class _Res:
                schema = []

                def __iter__(self_inner):
                    return iter([])

            return _Res()

    class _FakeClient:
        def query(self, q, job_config=None):
            captured.append(q)
            return _FakeJob()

    conn = BigQueryConnector({"project": "p", "dataset": "ds"})
    conn._client = _FakeClient()
    asyncio.run(conn.execute(*args, **kwargs))
    return captured[0]


def test_execute_sort_and_page_wraps_query():
    sql = _execute_sql(
        "SELECT * FROM t", max_rows=50, order_by="created_at", order_dir="desc", offset=100
    )
    assert sql == (
        f"SELECT * FROM (SELECT * FROM t) ORDER BY {BT}created_at{BT} DESC "
        f"LIMIT 51 OFFSET 100"
    )


def test_execute_default_path_has_no_order_by():
    """The default no-sort/no-offset path stays byte-for-byte as today."""
    sql = _execute_sql("SELECT * FROM t", max_rows=50)
    assert "ORDER BY" not in sql
    assert sql == "SELECT * FROM t\nLIMIT 51"


def test_execute_unknown_sort_direction_raises():
    with pytest.raises(ValueError, match="unknown sort direction"):
        _execute_sql("SELECT * FROM t", order_by="x", order_dir="sideways")


def _read_rows_sql(**call) -> str:
    captured: list[str] = []

    class _Fake(BigQueryConnector):
        async def execute(self, query, max_rows=1000):  # type: ignore[override]
            captured.append(query)
            return None

    conn = _Fake({"project": "p", "dataset": "ds"})
    asyncio.run(conn.read_rows(**call))
    return captured[0]


def test_read_rows_sort_and_page():
    sql = _read_rows_sql(
        table="orders", limit=20, offset=40, order_by="total", order_dir="asc"
    )
    assert f"ORDER BY {BT}total{BT} ASC" in sql
    assert "LIMIT 20 OFFSET 40" in sql


def test_read_rows_unknown_sort_direction_raises():
    with pytest.raises(ValueError, match="unknown sort direction"):
        _read_rows_sql(table="orders", limit=10, order_by="x", order_dir="sideways")


def test_count_rows_sql_is_exact_count():
    captured: list[str] = []

    class _Fake(BigQueryConnector):
        async def execute(self, query, max_rows=1000):  # type: ignore[override]
            captured.append(query)

            class _Resp:
                rows = [{"f0_": 7}]

            return _Resp()

    conn = _Fake({"project": "p", "dataset": "ds"})
    total = asyncio.run(conn.count_rows("orders"))
    assert captured[0] == f"SELECT COUNT(*) FROM {BT}ds.orders{BT}"
    assert total == 7


def test_supports_row_count_protocol():
    conn = BigQueryConnector({"project": "p", "dataset": "ds"})
    assert isinstance(conn, SupportsRowCount)


def test_supports_row_read_protocol():
    conn = BigQueryConnector({"project": "p", "dataset": "ds"})
    assert isinstance(conn, SupportsRowRead)


def test_capabilities_importable():
    assert CAPABILITIES is not None
