"""execute() drives the native Athena flow: start → poll → fetch.

All tests stub the aioboto3 Athena client — no AWS account involved. The
stub records every API call so the tests can assert on the exact requests
the connector sends.
"""

from __future__ import annotations

from typing import Any

import pytest

from datalic_athena import AthenaConnector


def _status(state: str, reason: str | None = None) -> dict:
    status: dict[str, Any] = {"State": state}
    if reason:
        status["StateChangeReason"] = reason
    return {"QueryExecution": {"Status": status}}


def _row(*values: str | None) -> dict:
    return {"Data": [({"VarCharValue": v} if v is not None else {}) for v in values]}


def _page(
    columns: list[tuple[str, str]] | None,
    rows: list[dict],
    next_token: str | None = None,
) -> dict:
    """One GetQueryResults page. ``columns`` = [(name, type), ...]."""
    result_set: dict[str, Any] = {"Rows": rows}
    if columns is not None:
        result_set["ResultSetMetadata"] = {
            "ColumnInfo": [{"Name": n, "Type": t} for n, t in columns]
        }
    page: dict[str, Any] = {"ResultSet": result_set}
    if next_token:
        page["NextToken"] = next_token
    return page


class FakeAthena:
    """Scripted Athena client: statuses pop in order (last repeats),
    result pages are served by NextToken."""

    def __init__(
        self,
        statuses: list[dict] | None = None,
        pages: list[dict] | None = None,
    ):
        self.statuses = list(statuses or [_status("SUCCEEDED")])
        self.pages = list(pages or [_page([("col", "varchar")], [])])
        self.start_calls: list[dict] = []
        self.stop_calls: list[dict] = []
        self.poll_count = 0
        self.results_calls: list[dict] = []

    async def start_query_execution(self, **kwargs):
        self.start_calls.append(kwargs)
        return {"QueryExecutionId": "qid-1"}

    async def get_query_execution(self, **kwargs):
        self.poll_count += 1
        if len(self.statuses) > 1:
            return self.statuses.pop(0)
        return self.statuses[0]

    async def stop_query_execution(self, **kwargs):
        self.stop_calls.append(kwargs)
        return {}

    async def get_query_results(self, **kwargs):
        self.results_calls.append(kwargs)
        token = kwargs.get("NextToken")
        if token is None:
            return self.pages[0]
        return self.pages[int(token)]


def _connector(fake: FakeAthena, **config) -> AthenaConnector:
    c = AthenaConnector({
        "region": "eu-west-1",
        "database": "sales",
        "workgroup": "primary",
        "output_location": "s3://bucket/results/",
        "poll_interval_seconds": 0.001,
        **config,
    })
    c._athena = fake  # bypass connect(); connect() early-returns when set
    return c


ORDERS_COLUMNS = [("id", "bigint"), ("region", "varchar"), ("total", "double")]
ORDERS_HEADER = _row("id", "region", "total")


@pytest.mark.asyncio
async def test_execute_speaks_the_native_athena_api():
    """Regression: the previous athena key subclassed the Trino connector and
    spoke the Trino wire protocol — real AWS Athena has no such socket, so it
    could never reach real Athena. The rebuilt connector must submit through
    StartQueryExecution, poll GetQueryExecution, and read GetQueryResults.
    Fixed by commit b6129f6.
    """
    fake = FakeAthena(
        statuses=[_status("RUNNING"), _status("SUCCEEDED")],
        pages=[_page(ORDERS_COLUMNS, [ORDERS_HEADER, _row("1", "emea", "9.5")])],
    )
    c = _connector(fake)
    resp = await c.execute("SELECT id, region, total FROM orders")

    assert len(fake.start_calls) == 1
    start = fake.start_calls[0]
    assert start["QueryString"] == "SELECT id, region, total FROM orders"
    assert start["WorkGroup"] == "primary"
    assert start["QueryExecutionContext"] == {
        "Database": "sales", "Catalog": "AwsDataCatalog",
    }
    assert start["ResultConfiguration"] == {"OutputLocation": "s3://bucket/results/"}
    assert fake.poll_count == 2  # RUNNING once, then SUCCEEDED
    assert resp.database_type == "athena"
    assert resp.columns == ["id", "region", "total"]
    assert resp.rows == [{"id": 1, "region": "emea", "total": 9.5}]
    assert resp.truncated is False


@pytest.mark.asyncio
async def test_failed_query_surfaces_state_change_reason():
    fake = FakeAthena(statuses=[
        _status("QUEUED"),
        _status("FAILED", reason="SYNTAX_ERROR: line 1:8: Column 'nope' cannot be resolved"),
    ])
    c = _connector(fake)
    with pytest.raises(RuntimeError, match="Column 'nope' cannot be resolved"):
        await c.execute("SELECT nope FROM orders")


@pytest.mark.asyncio
async def test_cancelled_query_raises():
    fake = FakeAthena(statuses=[_status("CANCELLED")])
    c = _connector(fake)
    with pytest.raises(RuntimeError, match="CANCELLED"):
        await c.execute("SELECT 1")


@pytest.mark.asyncio
async def test_unknown_state_raises_instead_of_spinning():
    fake = FakeAthena(statuses=[_status("SOMETHING_NEW")])
    c = _connector(fake)
    with pytest.raises(ValueError, match="unknown Athena query state"):
        await c.execute("SELECT 1")


@pytest.mark.asyncio
async def test_timeout_issues_stop_query_execution():
    """timeout_seconds must stop the query server-side — an abandoned Athena
    query keeps scanning (and billing) until it finishes otherwise."""
    fake = FakeAthena(statuses=[_status("RUNNING")])  # never finishes
    c = _connector(fake)
    with pytest.raises(TimeoutError, match="StopQueryExecution issued"):
        await c.execute("SELECT * FROM huge_table", timeout_seconds=0.01)
    assert fake.stop_calls == [{"QueryExecutionId": "qid-1"}]


@pytest.mark.asyncio
async def test_pagination_assembles_rows_across_api_pages():
    """Rows from every GetQueryResults page are stitched together; the header
    row is skipped on the first page only."""
    fake = FakeAthena(pages=[
        _page(ORDERS_COLUMNS, [ORDERS_HEADER, _row("1", "emea", "1.0"),
                               _row("2", "apac", "2.0")], next_token="1"),
        _page(ORDERS_COLUMNS, [_row("3", "amer", "3.0")]),
    ])
    c = _connector(fake)
    resp = await c.execute("SELECT id, region, total FROM orders")
    assert [r["id"] for r in resp.rows] == [1, 2, 3]
    assert resp.row_count == 3
    assert resp.truncated is False
    assert len(fake.results_calls) == 2
    assert fake.results_calls[0].get("MaxResults") == 1000


@pytest.mark.asyncio
async def test_max_rows_truncates_and_stops_paging():
    """max_rows caps the returned rows and flags truncated; the connector
    fetches one row past the cap to detect it, not the whole result."""
    fake = FakeAthena(pages=[
        _page(ORDERS_COLUMNS, [ORDERS_HEADER, _row("1", "a", "1.0"),
                               _row("2", "b", "2.0"),
                               _row("3", "c", "3.0")], next_token="1"),
        _page(ORDERS_COLUMNS, [_row("4", "d", "4.0")]),
    ])
    c = _connector(fake)
    resp = await c.execute("SELECT id, region, total FROM orders", max_rows=2)
    assert [r["id"] for r in resp.rows] == [1, 2]
    assert resp.row_count == 2
    assert resp.truncated is True
    # The extra row needed for truncation detection was already on page one —
    # the second API page is never requested.
    assert len(fake.results_calls) == 1


@pytest.mark.asyncio
async def test_header_row_not_skipped_when_values_differ():
    """Utility statements (SHOW ...) have no header row — the first row is
    data and must survive."""
    fake = FakeAthena(pages=[
        _page([("tab_name", "varchar")], [_row("orders"), _row("customers")]),
    ])
    c = _connector(fake)
    resp = await c.execute("SHOW TABLES")
    assert [r["tab_name"] for r in resp.rows] == ["orders", "customers"]


@pytest.mark.asyncio
async def test_null_cells_come_back_as_none():
    fake = FakeAthena(pages=[
        _page(ORDERS_COLUMNS, [ORDERS_HEADER, _row("1", None, "2.5")]),
    ])
    c = _connector(fake)
    resp = await c.execute("SELECT id, region, total FROM orders")
    assert resp.rows == [{"id": 1, "region": None, "total": 2.5}]


@pytest.mark.asyncio
async def test_no_output_location_omits_result_configuration():
    """A workgroup can enforce its own output location; the connector must
    not send an empty ResultConfiguration in that case."""
    fake = FakeAthena(pages=[_page([("c", "integer")], [_row("c"), _row("1")])])
    c = _connector(fake, output_location=None)
    await c.execute("SELECT 1 AS c")
    assert "ResultConfiguration" not in fake.start_calls[0]


@pytest.mark.asyncio
async def test_order_by_offset_wraps_as_subquery():
    """Grid sort/paging wraps the query in Trino's ORDER BY/OFFSET/LIMIT tail
    (engine v3 dialect); the base query is untouched otherwise."""
    fake = FakeAthena(pages=[_page(ORDERS_COLUMNS, [ORDERS_HEADER])])
    c = _connector(fake)
    await c.execute(
        "SELECT id, region, total FROM orders",
        max_rows=10, order_by="total", order_dir="desc", offset=20,
    )
    sent = fake.start_calls[0]["QueryString"]
    assert sent == (
        'SELECT * FROM (SELECT id, region, total FROM orders)'
        ' ORDER BY "total" DESC OFFSET 20 LIMIT 11'
    )


@pytest.mark.asyncio
async def test_unknown_sort_direction_raises():
    c = _connector(FakeAthena())
    with pytest.raises(ValueError, match="unknown sort direction"):
        await c.execute("SELECT 1", order_by="id", order_dir="sideways")


@pytest.mark.asyncio
async def test_non_string_query_raises():
    c = _connector(FakeAthena())
    with pytest.raises(ValueError, match="SQL query strings"):
        await c.execute({"find": "orders"})


class TestKillQuery:
    @pytest.mark.asyncio
    async def test_stop_query_execution_called(self):
        fake = FakeAthena()
        c = _connector(fake)
        assert await c.kill_query("qid-9", mode="cancel") is True
        assert fake.stop_calls == [{"QueryExecutionId": "qid-9"}]

    @pytest.mark.asyncio
    async def test_unknown_mode_raises(self):
        c = _connector(FakeAthena())
        with pytest.raises(ValueError, match="unknown kill mode"):
            await c.kill_query("qid-9", mode="obliterate")
