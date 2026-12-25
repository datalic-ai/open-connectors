"""Live tests against the REAL Google Sheets API with a user OAuth access token.

Opt-in: DATALIC_LIVE_GSHEETS=1, DATALIC_GSHEETS_TOKEN=<access token with a
Sheets or Drive scope>, DATALIC_GSHEETS_SPREADSHEET_ID=<id>. The spreadsheet
holds two tabs: ``sales`` (200 rows: Date, Region, Product, Amount, Units) and
``targets`` (12 rows: Month, Target, Owner). Skipped otherwise.
"""

from __future__ import annotations

import os
from datetime import date

import pytest

from datalic_googlesheets import GoogleSheetsConnector

TOKEN = os.environ.get("DATALIC_GSHEETS_TOKEN")
SID = os.environ.get("DATALIC_GSHEETS_SPREADSHEET_ID")
pytestmark = pytest.mark.skipif(
    os.environ.get("DATALIC_LIVE_GSHEETS") != "1" or not TOKEN or not SID,
    reason="live Google Sheets not configured (DATALIC_LIVE_GSHEETS=1, "
           "DATALIC_GSHEETS_TOKEN, DATALIC_GSHEETS_SPREADSHEET_ID)",
)


@pytest.fixture
async def conn():
    c = GoogleSheetsConnector({"access_token": TOKEN, "spreadsheet_ids": [SID]})
    await c.connect()
    yield c
    await c.disconnect()


async def test_connect_lists_tabs_with_types(conn):
    assert await conn.test_connection() is True
    books = await conn.list_spreadsheets()
    assert [b["sheets"] for b in books] == [2]
    sheets = {s["table"]: s for s in await conn.list_sheets()}
    assert sheets["sales"]["row_count"] == 200
    assert sheets["sales"]["column_types"] == {
        "Date": "DATE", "Region": "VARCHAR", "Product": "VARCHAR",
        "Amount": "DOUBLE", "Units": "BIGINT",
    }
    assert sheets["targets"]["row_count"] == 12
    assert {t["name"] for t in await conn.list_tables()} == {"sales", "targets"}


async def test_sql_reads(conn):
    res = await conn.execute(
        'SELECT "Region", count(*) AS n, sum("Amount") AS amt FROM sales GROUP BY 1 ORDER BY 1'
    )
    assert [r["n"] for r in res.rows] == [50, 50, 50, 50]
    assert all(r["amt"] > 0 for r in res.rows)
    since = await conn.count_query("SELECT * FROM sales WHERE \"Date\" >= DATE '2026-07-01'")
    assert 0 < since < 200
    joined = await conn.execute(
        'SELECT t."Month", t."Target", sum(s."Amount") AS actual FROM targets t '
        "LEFT JOIN sales s ON strftime(s.\"Date\", '%Y-%m') = t.\"Month\" GROUP BY 1, 2 ORDER BY 1"
    )
    assert joined.row_count == 12
    page = await conn.read_rows("sales", limit=2, offset=5)
    assert isinstance(page.rows[0]["Date"], date)
    assert await conn.count_rows("sales") == 200


async def test_writes_and_files_refused(conn):
    for sql in ("DELETE FROM sales", 'UPDATE sales SET "Amount" = 0',
                "CREATE TABLE x AS SELECT 1", "COPY sales TO 'out.csv'",
                "SELECT * FROM read_csv('/etc/hosts')"):
        with pytest.raises((PermissionError, ValueError)):
            await conn.execute(sql)
    assert await conn.count_rows("sales") == 200
