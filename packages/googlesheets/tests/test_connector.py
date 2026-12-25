"""GoogleSheetsConnector over a fake Sheets API (no network, no credentials)."""

from __future__ import annotations

import pytest
from datalic_db_core.read_guard import ReadOnlyQueryError

from datalic_googlesheets import GoogleSheetsConnector
from datalic_googlesheets.client import (
    DRIVE_METADATA_READONLY_SCOPE,
    SHEETS_READONLY_SCOPE,
    credentials_from_config,
    quote_sheet_range,
)
from datalic_googlesheets.read_guard import enforce_sheets_read_only
from tests.fake_api import FakeTransport

READ_ONLY_ERRORS = (ReadOnlyQueryError, PermissionError)

BOOKS = {
    "sheet-retail": {
        "title": "Outdoor Retail 2025",
        "sheets": {
            "Orders": [
                ["Order ID", "Store", "Product", "Order Date", "Amount", "Gift"],
                [1001, "Boulder", "Alpine 2P Tent", "2025-03-01", 349, False],
                [1002, "Portland", "Ridge 40L Pack", "2025-03-02", 379, True],
                [1003, "Burlington", "Trail Runner GTX", "2025-03-04", 159.99, False],
            ],
            "Store's Targets": [
                ["Q1 targets"],
                [],
                ["Store", "Target"],
                ["Boulder", 1000],
                ["Burlington", 500],
            ],
            "Notes": [["just a note about things"]],
        },
        "extra_sheets": [{"properties": {"sheetId": 99, "title": "Chart1",
                                         "sheetType": "OBJECT"}}],
    },
    "sheet-ops": {"title": "Ops", "sheets": {"Orders": [["a"], ["x"]]}},
}


@pytest.fixture()
async def conn():
    fake = FakeTransport(BOOKS)
    c = GoogleSheetsConnector({"spreadsheet_ids": ["sheet-retail"]}, transport=fake)
    await c.connect()
    yield c
    await c.disconnect()


async def test_sheets_become_typed_tables(conn):
    names = {t["name"] for t in await conn.list_tables()}
    assert names == {"orders", "store_s_targets", "notes"}  # chart sheet skipped
    desc = await conn.describe_table("orders")
    types = {c.name: c.native_type for c in desc.columns}
    assert types == {"Order ID": "BIGINT", "Store": "VARCHAR", "Product": "VARCHAR",
                     "Order Date": "DATE", "Amount": "DOUBLE", "Gift": "BOOLEAN"}
    assert desc.row_count == 3


async def test_query_snapshot(conn):
    res = await conn.execute(
        'SELECT o."Store", sum(o."Amount") AS revenue, max(t."Target") AS target '
        'FROM orders o LEFT JOIN store_s_targets t ON t."Store" = o."Store" '
        'GROUP BY 1 ORDER BY revenue DESC'
    )
    assert res.rows[0] == {"Store": "Portland", "revenue": 379.0, "target": None}
    month = await conn.execute(
        'SELECT date_trunc(\'month\', "Order Date") AS m, count(*) AS n FROM orders GROUP BY 1'
    )
    assert month.rows[0]["n"] == 3


async def test_header_detected_below_title_rows(conn):
    sheets = {s["sheet_title"]: s for s in await conn.list_sheets()}
    assert sheets["Store's Targets"]["header_row"] == 3
    assert sheets["Notes"]["column_types"] == {"just a note about things": "VARCHAR"}
    books = await conn.list_spreadsheets()
    assert books == [{"spreadsheet_id": "sheet-retail", "title": "Outdoor Retail 2025",
                      "sheets": 3, "fetched_at": books[0]["fetched_at"]}]


async def test_multiple_spreadsheets_prefix_names():
    c = GoogleSheetsConnector({"discover": True}, transport=FakeTransport(BOOKS))
    await c.connect()
    try:
        names = {t["name"] for t in await c.list_tables()}
        assert "outdoor_retail_2025__orders" in names and "ops__orders" in names
        assert len(await c.discover_spreadsheets()) == 2
    finally:
        await c.disconnect()


async def test_refresh_refetches(conn):
    BOOKS["sheet-retail"]["sheets"]["Orders"].append(
        [1004, "Boulder", "Titanium Stove", "2025-03-05", 89, False])
    try:
        await conn.refresh()
        assert await conn.count_rows("orders") == 4
    finally:
        BOOKS["sheet-retail"]["sheets"]["Orders"].pop()


async def test_large_sheets_are_skipped():
    c = GoogleSheetsConnector({"spreadsheet_ids": ["sheet-retail"], "max_cells": 10},
                              transport=FakeTransport(BOOKS))
    await c.connect()
    try:
        assert await c.list_tables() == []
    finally:
        await c.disconnect()


@pytest.mark.parametrize("sql", [
    "SELECT * FROM read_csv_auto('/etc/passwd')",
    "SELECT * FROM '/etc/passwd'",
    "SELECT * FROM 'orders.csv'",
    "SELECT * FROM read_parquet('s3://any/x.parquet')",
    "SELECT * FROM read_text('/etc/hosts')",
    "COPY orders TO '/tmp/orders.csv'",
    "INSERT INTO orders VALUES (1)",
    "DROP TABLE orders",
    "ATTACH '/tmp/x.duckdb'",
    "INSTALL httpfs",
])
async def test_file_access_and_writes_refused(conn, sql):
    with pytest.raises(READ_ONLY_ERRORS):
        await conn.execute(sql)


async def test_runtime_sandbox_blocks_files_without_guard(conn):
    with pytest.raises(Exception, match="(?i)permission|disabled"):
        await conn._run(lambda cur: cur.execute("SELECT * FROM read_text('/etc/hosts')").fetchall())


def test_guard_function_refuses_files():
    with pytest.raises(ReadOnlyQueryError):
        enforce_sheets_read_only("SELECT * FROM read_csv('/tmp/x.csv')")
    enforce_sheets_read_only('SELECT "Amount" FROM orders')


def test_config_needs_ids_or_discover():
    with pytest.raises(ValueError, match="spreadsheet_ids"):
        GoogleSheetsConnector({})


def test_credentials_need_something():
    with pytest.raises(ValueError, match="service_account"):
        credentials_from_config({})


def test_oauth_token_credentials_are_readonly():
    creds = credentials_from_config({"token": "ya29.x", "discover": True})
    assert creds.token == "ya29.x"
    assert set(creds.scopes) == {SHEETS_READONLY_SCOPE, DRIVE_METADATA_READONLY_SCOPE}
    creds2 = credentials_from_config({"token": "ya29.x"})
    assert creds2.scopes == [SHEETS_READONLY_SCOPE]


def test_service_account_credentials_are_readonly():
    from cryptography.hazmat.primitives import serialization
    from cryptography.hazmat.primitives.asymmetric import rsa

    key = rsa.generate_private_key(public_exponent=65537, key_size=2048)
    pem = key.private_bytes(serialization.Encoding.PEM, serialization.PrivateFormat.PKCS8,
                            serialization.NoEncryption()).decode()
    info = {"type": "service_account", "client_email": "x@p.iam.gserviceaccount.com",
            "private_key": pem, "token_uri": "https://oauth2.googleapis.com/token",
            "project_id": "p", "private_key_id": "k"}
    creds = credentials_from_config({"service_account_info": info})
    assert list(creds.scopes) == [SHEETS_READONLY_SCOPE]


def test_quote_sheet_range():
    assert quote_sheet_range("Store's Targets") == "'Store''s Targets'"


async def test_values_requested_unformatted():
    fake = FakeTransport(BOOKS)
    c = GoogleSheetsConnector({"spreadsheet_ids": ["sheet-retail"]}, transport=fake)
    await c.connect()
    await c.disconnect()
    batch = [p for u, p in fake.calls if u.endswith("values:batchGet")][0]
    assert batch["valueRenderOption"] == "UNFORMATTED_VALUE"
    assert batch["dateTimeRenderOption"] == "FORMATTED_STRING"


def test_entry_point():
    from importlib.metadata import entry_points

    eps = {ep.name: ep.value for ep in entry_points(group="datalic.connectors")}
    assert eps.get("googlesheets") == "datalic_googlesheets:GoogleSheetsConnector"


def test_a_single_spreadsheet_id_given_as_text_is_one_id():
    """Symptom: a Connect form sent one id as a string and the connector split
    it into one 'spreadsheet id' per character."""
    from datalic_googlesheets import GoogleSheetsConnector

    c = GoogleSheetsConnector({"spreadsheet_ids": "1AbCdEf"})
    assert c._spreadsheet_ids()[:1] == ["1AbCdEf"]
    c = GoogleSheetsConnector({"spreadsheet_ids": "1Ab, 2Cd\n3Ef"})
    assert c._spreadsheet_ids()[:3] == ["1Ab", "2Cd", "3Ef"]
