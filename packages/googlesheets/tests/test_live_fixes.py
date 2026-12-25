"""Regressions found by running the connector against the real Sheets API.

The fake transport answers any ``fields`` mask, so it could not catch a mask
naming a field the real API does not have."""

from __future__ import annotations

import re

from datalic_googlesheets.client import SHEETS_READONLY_SCOPE, SheetsApi, credentials_from_config

# Fields of SpreadsheetProperties / SheetProperties in Sheets API v4.
SPREADSHEET_PROPERTIES = {
    "title", "locale", "autoRecalc", "timeZone", "defaultFormat",
    "iterativeCalculationSettings", "spreadsheetTheme", "importFunctionsExternalUrlAccessAllowed",
}
SHEET_PROPERTIES = {
    "sheetId", "title", "index", "sheetType", "gridProperties", "hidden",
    "tabColor", "tabColorStyle", "rightToLeft", "dataSourceSheetProperties",
}


class _Recorder:
    def __init__(self) -> None:
        self.params: dict = {}

    def get_json(self, url, params=None):
        self.params = dict(params or {})
        return {}


def test_metadata_fields_mask_names_only_real_api_fields():
    """Symptom seen live: the mask asked for properties(modifiedTime), which
    SpreadsheetProperties does not have; Sheets answered 400 INVALID_ARGUMENT
    and no real spreadsheet could be connected at all."""
    rec = _Recorder()
    SheetsApi(rec).get_spreadsheet("sid")
    mask = rec.params["fields"]
    props = re.search(r"(?:^|,)properties\(([^)]*)\)", mask).group(1).split(",")
    assert set(props) <= SPREADSHEET_PROPERTIES, props
    sheet_props = re.search(r"sheets\(properties\(([^)]*)\)\)", mask).group(1).split(",")
    assert set(sheet_props) <= SHEET_PROPERTIES, sheet_props


def test_access_token_key_builds_readonly_oauth_credentials():
    """``access_token`` is the key BigQuery and Firestore take for "Sign in with
    Google"; Sheets takes it too (and still takes ``token``)."""
    creds = credentials_from_config({"access_token": " ya29.a "})
    assert creds.token == "ya29.a"
    assert creds.scopes == [SHEETS_READONLY_SCOPE]
    assert credentials_from_config({"token": "ya29.b"}).token == "ya29.b"


class _NoNetwork:
    calls = 0

    def get_json(self, url, params=None):
        _NoNetwork.calls += 1
        raise RuntimeError("network unavailable")


async def test_writes_are_refused_before_any_sheets_fetch():
    """Symptom seen live: DELETE / COPY first triggered a full snapshot fetch of
    every sheet and were refused only afterwards; with the fetch failing the
    caller got the network error instead of the read-only refusal."""
    import pytest

    from datalic_googlesheets import GoogleSheetsConnector

    _NoNetwork.calls = 0
    conn = GoogleSheetsConnector({"spreadsheet_ids": ["x"]}, transport=_NoNetwork())
    for sql in ("DELETE FROM sales", "COPY sales TO 'out.csv'",
                "SELECT * FROM read_csv('/etc/hosts')", "ATTACH 'x.db'"):
        with pytest.raises((PermissionError, ValueError)):  # ReadOnlyViolationError / ReadOnlyQueryError
            await conn.execute(sql)
        with pytest.raises((PermissionError, ValueError)):
            await conn.count_query(sql)
    assert _NoNetwork.calls == 0
