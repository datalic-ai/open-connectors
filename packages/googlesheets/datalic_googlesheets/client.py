"""Sheets / Drive API access with read-only scopes.

:class:`SheetsApi` is the only thing that talks to Google. It takes any
object with ``get_json(url, params) -> dict`` as its transport, so tests
use an in-memory fake and production uses :class:`GoogleAuthTransport`
(``google-auth`` + ``requests``).

Scopes requested are read-only: ``spreadsheets.readonly`` to read values,
``drive.metadata.readonly`` only to list spreadsheets when discovery is on.
"""

from __future__ import annotations

import logging
import urllib.parse
from typing import Any, Protocol

logger = logging.getLogger(__name__)

SHEETS_READONLY_SCOPE = "https://www.googleapis.com/auth/spreadsheets.readonly"
DRIVE_METADATA_READONLY_SCOPE = "https://www.googleapis.com/auth/drive.metadata.readonly"
SHEETS_API = "https://sheets.googleapis.com/v4/spreadsheets"
DRIVE_FILES_API = "https://www.googleapis.com/drive/v3/files"
SPREADSHEET_MIME = "application/vnd.google-apps.spreadsheet"


class Transport(Protocol):
    """Anything that can GET a Google API URL and return the decoded JSON."""

    def get_json(self, url: str, params: dict[str, Any] | None = None) -> dict[str, Any]:
        """GET ``url`` with query ``params``; return the JSON body (raises on HTTP error)."""
        ...


class GoogleAuthTransport:
    """Production transport: an ``AuthorizedSession`` with read-only scopes."""

    def __init__(self, config: dict[str, Any], *, timeout: float = 60.0) -> None:
        self._credentials = credentials_from_config(config)
        self._timeout = timeout
        self._session: Any = None

    def get_json(self, url: str, params: dict[str, Any] | None = None) -> dict[str, Any]:
        """GET with the authorized session; raise for non-2xx."""
        if self._session is None:
            from google.auth.transport.requests import AuthorizedSession

            self._session = AuthorizedSession(self._credentials)
        resp = self._session.get(url, params=params, timeout=self._timeout)
        resp.raise_for_status()
        return resp.json()


def credentials_from_config(config: dict[str, Any]) -> Any:
    """google-auth credentials, read-only scopes, from the connection config.

    Accepts ``service_account_info`` (dict) / ``service_account_file``, or an
    OAuth access token — ``access_token`` (the key every Google connector uses
    for "Sign in with Google") or ``token`` — optionally with ``refresh_token``
    + ``client_id`` + ``client_secret`` so it can refresh.
    """
    scopes = [SHEETS_READONLY_SCOPE]
    if config.get("discover"):
        scopes.append(DRIVE_METADATA_READONLY_SCOPE)
    if config.get("service_account_info"):
        from google.oauth2 import service_account

        return service_account.Credentials.from_service_account_info(
            dict(config["service_account_info"]), scopes=scopes,
        )
    if config.get("service_account_file"):
        from google.oauth2 import service_account

        return service_account.Credentials.from_service_account_file(
            str(config["service_account_file"]), scopes=scopes,
        )
    token = config.get("access_token") or config.get("token")
    if token or config.get("refresh_token"):
        from google.oauth2.credentials import Credentials

        return Credentials(
            token=str(token).strip() if token else None,
            refresh_token=config.get("refresh_token"),
            client_id=config.get("client_id"),
            client_secret=config.get("client_secret"),
            token_uri="https://oauth2.googleapis.com/token",
            scopes=scopes,
        )
    raise ValueError(
        "googlesheets connection needs 'service_account_info', 'service_account_file' "
        "or an OAuth 'access_token'"
    )


def quote_sheet_range(title: str) -> str:
    """A1 range naming a whole sheet: ``'Sheet Name'`` with quotes doubled."""
    return "'" + title.replace("'", "''") + "'"


class SheetsApi:
    """The three read calls this connector makes."""

    def __init__(self, transport: Transport) -> None:
        self._t = transport

    def list_spreadsheets(self, limit: int = 1000) -> list[dict[str, Any]]:
        """Spreadsheets visible to the credentials (Drive metadata, read-only)."""
        out: list[dict[str, Any]] = []
        token = None
        while len(out) < limit:
            params = {
                "q": f"mimeType='{SPREADSHEET_MIME}' and trashed=false",
                "fields": "nextPageToken, files(id, name, modifiedTime)",
                "pageSize": min(1000, limit - len(out)),
                "supportsAllDrives": "true", "includeItemsFromAllDrives": "true",
            }
            if token:
                params["pageToken"] = token
            body = self._t.get_json(DRIVE_FILES_API, params)
            out.extend(body.get("files", []))
            token = body.get("nextPageToken")
            if not token:
                break
        return out[:limit]

    def get_spreadsheet(self, spreadsheet_id: str) -> dict[str, Any]:
        """Title + sheet properties (no cell data)."""
        sid = urllib.parse.quote(spreadsheet_id, safe="")
        return self._t.get_json(
            f"{SHEETS_API}/{sid}",
            {"fields": "spreadsheetId,properties(title),"
                       "sheets(properties(sheetId,title,index,sheetType,gridProperties))"},
        )

    def get_values(self, spreadsheet_id: str, titles: list[str]) -> dict[str, list[list[Any]]]:
        """Cell values of whole sheets: unformatted numbers, formatted dates."""
        if not titles:
            return {}
        sid = urllib.parse.quote(spreadsheet_id, safe="")
        body = self._t.get_json(
            f"{SHEETS_API}/{sid}/values:batchGet",
            {
                "ranges": [quote_sheet_range(t) for t in titles],
                "valueRenderOption": "UNFORMATTED_VALUE",
                "dateTimeRenderOption": "FORMATTED_STRING",
                "majorDimension": "ROWS",
            },
        )
        out: dict[str, list[list[Any]]] = {}
        for title, vr in zip(titles, body.get("valueRanges", [])):
            out[title] = vr.get("values", []) or []
        return out


__all__ = [
    "DRIVE_METADATA_READONLY_SCOPE",
    "SHEETS_READONLY_SCOPE",
    "GoogleAuthTransport",
    "SheetsApi",
    "Transport",
    "credentials_from_config",
    "quote_sheet_range",
]
