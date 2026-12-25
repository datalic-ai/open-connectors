"""In-memory fake of the Sheets / Drive endpoints the connector calls."""

from __future__ import annotations

import urllib.parse
from typing import Any

from datalic_googlesheets.client import DRIVE_FILES_API, SHEETS_API


class FakeTransport:
    """Serves spreadsheets from a dict: ``{id: {"title": .., "sheets": {title: rows}}}``."""

    def __init__(self, books: dict[str, dict[str, Any]]) -> None:
        self.books = books
        self.calls: list[tuple[str, dict]] = []

    def get_json(self, url: str, params: dict[str, Any] | None = None) -> dict[str, Any]:
        self.calls.append((url, dict(params or {})))
        if url == DRIVE_FILES_API:
            return {"files": [{"id": i, "name": b["title"]} for i, b in self.books.items()]}
        assert url.startswith(SHEETS_API + "/"), url
        rest = url[len(SHEETS_API) + 1:]
        if rest.endswith("/values:batchGet"):
            sid = urllib.parse.unquote(rest[: -len("/values:batchGet")])
            book = self.books[sid]
            ranges = []
            for r in params["ranges"]:
                title = r[1:-1].replace("''", "'")
                ranges.append({"range": r, "values": book["sheets"][title]})
            return {"valueRanges": ranges}
        sid = urllib.parse.unquote(rest)
        if sid not in self.books:
            raise RuntimeError(f"404 spreadsheet {sid}")
        book = self.books[sid]
        return {
            "spreadsheetId": sid,
            "properties": {"title": book["title"]},
            "sheets": [
                {"properties": {"sheetId": i, "title": t, "sheetType": "GRID",
                                "gridProperties": {"rowCount": len(rows) or 1,
                                                   "columnCount": 26}}}
                for i, (t, rows) in enumerate(book["sheets"].items())
            ] + book.get("extra_sheets", []),
        }
