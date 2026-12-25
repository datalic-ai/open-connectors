"""GoogleSheetsConnector — read-only SQL over a snapshot of Google Sheets.

Config::

    {
        # credentials (read-only scopes are requested):
        "service_account_info": {...},    # or "service_account_file": "/path/key.json"
        # or OAuth: "access_token" / "token" (+ "refresh_token", "client_id", "client_secret")
        "spreadsheet_ids": ["1AbC..."],   # and/or
        "discover": false,                # list every spreadsheet the credentials see
        "header_row": "auto",             # "auto" | "none" | 1-based row number
        "max_spreadsheets": 50,
        "max_cells": 2000000,             # per sheet; larger sheets are skipped
    }

Connect fetches every sheet once (a snapshot), types it, and loads it into
an in-memory DuckDB with no file access at all. ``refresh()`` re-fetches.
"""

from __future__ import annotations

import asyncio
import logging
from datetime import UTC, datetime
from typing import Any

from datalic_duckdb.scoped import (
    Dataset,
    EngineSettings,
    ScopedFileConnector,
    sanitize_name,
    unique_names,
)

from datalic_googlesheets.authoring import AUTHORING_GUIDANCE
from datalic_googlesheets.client import GoogleAuthTransport, SheetsApi, Transport
from datalic_db_core.read_guard import ReadOnlyQueryError
from datalic_duckdb.scoped.connector import _canonical_read_only_error

from datalic_googlesheets.read_guard import FAMILIES, NO_FILES, enforce_sheets_read_only
from datalic_googlesheets.snapshot import to_arrow, type_sheet

logger = logging.getLogger(__name__)


class GoogleSheetsConnector(ScopedFileConnector):
    """Read-only DuckDB SQL over typed snapshots of Google Sheets."""

    database_type = "googlesheets"
    families = FAMILIES
    authoring_guidance = AUTHORING_GUIDANCE

    def __init__(self, config: dict[str, Any], *, transport: Transport | None = None) -> None:
        super().__init__(config)
        if not self.config.get("spreadsheet_ids") and not self.config.get("discover"):
            raise ValueError("googlesheets connection needs 'spreadsheet_ids' or 'discover': true")
        self._transport = transport
        self._api: SheetsApi | None = None
        self._snapshots: dict[tuple[str, str], Any] = {}
        self._fetched_at: str | None = None

    def _sheets(self) -> SheetsApi:
        if self._api is None:
            self._api = SheetsApi(self._transport or GoogleAuthTransport(self.config))
        return self._api

    def _spreadsheet_ids(self) -> list[str]:
        raw = self.config.get("spreadsheet_ids") or []
        if isinstance(raw, str):
            # One id (or several, comma / newline separated) given as text:
            # iterating the string would turn it into one "id" per character.
            raw = [p for p in raw.replace(",", "\n").split("\n")]
        ids = [str(i).strip() for i in raw if str(i).strip()]
        if self.config.get("discover"):
            limit = int(self.config.get("max_spreadsheets", 50))
            for f in self._sheets().list_spreadsheets(limit=limit):
                if f.get("id") and f["id"] not in ids:
                    ids.append(f["id"])
        return ids[: int(self.config.get("max_spreadsheets", 50))]

    def _discover(self) -> list[Dataset]:
        api = self._sheets()
        ids = self._spreadsheet_ids()
        max_cells = int(self.config.get("max_cells", 2_000_000))
        header_row = self.config.get("header_row", "auto")
        raw: list[tuple[str, Dataset, Any]] = []
        for sid in ids:
            meta = api.get_spreadsheet(sid)
            title = (meta.get("properties") or {}).get("title") or sid
            grid_sheets = []
            for sheet in meta.get("sheets", []):
                props = sheet.get("properties") or {}
                if props.get("sheetType", "GRID") != "GRID":
                    continue
                grid = props.get("gridProperties") or {}
                cells = int(grid.get("rowCount", 0)) * int(grid.get("columnCount", 0))
                if cells > max_cells:
                    logger.warning("[GoogleSheetsConnector] skipping %s/%s: %d cells > %d",
                                   title, props.get("title"), cells, max_cells)
                    continue
                grid_sheets.append(props)
            values = api.get_values(sid, [p["title"] for p in grid_sheets])
            for props in grid_sheets:
                typed = type_sheet(values.get(props["title"], []), header_row)
                label = props["title"] if len(ids) == 1 else f"{title}__{props['title']}"
                ds = Dataset(
                    name="", source_sql=None, kind="sheet", format="sheet",
                    location=f"https://docs.google.com/spreadsheets/d/{sid}/edit#gid="
                             f"{props.get('sheetId', 0)}",
                    count_is_cheap=True,
                    meta={
                        "spreadsheet_id": sid, "spreadsheet_title": title,
                        "sheet_title": props["title"], "sheet_id": props.get("sheetId"),
                        "header_row": typed.header_row, "row_count": len(typed.rows),
                        "column_types": dict(zip(typed.columns, typed.types)),
                    },
                )
                raw.append((sanitize_name(label), ds, typed))
        self._snapshots = {}
        datasets = []
        for name, (_, ds, typed) in zip(unique_names([r[0] for r in raw]), raw):
            ds.name = name
            self._snapshots[(ds.schema, name)] = to_arrow(typed)
            datasets.append(ds)
        self._fetched_at = datetime.now(UTC).isoformat()
        for ds in datasets:
            ds.meta["fetched_at"] = self._fetched_at
        return datasets

    def _engine_settings(self, datasets: list[Dataset]) -> EngineSettings:
        snapshots, self._snapshots = self._snapshots, {}
        return EngineSettings(
            scope=NO_FILES,
            snapshot_tables=snapshots,
            memory_limit=self.config.get("memory_limit"),
            threads=self.config.get("threads"),
        )

    def _database_label(self) -> str:
        return str(self.config.get("name") or "Google Sheets")

    # -- guard before fetch -------------------------------------------------

    def enforce_read_only(self, query: str) -> None:
        """Refuse ``query`` unless it is one read touching no files (raises).

        The Sheets policy is fixed (no files, no families), so unlike the
        file-backed base it needs no connect: a refused statement is refused
        before the spreadsheets are fetched. Without this a write was only
        refused after a full Sheets API snapshot — and when that fetch failed
        the caller saw a network error instead of the read-only refusal.
        """
        try:
            enforce_sheets_read_only(query)
        except ReadOnlyQueryError as e:
            raise _canonical_read_only_error(e) from e

    async def execute(self, query: str | dict, *args: Any, **kwargs: Any) -> Any:
        """Guard first (no network), then the base snapshot read."""
        if isinstance(query, str):
            self.enforce_read_only(query)
        return await super().execute(query, *args, **kwargs)

    async def count_query(self, query: str | dict | list) -> int:
        """Guard first (no network), then the base exact count."""
        if isinstance(query, str):
            self.enforce_read_only(query)
        return await super().count_query(query)

    # -- native introspection ---------------------------------------------

    async def list_spreadsheets(self) -> list[dict[str, Any]]:
        """Spreadsheets in the snapshot: id, title, sheet count, fetch time."""
        await self.connect()
        out: dict[str, dict[str, Any]] = {}
        for d in self._datasets.values():
            sid = d.meta["spreadsheet_id"]
            entry = out.setdefault(sid, {"spreadsheet_id": sid,
                                         "title": d.meta["spreadsheet_title"],
                                         "sheets": 0, "fetched_at": d.meta["fetched_at"]})
            entry["sheets"] += 1
        return list(out.values())

    async def list_sheets(self, spreadsheet_id: str | None = None) -> list[dict[str, Any]]:
        """Sheets in the snapshot: table name, header row, rows, column types."""
        await self.connect()
        return [
            {"table": d.name, "spreadsheet_id": d.meta["spreadsheet_id"],
             "sheet_title": d.meta["sheet_title"], "header_row": d.meta["header_row"],
             "row_count": d.meta["row_count"], "column_types": d.meta["column_types"]}
            for d in self._datasets.values()
            if spreadsheet_id is None or d.meta["spreadsheet_id"] == spreadsheet_id
        ]

    async def discover_spreadsheets(self) -> list[dict[str, Any]]:
        """Every spreadsheet the credentials can see (Drive metadata, read-only scope)."""
        return await asyncio.to_thread(self._sheets().list_spreadsheets)


__all__ = ["GoogleSheetsConnector"]
