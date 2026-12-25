"""DuckDB write-back for datalic-dataprep.

Implements the `WriteBackMixin` contract for the three supported modes:

    new      — CREATE TABLE + bulk INSERT
    replace  — optional RENAME → backup, then fresh CREATE + INSERT
    in_place — CREATE backup (CTAS), DELETE + INSERT on the live table

DuckDB doesn't expose executemany in the same async flavor as aiosqlite,
so we fall through to `cursor.executemany` wrapped in `asyncio.to_thread`
which is thread-safe for a single DuckDB connection.
"""

from __future__ import annotations

import asyncio
import secrets
import time
from datetime import datetime, timezone
from typing import Any, Iterable

from datalic_db_core.writeback import (
    BackupRef,
    WriteNotSupportedError,
    WriteResult,
    WriteTargetSpec,
)


def _q(ident: str) -> str:
    return '"' + ident.replace('"', '""') + '"'


def _qt(table: str, schema: str | None) -> str:
    return f"{_q(schema)}.{_q(table)}" if schema else _q(table)


def _dataprep_to_duckdb_type(t: str) -> str:
    """Map `datalic-dataprep` logical types to DuckDB type names."""
    t = (t or "").lower()
    return {
        "string": "VARCHAR",
        "integer": "BIGINT",
        "float": "DOUBLE",
        "double": "DOUBLE",
        "boolean": "BOOLEAN",
        "date": "DATE",
        "timestamp": "TIMESTAMP",
        "time": "TIME",
        "json": "JSON",
        "binary": "BLOB",
    }.get(t, "VARCHAR")


def _ts_suffix() -> str:
    return datetime.now(timezone.utc).strftime("%Y%m%d_%H%M%S")


def _run_id() -> str:
    return f"run_{_ts_suffix()}_{secrets.token_hex(3)}"


class DuckDBWriteMixin:
    """Mixed into `DuckDBConnector`. Expects `self._conn` (sync DuckDB handle)."""

    database_type = "duckdb"
    BATCH_SIZE = 5_000

    def supports_write(self) -> set[str]:
        return {"new", "replace", "in_place"}

    # ─── Helpers ────────────────────────────────────────────────────────

    async def _table_exists(self, name: str, schema: str | None) -> bool:
        def _run():
            cur = self._conn.execute(
                "SELECT 1 FROM information_schema.tables "
                "WHERE table_schema = COALESCE(?, table_schema) AND table_name = ?",
                [schema, name],
            )
            return cur.fetchone() is not None
        return await asyncio.to_thread(_run)

    async def _bulk_insert(
        self,
        target_qt: str,
        col_names: list[str],
        records: list[tuple],
    ) -> None:
        if not records:
            return
        placeholders = ", ".join(["?"] * len(col_names))
        cols_sql = ", ".join(_q(c) for c in col_names)
        insert_sql = f"INSERT INTO {target_qt} ({cols_sql}) VALUES ({placeholders})"

        def _run():
            for start in range(0, len(records), self.BATCH_SIZE):
                batch = records[start : start + self.BATCH_SIZE]
                self._conn.executemany(insert_sql, batch)

        await asyncio.to_thread(_run)

    # ─── write_new ──────────────────────────────────────────────────────

    async def write_new(
        self,
        target: WriteTargetSpec,
        rows: Iterable[dict[str, Any]],
        **_: Any,
    ) -> WriteResult:
        run_id = _run_id()
        t0 = time.perf_counter()

        table = target.table or ""
        schema = target.schema
        table_qt = _qt(table, schema)
        col_names = [c for c, _ in target.columns] if target.columns else []
        if not col_names:
            raise ValueError("write_new requires target.columns")

        if await self._table_exists(table, schema):
            raise ValueError(
                f"Target already exists: {table_qt}. Use mode='replace' to overwrite."
            )

        col_defs = ", ".join(
            f"{_q(c)} {_dataprep_to_duckdb_type(t)}" for c, t in target.columns
        )
        await asyncio.to_thread(
            self._conn.execute, f"CREATE TABLE {table_qt} ({col_defs})"
        )

        records = [tuple(row.get(c) for c in col_names) for row in rows]
        await self._bulk_insert(table_qt, col_names, records)

        return WriteResult(
            run_id=run_id,
            mode="new",
            rows_written=len(records),
            duration_ms=int((time.perf_counter() - t0) * 1000),
            destination=table_qt,
        )

    # ─── write_replace ─────────────────────────────────────────────────

    async def write_replace(
        self,
        target: WriteTargetSpec,
        rows: Iterable[dict[str, Any]],
        *,
        backup: bool = True,
        **_: Any,
    ) -> WriteResult:
        run_id = _run_id()
        t0 = time.perf_counter()

        table = target.table or ""
        schema = target.schema
        table_qt = _qt(table, schema)
        col_names = [c for c, _ in target.columns] if target.columns else []
        if not col_names:
            raise ValueError("write_replace requires target.columns")

        bak_handle: BackupRef | None = None
        exists = await self._table_exists(table, schema)

        if exists and backup:
            bak_name = f"{table}_bak_{_ts_suffix()}"
            bak_qt = _qt(bak_name, schema)
            await asyncio.to_thread(
                self._conn.execute,
                f"ALTER TABLE {table_qt} RENAME TO {_q(bak_name)}",
            )
            bak_handle = BackupRef(
                backend="duckdb",
                identifier=bak_qt,
                original=table_qt,
                created_at=datetime.now(timezone.utc),
                extra={"run_id": run_id},
            )
        elif exists:
            await asyncio.to_thread(self._conn.execute, f"DROP TABLE {table_qt}")

        col_defs = ", ".join(
            f"{_q(c)} {_dataprep_to_duckdb_type(t)}" for c, t in target.columns
        )
        await asyncio.to_thread(
            self._conn.execute, f"CREATE TABLE {table_qt} ({col_defs})"
        )

        records = [tuple(row.get(c) for c in col_names) for row in rows]
        await self._bulk_insert(table_qt, col_names, records)

        return WriteResult(
            run_id=run_id,
            mode="replace",
            rows_written=len(records),
            duration_ms=int((time.perf_counter() - t0) * 1000),
            destination=table_qt,
            backup=bak_handle,
        )

    # ─── write_in_place ────────────────────────────────────────────────

    async def write_in_place(
        self,
        target: WriteTargetSpec,
        rows: Iterable[dict[str, Any]],
        *,
        backup: bool = True,
        **_: Any,
    ) -> WriteResult:
        run_id = _run_id()
        t0 = time.perf_counter()

        table = target.table or ""
        schema = target.schema
        table_qt = _qt(table, schema)
        col_names = [c for c, _ in target.columns] if target.columns else []
        if not col_names:
            raise ValueError("write_in_place requires target.columns")
        if not await self._table_exists(table, schema):
            raise ValueError(
                f"write_in_place requires an existing target; {table_qt} not found"
            )

        bak_handle: BackupRef | None = None
        if backup:
            bak_name = f"{table}_bak_{_ts_suffix()}"
            bak_qt = _qt(bak_name, schema)
            await asyncio.to_thread(
                self._conn.execute,
                f"CREATE TABLE {bak_qt} AS SELECT * FROM {table_qt}",
            )
            bak_handle = BackupRef(
                backend="duckdb",
                identifier=bak_qt,
                original=table_qt,
                created_at=datetime.now(timezone.utc),
                extra={"run_id": run_id},
            )

        await asyncio.to_thread(self._conn.execute, f"DELETE FROM {table_qt}")
        records = [tuple(row.get(c) for c in col_names) for row in rows]
        await self._bulk_insert(table_qt, col_names, records)

        return WriteResult(
            run_id=run_id,
            mode="in_place",
            rows_written=len(records),
            duration_ms=int((time.perf_counter() - t0) * 1000),
            destination=table_qt,
            backup=bak_handle,
        )


__all__ = [
    "BackupRef",
    "DuckDBWriteMixin",
    "WriteNotSupportedError",
    "WriteResult",
    "WriteTargetSpec",
]
