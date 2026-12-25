"""SQLite write-back for datalic-dataprep.

Implements WriteBackMixin contract using aiosqlite's executemany for bulk
INSERT (SQLite's fastest portable bulk path within a single transaction).

Modes:
  new      — CREATE TABLE + executemany INSERT
  replace  — ALTER TABLE RENAME existing -> <bak>, CREATE + INSERT
  in_place — CREATE TABLE <bak> AS SELECT snapshot, then DELETE + INSERT
             (SQLite has no TRUNCATE; DELETE FROM is the equivalent)
"""

from __future__ import annotations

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
    """SQLite identifier quoting uses double quotes."""
    return '"' + ident.replace('"', '""') + '"'


def _duckdb_to_sqlite_type(t: str) -> str:
    """Map dataprep logical type to SQLite type affinity."""
    t = t.lower()
    return {
        "string": "TEXT",
        "integer": "INTEGER",
        "float": "REAL",
        "boolean": "INTEGER",
        "date": "TEXT",
        "timestamp": "TEXT",
        "time": "TEXT",
        "json": "TEXT",
        "binary": "BLOB",
    }.get(t, "TEXT")


def _ts_suffix() -> str:
    return datetime.now(timezone.utc).strftime("%Y%m%d_%H%M%S")


def _run_id() -> str:
    import secrets

    return f"run_{_ts_suffix()}_{secrets.token_hex(3)}"


class SqliteWriteMixin:
    """Mixed into SQLiteConnector. Expects `self._conn` aiosqlite connection."""

    database_type = "sqlite"
    BATCH_SIZE = 1000

    def supports_write(self) -> set[str]:
        return {"new", "replace", "in_place"}

    async def _table_exists(self, name: str) -> bool:
        async with self._conn.execute(  # type: ignore[attr-defined]
            "SELECT 1 FROM sqlite_master WHERE type='table' AND name=?", (name,)
        ) as cur:
            return bool(await cur.fetchone())

    async def write_new(
        self,
        target: WriteTargetSpec,
        rows: Iterable[dict[str, Any]],
        **kwargs: Any,
    ) -> WriteResult:
        run_id = _run_id()
        t0 = time.perf_counter()
        table_q = _q(target.table or "")
        col_names = [c for c, _ in target.columns] if target.columns else []
        if not col_names:
            raise ValueError("write_new requires target.columns")

        records = [tuple(row[c] for c in col_names) for row in rows]

        if await self._table_exists(target.table or ""):
            raise ValueError(
                f"Target already exists: {table_q}. Use mode='replace' to overwrite."
            )

        col_defs = ", ".join(
            f"{_q(c)} {_duckdb_to_sqlite_type(t)}" for c, t in target.columns
        )
        await self._conn.execute(f"CREATE TABLE {table_q} ({col_defs})")  # type: ignore[attr-defined]

        if records:
            placeholders = ", ".join(["?"] * len(col_names))
            cols_sql = ", ".join(_q(c) for c in col_names)
            insert_sql = f"INSERT INTO {table_q} ({cols_sql}) VALUES ({placeholders})"
            for start in range(0, len(records), self.BATCH_SIZE):
                batch = records[start : start + self.BATCH_SIZE]
                await self._conn.executemany(insert_sql, batch)  # type: ignore[attr-defined]
        await self._conn.commit()  # type: ignore[attr-defined]

        return WriteResult(
            run_id=run_id,
            mode="new",
            rows_written=len(records),
            duration_ms=int((time.perf_counter() - t0) * 1000),
            destination=table_q,
        )

    async def write_replace(
        self,
        target: WriteTargetSpec,
        rows: Iterable[dict[str, Any]],
        *,
        backup: bool = True,
        **kwargs: Any,
    ) -> WriteResult:
        run_id = _run_id()
        t0 = time.perf_counter()
        table_q = _q(target.table or "")
        col_names = [c for c, _ in target.columns] if target.columns else []
        if not col_names:
            raise ValueError("write_replace requires target.columns")

        records = [tuple(row[c] for c in col_names) for row in rows]
        bak_handle: BackupRef | None = None

        exists = await self._table_exists(target.table or "")

        if exists and backup:
            bak_name = f"{target.table}_bak_{_ts_suffix()}"
            bak_q = _q(bak_name)
            await self._conn.execute(  # type: ignore[attr-defined]
                f"ALTER TABLE {table_q} RENAME TO {bak_q}"
            )
            bak_handle = BackupRef(
                backend="sqlite",
                identifier=bak_q,
                original=table_q,
                created_at=datetime.now(timezone.utc),
                extra={"run_id": run_id},
            )
        elif exists:
            await self._conn.execute(f"DROP TABLE {table_q}")  # type: ignore[attr-defined]

        col_defs = ", ".join(
            f"{_q(c)} {_duckdb_to_sqlite_type(t)}" for c, t in target.columns
        )
        await self._conn.execute(f"CREATE TABLE {table_q} ({col_defs})")  # type: ignore[attr-defined]

        if records:
            placeholders = ", ".join(["?"] * len(col_names))
            cols_sql = ", ".join(_q(c) for c in col_names)
            insert_sql = f"INSERT INTO {table_q} ({cols_sql}) VALUES ({placeholders})"
            for start in range(0, len(records), self.BATCH_SIZE):
                batch = records[start : start + self.BATCH_SIZE]
                await self._conn.executemany(insert_sql, batch)  # type: ignore[attr-defined]
        await self._conn.commit()  # type: ignore[attr-defined]

        return WriteResult(
            run_id=run_id,
            mode="replace",
            rows_written=len(records),
            duration_ms=int((time.perf_counter() - t0) * 1000),
            destination=table_q,
            backup=bak_handle,
        )

    async def write_in_place(
        self,
        target: WriteTargetSpec,
        rows: Iterable[dict[str, Any]],
        **kwargs: Any,
    ) -> WriteResult:
        run_id = _run_id()
        t0 = time.perf_counter()
        table_q = _q(target.table or "")
        col_names = [c for c, _ in target.columns] if target.columns else []
        if not col_names:
            raise ValueError("write_in_place requires target.columns")

        records = [tuple(row[c] for c in col_names) for row in rows]

        if not await self._table_exists(target.table or ""):
            raise ValueError(
                f"In-place mode requires existing target: {table_q}"
            )

        # Snapshot
        bak_name = f"{target.table}_bak_{_ts_suffix()}"
        bak_q = _q(bak_name)
        await self._conn.execute(  # type: ignore[attr-defined]
            f"CREATE TABLE {bak_q} AS SELECT * FROM {table_q}"
        )
        bak_handle = BackupRef(
            backend="sqlite",
            identifier=bak_q,
            original=table_q,
            created_at=datetime.now(timezone.utc),
            extra={"run_id": run_id, "mode": "snapshot"},
        )

        # SQLite has no TRUNCATE — DELETE FROM is equivalent
        await self._conn.execute(f"DELETE FROM {table_q}")  # type: ignore[attr-defined]

        if records:
            placeholders = ", ".join(["?"] * len(col_names))
            cols_sql = ", ".join(_q(c) for c in col_names)
            insert_sql = f"INSERT INTO {table_q} ({cols_sql}) VALUES ({placeholders})"
            for start in range(0, len(records), self.BATCH_SIZE):
                batch = records[start : start + self.BATCH_SIZE]
                await self._conn.executemany(insert_sql, batch)  # type: ignore[attr-defined]
        await self._conn.commit()  # type: ignore[attr-defined]

        return WriteResult(
            run_id=run_id,
            mode="in_place",
            rows_written=len(records),
            duration_ms=int((time.perf_counter() - t0) * 1000),
            destination=table_q,
            backup=bak_handle,
        )


__all__ = [
    "BackupRef",
    "SqliteWriteMixin",
    "WriteNotSupportedError",
    "WriteResult",
    "WriteTargetSpec",
]
