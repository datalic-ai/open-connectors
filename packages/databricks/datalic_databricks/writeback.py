"""Databricks write-back for datalic-dataprep.

Uses the sync databricks-connector-python driver's cursor.executemany
wrapped in a thread-pool executor (matching the rest of the connector).

For very large uploads, users should use Databricks's PUT + COPY INTO
pattern via staging files — out of scope for this in-pipeline path.

Modes:
  new      — CREATE TABLE + executemany
  replace  — ALTER TABLE RENAME existing -> <bak>, CREATE + executemany
  in_place — CREATE TABLE <bak> AS snapshot, TRUNCATE + executemany
"""

from __future__ import annotations

import asyncio
import time
from concurrent.futures import ThreadPoolExecutor
from datetime import datetime, timezone

from datalic_db_core.writeback import (
    BackupRef,
    WriteNotSupportedError,
    WriteResult,
    WriteTargetSpec,
)


_wb_executor = ThreadPoolExecutor(max_workers=4)


def _run_sync(fn, *args, **kwargs):
    loop = asyncio.get_event_loop()
    return loop.run_in_executor(_wb_executor, lambda: fn(*args, **kwargs))


def _q(ident: str) -> str:
    """Databricks SQL (Spark) uses backticks for identifier quoting."""
    return "`" + ident.replace("`", "``") + "`"


def _qualified(target: WriteTargetSpec) -> str:
    if target.schema and target.table:
        return f"{_q(target.schema)}.{_q(target.table)}"
    return _q(target.table or "")


def _duckdb_to_databricks_type(t: str) -> str:
    t = t.lower()
    return {
        "string": "STRING",
        "integer": "BIGINT",
        "float": "DOUBLE",
        "boolean": "BOOLEAN",
        "date": "DATE",
        "timestamp": "TIMESTAMP",
        "time": "STRING",
        "json": "STRING",
        "binary": "BINARY",
    }.get(t, "STRING")


def _ts_suffix() -> str:
    return datetime.now(timezone.utc).strftime("%Y%m%d_%H%M%S")


def _run_id() -> str:
    import secrets
    return f"run_{_ts_suffix()}_{secrets.token_hex(3)}"


class DatabricksWriteMixin:
    """Mixed into DatabricksConnector. Expects `self._conn` (sync connection)."""

    database_type = "databricks"
    BATCH_SIZE = 1000

    def supports_write(self) -> set[str]:
        return {"new", "replace", "in_place"}

    def _exists_sync(self, schema: str | None, table: str) -> bool:
        cur = self._conn.cursor()  # type: ignore[attr-defined]
        try:
            # Databricks Unity Catalog exposes information_schema
            cur.execute(
                "SELECT 1 FROM information_schema.tables "
                "WHERE table_schema = ? AND table_name = ?",
                (schema or "default", table or ""),
            )
            return cur.fetchone() is not None
        finally:
            cur.close()

    def _exec_sync(self, sql: str):
        cur = self._conn.cursor()  # type: ignore[attr-defined]
        try:
            cur.execute(sql)
        finally:
            cur.close()

    def _bulk_insert_sync(self, table_sql, col_names, records):
        if not records:
            return
        placeholders = ", ".join(["?"] * len(col_names))
        cols_sql = ", ".join(_q(c) for c in col_names)
        sql = f"INSERT INTO {table_sql} ({cols_sql}) VALUES ({placeholders})"
        cur = self._conn.cursor()  # type: ignore[attr-defined]
        try:
            for start in range(0, len(records), self.BATCH_SIZE):
                cur.executemany(sql, records[start:start + self.BATCH_SIZE])
        finally:
            cur.close()

    async def write_new(self, target, rows, **_):
        run_id = _run_id()
        t0 = time.perf_counter()
        table_sql = _qualified(target)
        col_names = [c for c, _t in target.columns] if target.columns else []
        if not col_names:
            raise ValueError("write_new requires target.columns")
        records = [tuple(row[c] for c in col_names) for row in rows]

        def work():
            if self._exists_sync(target.schema, target.table or ""):
                raise ValueError(
                    f"Target already exists: {table_sql}. Use mode='replace' to overwrite."
                )
            col_defs = ", ".join(
                f"{_q(c)} {_duckdb_to_databricks_type(t)}" for c, t in target.columns
            )
            self._exec_sync(f"CREATE TABLE {table_sql} ({col_defs})")
            self._bulk_insert_sync(table_sql, col_names, records)

        await _run_sync(work)

        return WriteResult(
            run_id=run_id, mode="new", rows_written=len(records),
            duration_ms=int((time.perf_counter() - t0) * 1000),
            destination=table_sql,
        )

    async def write_replace(self, target, rows, *, backup=True, **_):
        run_id = _run_id()
        t0 = time.perf_counter()
        table_sql = _qualified(target)
        col_names = [c for c, _t in target.columns] if target.columns else []
        if not col_names:
            raise ValueError("write_replace requires target.columns")
        records = [tuple(row[c] for c in col_names) for row in rows]
        bak_ref_holder = {"ref": None}

        def work():
            exists = self._exists_sync(target.schema, target.table or "")
            if exists and backup:
                bak_name = f"{target.table}_bak_{_ts_suffix()}"
                self._exec_sync(
                    f"ALTER TABLE {table_sql} RENAME TO {_q(bak_name)}"
                )
                bak_ref_holder["ref"] = BackupRef(
                    backend="databricks",
                    identifier=f"{_q(target.schema or 'default')}.{_q(bak_name)}",
                    original=table_sql,
                    created_at=datetime.now(timezone.utc),
                    extra={"run_id": run_id},
                )
            elif exists:
                self._exec_sync(f"DROP TABLE {table_sql}")
            col_defs = ", ".join(
                f"{_q(c)} {_duckdb_to_databricks_type(t)}" for c, t in target.columns
            )
            self._exec_sync(f"CREATE TABLE {table_sql} ({col_defs})")
            self._bulk_insert_sync(table_sql, col_names, records)

        await _run_sync(work)

        return WriteResult(
            run_id=run_id, mode="replace", rows_written=len(records),
            duration_ms=int((time.perf_counter() - t0) * 1000),
            destination=table_sql, backup=bak_ref_holder["ref"],
        )

    async def write_in_place(self, target, rows, **_):
        run_id = _run_id()
        t0 = time.perf_counter()
        table_sql = _qualified(target)
        col_names = [c for c, _t in target.columns] if target.columns else []
        if not col_names:
            raise ValueError("write_in_place requires target.columns")
        records = [tuple(row[c] for c in col_names) for row in rows]
        bak_ref_holder = {"ref": None}

        def work():
            if not self._exists_sync(target.schema, target.table or ""):
                raise ValueError(
                    f"In-place mode requires existing target: {table_sql}"
                )
            bak_name = f"{target.table}_bak_{_ts_suffix()}"
            bak_qualified = (
                f"{_q(target.schema)}.{_q(bak_name)}"
                if target.schema else _q(bak_name)
            )
            self._exec_sync(
                f"CREATE TABLE {bak_qualified} AS SELECT * FROM {table_sql}"
            )
            bak_ref_holder["ref"] = BackupRef(
                backend="databricks", identifier=bak_qualified,
                original=table_sql, created_at=datetime.now(timezone.utc),
                extra={"run_id": run_id, "mode": "snapshot"},
            )
            self._exec_sync(f"TRUNCATE TABLE {table_sql}")
            self._bulk_insert_sync(table_sql, col_names, records)

        await _run_sync(work)

        return WriteResult(
            run_id=run_id, mode="in_place", rows_written=len(records),
            duration_ms=int((time.perf_counter() - t0) * 1000),
            destination=table_sql, backup=bak_ref_holder["ref"],
        )


__all__ = ["BackupRef", "DatabricksWriteMixin", "WriteNotSupportedError",
           "WriteResult", "WriteTargetSpec"]
