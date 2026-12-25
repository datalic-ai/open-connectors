"""ClickHouse write-back for datalic-dataprep.

Uses clickhouse-driver's native client.execute("INSERT INTO t VALUES", rows)
which is ClickHouse's fastest path (binary protocol, no SQL escaping).

Modes:
  new      — CREATE TABLE (MergeTree by default) + insert
  replace  — RENAME TABLE existing -> <bak>, CREATE + insert
  in_place — CREATE TABLE <bak> AS snapshot, TRUNCATE + insert
"""

from __future__ import annotations

from datetime import datetime, timezone
import time

from datalic_db_core.writeback import (
    BackupRef,
    WriteNotSupportedError,
    WriteResult,
    WriteTargetSpec,
)


def _q(ident: str) -> str:
    """ClickHouse uses backtick identifier quoting."""
    return "`" + ident.replace("`", "``") + "`"


def _qualified(target: WriteTargetSpec) -> str:
    if target.schema and target.table:
        return f"{_q(target.schema)}.{_q(target.table)}"
    return _q(target.table or "")


def _duckdb_to_clickhouse_type(t: str) -> str:
    t = t.lower()
    return {
        "string": "String",
        "integer": "Int64",
        "float": "Float64",
        "boolean": "UInt8",
        "date": "Date",
        "timestamp": "DateTime64(3)",
        "time": "String",
        "json": "String",
        "binary": "String",
    }.get(t, "String")


def _ts_suffix() -> str:
    return datetime.now(timezone.utc).strftime("%Y%m%d_%H%M%S")


def _run_id() -> str:
    import secrets
    return f"run_{_ts_suffix()}_{secrets.token_hex(3)}"


class ClickHouseWriteMixin:
    """Mixed into ClickHouseConnector. Expects sync `self._client` and
    async `self._run(fn, *args)` executor helper."""

    database_type = "clickhouse"
    BATCH_SIZE = 10000  # ClickHouse loves big batches

    def supports_write(self) -> set[str]:
        return {"new", "replace", "in_place"}

    async def _exists(self, target: WriteTargetSpec) -> bool:
        rows = await self._run(  # type: ignore[attr-defined]
            self._client.execute,  # type: ignore[attr-defined]
            "SELECT count() FROM system.tables WHERE database = %(db)s AND name = %(t)s",
            {"db": target.schema or "default", "t": target.table or ""},
        )
        return bool(rows and rows[0][0])

    async def _bulk_insert(self, table_sql: str, col_names, records):
        if not records:
            return
        cols_sql = ", ".join(_q(c) for c in col_names)
        sql = f"INSERT INTO {table_sql} ({cols_sql}) VALUES"
        for start in range(0, len(records), self.BATCH_SIZE):
            batch = records[start:start + self.BATCH_SIZE]
            await self._run(self._client.execute, sql, batch)  # type: ignore[attr-defined]

    async def write_new(self, target, rows, **_):
        run_id = _run_id()
        t0 = time.perf_counter()
        table_sql = _qualified(target)
        col_names = [c for c, _t in target.columns] if target.columns else []
        if not col_names:
            raise ValueError("write_new requires target.columns")
        records = [tuple(row[c] for c in col_names) for row in rows]

        if await self._exists(target):
            raise ValueError(
                f"Target already exists: {table_sql}. Use mode='replace' to overwrite."
            )
        col_defs = ", ".join(
            f"{_q(c)} {_duckdb_to_clickhouse_type(t)}" for c, t in target.columns
        )
        engine = (target.options or {}).get("engine", "MergeTree() ORDER BY tuple()")
        await self._run(  # type: ignore[attr-defined]
            self._client.execute,  # type: ignore[attr-defined]
            f"CREATE TABLE {table_sql} ({col_defs}) ENGINE = {engine}",
        )
        await self._bulk_insert(table_sql, col_names, records)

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
        bak_handle = None

        exists = await self._exists(target)
        if exists and backup:
            bak_name = f"{target.table}_bak_{_ts_suffix()}"
            bak_qualified = (
                f"{_q(target.schema)}.{_q(bak_name)}"
                if target.schema else _q(bak_name)
            )
            await self._run(  # type: ignore[attr-defined]
                self._client.execute,  # type: ignore[attr-defined]
                f"RENAME TABLE {table_sql} TO {bak_qualified}",
            )
            bak_handle = BackupRef(
                backend="clickhouse", identifier=bak_qualified,
                original=table_sql,
                created_at=datetime.now(timezone.utc),
                extra={"run_id": run_id},
            )
        elif exists:
            await self._run(  # type: ignore[attr-defined]
                self._client.execute, f"DROP TABLE {table_sql}"  # type: ignore[attr-defined]
            )
        col_defs = ", ".join(
            f"{_q(c)} {_duckdb_to_clickhouse_type(t)}" for c, t in target.columns
        )
        engine = (target.options or {}).get("engine", "MergeTree() ORDER BY tuple()")
        await self._run(  # type: ignore[attr-defined]
            self._client.execute,  # type: ignore[attr-defined]
            f"CREATE TABLE {table_sql} ({col_defs}) ENGINE = {engine}",
        )
        await self._bulk_insert(table_sql, col_names, records)

        return WriteResult(
            run_id=run_id, mode="replace", rows_written=len(records),
            duration_ms=int((time.perf_counter() - t0) * 1000),
            destination=table_sql, backup=bak_handle,
        )

    async def write_in_place(self, target, rows, **_):
        run_id = _run_id()
        t0 = time.perf_counter()
        table_sql = _qualified(target)
        col_names = [c for c, _t in target.columns] if target.columns else []
        if not col_names:
            raise ValueError("write_in_place requires target.columns")
        records = [tuple(row[c] for c in col_names) for row in rows]

        if not await self._exists(target):
            raise ValueError(
                f"In-place mode requires existing target: {table_sql}"
            )
        bak_name = f"{target.table}_bak_{_ts_suffix()}"
        bak_qualified = (
            f"{_q(target.schema)}.{_q(bak_name)}"
            if target.schema else _q(bak_name)
        )
        # ClickHouse CREATE TABLE AS for snapshot
        await self._run(  # type: ignore[attr-defined]
            self._client.execute,  # type: ignore[attr-defined]
            f"CREATE TABLE {bak_qualified} AS {table_sql}",
        )
        await self._run(  # type: ignore[attr-defined]
            self._client.execute,  # type: ignore[attr-defined]
            f"INSERT INTO {bak_qualified} SELECT * FROM {table_sql}",
        )
        bak_handle = BackupRef(
            backend="clickhouse", identifier=bak_qualified,
            original=table_sql, created_at=datetime.now(timezone.utc),
            extra={"run_id": run_id, "mode": "snapshot"},
        )
        await self._run(  # type: ignore[attr-defined]
            self._client.execute, f"TRUNCATE TABLE {table_sql}"  # type: ignore[attr-defined]
        )
        await self._bulk_insert(table_sql, col_names, records)

        return WriteResult(
            run_id=run_id, mode="in_place", rows_written=len(records),
            duration_ms=int((time.perf_counter() - t0) * 1000),
            destination=table_sql, backup=bak_handle,
        )


__all__ = ["BackupRef", "ClickHouseWriteMixin", "WriteNotSupportedError",
           "WriteResult", "WriteTargetSpec"]
