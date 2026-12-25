"""Redshift write-back for datalic-dataprep.

Uses asyncpg (Redshift speaks the Postgres wire protocol). Redshift's
native COPY is S3-based; for in-pipeline writes we use batched INSERTs
via asyncpg.Connection.executemany.

Modes:
  new      — CREATE TABLE + executemany INSERT
  replace  — ALTER TABLE RENAME existing -> <bak>, CREATE + INSERT
  in_place — CREATE TABLE <bak> AS snapshot, TRUNCATE + INSERT
"""

from __future__ import annotations

import time
from datetime import datetime, timezone

from datalic_db_core.writeback import (
    BackupRef,
    WriteNotSupportedError,
    WriteResult,
    WriteTargetSpec,
)


def _q(ident: str) -> str:
    return '"' + ident.replace('"', '""') + '"'


def _qualified(target: WriteTargetSpec) -> str:
    if target.schema and target.table:
        return f"{_q(target.schema)}.{_q(target.table)}"
    return _q(target.table or "")


def _duckdb_to_redshift_type(t: str) -> str:
    t = t.lower()
    return {
        "string": "VARCHAR(MAX)",
        "integer": "BIGINT",
        "float": "DOUBLE PRECISION",
        "boolean": "BOOLEAN",
        "date": "DATE",
        "timestamp": "TIMESTAMP",
        "time": "TIME",
        "json": "SUPER",
        "binary": "VARBYTE",
    }.get(t, "VARCHAR(MAX)")


def _ts_suffix() -> str:
    return datetime.now(timezone.utc).strftime("%Y%m%d_%H%M%S")


def _run_id() -> str:
    import secrets
    return f"run_{_ts_suffix()}_{secrets.token_hex(3)}"


class RedshiftWriteMixin:
    """Mixed into RedshiftConnector. Expects `self._pool` (asyncpg.Pool)."""

    database_type = "redshift"
    BATCH_SIZE = 1000

    def supports_write(self) -> set[str]:
        return {"new", "replace", "in_place"}

    async def _exists(self, conn, target: WriteTargetSpec) -> bool:
        return bool(await conn.fetchval(
            "SELECT 1 FROM information_schema.tables "
            "WHERE table_schema = $1 AND table_name = $2",
            target.schema or "public", target.table,
        ))

    async def _bulk_insert(self, conn, table_sql: str, col_names, records):
        if not records:
            return
        placeholders = ", ".join(f"${i+1}" for i in range(len(col_names)))
        cols_sql = ", ".join(_q(c) for c in col_names)
        insert_sql = f"INSERT INTO {table_sql} ({cols_sql}) VALUES ({placeholders})"
        for start in range(0, len(records), self.BATCH_SIZE):
            await conn.executemany(insert_sql, records[start:start + self.BATCH_SIZE])

    async def write_new(self, target, rows, **_):
        run_id = _run_id()
        t0 = time.perf_counter()
        table_sql = _qualified(target)
        col_names = [c for c, _t in target.columns] if target.columns else []
        if not col_names:
            raise ValueError("write_new requires target.columns")
        records = [tuple(row[c] for c in col_names) for row in rows]

        async with self._pool.acquire() as conn:  # type: ignore[attr-defined]
            if await self._exists(conn, target):
                raise ValueError(
                    f"Target already exists: {table_sql}. Use mode='replace' to overwrite."
                )
            col_defs = ", ".join(
                f"{_q(c)} {_duckdb_to_redshift_type(t)}" for c, t in target.columns
            )
            await conn.execute(f"CREATE TABLE {table_sql} ({col_defs})")
            await self._bulk_insert(conn, table_sql, col_names, records)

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

        async with self._pool.acquire() as conn:  # type: ignore[attr-defined]
            async with conn.transaction():
                exists = await self._exists(conn, target)
                if exists and backup:
                    bak_name = f"{target.table}_bak_{_ts_suffix()}"
                    await conn.execute(
                        f"ALTER TABLE {table_sql} RENAME TO {_q(bak_name)}"
                    )
                    bak_handle = BackupRef(
                        backend="redshift",
                        identifier=f"{_q(target.schema or 'public')}.{_q(bak_name)}",
                        original=table_sql,
                        created_at=datetime.now(timezone.utc),
                        extra={"run_id": run_id},
                    )
                elif exists:
                    await conn.execute(f"DROP TABLE {table_sql}")
                col_defs = ", ".join(
                    f"{_q(c)} {_duckdb_to_redshift_type(t)}" for c, t in target.columns
                )
                await conn.execute(f"CREATE TABLE {table_sql} ({col_defs})")
                await self._bulk_insert(conn, table_sql, col_names, records)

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

        async with self._pool.acquire() as conn:  # type: ignore[attr-defined]
            async with conn.transaction():
                if not await self._exists(conn, target):
                    raise ValueError(
                        f"In-place mode requires existing target: {table_sql}"
                    )
                bak_name = f"{target.table}_bak_{_ts_suffix()}"
                bak_qualified = (
                    f"{_q(target.schema)}.{_q(bak_name)}"
                    if target.schema else _q(bak_name)
                )
                await conn.execute(
                    f"CREATE TABLE {bak_qualified} AS SELECT * FROM {table_sql}"
                )
                bak_handle = BackupRef(
                    backend="redshift", identifier=bak_qualified,
                    original=table_sql, created_at=datetime.now(timezone.utc),
                    extra={"run_id": run_id, "mode": "snapshot"},
                )
                await conn.execute(f"TRUNCATE TABLE {table_sql}")
                await self._bulk_insert(conn, table_sql, col_names, records)

        return WriteResult(
            run_id=run_id, mode="in_place", rows_written=len(records),
            duration_ms=int((time.perf_counter() - t0) * 1000),
            destination=table_sql, backup=bak_handle,
        )


__all__ = ["BackupRef", "RedshiftWriteMixin", "WriteNotSupportedError",
           "WriteResult", "WriteTargetSpec"]
