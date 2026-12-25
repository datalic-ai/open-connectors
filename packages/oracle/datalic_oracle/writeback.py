"""Oracle write-back for datalic-dataprep.

Uses oracledb's async pool with cursor.executemany for bulk INSERT
(the fastest portable Oracle bulk path; native SQL*Loader is file-based).

Modes:
  new      — CREATE TABLE + executemany
  replace  — RENAME existing TO <bak>, CREATE + executemany
  in_place — CREATE TABLE <bak> AS snapshot, TRUNCATE + executemany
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


def _duckdb_to_oracle_type(t: str) -> str:
    t = t.lower()
    return {
        "string": "VARCHAR2(4000)",
        "integer": "NUMBER(19)",
        "float": "BINARY_DOUBLE",
        "boolean": "NUMBER(1)",
        "date": "DATE",
        "timestamp": "TIMESTAMP",
        "time": "TIMESTAMP",
        "json": "CLOB",
        "binary": "BLOB",
    }.get(t, "VARCHAR2(4000)")


def _ts_suffix() -> str:
    return datetime.now(timezone.utc).strftime("%Y%m%d_%H%M%S")


def _run_id() -> str:
    import secrets
    return f"run_{_ts_suffix()}_{secrets.token_hex(3)}"


class OracleWriteMixin:
    """Mixed into OracleConnector. Expects `self._pool` (oracledb async pool)."""

    database_type = "oracle"
    BATCH_SIZE = 1000

    def supports_write(self) -> set[str]:
        return {"new", "replace", "in_place"}

    async def _exists(self, cur, schema: str | None, table: str) -> bool:
        await cur.execute(
            "SELECT 1 FROM all_tables "
            "WHERE (:owner IS NULL OR owner = :owner) AND table_name = :tbl",
            {"owner": (schema or "").upper() or None, "tbl": (table or "").upper()},
        )
        return (await cur.fetchone()) is not None

    async def _bulk_insert(self, cur, table_sql: str, col_names, records):
        if not records:
            return
        placeholders = ", ".join(f":{i+1}" for i in range(len(col_names)))
        cols_sql = ", ".join(_q(c) for c in col_names)
        sql = f"INSERT INTO {table_sql} ({cols_sql}) VALUES ({placeholders})"
        for start in range(0, len(records), self.BATCH_SIZE):
            await cur.executemany(sql, records[start:start + self.BATCH_SIZE])

    async def write_new(self, target, rows, **_):
        run_id = _run_id()
        t0 = time.perf_counter()
        table_sql = _qualified(target)
        col_names = [c for c, _t in target.columns] if target.columns else []
        if not col_names:
            raise ValueError("write_new requires target.columns")
        records = [tuple(row[c] for c in col_names) for row in rows]

        async with self._pool.acquire() as conn:  # type: ignore[attr-defined]
            with conn.cursor() as cur:
                if await self._exists(cur, target.schema, target.table or ""):
                    raise ValueError(
                        f"Target already exists: {table_sql}. Use mode='replace' to overwrite."
                    )
                col_defs = ", ".join(
                    f"{_q(c)} {_duckdb_to_oracle_type(t)}" for c, t in target.columns
                )
                await cur.execute(f"CREATE TABLE {table_sql} ({col_defs})")
                await self._bulk_insert(cur, table_sql, col_names, records)
            await conn.commit()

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
            with conn.cursor() as cur:
                exists = await self._exists(cur, target.schema, target.table or "")
                if exists and backup:
                    bak_name = f"{target.table}_bak_{_ts_suffix()}"
                    await cur.execute(f"RENAME {_q(target.table)} TO {_q(bak_name)}")
                    bak_handle = BackupRef(
                        backend="oracle", identifier=_q(bak_name),
                        original=table_sql,
                        created_at=datetime.now(timezone.utc),
                        extra={"run_id": run_id},
                    )
                elif exists:
                    await cur.execute(f"DROP TABLE {table_sql}")
                col_defs = ", ".join(
                    f"{_q(c)} {_duckdb_to_oracle_type(t)}" for c, t in target.columns
                )
                await cur.execute(f"CREATE TABLE {table_sql} ({col_defs})")
                await self._bulk_insert(cur, table_sql, col_names, records)
            await conn.commit()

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
            with conn.cursor() as cur:
                if not await self._exists(cur, target.schema, target.table or ""):
                    raise ValueError(
                        f"In-place mode requires existing target: {table_sql}"
                    )
                bak_name = f"{target.table}_bak_{_ts_suffix()}"
                bak_qualified = (
                    f"{_q(target.schema)}.{_q(bak_name)}"
                    if target.schema else _q(bak_name)
                )
                await cur.execute(
                    f"CREATE TABLE {bak_qualified} AS SELECT * FROM {table_sql}"
                )
                bak_handle = BackupRef(
                    backend="oracle", identifier=bak_qualified,
                    original=table_sql, created_at=datetime.now(timezone.utc),
                    extra={"run_id": run_id, "mode": "snapshot"},
                )
                await cur.execute(f"TRUNCATE TABLE {table_sql}")
                await self._bulk_insert(cur, table_sql, col_names, records)
            await conn.commit()

        return WriteResult(
            run_id=run_id, mode="in_place", rows_written=len(records),
            duration_ms=int((time.perf_counter() - t0) * 1000),
            destination=table_sql, backup=bak_handle,
        )


__all__ = ["BackupRef", "OracleWriteMixin", "WriteNotSupportedError",
           "WriteResult", "WriteTargetSpec"]
