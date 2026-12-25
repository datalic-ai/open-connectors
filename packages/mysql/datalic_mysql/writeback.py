"""MySQL write-back for datalic-dataprep.

Implements WriteBackMixin contract using aiomysql bulk INSERT with
executemany (the fastest portable MySQL bulk path — MySQL has no COPY
equivalent, but executemany with a shared prepared statement is
near-optimal for mid-sized datasets).

Modes:
  new      — CREATE TABLE + executemany INSERT
  replace  — RENAME TABLE existing → <bak>, CREATE + INSERT
  in_place — BEGIN → TRUNCATE → INSERT → COMMIT
             (snapshots via CREATE TABLE ... SELECT first)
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
    """MySQL identifier quoting uses backticks."""
    return "`" + ident.replace("`", "``") + "`"


def _qualified(target: WriteTargetSpec) -> str:
    if target.schema and target.table:
        return f"{_q(target.schema)}.{_q(target.table)}"
    return _q(target.table or "")


def _duckdb_to_mysql_type(t: str) -> str:
    t = t.lower()
    return {
        "string": "TEXT",
        "integer": "BIGINT",
        "float": "DOUBLE",
        "boolean": "BOOLEAN",
        "date": "DATE",
        "timestamp": "DATETIME",
        "time": "TIME",
        "json": "JSON",
        "binary": "BLOB",
    }.get(t, "TEXT")


def _ts_suffix() -> str:
    return datetime.now(timezone.utc).strftime("%Y%m%d_%H%M%S")


def _run_id() -> str:
    import secrets

    return f"run_{_ts_suffix()}_{secrets.token_hex(3)}"


class MysqlWriteMixin:
    """Mixed into MySQLConnector. Expects `self._pool` to be an aiomysql pool."""

    database_type = "mysql"
    BATCH_SIZE = 1000

    def supports_write(self) -> set[str]:
        return {"new", "replace", "in_place"}

    async def write_new(
        self,
        target: WriteTargetSpec,
        rows: Iterable[dict[str, Any]],
        **kwargs: Any,
    ) -> WriteResult:
        run_id = _run_id()
        t0 = time.perf_counter()
        table_sql = _qualified(target)
        col_names = [c for c, _ in target.columns] if target.columns else []
        if not col_names:
            raise ValueError("write_new requires target.columns")

        records = [tuple(row[c] for c in col_names) for row in rows]

        async with self._pool.acquire() as conn:  # type: ignore[attr-defined]
            async with conn.cursor() as cur:
                await cur.execute(
                    "SELECT 1 FROM information_schema.tables "
                    "WHERE table_schema = %s AND table_name = %s",
                    (target.schema or "%database%", target.table),
                )
                if await cur.fetchone():
                    raise ValueError(
                        f"Target already exists: {table_sql}. "
                        "Use mode='replace' to overwrite."
                    )

                col_defs = ", ".join(
                    f"{_q(c)} {_duckdb_to_mysql_type(t)}"
                    for c, t in target.columns
                )
                await cur.execute(f"CREATE TABLE {table_sql} ({col_defs})")

                if records:
                    placeholders = ", ".join(["%s"] * len(col_names))
                    cols_sql = ", ".join(_q(c) for c in col_names)
                    insert_sql = (
                        f"INSERT INTO {table_sql} ({cols_sql}) "
                        f"VALUES ({placeholders})"
                    )
                    for start in range(0, len(records), self.BATCH_SIZE):
                        batch = records[start : start + self.BATCH_SIZE]
                        await cur.executemany(insert_sql, batch)
                await conn.commit()

        return WriteResult(
            run_id=run_id,
            mode="new",
            rows_written=len(records),
            duration_ms=int((time.perf_counter() - t0) * 1000),
            destination=table_sql,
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
        table_sql = _qualified(target)
        col_names = [c for c, _ in target.columns] if target.columns else []
        if not col_names:
            raise ValueError("write_replace requires target.columns")

        records = [tuple(row[c] for c in col_names) for row in rows]
        bak_handle: BackupRef | None = None

        async with self._pool.acquire() as conn:  # type: ignore[attr-defined]
            async with conn.cursor() as cur:
                await cur.execute(
                    "SELECT 1 FROM information_schema.tables "
                    "WHERE table_schema = %s AND table_name = %s",
                    (target.schema or "%database%", target.table),
                )
                exists = bool(await cur.fetchone())

                if exists and backup:
                    bak_name = f"{target.table}_bak_{_ts_suffix()}"
                    bak_qualified = (
                        f"{_q(target.schema)}.{_q(bak_name)}"
                        if target.schema
                        else _q(bak_name)
                    )
                    # MySQL uses RENAME TABLE syntax
                    await cur.execute(
                        f"RENAME TABLE {table_sql} TO {bak_qualified}"
                    )
                    bak_handle = BackupRef(
                        backend="mysql",
                        identifier=bak_qualified,
                        original=table_sql,
                        created_at=datetime.now(timezone.utc),
                        extra={"run_id": run_id},
                    )
                elif exists:
                    await cur.execute(f"DROP TABLE {table_sql}")

                col_defs = ", ".join(
                    f"{_q(c)} {_duckdb_to_mysql_type(t)}"
                    for c, t in target.columns
                )
                await cur.execute(f"CREATE TABLE {table_sql} ({col_defs})")

                if records:
                    placeholders = ", ".join(["%s"] * len(col_names))
                    cols_sql = ", ".join(_q(c) for c in col_names)
                    insert_sql = (
                        f"INSERT INTO {table_sql} ({cols_sql}) "
                        f"VALUES ({placeholders})"
                    )
                    for start in range(0, len(records), self.BATCH_SIZE):
                        batch = records[start : start + self.BATCH_SIZE]
                        await cur.executemany(insert_sql, batch)
                await conn.commit()

        return WriteResult(
            run_id=run_id,
            mode="replace",
            rows_written=len(records),
            duration_ms=int((time.perf_counter() - t0) * 1000),
            destination=table_sql,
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
        table_sql = _qualified(target)
        col_names = [c for c, _ in target.columns] if target.columns else []
        if not col_names:
            raise ValueError("write_in_place requires target.columns")

        records = [tuple(row[c] for c in col_names) for row in rows]

        async with self._pool.acquire() as conn:  # type: ignore[attr-defined]
            async with conn.cursor() as cur:
                await cur.execute(
                    "SELECT 1 FROM information_schema.tables "
                    "WHERE table_schema = %s AND table_name = %s",
                    (target.schema or "%database%", target.table),
                )
                if not await cur.fetchone():
                    raise ValueError(
                        f"In-place mode requires existing target: {table_sql}"
                    )

                # Snapshot
                bak_name = f"{target.table}_bak_{_ts_suffix()}"
                bak_qualified = (
                    f"{_q(target.schema)}.{_q(bak_name)}"
                    if target.schema
                    else _q(bak_name)
                )
                await cur.execute(
                    f"CREATE TABLE {bak_qualified} AS "
                    f"SELECT * FROM {table_sql}"
                )
                bak_handle = BackupRef(
                    backend="mysql",
                    identifier=bak_qualified,
                    original=table_sql,
                    created_at=datetime.now(timezone.utc),
                    extra={"run_id": run_id, "mode": "snapshot"},
                )

                await cur.execute(f"TRUNCATE TABLE {table_sql}")
                if records:
                    placeholders = ", ".join(["%s"] * len(col_names))
                    cols_sql = ", ".join(_q(c) for c in col_names)
                    insert_sql = (
                        f"INSERT INTO {table_sql} ({cols_sql}) "
                        f"VALUES ({placeholders})"
                    )
                    for start in range(0, len(records), self.BATCH_SIZE):
                        batch = records[start : start + self.BATCH_SIZE]
                        await cur.executemany(insert_sql, batch)
                await conn.commit()

        return WriteResult(
            run_id=run_id,
            mode="in_place",
            rows_written=len(records),
            duration_ms=int((time.perf_counter() - t0) * 1000),
            destination=table_sql,
            backup=bak_handle,
        )


__all__ = [
    "BackupRef",
    "MysqlWriteMixin",
    "WriteNotSupportedError",
    "WriteResult",
    "WriteTargetSpec",
]
