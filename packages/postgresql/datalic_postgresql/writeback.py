"""PostgreSQL write-back for datalic-dataprep.

Implements the write-back contract. Each
method is async and uses asyncpg's native bulk APIs:

  - write_new     → CREATE TABLE + copy_records_to_table (binary COPY)
  - write_replace → ALTER TABLE ... RENAME TO <bak> + CREATE TABLE + COPY
  - write_in_place → BEGIN · TRUNCATE · COPY · COMMIT
                     (preserves grants, indexes, constraints)

asyncpg's `copy_records_to_table` is the fastest bulk-insert path for
Postgres — uses the binary COPY protocol, typically 10-100× faster
than row-by-row INSERT.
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


# ─── PostgreSQL write implementation ────────────────────────────────────────


def _q(ident: str) -> str:
    """Quote a Postgres identifier."""
    return '"' + ident.replace('"', '""') + '"'


def _qualified(target: WriteTargetSpec) -> str:
    if target.schema and target.table:
        return f"{_q(target.schema)}.{_q(target.table)}"
    return _q(target.table or "")


def _duckdb_to_pg_type(t: str) -> str:
    """Map datalic-dataprep ColumnType values to Postgres types."""
    t = t.lower()
    return {
        "string": "TEXT",
        "integer": "BIGINT",
        "float": "DOUBLE PRECISION",
        "boolean": "BOOLEAN",
        "date": "DATE",
        "timestamp": "TIMESTAMP",
        "time": "TIME",
        "json": "JSONB",
        "binary": "BYTEA",
    }.get(t, "TEXT")


def _ts_suffix() -> str:
    return datetime.now(timezone.utc).strftime("%Y%m%d_%H%M%S")


def _run_id() -> str:
    import secrets

    return f"run_{_ts_suffix()}_{secrets.token_hex(3)}"


class PostgresWriteMixin:
    """Mixin providing write-back methods for PostgreSQLConnector.

    Uses asyncpg's native bulk APIs. Must be mixed into a class that
    exposes an asyncpg connection pool via `self._pool`.
    """

    database_type = "postgresql"

    def supports_write(self) -> set[str]:
        return {"new", "replace", "in_place"}

    # ─── write_new: CREATE TABLE + COPY ────────────────────────────────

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
            raise ValueError(
                "write_new requires target.columns (ordered name+type tuples)"
            )

        async with self._pool.acquire() as conn:  # type: ignore[attr-defined]
            # Fail fast if it already exists
            existing = await conn.fetchval(
                "SELECT 1 FROM information_schema.tables "
                "WHERE table_schema = $1 AND table_name = $2",
                target.schema or "public",
                target.table,
            )
            if existing:
                raise ValueError(
                    f"Target already exists: {table_sql}. "
                    "Use mode='replace' to overwrite."
                )

            # CREATE TABLE
            col_defs = ", ".join(
                f"{_q(c)} {_duckdb_to_pg_type(t)}" for c, t in target.columns
            )
            await conn.execute(f"CREATE TABLE {table_sql} ({col_defs})")

            # Bulk insert via binary COPY (asyncpg-specific fast path)
            records = [tuple(row[c] for c in col_names) for row in rows]
            await conn.copy_records_to_table(
                target.table,
                records=records,
                columns=col_names,
                schema_name=target.schema or "public",
            )

        return WriteResult(
            run_id=run_id,
            mode="new",
            rows_written=len(records),
            duration_ms=int((time.perf_counter() - t0) * 1000),
            destination=table_sql,
        )

    # ─── write_replace: rename → bak, CREATE TABLE, COPY ──────────────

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

        bak_handle: BackupRef | None = None

        async with self._pool.acquire() as conn:  # type: ignore[attr-defined]
            async with conn.transaction():
                exists = await conn.fetchval(
                    "SELECT 1 FROM information_schema.tables "
                    "WHERE table_schema = $1 AND table_name = $2",
                    target.schema or "public",
                    target.table,
                )

                if exists and backup:
                    bak_name = f"{target.table}_bak_{_ts_suffix()}"
                    await conn.execute(
                        f"ALTER TABLE {table_sql} RENAME TO {_q(bak_name)}"
                    )
                    bak_handle = BackupRef(
                        backend="postgresql",
                        identifier=f"{_q(target.schema or 'public')}.{_q(bak_name)}",
                        original=table_sql,
                        created_at=datetime.now(timezone.utc),
                        extra={"run_id": run_id},
                    )
                elif exists:
                    await conn.execute(f"DROP TABLE {table_sql}")

                col_defs = ", ".join(
                    f"{_q(c)} {_duckdb_to_pg_type(t)}" for c, t in target.columns
                )
                await conn.execute(f"CREATE TABLE {table_sql} ({col_defs})")

                records = [tuple(row[c] for c in col_names) for row in rows]
                await conn.copy_records_to_table(
                    target.table,
                    records=records,
                    columns=col_names,
                    schema_name=target.schema or "public",
                )

        return WriteResult(
            run_id=run_id,
            mode="replace",
            rows_written=len(records),
            duration_ms=int((time.perf_counter() - t0) * 1000),
            destination=table_sql,
            backup=bak_handle,
        )

    # ─── write_in_place: TRUNCATE + COPY inside transaction ───────────

    async def write_in_place(
        self,
        target: WriteTargetSpec,
        rows: Iterable[dict[str, Any]],
        **kwargs: Any,
    ) -> WriteResult:
        """Preserves grants, indexes, constraints. Snapshots before wipe."""
        run_id = _run_id()
        t0 = time.perf_counter()

        table_sql = _qualified(target)
        col_names = [c for c, _ in target.columns] if target.columns else []
        if not col_names:
            raise ValueError("write_in_place requires target.columns")

        async with self._pool.acquire() as conn:  # type: ignore[attr-defined]
            exists = await conn.fetchval(
                "SELECT 1 FROM information_schema.tables "
                "WHERE table_schema = $1 AND table_name = $2",
                target.schema or "public",
                target.table,
            )
            if not exists:
                raise ValueError(
                    f"In-place mode requires existing target: {table_sql}"
                )

            # Snapshot to <name>_bak_<ts>
            bak_name = f"{target.table}_bak_{_ts_suffix()}"
            bak_qualified = (
                f"{_q(target.schema or 'public')}.{_q(bak_name)}"
            )
            await conn.execute(
                f"CREATE TABLE {bak_qualified} AS "
                f"SELECT * FROM {table_sql}"
            )
            bak_handle = BackupRef(
                backend="postgresql",
                identifier=bak_qualified,
                original=table_sql,
                created_at=datetime.now(timezone.utc),
                extra={"run_id": run_id, "mode": "snapshot"},
            )

            async with conn.transaction():
                await conn.execute(f"TRUNCATE TABLE {table_sql}")
                records = [tuple(row[c] for c in col_names) for row in rows]
                await conn.copy_records_to_table(
                    target.table,
                    records=records,
                    columns=col_names,
                    schema_name=target.schema or "public",
                )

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
    "PostgresWriteMixin",
    "WriteNotSupportedError",
    "WriteResult",
    "WriteTargetSpec",
]
