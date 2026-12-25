"""In-database data preparation for DuckDB.

Implements `PrepMixin` with the copy → clean → diff → commit workflow
every other connector package uses. Op translation is delegated to
`get_prep_translator("duckdb")` (aliased to the PostgreSQL
translator — DuckDB accepts the same `"quoted"` identifiers, `UPDATE`,
`DELETE` shape, window functions, CTEs).

All native calls run through `asyncio.to_thread` since DuckDB's Python
driver is synchronous.
"""

from __future__ import annotations

import asyncio
import time
from datetime import datetime, timezone
from typing import Any

try:
    from datalic_db_core.prep import (  # type: ignore[import-not-found]
        PrepCommitResult,
        PrepDiffResult,
        PrepExecResult,
        PrepMixin,
    )
except ImportError:  # pragma: no cover — optional dep for legacy installs
    from dataclasses import dataclass, field

    class PrepMixin:  # type: ignore[no-redef]
        pass

    @dataclass
    class PrepExecResult:  # type: ignore[no-redef]
        table: str
        ops_applied: int
        rows_affected: int
        duration_ms: int
        native_queries: list[str] = field(default_factory=list)

    @dataclass
    class PrepDiffResult:  # type: ignore[no-redef]
        original_table: str
        temp_table: str
        sample_size: int
        rows_changed: int
        columns_changed: list[str]
        sample_diffs: list[dict]

    @dataclass
    class PrepCommitResult:  # type: ignore[no-redef]
        original_table: str
        backup_table: str | None

try:
    from datalic_db_core.prep_translators import get_prep_translator  # type: ignore[import-not-found]
except ImportError:  # pragma: no cover
    get_prep_translator = None  # type: ignore[assignment]


def _q(ident: str) -> str:
    return '"' + ident.replace('"', '""') + '"'


def _qt(table: str, schema: str | None) -> str:
    return f"{_q(schema)}.{_q(table)}" if schema else _q(table)


def _ts_suffix() -> str:
    return datetime.now(timezone.utc).strftime("%Y%m%d_%H%M%S")


class DuckDBPrepMixin(PrepMixin):
    """In-database prep for DuckDB. Expects `self._conn` (sync DuckDB handle)."""

    database_type = "duckdb"

    def supports_prep(self) -> bool:
        return get_prep_translator is not None

    def supported_prep_ops(self) -> set[str]:
        if get_prep_translator is None:
            return set()
        return get_prep_translator("duckdb").supported_ops()

    # ─── 1. Copy ────────────────────────────────────────────────────────

    async def prep_copy(
        self, table: str, temp_name: str, *, schema: str | None = None,
    ) -> None:
        """`CREATE OR REPLACE TABLE schema.temp AS SELECT * FROM schema.table`.

        DuckDB supports `CREATE OR REPLACE TABLE ... AS SELECT` natively, so
        re-running with the same temp name is idempotent.
        """
        src = _qt(table, schema)
        dst = _qt(temp_name, schema)
        await asyncio.to_thread(
            self._conn.execute,
            f"CREATE OR REPLACE TABLE {dst} AS SELECT * FROM {src}",
        )

    # ─── 2. Execute ops in-place on the temp table ─────────────────────

    async def prep_execute(
        self,
        table: str,
        native_queries: list[Any],
        *,
        schema: str | None = None,
    ) -> PrepExecResult:
        """Run the translator-generated `UPDATE` / `DELETE` / `ALTER` SQL.

        One statement per element in `native_queries`. DuckDB's driver
        auto-commits each statement; no explicit commit needed.
        """
        t0 = time.perf_counter()
        rows_affected = 0
        executed: list[str] = []

        for q in native_queries:
            if not isinstance(q, str):
                # Tier 2 may emit dicts for non-SQL dialects; DuckDB only
                # accepts strings here. Skip silently to stay tolerant.
                continue
            for stmt in q.split(";"):
                stmt = stmt.strip()
                if not stmt:
                    continue
                executed.append(stmt)
                cur = await asyncio.to_thread(self._conn.execute, stmt)
                # DuckDB returns a result set; row_count not always exposed.
                # Best-effort — fall back to 0 on introspection failure.
                try:
                    rows_affected += int(cur.fetchone()[0]) if cur.description else 0
                except Exception:
                    rows_affected += 0

        return PrepExecResult(
            table=table,
            ops_applied=len(native_queries),
            rows_affected=rows_affected,
            duration_ms=int((time.perf_counter() - t0) * 1000),
            native_queries=executed,
        )

    # ─── 3. Diff sample ────────────────────────────────────────────────

    async def prep_diff(
        self,
        original: str,
        temp: str,
        *,
        schema: str | None = None,
        limit: int = 50,
    ) -> PrepDiffResult:
        """Sample both tables, compare row-by-row. Read-only; UI only."""
        orig_qt = _qt(original, schema)
        temp_qt = _qt(temp, schema)

        def _run():
            orig_cur = self._conn.execute(f"SELECT * FROM {orig_qt} LIMIT {int(limit)}")
            orig_rows = orig_cur.fetchall()
            cols = [d[0] for d in orig_cur.description] if orig_cur.description else []
            temp_cur = self._conn.execute(f"SELECT * FROM {temp_qt} LIMIT {int(limit)}")
            temp_rows = temp_cur.fetchall()
            return cols, orig_rows, temp_rows

        cols, orig_rows, temp_rows = await asyncio.to_thread(_run)

        diffs: list[dict] = []
        changed_cols: set[str] = set()
        for i, (o, t) in enumerate(zip(orig_rows, temp_rows)):
            for j, col in enumerate(cols):
                ov = o[j] if j < len(o) else None
                tv = t[j] if j < len(t) else None
                if ov != tv:
                    diffs.append({"row": i, "column": col, "before": ov, "after": tv})
                    changed_cols.add(col)

        return PrepDiffResult(
            original_table=original,
            temp_table=temp,
            sample_size=min(len(orig_rows), len(temp_rows)),
            rows_changed=len({d["row"] for d in diffs}),
            columns_changed=sorted(changed_cols),
            sample_diffs=diffs[:200],
        )

    # ─── 4a. Commit ────────────────────────────────────────────────────

    async def prep_commit(
        self,
        original: str,
        temp: str,
        *,
        schema: str | None = None,
        backup: bool = True,
    ) -> PrepCommitResult:
        """Swap temp → original, optionally preserving a timestamped backup.

        DuckDB supports `ALTER TABLE ... RENAME TO`, so the swap is:
        original → original_bak_<ts>, temp → original.
        """
        orig_qt = _qt(original, schema)
        temp_qt = _qt(temp, schema)
        bak_name: str | None = None

        def _run():
            nonlocal bak_name
            if backup:
                bak_name = f"{original}_bak_{_ts_suffix()}"
                bak_qt = _qt(bak_name, schema)
                self._conn.execute(f"ALTER TABLE {orig_qt} RENAME TO {_q(bak_name)}")
            else:
                self._conn.execute(f"DROP TABLE IF EXISTS {orig_qt}")
            self._conn.execute(f"ALTER TABLE {temp_qt} RENAME TO {_q(original)}")

        await asyncio.to_thread(_run)

        return PrepCommitResult(
            original_table=original,
            backup_table=bak_name,
        )

    # ─── 4b. Rollback ──────────────────────────────────────────────────

    async def prep_rollback(
        self, temp: str, *, schema: str | None = None,
    ) -> None:
        """Drop the temp table. Original is untouched because commit didn't run."""
        await asyncio.to_thread(
            self._conn.execute, f"DROP TABLE IF EXISTS {_qt(temp, schema)}"
        )


__all__ = ["DuckDBPrepMixin"]
