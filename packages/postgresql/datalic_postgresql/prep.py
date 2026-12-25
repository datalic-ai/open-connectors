"""In-database data preparation for PostgreSQL.

Implements PrepMixin: copy → clean → diff → commit/rollback.
Uses PostgresPrepTranslator for op → SQL translation.
"""

from __future__ import annotations

import time
from datetime import datetime, timezone

try:
    from datalic_db_core.prep import (
        PrepCommitResult, PrepDiffResult, PrepExecResult, PrepMixin, PrepOp,
    )
except ImportError:  # pragma: no cover
    class PrepMixin:  # type: ignore[no-redef]
        pass

try:
    from datalic_db_core.prep_translators import get_prep_translator
except ImportError:  # pragma: no cover
    get_prep_translator = None  # type: ignore[assignment]


def _q(ident: str) -> str:
    return '"' + ident.replace('"', '""') + '"'


def _ts_suffix() -> str:
    return datetime.now(timezone.utc).strftime("%Y%m%d_%H%M%S")


class PostgresPrepMixin(PrepMixin):
    """In-database prep for PostgreSQL. Expects self._pool (asyncpg pool)."""

    def supports_prep(self) -> bool:
        return get_prep_translator is not None

    def supported_prep_ops(self) -> set[str]:
        if get_prep_translator is None:
            return set()
        return get_prep_translator("postgresql").supported_ops()

    async def prep_copy(self, table, temp_name, *, schema=None):
        s = schema or "public"
        async with self._pool.acquire() as conn:  # type: ignore[attr-defined]
            await conn.execute(
                f'CREATE TABLE {_q(s)}.{_q(temp_name)} AS '
                f'SELECT * FROM {_q(s)}.{_q(table)}'
            )

    async def prep_execute(self, table, native_queries, *, schema=None):
        t0 = time.perf_counter()
        rows_affected = 0
        async with self._pool.acquire() as conn:  # type: ignore[attr-defined]
            for q in native_queries:
                if isinstance(q, str):
                    result = await conn.execute(q)
                    # asyncpg returns "UPDATE N" or "DELETE N"
                    try:
                        rows_affected += int(result.split()[-1])
                    except (ValueError, IndexError):
                        pass
        return PrepExecResult(
            table=table,
            ops_applied=len(native_queries),
            rows_affected=rows_affected,
            duration_ms=int((time.perf_counter() - t0) * 1000),
            native_queries=[str(q) for q in native_queries],
        )

    async def prep_diff(self, original, temp, *, schema=None, limit=50):
        s = schema or "public"
        orig_q = f'{_q(s)}.{_q(original)}'
        temp_q = f'{_q(s)}.{_q(temp)}'

        async with self._pool.acquire() as conn:  # type: ignore[attr-defined]
            # Sample rows from both tables
            orig_rows = await conn.fetch(
                f'SELECT * FROM {orig_q} LIMIT {limit}'
            )
            temp_rows = await conn.fetch(
                f'SELECT * FROM {temp_q} LIMIT {limit}'
            )

        # Compute diff
        columns = list(orig_rows[0].keys()) if orig_rows else []
        diffs = []
        changed_cols = set()
        for i, (o, t) in enumerate(zip(orig_rows, temp_rows)):
            for c in columns:
                if o[c] != t[c]:
                    diffs.append({
                        "row": i, "column": c,
                        "before": o[c], "after": t[c],
                    })
                    changed_cols.add(c)

        return PrepDiffResult(
            original_table=original,
            temp_table=temp,
            sample_size=min(len(orig_rows), len(temp_rows)),
            rows_changed=len({d["row"] for d in diffs}),
            columns_changed=sorted(changed_cols),
            sample_diffs=diffs[:200],
        )

    async def prep_commit(self, original, temp, *, schema=None, backup=True):
        s = schema or "public"
        bak_name = f"{original}_bak_{_ts_suffix()}" if backup else None

        async with self._pool.acquire() as conn:  # type: ignore[attr-defined]
            async with conn.transaction():
                if backup:
                    await conn.execute(
                        f'ALTER TABLE {_q(s)}.{_q(original)} '
                        f'RENAME TO {_q(bak_name)}'
                    )
                else:
                    await conn.execute(f'DROP TABLE {_q(s)}.{_q(original)}')
                await conn.execute(
                    f'ALTER TABLE {_q(s)}.{_q(temp)} RENAME TO {_q(original)}'
                )

        return PrepCommitResult(
            original_table=original,
            backup_table=bak_name,
        )

    async def prep_rollback(self, temp, *, schema=None):
        s = schema or "public"
        async with self._pool.acquire() as conn:  # type: ignore[attr-defined]
            await conn.execute(f'DROP TABLE IF EXISTS {_q(s)}.{_q(temp)}')


__all__ = ["PostgresPrepMixin"]
