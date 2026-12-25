"""In-database data preparation for MySQL.

Implements PrepMixin: copy → clean → diff → commit/rollback.
Uses MysqlPrepTranslator for op → SQL translation.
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
    return '`' + ident.replace('`', '``') + '`'


def _ts_suffix() -> str:
    return datetime.now(timezone.utc).strftime("%Y%m%d_%H%M%S")


class MysqlPrepMixin(PrepMixin):
    """In-database prep for MySQL. Expects self._pool (aiomysql pool)."""

    def supports_prep(self) -> bool:
        return get_prep_translator is not None

    def supported_prep_ops(self) -> set[str]:
        if get_prep_translator is None:
            return set()
        return get_prep_translator("mysql").supported_ops()

    async def prep_copy(self, table, temp_name, *, schema=None):
        async with self._pool.acquire() as conn:  # type: ignore[attr-defined]
            async with conn.cursor() as cur:
                await cur.execute(
                    f'CREATE TABLE {_q(temp_name)} AS SELECT * FROM {_q(table)}'
                )
            await conn.commit()

    async def prep_execute(self, table, native_queries, *, schema=None):
        t0 = time.perf_counter()
        rows_affected = 0
        async with self._pool.acquire() as conn:  # type: ignore[attr-defined]
            async with conn.cursor() as cur:
                for q in native_queries:
                    if isinstance(q, str):
                        # Handle multi-statement (e.g. ALTER TABLE; ALTER TABLE)
                        for stmt in q.split(";"):
                            stmt = stmt.strip()
                            if stmt:
                                await cur.execute(stmt)
                                rows_affected += cur.rowcount or 0
            await conn.commit()

        return PrepExecResult(
            table=table,
            ops_applied=len(native_queries),
            rows_affected=rows_affected,
            duration_ms=int((time.perf_counter() - t0) * 1000),
            native_queries=[str(q) for q in native_queries],
        )

    async def prep_diff(self, original, temp, *, schema=None, limit=50):
        async with self._pool.acquire() as conn:  # type: ignore[attr-defined]
            async with conn.cursor() as cur:
                await cur.execute(f'SELECT * FROM {_q(original)} LIMIT {limit}')
                orig_rows = await cur.fetchall()
                orig_desc = [d[0] for d in cur.description] if cur.description else []

                await cur.execute(f'SELECT * FROM {_q(temp)} LIMIT {limit}')
                temp_rows = await cur.fetchall()

        diffs = []
        changed_cols = set()
        for i, (o, t) in enumerate(zip(orig_rows, temp_rows)):
            for j, col in enumerate(orig_desc):
                if o[j] != t[j]:
                    diffs.append({
                        "row": i, "column": col,
                        "before": o[j], "after": t[j],
                    })
                    changed_cols.add(col)

        return PrepDiffResult(
            original_table=original,
            temp_table=temp,
            sample_size=min(len(orig_rows), len(temp_rows)),
            rows_changed=len({d["row"] for d in diffs}),
            columns_changed=sorted(changed_cols),
            sample_diffs=diffs[:200],
        )

    async def prep_commit(self, original, temp, *, schema=None, backup=True):
        bak_name = f"{original}_bak_{_ts_suffix()}" if backup else None

        async with self._pool.acquire() as conn:  # type: ignore[attr-defined]
            async with conn.cursor() as cur:
                if backup:
                    await cur.execute(
                        f'RENAME TABLE {_q(original)} TO {_q(bak_name)}'
                    )
                else:
                    await cur.execute(f'DROP TABLE {_q(original)}')
                await cur.execute(
                    f'RENAME TABLE {_q(temp)} TO {_q(original)}'
                )
            await conn.commit()

        return PrepCommitResult(
            original_table=original,
            backup_table=bak_name,
        )

    async def prep_rollback(self, temp, *, schema=None):
        async with self._pool.acquire() as conn:  # type: ignore[attr-defined]
            async with conn.cursor() as cur:
                await cur.execute(f'DROP TABLE IF EXISTS {_q(temp)}')
            await conn.commit()


__all__ = ["MysqlPrepMixin"]
