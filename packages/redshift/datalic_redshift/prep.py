"""In-database data preparation for Redshift.

Implements PrepMixin: copy → clean → diff → commit/rollback.
Uses the prep translators for op → SQL translation.
"""

from __future__ import annotations

import time
from datetime import datetime, timezone

try:
    from datalic_db_core.prep import (
        PrepCommitResult, PrepDiffResult, PrepExecResult, PrepMixin,
    )
except ImportError:
    class PrepMixin:
        pass

try:
    from datalic_db_core.prep_translators import get_prep_translator
except ImportError:
    get_prep_translator = None


def _q(ident: str) -> str:
    return '"' + ident.replace('"', '""') + '"'


def _ts_suffix() -> str:
    return datetime.now(timezone.utc).strftime("%Y%m%d_%H%M%S")


class RedshiftPrepMixin(PrepMixin):
    """In-database prep for Redshift. Expects self._pool (asyncpg)."""

    def supports_prep(self) -> bool:
        return get_prep_translator is not None

    def supported_prep_ops(self) -> set[str]:
        if get_prep_translator is None:
            return set()
        return get_prep_translator("redshift").supported_ops()

    async def prep_copy(self, table, temp_name, *, schema=None):
        async with self._pool.acquire() as conn:
            await conn.execute(
                f'CREATE TABLE {{_q(schema or "public")}}.{{_q(temp_name)}} AS '
                f'SELECT * FROM {{_q(schema or "public")}}.{{_q(table)}}'
            )

    async def prep_execute(self, table, native_queries, *, schema=None):
        t0 = time.perf_counter()
        rows_affected = 0
        async with self._pool.acquire() as conn:
            for q in native_queries:
                if isinstance(q, str):
                    r = await conn.execute(q)
                    try: rows_affected += int(r.split()[-1])
                    except: pass
        return PrepExecResult(
            table=table, ops_applied=len(native_queries),
            rows_affected=rows_affected,
            duration_ms=int((time.perf_counter() - t0) * 1000),
            native_queries=[str(q) for q in native_queries],
        )

    async def prep_diff(self, original, temp, *, schema=None, limit=50):
        async with self._pool.acquire() as conn:
            s = schema or "public"
            orig_rows = await conn.fetch(f'SELECT * FROM {{_q(s)}}.{{_q(original)}} LIMIT {{limit}}')
            temp_rows = await conn.fetch(f'SELECT * FROM {{_q(s)}}.{{_q(temp)}} LIMIT {{limit}}')
        columns = list(orig_rows[0].keys()) if orig_rows else []
        diffs = []
        changed_cols = set()
        for i, (o, t) in enumerate(zip(orig_rows, temp_rows)):
            for j, col in enumerate(columns):
                ov = o[j] if isinstance(o, (list, tuple)) else o.get(col) if isinstance(o, dict) else getattr(o, col, None)
                tv = t[j] if isinstance(t, (list, tuple)) else t.get(col) if isinstance(t, dict) else getattr(t, col, None)
                if ov != tv:
                    diffs.append({"row": i, "column": col, "before": ov, "after": tv})
                    changed_cols.add(col)
        return PrepDiffResult(
            original_table=original, temp_table=temp,
            sample_size=min(len(orig_rows), len(temp_rows)),
            rows_changed=len({d["row"] for d in diffs}),
            columns_changed=sorted(changed_cols),
            sample_diffs=diffs[:200],
        )

    async def prep_commit(self, original, temp, *, schema=None, backup=True):
        bak_name = f"{original}_bak_{_ts_suffix()}" if backup else None
        async with self._pool.acquire() as conn:
            async with conn.transaction():
                s = schema or "public"
                if backup:
                    await conn.execute(f'ALTER TABLE {{_q(s)}}.{{_q(original)}} RENAME TO {{_q(bak_name)}}')
                else:
                    await conn.execute(f'DROP TABLE {{_q(s)}}.{{_q(original)}}')
                await conn.execute(f'ALTER TABLE {{_q(s)}}.{{_q(temp)}} RENAME TO {{_q(original)}}')
        return PrepCommitResult(original_table=original, backup_table=bak_name)

    async def prep_rollback(self, temp, *, schema=None):
        async with self._pool.acquire() as conn:
            await conn.execute(f'DROP TABLE IF EXISTS {{_q(schema or "public")}}.{{_q(temp)}}')


__all__ = ["RedshiftPrepMixin"]
