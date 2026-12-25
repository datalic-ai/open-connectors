"""In-database data preparation for ClickHouse.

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
    return '`' + ident.replace('`', '``') + '`'


def _ts_suffix() -> str:
    return datetime.now(timezone.utc).strftime("%Y%m%d_%H%M%S")


class ClickHousePrepMixin(PrepMixin):
    """In-database prep for ClickHouse. Expects self._client (sync via _run)."""

    def supports_prep(self) -> bool:
        return get_prep_translator is not None

    def supported_prep_ops(self) -> set[str]:
        if get_prep_translator is None:
            return set()
        return get_prep_translator("clickhouse").supported_ops()

    async def prep_copy(self, table, temp_name, *, schema=None):
        def _work():
            cur = self._conn.cursor()
            try:
                cur.execute(f'CREATE TABLE {{_q(temp_name)}} AS SELECT * FROM {{_q(table)}}')
            finally:
                cur.close()
        import asyncio
        loop = asyncio.get_event_loop()
        from concurrent.futures import ThreadPoolExecutor
        _ex = ThreadPoolExecutor(max_workers=1)
        await loop.run_in_executor(_ex, _work)

    async def prep_execute(self, table, native_queries, *, schema=None):
        t0 = time.perf_counter()
        rows_affected = 0
        def _work():
            cur = self._conn.cursor()
            try:
                for q in native_queries:
                    if isinstance(q, str):
                        for stmt in q.split(";"):
                            stmt = stmt.strip()
                            if stmt:
                                cur.execute(stmt)
                                nonlocal rows_affected
                                rows_affected += getattr(cur, "rowcount", 0) or 0
            finally:
                cur.close()
        import asyncio
        loop = asyncio.get_event_loop()
        from concurrent.futures import ThreadPoolExecutor
        _ex = ThreadPoolExecutor(max_workers=1)
        await loop.run_in_executor(_ex, _work)
        return PrepExecResult(
            table=table, ops_applied=len(native_queries),
            rows_affected=rows_affected,
            duration_ms=int((time.perf_counter() - t0) * 1000),
            native_queries=[str(q) for q in native_queries],
        )

    async def prep_diff(self, original, temp, *, schema=None, limit=50):
        def _work():
            cur = self._conn.cursor()
            try:
                cur.execute(f'SELECT * FROM {{_q(original)}} LIMIT {{limit}}')
                o = cur.fetchall()
                cols = [d[0] for d in cur.description] if cur.description else []
                cur.execute(f'SELECT * FROM {{_q(temp)}} LIMIT {{limit}}')
                t = cur.fetchall()
            finally:
                cur.close()
            return o, t, cols
        import asyncio
        loop = asyncio.get_event_loop()
        from concurrent.futures import ThreadPoolExecutor
        _ex = ThreadPoolExecutor(max_workers=1)
        orig_rows, temp_rows, columns = await loop.run_in_executor(_ex, _work)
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
        def _work():
            cur = self._conn.cursor()
            try:
                if backup:
                    cur.execute(f'ALTER TABLE {{_q(original)}} RENAME TO {{_q(bak_name)}}')
                else:
                    cur.execute(f'DROP TABLE {{_q(original)}}')
                cur.execute(f'ALTER TABLE {{_q(temp)}} RENAME TO {{_q(original)}}')
            finally:
                cur.close()
        import asyncio
        loop = asyncio.get_event_loop()
        from concurrent.futures import ThreadPoolExecutor
        _ex = ThreadPoolExecutor(max_workers=1)
        await loop.run_in_executor(_ex, _work)
        return PrepCommitResult(original_table=original, backup_table=bak_name)

    async def prep_rollback(self, temp, *, schema=None):
        def _work():
            cur = self._conn.cursor()
            try:
                cur.execute(f'DROP TABLE IF EXISTS {{_q(temp)}}')
            finally:
                cur.close()
        import asyncio
        loop = asyncio.get_event_loop()
        from concurrent.futures import ThreadPoolExecutor
        _ex = ThreadPoolExecutor(max_workers=1)
        await loop.run_in_executor(_ex, _work)


__all__ = ["ClickHousePrepMixin"]
