"""In-database data preparation for Neo4j."""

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


def _ts_suffix():
    return datetime.now(timezone.utc).strftime("%Y%m%d_%H%M%S")


class Neo4jPrepMixin(PrepMixin):
    """In-database prep for Neo4j. target.table = label.
    Expects self._driver (async neo4j driver)."""

    def supports_prep(self):
        return True

    def supported_prep_ops(self):
        return {"trim", "change_case", "fill_nulls", "drop_nulls", "remove_columns", "rename_column"}

    async def prep_copy(self, table, temp_name, *, schema=None):
        async with self._driver.session() as s:
            await s.run(
                f"MATCH (n:{table}) CREATE (b:{temp_name}) SET b = properties(n)"
            )

    async def prep_execute(self, table, native_queries, *, schema=None):
        t0 = time.perf_counter()
        rows_affected = 0
        async with self._driver.session() as s:
            for q in native_queries:
                if isinstance(q, str):
                    result = await s.run(q)
                    summary = await result.consume()
                    rows_affected += summary.counters.properties_set or 0
        return PrepExecResult(
            table=table, ops_applied=len(native_queries),
            rows_affected=rows_affected,
            duration_ms=int((time.perf_counter() - t0) * 1000),
            native_queries=[str(q) for q in native_queries],
        )

    async def prep_diff(self, original, temp, *, schema=None, limit=50):
        async with self._driver.session() as s:
            r1 = await s.run(f"MATCH (n:{original}) RETURN properties(n) AS p LIMIT {limit}")
            orig = [dict(rec["p"]) async for rec in r1]
            r2 = await s.run(f"MATCH (n:{temp}) RETURN properties(n) AS p LIMIT {limit}")
            temp_docs = [dict(rec["p"]) async for rec in r2]
        all_keys = set()
        for d in orig + temp_docs:
            all_keys.update(d.keys())
        columns = sorted(all_keys)
        diffs, changed = [], set()
        for i, (o, t) in enumerate(zip(orig, temp_docs)):
            for k in columns:
                if o.get(k) != t.get(k):
                    diffs.append({"row": i, "column": k, "before": o.get(k), "after": t.get(k)})
                    changed.add(k)
        return PrepDiffResult(
            original_table=original, temp_table=temp,
            sample_size=min(len(orig), len(temp_docs)),
            rows_changed=len({d["row"] for d in diffs}),
            columns_changed=sorted(changed), sample_diffs=diffs[:200],
        )

    async def prep_commit(self, original, temp, *, schema=None, backup=True):
        bak = f"{original}_bak_{_ts_suffix()}" if backup else None
        async with self._driver.session() as s:
            if backup:
                await s.run(f"MATCH (n:{original}) CREATE (b:{bak}) SET b = properties(n)")
            await s.run(f"MATCH (n:{original}) DETACH DELETE n")
            # Relabel temp → original
            await s.run(f"MATCH (n:{temp}) REMOVE n:{temp} SET n:{original}")
        return PrepCommitResult(original_table=original, backup_table=bak)

    async def prep_rollback(self, temp, *, schema=None):
        async with self._driver.session() as s:
            await s.run(f"MATCH (n:{temp}) DETACH DELETE n")


__all__ = ["Neo4jPrepMixin"]
