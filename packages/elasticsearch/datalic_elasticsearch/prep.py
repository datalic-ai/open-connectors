"""In-database data preparation for Elasticsearch."""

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


def _ts_suffix():
    return datetime.now(timezone.utc).strftime("%Y%m%d_%H%M%S")


class ElasticsearchPrepMixin(PrepMixin):
    """In-database prep for ES. Expects self._client (AsyncElasticsearch)."""

    def supports_prep(self):
        return get_prep_translator is not None

    def supported_prep_ops(self):
        if get_prep_translator is None:
            return set()
        return get_prep_translator("elasticsearch").supported_ops()

    async def prep_copy(self, table, temp_name, *, schema=None):
        await self._client.reindex(source={"index": table}, dest={"index": temp_name}, refresh=True)

    async def prep_execute(self, table, native_queries, *, schema=None):
        t0 = time.perf_counter()
        rows_affected = 0
        for cmd in native_queries:
            if not isinstance(cmd, dict):
                continue
            method = cmd.get("method")
            body = cmd.get("body", {})
            if method == "update_by_query":
                r = await self._client.update_by_query(index=table, **body, refresh=True)
                rows_affected += r.get("updated", 0) if isinstance(r, dict) else 0
            elif method == "delete_by_query":
                r = await self._client.delete_by_query(index=table, **body, refresh=True)
                rows_affected += r.get("deleted", 0) if isinstance(r, dict) else 0
        return PrepExecResult(
            table=table, ops_applied=len(native_queries),
            rows_affected=rows_affected,
            duration_ms=int((time.perf_counter() - t0) * 1000),
            native_queries=[str(q) for q in native_queries],
        )

    async def prep_diff(self, original, temp, *, schema=None, limit=50):
        orig = await self._client.search(index=original, size=limit)
        temp_r = await self._client.search(index=temp, size=limit)
        orig_docs = [h["_source"] for h in orig["hits"]["hits"]]
        temp_docs = [h["_source"] for h in temp_r["hits"]["hits"]]
        all_keys = set()
        for d in orig_docs + temp_docs:
            all_keys.update(d.keys())
        columns = sorted(all_keys)
        diffs, changed_cols = [], set()
        for i, (o, t) in enumerate(zip(orig_docs, temp_docs)):
            for k in columns:
                if o.get(k) != t.get(k):
                    diffs.append({"row": i, "column": k, "before": o.get(k), "after": t.get(k)})
                    changed_cols.add(k)
        return PrepDiffResult(
            original_table=original, temp_table=temp,
            sample_size=min(len(orig_docs), len(temp_docs)),
            rows_changed=len({d["row"] for d in diffs}),
            columns_changed=sorted(changed_cols), sample_diffs=diffs[:200],
        )

    async def prep_commit(self, original, temp, *, schema=None, backup=True):
        bak_name = f"{original}_bak_{_ts_suffix()}" if backup else None
        if backup:
            await self._client.reindex(source={"index": original}, dest={"index": bak_name}, refresh=True)
        await self._client.indices.delete(index=original)
        await self._client.reindex(source={"index": temp}, dest={"index": original}, refresh=True)
        await self._client.indices.delete(index=temp)
        return PrepCommitResult(original_table=original, backup_table=bak_name)

    async def prep_rollback(self, temp, *, schema=None):
        await self._client.indices.delete(index=temp, ignore=[404])


__all__ = ["ElasticsearchPrepMixin"]
