"""In-database data preparation for MongoDB.

Implements PrepMixin: copy → clean → diff → commit/rollback.
Uses MongoPrepTranslator for op → aggregation/update translation.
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


def _ts_suffix() -> str:
    return datetime.now(timezone.utc).strftime("%Y%m%d_%H%M%S")


class MongoPrepMixin(PrepMixin):
    """In-database prep for MongoDB. Expects self._client + self._db_name."""

    def supports_prep(self) -> bool:
        return get_prep_translator is not None

    def supported_prep_ops(self) -> set[str]:
        if get_prep_translator is None:
            return set()
        return get_prep_translator("mongodb").supported_ops()

    async def prep_copy(self, table, temp_name, *, schema=None):
        """Copy collection via $out aggregation."""
        await self._coll(table).aggregate([{"$out": temp_name}]).to_list(None)  # type: ignore[attr-defined]

    async def prep_execute(self, table, native_queries, *, schema=None):
        t0 = time.perf_counter()
        rows_affected = 0
        coll = self._coll(table)  # type: ignore[attr-defined]

        for cmd in native_queries:
            if not isinstance(cmd, dict):
                continue
            method = cmd.get("method")
            if method == "updateMany":
                result = await coll.update_many(
                    cmd.get("filter", {}), cmd.get("update", {})
                )
                rows_affected += result.modified_count
            elif method == "deleteMany":
                result = await coll.delete_many(cmd.get("filter", {}))
                rows_affected += result.deleted_count

        return PrepExecResult(
            table=table,
            ops_applied=len(native_queries),
            rows_affected=rows_affected,
            duration_ms=int((time.perf_counter() - t0) * 1000),
            native_queries=[str(q) for q in native_queries],
        )

    async def prep_diff(self, original, temp, *, schema=None, limit=50):
        orig_docs = await self._coll(original).find().limit(limit).to_list(limit)
        temp_docs = await self._coll(temp).find().limit(limit).to_list(limit)

        # Match by position (both are ordered by _id by default)
        diffs = []
        changed_cols = set()
        all_keys = set()
        for d in orig_docs + temp_docs:
            all_keys.update(k for k in d if k != "_id")

        for i, (o, t) in enumerate(zip(orig_docs, temp_docs)):
            for k in all_keys:
                ov = o.get(k)
                tv = t.get(k)
                if ov != tv:
                    diffs.append({
                        "row": i, "column": k,
                        "before": str(ov), "after": str(tv),
                    })
                    changed_cols.add(k)

        return PrepDiffResult(
            original_table=original,
            temp_table=temp,
            sample_size=min(len(orig_docs), len(temp_docs)),
            rows_changed=len({d["row"] for d in diffs}),
            columns_changed=sorted(changed_cols),
            sample_diffs=diffs[:200],
        )

    async def prep_commit(self, original, temp, *, schema=None, backup=True):
        bak_name = f"{original}_bak_{_ts_suffix()}" if backup else None

        if backup:
            await self._coll(original).rename(bak_name)
        else:
            await self._coll(original).drop()
        await self._coll(temp).rename(original)

        return PrepCommitResult(
            original_table=original,
            backup_table=bak_name,
        )

    async def prep_rollback(self, temp, *, schema=None):
        await self._coll(temp).drop()


__all__ = ["MongoPrepMixin"]
