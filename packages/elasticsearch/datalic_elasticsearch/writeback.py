"""Elasticsearch write-back for datalic-dataprep.

Implements WriteBackMixin for Elasticsearch indices. Uses the bulk API
for high-throughput document ingest (batched at 1000 docs per call).

Modes:
  new      — indices.create + bulk index
  replace  — reindex existing -> <bak>, delete existing, create + bulk
             (or delete without reindex if backup=False)
  in_place — reindex to <bak> snapshot, delete_by_query match_all, bulk

ES has no TRUNCATE or RENAME. The backup pattern uses reindex to a
timestamped index; a future enhancement could use alias swapping for
zero-downtime replace.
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


def _ts_suffix() -> str:
    return datetime.now(timezone.utc).strftime("%Y%m%d_%H%M%S")


def _run_id() -> str:
    import secrets

    return f"run_{_ts_suffix()}_{secrets.token_hex(3)}"


def _duckdb_to_es_type(t: str) -> str:
    """Map dataprep logical type to Elasticsearch field type."""
    t = t.lower()
    return {
        "string": "text",
        "integer": "long",
        "float": "double",
        "boolean": "boolean",
        "date": "date",
        "timestamp": "date",
        "time": "keyword",
        "json": "object",
        "binary": "binary",
    }.get(t, "text")


def _mappings(columns) -> dict:
    if not columns:
        return {}
    return {
        "properties": {
            c: {"type": _duckdb_to_es_type(t)} for c, t in columns
        }
    }


def _project(rows: Iterable[dict[str, Any]], cols: list[str]) -> list[dict]:
    if not cols:
        return [dict(r) for r in rows]
    return [{c: r.get(c) for c in cols} for r in rows]


class ElasticsearchWriteMixin:
    """Mixed into ElasticsearchConnector. Expects `self._client` = AsyncElasticsearch."""

    database_type = "elasticsearch"
    BATCH_SIZE = 1000

    def supports_write(self) -> set[str]:
        return {"new", "replace", "in_place"}

    async def _bulk_index(self, index: str, docs: list[dict]) -> None:
        if not docs:
            return
        for start in range(0, len(docs), self.BATCH_SIZE):
            batch = docs[start : start + self.BATCH_SIZE]
            body: list = []
            for d in batch:
                body.append({"index": {"_index": index}})
                body.append(d)
            await self._client.bulk(operations=body, refresh=True)  # type: ignore[attr-defined]

    async def write_new(
        self,
        target: WriteTargetSpec,
        rows: Iterable[dict[str, Any]],
        **kwargs: Any,
    ) -> WriteResult:
        run_id = _run_id()
        t0 = time.perf_counter()
        index = target.table or ""
        if not index:
            raise ValueError("write_new requires target.table (index name)")

        cols = [c for c, _ in target.columns] if target.columns else []
        docs = _project(rows, cols)

        exists = await self._client.indices.exists(index=index)  # type: ignore[attr-defined]
        if exists:
            raise ValueError(
                f"Target already exists: {index}. Use mode='replace' to overwrite."
            )

        mappings = _mappings(target.columns)
        await self._client.indices.create(  # type: ignore[attr-defined]
            index=index, mappings=mappings or None
        )
        await self._bulk_index(index, docs)

        return WriteResult(
            run_id=run_id,
            mode="new",
            rows_written=len(docs),
            duration_ms=int((time.perf_counter() - t0) * 1000),
            destination=index,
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
        index = target.table or ""
        if not index:
            raise ValueError("write_replace requires target.table")

        cols = [c for c, _ in target.columns] if target.columns else []
        docs = _project(rows, cols)
        bak_handle: BackupRef | None = None

        exists = await self._client.indices.exists(index=index)  # type: ignore[attr-defined]

        if exists and backup:
            bak_name = f"{index}_bak_{_ts_suffix()}"
            await self._client.reindex(  # type: ignore[attr-defined]
                source={"index": index},
                dest={"index": bak_name},
                refresh=True,
            )
            bak_handle = BackupRef(
                backend="elasticsearch",
                identifier=bak_name,
                original=index,
                created_at=datetime.now(timezone.utc),
                extra={"run_id": run_id},
            )
            await self._client.indices.delete(index=index)  # type: ignore[attr-defined]
        elif exists:
            await self._client.indices.delete(index=index)  # type: ignore[attr-defined]

        mappings = _mappings(target.columns)
        await self._client.indices.create(  # type: ignore[attr-defined]
            index=index, mappings=mappings or None
        )
        await self._bulk_index(index, docs)

        return WriteResult(
            run_id=run_id,
            mode="replace",
            rows_written=len(docs),
            duration_ms=int((time.perf_counter() - t0) * 1000),
            destination=index,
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
        index = target.table or ""
        if not index:
            raise ValueError("write_in_place requires target.table")

        cols = [c for c, _ in target.columns] if target.columns else []
        docs = _project(rows, cols)

        exists = await self._client.indices.exists(index=index)  # type: ignore[attr-defined]
        if not exists:
            raise ValueError(
                f"In-place mode requires existing target: {index}"
            )

        # Snapshot via reindex
        bak_name = f"{index}_bak_{_ts_suffix()}"
        await self._client.reindex(  # type: ignore[attr-defined]
            source={"index": index},
            dest={"index": bak_name},
            refresh=True,
        )
        bak_handle = BackupRef(
            backend="elasticsearch",
            identifier=bak_name,
            original=index,
            created_at=datetime.now(timezone.utc),
            extra={"run_id": run_id, "mode": "snapshot"},
        )

        # ES has no TRUNCATE; delete_by_query with match_all is equivalent
        await self._client.delete_by_query(  # type: ignore[attr-defined]
            index=index,
            query={"match_all": {}},
            refresh=True,
        )
        await self._bulk_index(index, docs)

        return WriteResult(
            run_id=run_id,
            mode="in_place",
            rows_written=len(docs),
            duration_ms=int((time.perf_counter() - t0) * 1000),
            destination=index,
            backup=bak_handle,
        )


__all__ = [
    "BackupRef",
    "ElasticsearchWriteMixin",
    "WriteNotSupportedError",
    "WriteResult",
    "WriteTargetSpec",
]
