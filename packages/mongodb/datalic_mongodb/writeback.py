"""MongoDB write-back for datalic-dataprep.

Implements WriteBackMixin for MongoDB collections. Uses motor's
insert_many for bulk writes (batched to avoid 16MB BSON message limit).

Modes:
  new      — create collection (implicit on first insert) + insert_many
  replace  — renameCollection existing -> <bak>, then insert_many (or drop)
  in_place — $out aggregation to <bak> snapshot, delete_many({}), insert_many

Note: MongoDB is schemaless — target.columns is optional. When provided
it's used to project the subset of keys written per document.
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


def _project(rows: Iterable[dict[str, Any]], cols: list[str]) -> list[dict]:
    if not cols:
        return [dict(r) for r in rows]
    return [{c: r.get(c) for c in cols} for r in rows]


class MongoWriteMixin:
    """Mixed into MongoDBConnector. Expects `self._client` motor client and
    `self._db_name` string."""

    database_type = "mongodb"
    BATCH_SIZE = 1000

    def supports_write(self) -> set[str]:
        return {"new", "replace", "in_place"}

    async def _exists(self, name: str) -> bool:
        names = await self._db.list_collection_names(filter={"name": name})  # type: ignore[attr-defined]
        return name in names

    async def _bulk_insert(self, coll_name: str, docs: list[dict]) -> None:
        if not docs:
            return
        coll = self._db[coll_name]
        for start in range(0, len(docs), self.BATCH_SIZE):
            batch = docs[start : start + self.BATCH_SIZE]
            await coll.insert_many(batch, ordered=False)

    async def write_new(
        self,
        target: WriteTargetSpec,
        rows: Iterable[dict[str, Any]],
        **kwargs: Any,
    ) -> WriteResult:
        run_id = _run_id()
        t0 = time.perf_counter()
        coll_name = target.table or ""
        if not coll_name:
            raise ValueError("write_new requires target.table (collection name)")

        cols = [c for c, _ in target.columns] if target.columns else []
        docs = _project(rows, cols)

        if await self._exists(coll_name):
            raise ValueError(
                f"Target already exists: {coll_name}. "
                "Use mode='replace' to overwrite."
            )

        # In Mongo, inserting implicitly creates the collection.
        # Create explicitly first for empty-rows case, so the collection exists.
        await self._db.create_collection(coll_name)
        await self._bulk_insert(coll_name, docs)

        return WriteResult(
            run_id=run_id,
            mode="new",
            rows_written=len(docs),
            duration_ms=int((time.perf_counter() - t0) * 1000),
            destination=coll_name,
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
        coll_name = target.table or ""
        if not coll_name:
            raise ValueError("write_replace requires target.table")

        cols = [c for c, _ in target.columns] if target.columns else []
        docs = _project(rows, cols)
        bak_handle: BackupRef | None = None

        exists = await self._exists(coll_name)

        if exists and backup:
            bak_name = f"{coll_name}_bak_{_ts_suffix()}"
            # rename_collection is on the Collection object in motor
            await self._db[coll_name].rename(bak_name)
            bak_handle = BackupRef(
                backend="mongodb",
                identifier=bak_name,
                original=coll_name,
                created_at=datetime.now(timezone.utc),
                extra={"run_id": run_id},
            )
        elif exists:
            await self._db[coll_name].drop()

        await self._db.create_collection(coll_name)
        await self._bulk_insert(coll_name, docs)

        return WriteResult(
            run_id=run_id,
            mode="replace",
            rows_written=len(docs),
            duration_ms=int((time.perf_counter() - t0) * 1000),
            destination=coll_name,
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
        coll_name = target.table or ""
        if not coll_name:
            raise ValueError("write_in_place requires target.table")

        cols = [c for c, _ in target.columns] if target.columns else []
        docs = _project(rows, cols)

        if not await self._exists(coll_name):
            raise ValueError(
                f"In-place mode requires existing target: {coll_name}"
            )

        # Snapshot via $out aggregation
        bak_name = f"{coll_name}_bak_{_ts_suffix()}"
        await self._db[coll_name].aggregate([{"$out": bak_name}]).to_list(None)
        bak_handle = BackupRef(
            backend="mongodb",
            identifier=bak_name,
            original=coll_name,
            created_at=datetime.now(timezone.utc),
            extra={"run_id": run_id, "mode": "snapshot"},
        )

        # Mongo has no TRUNCATE; delete all docs then insert new
        await self._db[coll_name].delete_many({})
        await self._bulk_insert(coll_name, docs)

        return WriteResult(
            run_id=run_id,
            mode="in_place",
            rows_written=len(docs),
            duration_ms=int((time.perf_counter() - t0) * 1000),
            destination=coll_name,
            backup=bak_handle,
        )


__all__ = [
    "BackupRef",
    "MongoWriteMixin",
    "WriteNotSupportedError",
    "WriteResult",
    "WriteTargetSpec",
]
