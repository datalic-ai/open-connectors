"""Neo4j write-back for datalic-dataprep.

Maps the tabular write-back contract onto Neo4j labels:
  target.table -> node label
  each row     -> a node with properties

Bulk inserts use UNWIND over a parameter list (the canonical fast path
in Cypher for batched CREATE).

Modes:
  new      — require no nodes exist with this label, UNWIND+CREATE
  replace  — MATCH label nodes, copy to <bak> label, detach+delete, UNWIND+CREATE
  in_place — copy label to <bak>, detach+delete label, UNWIND+CREATE
             (no TRUNCATE equivalent; same shape as replace here)
"""

from __future__ import annotations

import re
import time
from datetime import datetime, timezone

from datalic_db_core.writeback import (
    BackupRef,
    WriteNotSupportedError,
    WriteResult,
    WriteTargetSpec,
)


_LABEL_RE = re.compile(r"^[A-Za-z_][A-Za-z0-9_]*$")


def _safe_label(name: str) -> str:
    """Validate a Cypher label — no quoting available, must be identifier-safe."""
    if not _LABEL_RE.match(name):
        raise ValueError(
            f"Invalid Neo4j label: {name!r} (must match {_LABEL_RE.pattern})"
        )
    return name


def _ts_suffix() -> str:
    return datetime.now(timezone.utc).strftime("%Y%m%d_%H%M%S")


def _run_id() -> str:
    import secrets
    return f"run_{_ts_suffix()}_{secrets.token_hex(3)}"


class Neo4jWriteMixin:
    """Mixed into Neo4jConnector. Expects `self._driver` (async neo4j driver)."""

    database_type = "neo4j"
    BATCH_SIZE = 2000

    def supports_write(self) -> set[str]:
        return {"new", "replace", "in_place"}

    async def _exists(self, session, label: str) -> bool:
        result = await session.run(
            f"MATCH (n:{label}) RETURN count(n) AS c LIMIT 1"
        )
        record = await result.single()
        return (record and record["c"] > 0) if record else False

    async def _create_bulk(self, session, label: str, row_dicts: list[dict]):
        if not row_dicts:
            return
        query = f"UNWIND $rows AS row CREATE (n:{label}) SET n = row"
        for start in range(0, len(row_dicts), self.BATCH_SIZE):
            batch = row_dicts[start:start + self.BATCH_SIZE]
            await session.run(query, rows=batch)

    async def _snapshot(self, session, src_label: str, bak_label: str):
        """Copy all nodes with src_label -> new nodes with bak_label."""
        await session.run(
            f"MATCH (n:{src_label}) CREATE (b:{bak_label}) SET b = properties(n)"
        )

    async def _detach_delete_label(self, session, label: str):
        await session.run(f"MATCH (n:{label}) DETACH DELETE n")

    async def write_new(self, target, rows, **_):
        run_id = _run_id()
        t0 = time.perf_counter()
        label = _safe_label(target.table or "")
        col_names = [c for c, _t in target.columns] if target.columns else []
        if not col_names:
            raise ValueError("write_new requires target.columns")
        row_dicts = [{c: row.get(c) for c in col_names} for row in rows]

        async with self._driver.session() as session:  # type: ignore[attr-defined]
            if await self._exists(session, label):
                raise ValueError(
                    f"Target already exists: :{label}. Use mode='replace' to overwrite."
                )
            await self._create_bulk(session, label, row_dicts)

        return WriteResult(
            run_id=run_id, mode="new", rows_written=len(row_dicts),
            duration_ms=int((time.perf_counter() - t0) * 1000),
            destination=f":{label}",
        )

    async def write_replace(self, target, rows, *, backup=True, **_):
        run_id = _run_id()
        t0 = time.perf_counter()
        label = _safe_label(target.table or "")
        col_names = [c for c, _t in target.columns] if target.columns else []
        if not col_names:
            raise ValueError("write_replace requires target.columns")
        row_dicts = [{c: row.get(c) for c in col_names} for row in rows]
        bak_handle = None

        async with self._driver.session() as session:  # type: ignore[attr-defined]
            exists = await self._exists(session, label)
            if exists and backup:
                bak_label = _safe_label(f"{label}_bak_{_ts_suffix()}")
                await self._snapshot(session, label, bak_label)
                await self._detach_delete_label(session, label)
                bak_handle = BackupRef(
                    backend="neo4j", identifier=f":{bak_label}",
                    original=f":{label}",
                    created_at=datetime.now(timezone.utc),
                    extra={"run_id": run_id},
                )
            elif exists:
                await self._detach_delete_label(session, label)
            await self._create_bulk(session, label, row_dicts)

        return WriteResult(
            run_id=run_id, mode="replace", rows_written=len(row_dicts),
            duration_ms=int((time.perf_counter() - t0) * 1000),
            destination=f":{label}", backup=bak_handle,
        )

    async def write_in_place(self, target, rows, **_):
        run_id = _run_id()
        t0 = time.perf_counter()
        label = _safe_label(target.table or "")
        col_names = [c for c, _t in target.columns] if target.columns else []
        if not col_names:
            raise ValueError("write_in_place requires target.columns")
        row_dicts = [{c: row.get(c) for c in col_names} for row in rows]

        async with self._driver.session() as session:  # type: ignore[attr-defined]
            if not await self._exists(session, label):
                raise ValueError(
                    f"In-place mode requires existing target: :{label}"
                )
            bak_label = _safe_label(f"{label}_bak_{_ts_suffix()}")
            await self._snapshot(session, label, bak_label)
            bak_handle = BackupRef(
                backend="neo4j", identifier=f":{bak_label}",
                original=f":{label}", created_at=datetime.now(timezone.utc),
                extra={"run_id": run_id, "mode": "snapshot"},
            )
            await self._detach_delete_label(session, label)
            await self._create_bulk(session, label, row_dicts)

        return WriteResult(
            run_id=run_id, mode="in_place", rows_written=len(row_dicts),
            duration_ms=int((time.perf_counter() - t0) * 1000),
            destination=f":{label}", backup=bak_handle,
        )


__all__ = ["BackupRef", "Neo4jWriteMixin", "WriteNotSupportedError",
           "WriteResult", "WriteTargetSpec"]
