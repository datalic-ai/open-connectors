"""Redis write-back for datalic-dataprep.

Redis is a key-value store with no native tabular model, so the
WriteBackMixin contract maps onto keyspace prefixes:

  target.table -> key namespace (prefix)
  each row     -> one HASH stored at "<prefix>:<id_value>"
                  (id column controlled by target.options['id_column'] or first column)

Modes:
  new      — require prefix empty, HSET each row
  replace  — SCAN+copy prefix to <bak> prefix, DEL prefix, HSET new
             (or just DEL if backup=False)
  in_place — SCAN+copy to <bak> snapshot, DEL prefix, HSET new

Complex Redis types (streams, JSON, TimeSeries modules, etc.) are out of
scope. Users who need those should use the connector directly.
"""

from __future__ import annotations

import time
from datetime import datetime, timezone
from typing import Any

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


def _stringify(v: Any) -> str:
    if v is None:
        return ""
    if isinstance(v, (str, bytes)):
        return v if isinstance(v, str) else v.decode("utf-8", "replace")
    return str(v)


class RedisWriteMixin:
    """Mixed into RedisConnector. Expects `self._client` (redis.asyncio.Redis)."""

    database_type = "redis"
    SCAN_BATCH = 500

    def supports_write(self) -> set[str]:
        return {"new", "replace", "in_place"}

    async def _any_keys(self, prefix: str) -> bool:
        async for _ in self._client.scan_iter(match=f"{prefix}:*", count=1):  # type: ignore[attr-defined]
            return True
        return False

    async def _copy_keys(self, src_prefix: str, dst_prefix: str):
        async for key in self._client.scan_iter(  # type: ignore[attr-defined]
            match=f"{src_prefix}:*", count=self.SCAN_BATCH
        ):
            key_str = key.decode() if isinstance(key, bytes) else key
            suffix = key_str[len(src_prefix) + 1:]
            new_key = f"{dst_prefix}:{suffix}"
            data = await self._client.hgetall(key_str)  # type: ignore[attr-defined]
            if data:
                await self._client.hset(new_key, mapping=data)  # type: ignore[attr-defined]

    async def _del_prefix(self, prefix: str):
        batch: list[str] = []
        async for key in self._client.scan_iter(  # type: ignore[attr-defined]
            match=f"{prefix}:*", count=self.SCAN_BATCH
        ):
            batch.append(key.decode() if isinstance(key, bytes) else key)
            if len(batch) >= self.SCAN_BATCH:
                await self._client.delete(*batch)  # type: ignore[attr-defined]
                batch = []
        if batch:
            await self._client.delete(*batch)  # type: ignore[attr-defined]

    async def _bulk_hset(self, prefix: str, rows, id_col: str, col_names: list[str]):
        if not rows:
            return
        pipe = self._client.pipeline()  # type: ignore[attr-defined]
        for row in rows:
            id_val = _stringify(row.get(id_col))
            key = f"{prefix}:{id_val}"
            mapping = {c: _stringify(row.get(c)) for c in col_names}
            pipe.hset(key, mapping=mapping)
        await pipe.execute()

    def _resolve_id_col(self, target: WriteTargetSpec) -> str:
        opts = target.options or {}
        col_names = [c for c, _t in target.columns]
        return opts.get("id_column", col_names[0] if col_names else "")

    async def write_new(self, target, rows, **_):
        run_id = _run_id()
        t0 = time.perf_counter()
        prefix = target.table or ""
        col_names = [c for c, _t in target.columns] if target.columns else []
        if not col_names:
            raise ValueError("write_new requires target.columns")
        id_col = self._resolve_id_col(target)
        row_list = list(rows)

        if await self._any_keys(prefix):
            raise ValueError(
                f"Target already exists: {prefix}:*. Use mode='replace' to overwrite."
            )
        await self._bulk_hset(prefix, row_list, id_col, col_names)

        return WriteResult(
            run_id=run_id, mode="new", rows_written=len(row_list),
            duration_ms=int((time.perf_counter() - t0) * 1000),
            destination=f"{prefix}:*",
        )

    async def write_replace(self, target, rows, *, backup=True, **_):
        run_id = _run_id()
        t0 = time.perf_counter()
        prefix = target.table or ""
        col_names = [c for c, _t in target.columns] if target.columns else []
        if not col_names:
            raise ValueError("write_replace requires target.columns")
        id_col = self._resolve_id_col(target)
        row_list = list(rows)
        bak_handle = None

        exists = await self._any_keys(prefix)
        if exists and backup:
            bak_prefix = f"{prefix}_bak_{_ts_suffix()}"
            await self._copy_keys(prefix, bak_prefix)
            bak_handle = BackupRef(
                backend="redis", identifier=f"{bak_prefix}:*",
                original=f"{prefix}:*",
                created_at=datetime.now(timezone.utc),
                extra={"run_id": run_id},
            )
        if exists:
            await self._del_prefix(prefix)
        await self._bulk_hset(prefix, row_list, id_col, col_names)

        return WriteResult(
            run_id=run_id, mode="replace", rows_written=len(row_list),
            duration_ms=int((time.perf_counter() - t0) * 1000),
            destination=f"{prefix}:*", backup=bak_handle,
        )

    async def write_in_place(self, target, rows, **_):
        run_id = _run_id()
        t0 = time.perf_counter()
        prefix = target.table or ""
        col_names = [c for c, _t in target.columns] if target.columns else []
        if not col_names:
            raise ValueError("write_in_place requires target.columns")
        id_col = self._resolve_id_col(target)
        row_list = list(rows)

        if not await self._any_keys(prefix):
            raise ValueError(
                f"In-place mode requires existing target: {prefix}:*"
            )
        bak_prefix = f"{prefix}_bak_{_ts_suffix()}"
        await self._copy_keys(prefix, bak_prefix)
        bak_handle = BackupRef(
            backend="redis", identifier=f"{bak_prefix}:*",
            original=f"{prefix}:*", created_at=datetime.now(timezone.utc),
            extra={"run_id": run_id, "mode": "snapshot"},
        )
        await self._del_prefix(prefix)
        await self._bulk_hset(prefix, row_list, id_col, col_names)

        return WriteResult(
            run_id=run_id, mode="in_place", rows_written=len(row_list),
            duration_ms=int((time.perf_counter() - t0) * 1000),
            destination=f"{prefix}:*", backup=bak_handle,
        )


__all__ = ["BackupRef", "RedisWriteMixin", "WriteNotSupportedError",
           "WriteResult", "WriteTargetSpec"]
