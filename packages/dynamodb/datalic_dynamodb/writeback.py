"""DynamoDB write-back for datalic-dataprep.

Uses aioboto3 batch_writer for bulk puts (up to 25 items per BatchWriteItem
call, handled automatically by the resource-level batch_writer context).

Modes:
  new      — create_table + batch_writer puts
  replace  — copy table items to <bak> table, delete_table, create_table, puts
             (or delete without copy if backup=False)
  in_place — copy items to <bak> snapshot table, delete all items, puts
             (DynamoDB has no TRUNCATE — emulated by scan+batch_delete)

Target semantics:
  target.table      -> DynamoDB table name
  target.options    -> {"hash_key": <col>, "range_key": <col>?, "billing_mode": "PAY_PER_REQUEST"|"PROVISIONED"}
                       If absent, hash_key defaults to the first column; no range key.
"""

from __future__ import annotations

import time
from datetime import datetime, timezone

from datalic_db_core.writeback import (
    BackupRef,
    WriteNotSupportedError,
    WriteResult,
    WriteTargetSpec,
)


def _duckdb_to_dynamo_attr(t: str) -> str:
    """DynamoDB key attribute types: S (string), N (number), B (binary)."""
    t = t.lower()
    return {
        "string": "S", "integer": "N", "float": "N",
        "boolean": "S", "date": "S", "timestamp": "S", "time": "S",
        "json": "S", "binary": "B",
    }.get(t, "S")


def _ts_suffix() -> str:
    return datetime.now(timezone.utc).strftime("%Y%m%d_%H%M%S")


def _run_id() -> str:
    import secrets
    return f"run_{_ts_suffix()}_{secrets.token_hex(3)}"


class DynamoDbWriteMixin:
    """Mixed into DynamoDBConnector. Expects `self._client` (dynamodb client)
    and `self._resource` (dynamodb ServiceResource)."""

    database_type = "dynamodb"
    BATCH_SIZE = 25  # DynamoDB BatchWriteItem hard limit

    def supports_write(self) -> set[str]:
        return {"new", "replace", "in_place"}

    async def _exists(self, name: str) -> bool:
        from botocore.exceptions import ClientError  # type: ignore
        try:
            await self._client.describe_table(TableName=name)  # type: ignore[attr-defined]
            return True
        except ClientError as e:
            if e.response.get("Error", {}).get("Code") == "ResourceNotFoundException":
                return False
            raise

    def _key_schema(self, target: WriteTargetSpec):
        opts = target.options or {}
        col_names = [c for c, _t in target.columns]
        col_types = dict(target.columns)
        hash_key = opts.get("hash_key", col_names[0])
        range_key = opts.get("range_key")
        schema = [{"AttributeName": hash_key, "KeyType": "HASH"}]
        attr_defs = [
            {"AttributeName": hash_key,
             "AttributeType": _duckdb_to_dynamo_attr(col_types.get(hash_key, "string"))}
        ]
        if range_key:
            schema.append({"AttributeName": range_key, "KeyType": "RANGE"})
            attr_defs.append({
                "AttributeName": range_key,
                "AttributeType": _duckdb_to_dynamo_attr(col_types.get(range_key, "string")),
            })
        return schema, attr_defs, hash_key, range_key

    async def _create_table(self, target: WriteTargetSpec, name: str):
        opts = target.options or {}
        schema, attr_defs, _, _ = self._key_schema(target)
        params = {
            "TableName": name,
            "KeySchema": schema,
            "AttributeDefinitions": attr_defs,
            "BillingMode": opts.get("billing_mode", "PAY_PER_REQUEST"),
        }
        await self._client.create_table(**params)  # type: ignore[attr-defined]
        # Wait for the table to be ACTIVE
        waiter = self._client.get_waiter("table_exists")  # type: ignore[attr-defined]
        await waiter.wait(TableName=name)

    async def _bulk_put(self, table_name: str, items: list[dict]):
        if not items:
            return
        table = await self._resource.Table(table_name)  # type: ignore[attr-defined]
        async with table.batch_writer() as batch:
            for item in items:
                await batch.put_item(Item=item)

    async def _copy_table(self, src: str, dst: str):
        """Scan src, put into dst (for backup snapshot)."""
        table = await self._resource.Table(src)  # type: ignore[attr-defined]
        paginator = self._client.get_paginator("scan")  # type: ignore[attr-defined]
        all_items: list[dict] = []
        async for page in paginator.paginate(TableName=src):
            all_items.extend(page.get("Items", []))
        await self._bulk_put(dst, all_items)

    async def _delete_all_items(self, target: WriteTargetSpec):
        """Emulated TRUNCATE via scan + batch_delete."""
        _, _, hk, rk = self._key_schema(target)
        name = target.table or ""
        table = await self._resource.Table(name)  # type: ignore[attr-defined]
        paginator = self._client.get_paginator("scan")  # type: ignore[attr-defined]
        async with table.batch_writer() as batch:
            async for page in paginator.paginate(TableName=name):
                for item in page.get("Items", []):
                    key = {hk: item[hk]}
                    if rk:
                        key[rk] = item[rk]
                    await batch.delete_item(Key=key)

    async def write_new(self, target, rows, **_):
        run_id = _run_id()
        t0 = time.perf_counter()
        name = target.table or ""
        col_names = [c for c, _t in target.columns] if target.columns else []
        if not col_names:
            raise ValueError("write_new requires target.columns")
        items = [{c: row.get(c) for c in col_names} for row in rows]

        if await self._exists(name):
            raise ValueError(
                f"Target already exists: {name}. Use mode='replace' to overwrite."
            )
        await self._create_table(target, name)
        await self._bulk_put(name, items)

        return WriteResult(
            run_id=run_id, mode="new", rows_written=len(items),
            duration_ms=int((time.perf_counter() - t0) * 1000),
            destination=name,
        )

    async def write_replace(self, target, rows, *, backup=True, **_):
        run_id = _run_id()
        t0 = time.perf_counter()
        name = target.table or ""
        col_names = [c for c, _t in target.columns] if target.columns else []
        if not col_names:
            raise ValueError("write_replace requires target.columns")
        items = [{c: row.get(c) for c in col_names} for row in rows]
        bak_handle = None

        exists = await self._exists(name)
        if exists and backup:
            bak_name = f"{name}_bak_{_ts_suffix()}"
            await self._create_table(target, bak_name)
            await self._copy_table(name, bak_name)
            bak_handle = BackupRef(
                backend="dynamodb", identifier=bak_name, original=name,
                created_at=datetime.now(timezone.utc),
                extra={"run_id": run_id},
            )
        if exists:
            await self._client.delete_table(TableName=name)  # type: ignore[attr-defined]
            waiter = self._client.get_waiter("table_not_exists")  # type: ignore[attr-defined]
            await waiter.wait(TableName=name)
        await self._create_table(target, name)
        await self._bulk_put(name, items)

        return WriteResult(
            run_id=run_id, mode="replace", rows_written=len(items),
            duration_ms=int((time.perf_counter() - t0) * 1000),
            destination=name, backup=bak_handle,
        )

    async def write_in_place(self, target, rows, **_):
        run_id = _run_id()
        t0 = time.perf_counter()
        name = target.table or ""
        col_names = [c for c, _t in target.columns] if target.columns else []
        if not col_names:
            raise ValueError("write_in_place requires target.columns")
        items = [{c: row.get(c) for c in col_names} for row in rows]

        if not await self._exists(name):
            raise ValueError(
                f"In-place mode requires existing target: {name}"
            )
        bak_name = f"{name}_bak_{_ts_suffix()}"
        await self._create_table(target, bak_name)
        await self._copy_table(name, bak_name)
        bak_handle = BackupRef(
            backend="dynamodb", identifier=bak_name, original=name,
            created_at=datetime.now(timezone.utc),
            extra={"run_id": run_id, "mode": "snapshot"},
        )
        await self._delete_all_items(target)
        await self._bulk_put(name, items)

        return WriteResult(
            run_id=run_id, mode="in_place", rows_written=len(items),
            duration_ms=int((time.perf_counter() - t0) * 1000),
            destination=name, backup=bak_handle,
        )


__all__ = ["BackupRef", "DynamoDbWriteMixin", "WriteNotSupportedError",
           "WriteResult", "WriteTargetSpec"]
