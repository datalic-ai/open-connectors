"""DynamoDB editable-grid row writes — the `SupportsRowWrite` impl.

Composes a NATIVE single-item DynamoDB operation for one row (by its key) and
applies it through the low-level client:

  update -> UpdateItem  (Key + UpdateExpression "SET #a0 = :v0, ...")
  insert -> PutItem     (full Item incl. key + values)
  delete -> DeleteItem  (Key)

DynamoDB has no schema namespace — tables are flat under the account/region — so
the table name stands alone and an edit's ``schema`` is ignored (the grid sends
none). There is no ``self._schema`` / ``self._database`` on the connector;
qualifying with one would read a non-existent attribute and raise, so we never
qualify. The "pk" the grid sends is the item KEY (partition key, optionally plus
sort key); an UPDATE or DELETE with an empty key is refused (``ValueError``) so
the grid can never issue a scan-wide write.

Values are always sent as bound AttributeValue dicts produced by boto3's
``TypeSerializer`` (handles ``bool`` before ``int`` per —
``isinstance(True, int) is True``) — never interpolated into the op string, so
the preview the user confirms is exactly what runs.
"""

from __future__ import annotations

from decimal import Decimal
from typing import Any

from datalic_db_core import (
    ROW_WRITE_DELETE,
    ROW_WRITE_INSERT,
    ROW_WRITE_KINDS,
    ROW_WRITE_UPDATE,
    RowEdit,
    RowWritePreview,
)
from datalic_db_core.security import validate_identifier


def _to_attr(value: Any) -> dict:
    """Wrap a plain Python value as a DynamoDB AttributeValue dict.

    The low-level client needs values as typed AttributeValue dicts
    (``{"S": ...}``, ``{"N": ...}``, ``{"BOOL": ...}``, …). ``bool`` is checked
    BEFORE ``int`` — a Python bool is an int subclass (``isinstance(True, int)
    is True``) — so ``True`` becomes ``{"BOOL": True}`` not
    ``{"N": "1"}``. This is the inverse of the connector's ``_deserialize_item``
    and lives here so the row-write path has no import-time boto3 dependency.
    """
    if value is None:
        return {"NULL": True}
    if isinstance(value, bool):  # before int — bool is an int subclass
        return {"BOOL": value}
    if isinstance(value, (int, float, Decimal)):
        return {"N": str(value)}
    if isinstance(value, (bytes, bytearray)):
        return {"B": bytes(value)}
    if isinstance(value, str):
        return {"S": value}
    if isinstance(value, list):
        return {"L": [_to_attr(v) for v in value]}
    if isinstance(value, dict):
        return {"M": {k: _to_attr(v) for k, v in value.items()}}
    # Fall back to a string representation for anything else the grid sends.
    return {"S": str(value)}


class DynamodbRowWriteMixin:
    """Implements ``SupportsRowWrite`` for DynamoDB.

    Relies on the host connector's ``self._client`` (aioboto3 low-level dynamodb
    client). The low-level client needs values wrapped as AttributeValue dicts;
    we serialize them via ``TypeSerializer`` rather than letting any value reach
    the op string interpolated.
    """

    def _build(self, edit: RowEdit) -> RowWritePreview:
        # Unknown kind raises first, before any other guard.
        if edit.kind not in ROW_WRITE_KINDS:
            raise ValueError(f"unknown row-write kind: {edit.kind}")

        # DynamoDB tables are flat — no schema namespace; edit.schema is ignored.
        validate_identifier(edit.table, "table name")
        table = edit.table

        if edit.kind == ROW_WRITE_INSERT:
            if not edit.values:
                raise ValueError("insert requires at least one column value")
            for c in edit.values:
                validate_identifier(c, "column name")
            item = {c: _to_attr(v) for c, v in edit.values.items()}
            sql = f"PutItem(Table={table}, Item={item})"
            return RowWritePreview(sql=sql, params=list(edit.values.values()),
                                   kind=edit.kind, table=table)

        # update / delete both need a non-empty key so we never write scan-wide.
        if not edit.pk:
            raise ValueError(f"{edit.kind} requires a primary key to identify the row")
        for c in edit.pk:
            validate_identifier(c, "column name")
        key = {c: _to_attr(v) for c, v in edit.pk.items()}

        if edit.kind == ROW_WRITE_UPDATE:
            if not edit.values:
                raise ValueError("update requires at least one column value")
            set_cols = list(edit.values.keys())
            for c in set_cols:
                validate_identifier(c, "column name")
            # Alias every attribute name (#a0, #a1, ...) so reserved words never
            # clash, and bind every value (:v0, :v1, ...).
            names = {f"#a{i}": c for i, c in enumerate(set_cols)}
            attr_values = {f":v{i}": _to_attr(edit.values[c]) for i, c in enumerate(set_cols)}
            set_expr = ", ".join(f"#a{i} = :v{i}" for i in range(len(set_cols)))
            update_expr = f"SET {set_expr}"
            sql = (
                f"UpdateItem(Table={table}, Key={key}, "
                f'UpdateExpression="{update_expr}", '
                f"ExpressionAttributeNames={names}, "
                f"ExpressionAttributeValues={attr_values})"
            )
            return RowWritePreview(sql=sql, params=[edit.values[c] for c in set_cols],
                                   kind=edit.kind, table=table)

        # delete
        sql = f"DeleteItem(Table={table}, Key={key})"
        return RowWritePreview(sql=sql, params=list(edit.pk.values()),
                               kind=edit.kind, table=table)

    async def preview_row_edit(self, edit: RowEdit) -> RowWritePreview:
        return self._build(edit)

    async def apply_row_edit(self, edit: RowEdit) -> int:
        # Unknown kind raises in _build before any client call.
        self._build(edit)
        table = edit.table

        if edit.kind == ROW_WRITE_INSERT:
            item = {c: _to_attr(v) for c, v in edit.values.items()}
            await self._client.put_item(TableName=table, Item=item)
        elif edit.kind == ROW_WRITE_UPDATE:
            key = {c: _to_attr(v) for c, v in edit.pk.items()}
            set_cols = list(edit.values.keys())
            names = {f"#a{i}": c for i, c in enumerate(set_cols)}
            attr_values = {f":v{i}": _to_attr(edit.values[c]) for i, c in enumerate(set_cols)}
            update_expr = "SET " + ", ".join(f"#a{i} = :v{i}" for i in range(len(set_cols)))
            await self._client.update_item(
                TableName=table,
                Key=key,
                UpdateExpression=update_expr,
                ExpressionAttributeNames=names,
                ExpressionAttributeValues=attr_values,
            )
        elif edit.kind == ROW_WRITE_DELETE:
            key = {c: _to_attr(v) for c, v in edit.pk.items()}
            await self._client.delete_item(TableName=table, Key=key)
        else:  # pragma: no cover - _build already raised on unknown kind
            raise ValueError(f"unknown row-write kind: {edit.kind}")

        # DynamoDB returns no rows-affected count; a single-item op touches
        # exactly one item, so a successful call means one row written.
        return 1


__all__ = ["DynamodbRowWriteMixin"]
