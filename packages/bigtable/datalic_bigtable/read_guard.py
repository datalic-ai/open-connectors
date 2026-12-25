"""Strict read-only allowlist for Bigtable read requests.

``execute`` takes one JSON object describing a read. This module turns it into
a validated :class:`ReadRequest` or refuses it. It is an allowlist, not a
denylist: only the keys and value shapes listed here pass; anything else —
an unknown key, a nested object, a mutation verb, a non-string row key — is
refused. Mutation, admin and IAM words get a specific message so the caller
learns why, but they would be refused as unknown keys anyway.

Fail closed: any surprise while validating (wrong type, bad JSON) refuses.
"""
from __future__ import annotations

import json
import logging
import re
from dataclasses import dataclass, field
from typing import Any

logger = logging.getLogger(__name__)


class BigtableWriteRefused(ValueError):
    """The request is not a single, well-formed read."""


#: The read shapes ``execute`` accepts.
OPS = ("get", "multi_get", "prefix", "range", "scan")

_ALLOWED_KEYS = frozenset({"op", "table", "row_key", "row_keys", "prefix", "start", "end", "columns", "limit"})
#: Words that name a write, admin or IAM call. Refused anywhere in the request.
_WRITE_WORDS = frozenset({
    "mutate", "mutations", "mutate_rows", "set_cell", "delete", "delete_cell", "delete_cells", "delete_row",
    "delete_from_row", "delete_from_family", "delete_from_column", "drop_row_range", "truncate", "commit",
    "check_and_mutate", "check_and_mutate_row", "read_modify_write", "read_modify_write_row", "append",
    "append_cell_value", "increment", "increment_cell_value", "create", "create_table", "update", "drop",
    "delete_table", "modify_column_families", "column_families", "gc_rule", "iam", "set_iam_policy",
    "backup", "restore", "snapshot", "admin", "app_profile", "sql", "statement",
})
_TABLE = re.compile(r"^[A-Za-z0-9_][A-Za-z0-9_.\-]{0,49}$")
_COLUMN = re.compile(r"^[A-Za-z0-9_\-.]{1,64}(:[^\x00-\x1f]{0,256})?$")
MAX_KEY_LEN = 4096
MAX_KEYS = 1000
MAX_LIMIT = 10000


@dataclass
class ReadRequest:
    """One validated read."""

    op: str
    table: str
    row_key: str | None = None
    row_keys: list[str] = field(default_factory=list)
    prefix: str | None = None
    start: str | None = None
    end: str | None = None
    columns: list[str] = field(default_factory=list)
    limit: int = 100


def _scan_for_write_words(obj: Any, depth: int = 0) -> None:
    if depth > 4:
        raise BigtableWriteRefused("The request is nested too deeply")
    if isinstance(obj, dict):
        for k, v in obj.items():
            if not isinstance(k, str):
                raise BigtableWriteRefused("Request keys must be strings")
            if k.lower() in _WRITE_WORDS:
                raise BigtableWriteRefused(f"{k!r} is a write or admin call; only reads run here")
            _scan_for_write_words(v, depth + 1)
    elif isinstance(obj, list):
        for v in obj:
            _scan_for_write_words(v, depth + 1)


def _key(value: Any, what: str) -> str:
    if not isinstance(value, str) or not value or len(value) > MAX_KEY_LEN or "\x00" in value:
        raise BigtableWriteRefused(f"{what} must be a non-empty string under {MAX_KEY_LEN} characters")
    return value


def validate_read(request: str | dict[str, Any], default_limit: int = 100) -> ReadRequest:
    """Return the validated read for ``request`` or raise :class:`BigtableWriteRefused`."""
    try:
        return _validate(request, default_limit)
    except BigtableWriteRefused:
        raise
    except Exception as e:  # noqa: BLE001 - any surprise refuses (fail closed)
        logger.warning("[bigtable.read_guard] refused a malformed request: %s", e, exc_info=True)
        raise BigtableWriteRefused(f"Malformed read request: {e}") from e


def _validate(request: str | dict[str, Any], default_limit: int) -> ReadRequest:
    if isinstance(request, str):
        try:
            request = json.loads(request)
        except json.JSONDecodeError as e:
            raise BigtableWriteRefused(f"Bigtable takes one JSON read request: {e.msg}") from e
    if not isinstance(request, dict):
        raise BigtableWriteRefused("Bigtable takes one JSON object describing a read")
    _scan_for_write_words(request)
    unknown = sorted(set(request) - _ALLOWED_KEYS)
    if unknown:
        raise BigtableWriteRefused(f"Unknown request keys: {', '.join(unknown)}")
    table = request.get("table")
    if not isinstance(table, str) or not _TABLE.match(table):
        raise BigtableWriteRefused(f"Invalid table name: {table!r}")
    for k, v in request.items():
        if k in ("row_keys", "columns"):
            if not isinstance(v, list) or any(not isinstance(x, str) for x in v):
                raise BigtableWriteRefused(f"{k} must be a list of strings")
        elif k == "limit":
            if isinstance(v, bool) or not isinstance(v, int) or not 1 <= v <= MAX_LIMIT:
                raise BigtableWriteRefused(f"limit must be an integer in [1, {MAX_LIMIT}]")
        elif not isinstance(v, str):
            raise BigtableWriteRefused(f"{k} must be a string")
    present = [m for m in ("row_key", "row_keys", "prefix") if m in request]
    ranged = "start" in request or "end" in request
    if len(present) + (1 if ranged else 0) > 1:
        raise BigtableWriteRefused("Give one of row_key, row_keys, prefix, or start/end")
    inferred = {"row_key": "get", "row_keys": "multi_get", "prefix": "prefix"}.get(present[0]) if present else ("range" if ranged else "scan")
    op = request.get("op", inferred)
    if op not in OPS:
        raise BigtableWriteRefused(f"unknown read op: {op!r}; use one of {', '.join(OPS)}")
    if op != inferred:
        raise BigtableWriteRefused(f"op {op!r} does not match the keys given (they describe {inferred!r})")
    columns = request.get("columns") or []
    for c in columns:
        if not _COLUMN.match(c):
            raise BigtableWriteRefused(f"Invalid column {c!r}; use 'family' or 'family:qualifier'")
    out = ReadRequest(op=op, table=table, columns=list(columns), limit=int(request.get("limit", default_limit)))
    if op == "get":
        out.row_key = _key(request["row_key"], "row_key")
    elif op == "multi_get":
        keys = request["row_keys"]
        if not keys or len(keys) > MAX_KEYS:
            raise BigtableWriteRefused(f"row_keys must hold 1..{MAX_KEYS} keys")
        out.row_keys = [_key(k, "row key") for k in keys]
    elif op == "prefix":
        out.prefix = _key(request["prefix"], "prefix")
    elif op == "range":
        out.start = _key(request["start"], "start") if "start" in request else None
        out.end = _key(request["end"], "end") if "end" in request else None
        if out.start is not None and out.end is not None and out.start >= out.end:
            raise BigtableWriteRefused("start must sort before end (the range is [start, end))")
    elif op == "scan":
        pass
    else:  # pragma: no cover - OPS check above makes this unreachable
        raise BigtableWriteRefused(f"unknown read op: {op!r}")
    return out


__all__ = ["BigtableWriteRefused", "OPS", "ReadRequest", "validate_read"]
