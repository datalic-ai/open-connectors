"""Strict read-only allowlist for HBase read requests (over the Thrift gateway).

``execute`` takes one JSON object describing a read. This module turns it into
a validated :class:`ReadRequest` or refuses it. It is an allowlist, not a
denylist: only the keys and value shapes listed here pass; anything else —
an unknown key, a nested object, a mutation verb, a non-string row key — is
refused. Mutation, admin and IAM words get a specific message so the caller
learns why, but they would be refused as unknown keys anyway.

An optional ``filter`` is an HBase filter-language string. It is lexed here
and every filter name must be on a read-only allowlist; any token the lexer
does not know refuses the whole request.

Fail closed: any surprise while validating (wrong type, bad JSON) refuses.
"""
from __future__ import annotations

import json
import logging
import re
from dataclasses import dataclass, field
from typing import Any

logger = logging.getLogger(__name__)


class HBaseWriteRefused(ValueError):
    """The request is not a single, well-formed read."""


#: The read shapes ``execute`` accepts.
OPS = ("get", "multi_get", "prefix", "range", "scan")

_ALLOWED_KEYS = frozenset({"op", "table", "row_key", "row_keys", "prefix", "start", "end", "columns", "limit", "filter"})
#: Words that name a write, admin or IAM call. Refused anywhere in the request.
_WRITE_WORDS = frozenset({
    "mutate", "mutations", "mutate_rows", "set_cell", "delete", "delete_cell", "delete_cells", "delete_row",
    "delete_from_row", "delete_from_family", "delete_from_column", "drop_row_range", "truncate", "commit",
    "check_and_mutate", "check_and_mutate_row", "read_modify_write", "read_modify_write_row", "append",
    "append_cell_value", "increment", "increment_cell_value", "create", "create_table", "update", "drop",
    "delete_table", "modify_column_families", "column_families", "gc_rule", "iam", "set_iam_policy",
    "backup", "restore", "snapshot", "admin", "app_profile", "sql", "statement",
    "put", "puts", "batch", "counter_inc", "counter_set", "counter_dec", "disable", "enable", "compact",
    "major_compact", "split", "flush", "balance", "assign", "unassign", "move", "grant", "revoke",
    "shell", "exec", "coprocessor", "endpoint",
})
_TABLE = re.compile(r"^(?:[A-Za-z0-9_]{1,64}:)?[A-Za-z0-9_][A-Za-z0-9_.\-]{0,127}$")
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
    filter: str | None = None


def _scan_for_write_words(obj: Any, depth: int = 0) -> None:
    if depth > 4:
        raise HBaseWriteRefused("The request is nested too deeply")
    if isinstance(obj, dict):
        for k, v in obj.items():
            if not isinstance(k, str):
                raise HBaseWriteRefused("Request keys must be strings")
            if k.lower() in _WRITE_WORDS:
                raise HBaseWriteRefused(f"{k!r} is a write or admin call; only reads run here")
            _scan_for_write_words(v, depth + 1)
    elif isinstance(obj, list):
        for v in obj:
            _scan_for_write_words(v, depth + 1)


def _key(value: Any, what: str) -> str:
    if not isinstance(value, str) or not value or len(value) > MAX_KEY_LEN or "\x00" in value:
        raise HBaseWriteRefused(f"{what} must be a non-empty string under {MAX_KEY_LEN} characters")
    return value


def validate_read(request: str | dict[str, Any], default_limit: int = 100) -> ReadRequest:
    """Return the validated read for ``request`` or raise :class:`HBaseWriteRefused`."""
    try:
        return _validate(request, default_limit)
    except HBaseWriteRefused:
        raise
    except Exception as e:  # noqa: BLE001 - any surprise refuses (fail closed)
        logger.warning("[hbase.read_guard] refused a malformed request: %s", e, exc_info=True)
        raise HBaseWriteRefused(f"Malformed read request: {e}") from e


def _validate(request: str | dict[str, Any], default_limit: int) -> ReadRequest:
    if isinstance(request, str):
        try:
            request = json.loads(request)
        except json.JSONDecodeError as e:
            raise HBaseWriteRefused(f"HBase takes one JSON read request: {e.msg}") from e
    if not isinstance(request, dict):
        raise HBaseWriteRefused("HBase takes one JSON object describing a read")
    _scan_for_write_words(request)
    unknown = sorted(set(request) - _ALLOWED_KEYS)
    if unknown:
        raise HBaseWriteRefused(f"Unknown request keys: {', '.join(unknown)}")
    table = request.get("table")
    if not isinstance(table, str) or not _TABLE.match(table):
        raise HBaseWriteRefused(f"Invalid table name: {table!r}")
    for k, v in request.items():
        if k in ("row_keys", "columns"):
            if not isinstance(v, list) or any(not isinstance(x, str) for x in v):
                raise HBaseWriteRefused(f"{k} must be a list of strings")
        elif k == "limit":
            if isinstance(v, bool) or not isinstance(v, int) or not 1 <= v <= MAX_LIMIT:
                raise HBaseWriteRefused(f"limit must be an integer in [1, {MAX_LIMIT}]")
        elif k == "filter":
            if not isinstance(v, str):
                raise HBaseWriteRefused("filter must be an HBase filter-language string")
            check_filter(v)
        elif not isinstance(v, str):
            raise HBaseWriteRefused(f"{k} must be a string")
    present = [m for m in ("row_key", "row_keys", "prefix") if m in request]
    ranged = "start" in request or "end" in request
    if len(present) + (1 if ranged else 0) > 1:
        raise HBaseWriteRefused("Give one of row_key, row_keys, prefix, or start/end")
    inferred = {"row_key": "get", "row_keys": "multi_get", "prefix": "prefix"}.get(present[0]) if present else ("range" if ranged else "scan")
    op = request.get("op", inferred)
    if op not in OPS:
        raise HBaseWriteRefused(f"unknown read op: {op!r}; use one of {', '.join(OPS)}")
    if op != inferred:
        raise HBaseWriteRefused(f"op {op!r} does not match the keys given (they describe {inferred!r})")
    columns = request.get("columns") or []
    for c in columns:
        if not _COLUMN.match(c):
            raise HBaseWriteRefused(f"Invalid column {c!r}; use 'family' or 'family:qualifier'")
    out = ReadRequest(op=op, table=table, columns=list(columns), limit=int(request.get("limit", default_limit)),
                      filter=request.get("filter"))
    if op in ("get", "multi_get") and out.filter:
        raise HBaseWriteRefused("filter applies to scans (prefix, range, scan), not to row gets")
    if op == "get":
        out.row_key = _key(request["row_key"], "row_key")
    elif op == "multi_get":
        keys = request["row_keys"]
        if not keys or len(keys) > MAX_KEYS:
            raise HBaseWriteRefused(f"row_keys must hold 1..{MAX_KEYS} keys")
        out.row_keys = [_key(k, "row key") for k in keys]
    elif op == "prefix":
        out.prefix = _key(request["prefix"], "prefix")
    elif op == "range":
        out.start = _key(request["start"], "start") if "start" in request else None
        out.end = _key(request["end"], "end") if "end" in request else None
        if out.start is not None and out.end is not None and out.start >= out.end:
            raise HBaseWriteRefused("start must sort before end (the range is [start, end))")
    elif op == "scan":
        pass
    else:  # pragma: no cover - OPS check above makes this unreachable
        raise HBaseWriteRefused(f"unknown read op: {op!r}")
    return out


#: Filters of the HBase filter language that only select or trim cells.
READ_FILTERS = frozenset({
    "KeyOnlyFilter", "FirstKeyOnlyFilter", "PrefixFilter", "ColumnPrefixFilter", "MultipleColumnPrefixFilter",
    "ColumnCountGetFilter", "PageFilter", "ColumnPaginationFilter", "InclusiveStopFilter", "TimestampsFilter",
    "RowFilter", "FamilyFilter", "QualifierFilter", "ValueFilter", "DependentColumnFilter",
    "SingleColumnValueFilter", "SingleColumnValueExcludeFilter", "ColumnRangeFilter",
})
_FILTER_WORDS = frozenset({"AND", "OR", "SKIP", "WHILE", "true", "false"})
_FILTER_TOKEN = re.compile(r"\s+|'(?:[^']|'')*'|[A-Za-z]+|-?\d+|<=|>=|!=|[(),<>=]")
MAX_FILTER_LEN = 2000


def check_filter(text: str) -> str:
    """Return ``text`` when it is a read-only HBase filter expression, else raise."""
    if not text.strip() or len(text) > MAX_FILTER_LEN:
        raise HBaseWriteRefused(f"filter must be 1..{MAX_FILTER_LEN} characters")
    pos, depth = 0, 0
    tokens: list[str] = []
    while pos < len(text):
        m = _FILTER_TOKEN.match(text, pos)
        if not m:
            raise HBaseWriteRefused(f"Unexpected character in filter at {pos}: {text[pos]!r}")
        tok = m.group(0)
        pos = m.end()
        if tok.isspace():
            continue
        tokens.append(tok)
    for i, tok in enumerate(tokens):
        if tok[0].isalpha():
            if tok in READ_FILTERS:
                if i + 1 >= len(tokens) or tokens[i + 1] != "(":
                    raise HBaseWriteRefused(f"{tok} must be followed by its arguments in parentheses")
            elif tok not in _FILTER_WORDS:
                raise HBaseWriteRefused(f"{tok!r} is not a read-only HBase filter")
        elif tok == "(":
            depth += 1
            if depth > 16:
                raise HBaseWriteRefused("filter is nested too deeply")
        elif tok == ")":
            depth -= 1
            if depth < 0:
                raise HBaseWriteRefused("Unbalanced parentheses in filter")
    if depth != 0:
        raise HBaseWriteRefused("Unbalanced parentheses in filter")
    if not any(t in READ_FILTERS for t in tokens):
        raise HBaseWriteRefused("filter names no filter")
    return text


__all__ = ["HBaseWriteRefused", "OPS", "READ_FILTERS", "ReadRequest", "check_filter", "validate_read"]
