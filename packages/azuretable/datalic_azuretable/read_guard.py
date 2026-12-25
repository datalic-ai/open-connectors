"""Strict read-only allowlist for Azure Table Storage read requests.

``execute`` takes one JSON object describing a read. This module turns it into
a validated :class:`ReadRequest` or refuses it. It is an allowlist: only the
keys and value shapes listed here pass. Entity writes (create, upsert,
update, delete, submit_transaction), table admin (create/delete table, access
policies) and anything unknown are refused.

The optional ``filter`` is an OData ``$filter`` expression. It is lexed here
and every token must be one of: a property name, a comparison (``eq ne gt ge
lt le``), a logical word (``and or not``), parentheses, or a typed literal
(``'text'``, numbers, ``true``/``false``, ``datetime'...'``, ``guid'...'``,
``X'..'``/``binary'..'``). Function calls, parameters, system query options
(``$select`` smuggled into the filter), and every other character refuse the
whole request — the guard fails closed.
"""
from __future__ import annotations

import json
import logging
import re
from dataclasses import dataclass, field
from typing import Any

logger = logging.getLogger(__name__)


class AzureTableWriteRefused(ValueError):
    """The request is not a single, well-formed read."""


#: The read shapes ``execute`` accepts.
OPS = ("get", "partition", "query", "list")

_ALLOWED_KEYS = frozenset({"op", "table", "partition_key", "row_key", "filter", "select", "limit"})
_WRITE_WORDS = frozenset({
    "create", "create_entity", "upsert", "upsert_entity", "update", "update_entity", "delete", "delete_entity",
    "submit_transaction", "transaction", "batch", "operations", "entity", "entities", "mode", "merge", "replace",
    "create_table", "delete_table", "create_table_if_not_exists", "set_table_access_policy", "access_policy",
    "signed_identifiers", "set_service_properties", "properties", "etag", "match_condition", "if_match",
})
_TABLE = re.compile(r"^[A-Za-z][A-Za-z0-9]{2,62}$")  # Azure table-name rule
_PROP = re.compile(r"^[A-Za-z_][A-Za-z0-9_]{0,254}$")
MAX_LIMIT = 10000
MAX_FILTER_LEN = 4000
MAX_KEY_LEN = 1024
_KEY_BAD = re.compile(r"[/\\#?\x00-\x1f\x7f-\x9f]")  # characters Azure forbids in PartitionKey/RowKey

_COMPARE = frozenset({"eq", "ne", "gt", "ge", "lt", "le"})
_LOGIC = frozenset({"and", "or", "not"})
_TOKEN = re.compile(
    r"(?P<ws>\s+)"
    r"|(?P<typed>(?:datetime|guid|X|binary)'(?:[^']|'')*')"
    r"|(?P<str>'(?:[^']|'')*')"
    r"|(?P<num>-?\d+(?:\.\d+)?(?:[eE][+-]?\d+)?[LlDdFfMm]?)"
    r"|(?P<word>[A-Za-z_][A-Za-z0-9_]*)"
    r"|(?P<paren>[()])"
)


@dataclass
class ReadRequest:
    """One validated read."""

    op: str
    table: str
    partition_key: str | None = None
    row_key: str | None = None
    filter: str | None = None
    select: list[str] = field(default_factory=list)
    limit: int = 100


def check_filter(text: str) -> str:
    """Return ``text`` when it is a read-only OData filter over properties and literals, else raise."""
    if not isinstance(text, str) or not text.strip() or len(text) > MAX_FILTER_LEN:
        raise AzureTableWriteRefused(f"filter must be a 1..{MAX_FILTER_LEN} character OData expression")
    pos, depth = 0, 0
    tokens: list[tuple[str, str]] = []
    while pos < len(text):
        m = _TOKEN.match(text, pos)
        if not m:
            raise AzureTableWriteRefused(f"Unexpected character in filter at {pos}: {text[pos]!r}")
        pos = m.end()
        kind = m.lastgroup or ""
        if kind == "ws":
            continue
        tokens.append((kind, m.group(0)))
    prev = ""
    for i, (kind, tok) in enumerate(tokens):
        if kind == "paren":
            depth += 1 if tok == "(" else -1
            if depth < 0 or depth > 32:
                raise AzureTableWriteRefused("Unbalanced or too deeply nested parentheses in filter")
            if tok == "(" and prev == "prop":
                raise AzureTableWriteRefused("Function calls are not allowed in filter")
            prev = tok
            continue
        if kind == "word":
            low = tok.lower()
            if low in _COMPARE:
                prev = "cmp"
            elif low in _LOGIC:
                prev = "logic"
            elif tok in ("true", "false", "null"):
                prev = "literal"
            elif _PROP.match(tok):
                prev = "prop"
            else:  # pragma: no cover - the word pattern and _PROP accept the same names
                raise AzureTableWriteRefused(f"Unexpected word in filter: {tok!r}")
            continue
        if kind in ("str", "typed", "num"):
            prev = "literal"
            continue
        raise AzureTableWriteRefused(f"unknown filter token kind: {kind!r}")
    if depth != 0:
        raise AzureTableWriteRefused("Unbalanced parentheses in filter")
    if not any(k == "word" and t.lower() in _COMPARE for k, t in tokens) and not any(
            k == "word" and t in ("true", "false") for k, t in tokens):
        raise AzureTableWriteRefused("filter has no comparison")
    return text


def _scan_for_write_words(obj: Any, depth: int = 0) -> None:
    if depth > 4:
        raise AzureTableWriteRefused("The request is nested too deeply")
    if isinstance(obj, dict):
        for k, v in obj.items():
            if not isinstance(k, str):
                raise AzureTableWriteRefused("Request keys must be strings")
            if k.lower() in _WRITE_WORDS:
                raise AzureTableWriteRefused(f"{k!r} is a write or admin call; only reads run here")
            _scan_for_write_words(v, depth + 1)
    elif isinstance(obj, list):
        for v in obj:
            _scan_for_write_words(v, depth + 1)


def _key(value: Any, what: str) -> str:
    if not isinstance(value, str) or len(value) > MAX_KEY_LEN or _KEY_BAD.search(value):
        raise AzureTableWriteRefused(f"{what} must be a string without / \\ # ? or control characters")
    return value


def validate_read(request: str | dict[str, Any], default_limit: int = 100) -> ReadRequest:
    """Return the validated read for ``request`` or raise :class:`AzureTableWriteRefused`."""
    try:
        return _validate(request, default_limit)
    except AzureTableWriteRefused:
        raise
    except Exception as e:  # noqa: BLE001 - any surprise refuses (fail closed)
        logger.warning("[azuretable.read_guard] refused a malformed request: %s", e, exc_info=True)
        raise AzureTableWriteRefused(f"Malformed read request: {e}") from e


def _validate(request: str | dict[str, Any], default_limit: int) -> ReadRequest:
    if isinstance(request, str):
        try:
            request = json.loads(request)
        except json.JSONDecodeError as e:
            raise AzureTableWriteRefused(f"Azure Table takes one JSON read request: {e.msg}") from e
    if not isinstance(request, dict):
        raise AzureTableWriteRefused("Azure Table takes one JSON object describing a read")
    _scan_for_write_words(request)
    unknown = sorted(set(request) - _ALLOWED_KEYS)
    if unknown:
        raise AzureTableWriteRefused(f"Unknown request keys: {', '.join(unknown)}")
    table = request.get("table")
    if not isinstance(table, str) or not _TABLE.match(table):
        raise AzureTableWriteRefused(f"Invalid table name: {table!r}")
    select = request.get("select", [])
    if not isinstance(select, list) or any(not isinstance(p, str) or not _PROP.match(p) for p in select):
        raise AzureTableWriteRefused("select must be a list of property names")
    limit = request.get("limit", default_limit)
    if isinstance(limit, bool) or not isinstance(limit, int) or not 1 <= limit <= MAX_LIMIT:
        raise AzureTableWriteRefused(f"limit must be an integer in [1, {MAX_LIMIT}]")
    pk = _key(request["partition_key"], "partition_key") if "partition_key" in request else None
    rk = _key(request["row_key"], "row_key") if "row_key" in request else None
    flt = check_filter(request["filter"]) if "filter" in request else None
    if rk is not None and pk is None:
        raise AzureTableWriteRefused("row_key needs partition_key (a point read names both)")
    if rk is not None and flt is not None:
        raise AzureTableWriteRefused("A point read (partition_key + row_key) takes no filter")
    inferred = "get" if rk is not None else "query" if flt is not None else "partition" if pk is not None else "list"
    op = request.get("op", inferred)
    if op not in OPS:
        raise AzureTableWriteRefused(f"unknown read op: {op!r}; use one of {', '.join(OPS)}")
    if op != inferred:
        raise AzureTableWriteRefused(f"op {op!r} does not match the keys given (they describe {inferred!r})")
    return ReadRequest(op=op, table=table, partition_key=pk, row_key=rk, filter=flt, select=list(select), limit=limit)


__all__ = ["AzureTableWriteRefused", "OPS", "ReadRequest", "check_filter", "validate_read"]
