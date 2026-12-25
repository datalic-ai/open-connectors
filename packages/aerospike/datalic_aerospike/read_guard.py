"""Strict read-only allowlist for Aerospike read requests.

``execute`` takes one JSON object describing a read. This module turns it into
a validated :class:`ReadRequest` or refuses it. It is an allowlist: only the
keys and value shapes listed here pass. Writes (put, remove, operate,
truncate), UDF calls (apply, background query/scan UDFs), info commands and
user/role admin are refused — by name when the request names one, and as an
unknown key otherwise. Filter expressions are refused too: they are a
compiled byte program the guard cannot read, and a request it cannot read is
one it cannot vouch for.

Fail closed: any surprise while validating (wrong type, bad JSON) refuses.
"""
from __future__ import annotations

import json
import logging
import re
from dataclasses import dataclass, field
from typing import Any

logger = logging.getLogger(__name__)


class AerospikeWriteRefused(ValueError):
    """The request is not a single, well-formed read."""


#: The read shapes ``execute`` accepts.
OPS = ("get", "batch_get", "query", "scan")

_ALLOWED_KEYS = frozenset({"op", "namespace", "set", "key", "keys", "where", "bins", "limit"})
_WHERE_KEYS = frozenset({"bin", "equals", "between"})
_WRITE_WORDS = frozenset({
    "put", "remove", "remove_bin", "delete", "operate", "operate_ordered", "operations", "ops", "apply", "udf",
    "udf_put", "udf_remove", "module", "truncate", "info", "info_all", "info_node", "info_random_node",
    "info_single_node", "admin", "create_user", "drop_user", "grant_roles", "revoke_roles", "grant_privileges",
    "revoke_privileges", "change_password", "set_password", "create_role", "drop_role", "touch", "append",
    "prepend", "increment", "index_create", "index_string_create", "index_integer_create", "index_remove",
    "scan_apply", "query_apply", "execute_background", "background", "expressions", "expression", "exp",
    "filter_expression", "policy", "policies", "write", "durable_delete", "ttl", "gen", "generation",
    "set_xdr_filter", "job_info", "map_put", "list_append", "batch_write", "batch_operate", "batch_apply",
    "batch_remove",
})
_NAME = re.compile(r"^[A-Za-z0-9_][A-Za-z0-9_\-]{0,62}$")
_BIN = re.compile(r"^[A-Za-z0-9_\-]{1,15}$")  # Aerospike bin names are at most 15 bytes
MAX_KEYS = 5000
MAX_LIMIT = 10000

Key = str | int


@dataclass
class ReadRequest:
    """One validated read."""

    op: str
    namespace: str
    set: str
    key: Key | None = None
    keys: list[Key] = field(default_factory=list)
    where_bin: str | None = None
    equals: Key | None = None
    between: tuple[int, int] | None = None
    bins: list[str] = field(default_factory=list)
    limit: int = 100


def _scan_for_write_words(obj: Any, depth: int = 0) -> None:
    if depth > 4:
        raise AerospikeWriteRefused("The request is nested too deeply")
    if isinstance(obj, dict):
        for k, v in obj.items():
            if not isinstance(k, str):
                raise AerospikeWriteRefused("Request keys must be strings")
            if k.lower() in _WRITE_WORDS:
                raise AerospikeWriteRefused(f"{k!r} is a write, UDF, info or admin call; only reads run here")
            _scan_for_write_words(v, depth + 1)
    elif isinstance(obj, list):
        for v in obj:
            _scan_for_write_words(v, depth + 1)


def _key(value: Any) -> Key:
    if isinstance(value, bool) or not isinstance(value, (str, int)):
        raise AerospikeWriteRefused("A record key is a string or an integer")
    if isinstance(value, str) and (not value or len(value) > 1024 or "\x00" in value):
        raise AerospikeWriteRefused("A string key must be 1..1024 characters")
    return value


def _int(value: Any, what: str) -> int:
    if isinstance(value, bool) or not isinstance(value, int):
        raise AerospikeWriteRefused(f"{what} must be an integer")
    return value


def validate_read(request: str | dict[str, Any], default_namespace: str | None = None, default_limit: int = 100) -> ReadRequest:
    """Return the validated read for ``request`` or raise :class:`AerospikeWriteRefused`."""
    try:
        return _validate(request, default_namespace, default_limit)
    except AerospikeWriteRefused:
        raise
    except Exception as e:  # noqa: BLE001 - any surprise refuses (fail closed)
        logger.warning("[aerospike.read_guard] refused a malformed request: %s", e, exc_info=True)
        raise AerospikeWriteRefused(f"Malformed read request: {e}") from e


def _validate(request: str | dict[str, Any], default_namespace: str | None, default_limit: int) -> ReadRequest:
    if isinstance(request, str):
        try:
            request = json.loads(request)
        except json.JSONDecodeError as e:
            raise AerospikeWriteRefused(f"Aerospike takes one JSON read request: {e.msg}") from e
    if not isinstance(request, dict):
        raise AerospikeWriteRefused("Aerospike takes one JSON object describing a read")
    _scan_for_write_words(request)
    unknown = sorted(set(request) - _ALLOWED_KEYS)
    if unknown:
        raise AerospikeWriteRefused(f"Unknown request keys: {', '.join(unknown)}")
    ns = request.get("namespace", default_namespace)
    if not isinstance(ns, str) or not _NAME.match(ns):
        raise AerospikeWriteRefused(f"Invalid or missing namespace: {ns!r}")
    st = request.get("set")
    if not isinstance(st, str) or not _NAME.match(st):
        raise AerospikeWriteRefused(f"Invalid or missing set: {st!r}")
    bins = request.get("bins", [])
    if not isinstance(bins, list) or any(not isinstance(b, str) or not _BIN.match(b) for b in bins):
        raise AerospikeWriteRefused("bins must be a list of bin names (1..15 characters)")
    limit = request.get("limit", default_limit)
    if isinstance(limit, bool) or not isinstance(limit, int) or not 1 <= limit <= MAX_LIMIT:
        raise AerospikeWriteRefused(f"limit must be an integer in [1, {MAX_LIMIT}]")
    present = [m for m in ("key", "keys", "where") if m in request]
    if len(present) > 1:
        raise AerospikeWriteRefused("Give one of key, keys or where")
    inferred = {"key": "get", "keys": "batch_get", "where": "query"}.get(present[0]) if present else "scan"
    op = request.get("op", inferred)
    if op not in OPS:
        raise AerospikeWriteRefused(f"unknown read op: {op!r}; use one of {', '.join(OPS)}")
    if op != inferred:
        raise AerospikeWriteRefused(f"op {op!r} does not match the keys given (they describe {inferred!r})")
    out = ReadRequest(op=op, namespace=ns, set=st, bins=list(bins), limit=limit)
    if op == "get":
        out.key = _key(request["key"])
    elif op == "batch_get":
        keys = request["keys"]
        if not isinstance(keys, list) or not 1 <= len(keys) <= MAX_KEYS:
            raise AerospikeWriteRefused(f"keys must be a list of 1..{MAX_KEYS} keys")
        out.keys = [_key(k) for k in keys]
    elif op == "query":
        where = request["where"]
        if not isinstance(where, dict) or set(where) - _WHERE_KEYS or "bin" not in where:
            raise AerospikeWriteRefused('where is {"bin": <bin>, "equals": <value>} or {"bin": <bin>, "between": [<lo>, <hi>]}')
        if not isinstance(where["bin"], str) or not _BIN.match(where["bin"]):
            raise AerospikeWriteRefused(f"Invalid bin name: {where['bin']!r}")
        out.where_bin = where["bin"]
        if ("equals" in where) == ("between" in where):
            raise AerospikeWriteRefused("where takes exactly one of equals or between")
        if "equals" in where:
            out.equals = _key(where["equals"])
        else:
            rng = where["between"]
            if not isinstance(rng, list) or len(rng) != 2:
                raise AerospikeWriteRefused("between is a two-item list [lo, hi]")
            lo, hi = _int(rng[0], "between lo"), _int(rng[1], "between hi")
            if lo > hi:
                raise AerospikeWriteRefused("between lo must not exceed hi")
            out.between = (lo, hi)
    elif op == "scan":
        pass
    else:  # pragma: no cover - OPS check above makes this unreachable
        raise AerospikeWriteRefused(f"unknown read op: {op!r}")
    return out


__all__ = ["AerospikeWriteRefused", "OPS", "ReadRequest", "validate_read"]
