"""Read-only allowlist for Vespa requests.

A Vespa connection in Datalic is read-only. Vespa serves reads (``/search/``)
and writes (``/document/v1/``) from the same container, so the guard is
fail-closed on two levels:

1. **Endpoints** (:func:`check_endpoint`): only ``POST /search/``, the
   container health / status pages, and — when a config server URL is given —
   *reads* of the deployed application package's schema files. The whole
   ``/document/v1/`` API (put, update, remove, visit), deploy / prepare /
   activate, and every other path are refused.
2. **The query the model writes** (:func:`validate_query`): one JSON object of
   Query API parameters. Every parameter name must be on the allowlist (or
   under an allowed prefix such as ``ranking.``, ``input.``, ``presentation.``).
   Refused: ``searchChain`` / ``search.chain`` (custom searcher chains can run
   arbitrary code), ``queryProfile`` (stored parameter bundles the guard cannot
   inspect), ``streaming.*`` and unknown names. ``yql`` must be exactly one
   ``select`` statement (YQL has no write statements; this keeps it that way
   and refuses a second statement after ``;``).
"""

from __future__ import annotations

import json
import logging
import re
from typing import Any

from datalic_db_core.read_only import READ_ONLY_ERROR_MSG, ReadOnlyViolationError

logger = logging.getLogger(__name__)

_NAME_RE = re.compile(r"^[A-Za-z_][A-Za-z0-9_]{0,254}$")
_SEG = r"[A-Za-z0-9_-]+"

_READ_ENDPOINTS: tuple[tuple[str, re.Pattern[str]], ...] = tuple(
    (m, re.compile(p)) for m, p in (
        ("POST", r"^/search/$"),
        ("GET", r"^/state/v1/health$"),
        ("GET", r"^/ApplicationStatus$"),
        ("GET", rf"^/application/v2/tenant/{_SEG}/application/{_SEG}/environment/{_SEG}"
                rf"/region/{_SEG}/instance/{_SEG}/content/schemas/$"),
        ("GET", rf"^/application/v2/tenant/{_SEG}/application/{_SEG}/environment/{_SEG}"
                rf"/region/{_SEG}/instance/{_SEG}/content/schemas/[A-Za-z0-9_]+\.sd$"),
    )
)

#: Exact Query API parameter names the model may set.
_PARAMS = frozenset({
    "yql", "query", "hits", "offset", "ranking", "timeout", "trace.level",
    "tracelevel", "collapsefield", "collapsesize", "collapse.summary",
    "hitcountestimate", "groupingSessionCache", "language", "filter", "restrict",
    "sources", "type", "select", "nocache", "noCache", "summary", "format",
    "wand.hits", "dispatch.topKProbability",
})

#: Allowed parameter-name prefixes.
_PREFIXES = ("ranking.", "input.", "rankfeature.", "rankproperty.", "model.",
             "presentation.", "grouping.", "trace.")

#: Refused with a reason (checked first).
REFUSED_PARAMS: dict[str, str] = {
    "searchChain": "custom searcher chains can run arbitrary code",
    "search.chain": "custom searcher chains can run arbitrary code",
    "queryProfile": "stored query profiles cannot be checked",
    "streaming.groupname": "streaming-mode group selection is not allowed",
    "streaming.selection": "streaming-mode document selection is not allowed",
    "streaming.userid": "streaming-mode user selection is not allowed",
}

_SELECT_RE = re.compile(r"^\s*select\s", re.IGNORECASE)


def _refuse(reason: str) -> ReadOnlyViolationError:
    logger.warning("[vespa.read_guard] refused: %s", reason)
    return ReadOnlyViolationError(f"{READ_ONLY_ERROR_MSG} ({reason})")


def check_schema_name(name: Any) -> str:
    """Return ``name`` if it is a plain schema / field name, else raise ValueError."""
    if not isinstance(name, str) or not _NAME_RE.match(name):
        raise ValueError(f"invalid Vespa schema or field name: {name!r}")
    return name


def check_endpoint(method: str, path: str) -> None:
    """Refuse any HTTP call that is not one of the read endpoints."""
    m = (method or "").upper()
    if ".." not in (path or ""):
        for allowed_method, pattern in _READ_ENDPOINTS:
            if m == allowed_method and pattern.match(path or ""):
                return
    raise _refuse(f"{m} {path} is not a read endpoint")


def _strip_strings(yql: str) -> str:
    """YQL with its quoted string literals blanked out (for structure checks)."""
    return re.sub(r'"(?:[^"\\]|\\.)*"|\'(?:[^\'\\]|\\.)*\'', '""', yql)


def check_yql(yql: Any) -> str:
    """Require exactly one ``select`` statement."""
    if not isinstance(yql, str) or not yql.strip():
        raise ValueError('"yql" must be a non-empty select statement')
    if not _SELECT_RE.match(yql):
        raise _refuse("yql must be a single select statement")
    bare = _strip_strings(yql).strip().rstrip(";")
    if ";" in bare:
        raise _refuse("yql must be exactly one statement")
    return yql


def check_param_name(name: str) -> None:
    """Allowlist one Query API parameter name."""
    if name in REFUSED_PARAMS:
        raise _refuse(f"parameter {name!r}: {REFUSED_PARAMS[name]}")
    if name.startswith("streaming."):
        raise _refuse(f"parameter {name!r}: streaming-mode selection is not allowed")
    if name in _PARAMS or name.startswith(_PREFIXES):
        return
    raise _refuse(f"parameter {name!r} is not a read-only Query API parameter")


def validate_query(query: Any) -> dict[str, Any]:
    """Validate the model-written query object; return the body to POST to ``/search/``."""
    if isinstance(query, str):
        try:
            query = json.loads(query)
        except json.JSONDecodeError as e:
            raise ValueError(f"Vespa query must be one JSON object: {e}") from e
    if not isinstance(query, dict):
        raise ValueError('Vespa query must be one JSON object like {"yql": "select ..."}')
    body = dict(query)
    for name in body:
        check_param_name(name)
    if "yql" not in body:
        raise ValueError('Vespa query needs "yql": "select ... from <schema> where ..."')
    check_yql(body["yql"])
    fmt = body.get("format", body.get("presentation.format"))
    if fmt is not None and fmt != "json":
        raise _refuse(f"format={fmt!r}: only json is allowed")
    return body


__all__ = [
    "REFUSED_PARAMS",
    "check_endpoint",
    "check_param_name",
    "check_schema_name",
    "check_yql",
    "validate_query",
]
