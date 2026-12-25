"""Read-only allowlist for LanceDB queries.

LanceDB is an embedded library (or a LanceDB Cloud endpoint): the connector
calls its Python API directly, so "read-only" means the connector only ever
reaches query methods. Fail-closed on two levels:

1. **Operations** (:func:`validate_query`): the model's query object names an
   ``op`` from :data:`OPS` (``search``, ``fts``, ``scan``, ``count``). Every
   table mutation the API offers (``add``, ``delete``, ``update``,
   ``merge_insert``, ``create_table``, ``drop_table``, ``create_index``,
   ``optimize``, ``restore``, ``add_columns`` ...) is refused with a
   read-only error; anything unknown is refused too. Every key of the object
   must be a known parameter of its op.
2. **The ``where`` predicate** (:func:`check_where`): it is a SQL boolean
   expression evaluated by the engine, so it is parsed with sqlglot as the
   ``WHERE`` of a ``SELECT`` and must be exactly that — one statement, no
   subquery, no statement-level node (``INSERT`` / ``DELETE`` / ``DROP`` /
   ``COPY`` / ``SET`` ...) anywhere in the tree, no ``;``. Column lists and
   names are plain identifiers only.

The connector never calls the connection-level SQL entry point
(``execute_query``) — free SQL is not part of this connector's surface.
"""

from __future__ import annotations

import json
import logging
import re
from dataclasses import dataclass
from typing import Any

import sqlglot
from sqlglot import expressions as exp

from datalic_db_core.read_only import READ_ONLY_ERROR_MSG, ReadOnlyViolationError

logger = logging.getLogger(__name__)

_NAME_RE = re.compile(r"^[A-Za-z0-9_][A-Za-z0-9_.-]{0,254}$")
_COLUMN_RE = re.compile(r"^[A-Za-z_][A-Za-z0-9_.]*$")

_COMMON = frozenset({"op", "table", "where", "select", "limit", "offset"})
OPS: dict[str, frozenset[str]] = {
    "search": _COMMON | {"vector", "column", "metric", "prefilter", "nprobes",
                         "refine_factor", "with_vectors", "distance_range"},
    "fts": _COMMON | {"text", "columns", "with_vectors"},
    "scan": _COMMON | {"with_vectors"},
    "count": frozenset({"op", "table", "where"}),
}

METRICS = frozenset({"l2", "cosine", "dot", "hamming"})

WRITE_OPS = frozenset({
    "add", "insert", "delete", "update", "merge_insert", "upsert", "create_table",
    "drop_table", "drop_all_tables", "rename_table", "create_index", "drop_index",
    "optimize", "compact", "cleanup", "restore", "checkout", "add_columns",
    "alter_columns", "drop_columns", "create_scalar_index", "create_fts_index",
    "execute_query", "sql", "create_view", "drop_database",
})

# sqlglot node types that make a "predicate" more than a predicate.
_FORBIDDEN = tuple(
    t for t in (getattr(exp, n, None) for n in (
        "Insert", "Update", "Delete", "Merge", "Create", "Drop", "Alter", "Command",
        "Copy", "Set", "Use", "Transaction", "Commit", "Rollback", "Pragma", "Attach",
        "Detach", "Into", "Lock", "Subquery", "Union", "Except", "Intersect", "With",
    )) if t is not None
)


@dataclass(frozen=True)
class LanceRequest:
    """A query that passed the guard."""

    op: str
    table: str
    params: dict[str, Any]


def _refuse(reason: str) -> ReadOnlyViolationError:
    logger.warning("[lancedb.read_guard] refused: %s", reason)
    return ReadOnlyViolationError(f"{READ_ONLY_ERROR_MSG} ({reason})")


def check_table_name(name: Any) -> str:
    """Return ``name`` if it is a plain table name, else raise ValueError."""
    if not isinstance(name, str) or not _NAME_RE.match(name) or ".." in name:
        raise ValueError(f"invalid LanceDB table name: {name!r}")
    return name


def check_column(name: Any) -> str:
    """Return ``name`` if it is a plain column name, else raise ValueError."""
    if not isinstance(name, str) or not _COLUMN_RE.match(name):
        raise ValueError(f"invalid column name: {name!r}")
    return name


def check_where(predicate: Any) -> str:
    """Require ``predicate`` to be one side-effect-free boolean expression."""
    if not isinstance(predicate, str) or not predicate.strip():
        raise ValueError('"where" must be a non-empty SQL predicate string')
    if ";" in predicate:
        raise _refuse('"where" may not contain ";"')
    try:
        statements = sqlglot.parse(f"SELECT * FROM t WHERE {predicate}")
    except (sqlglot.errors.ParseError, sqlglot.errors.TokenError) as e:
        raise _refuse(f'"where" is not a parseable predicate ({str(e).splitlines()[0][:120]})') from e
    statements = [s for s in statements if s is not None]
    if len(statements) != 1 or not isinstance(statements[0], exp.Select):
        raise _refuse('"where" must be a single predicate')
    root = statements[0]
    for node in root.walk():
        target = node[0] if isinstance(node, tuple) else node
        if target is not root and isinstance(target, exp.Select):
            raise _refuse('"where" may not contain a subquery')
        if isinstance(target, _FORBIDDEN):
            raise _refuse(f'"where" may not contain {type(target).__name__.upper()}')
    extra = sorted(k for k, v in root.args.items()
                   if v and k not in ("expressions", "from", "from_", "where"))
    if extra:
        raise _refuse(f'"where" must be only a predicate (found {extra})')
    return predicate


def validate_query(query: Any) -> LanceRequest:
    """Validate the model-written query object; return the request to run."""
    if isinstance(query, str):
        try:
            query = json.loads(query)
        except json.JSONDecodeError as e:
            raise ValueError(f"LanceDB query must be one JSON object: {e}") from e
    if not isinstance(query, dict):
        raise ValueError('LanceDB query must be one JSON object like {"op": "scan", "table": "<t>"}')
    params = dict(query)
    op = params.get("op", "scan")
    if not isinstance(op, str):
        raise ValueError(f"op must be a string, got {type(op).__name__}")
    if op in WRITE_OPS:
        raise _refuse(f"operation {op!r} writes or runs free SQL")
    if op not in OPS:
        raise ValueError(f"unknown op: {op!r} (expected one of {sorted(OPS)})")
    unknown = sorted(set(params) - OPS[op])
    if unknown:
        raise _refuse(f"parameters {unknown} are not read parameters of {op!r}")
    params.pop("op", None)
    table = params.pop("table", None)
    if table is None:
        raise ValueError('LanceDB query must name its table: {"table": "<table>", ...}')
    check_table_name(table)
    if "where" in params:
        check_where(params["where"])
    for key in ("select", "columns"):
        if key in params:
            cols = params[key]
            if not isinstance(cols, list) or not all(isinstance(c, str) for c in cols):
                raise ValueError(f'"{key}" must be a list of column names')
            for c in cols:
                check_column(c)
    if "column" in params:
        check_column(params["column"])
    if "metric" in params and params["metric"] not in METRICS:
        raise ValueError(f"unknown metric: {params['metric']!r} (expected one of {sorted(METRICS)})")
    if op == "search" and "vector" not in params:
        raise ValueError('search needs "vector": a list of numbers')
    if op == "fts" and not isinstance(params.get("text"), str):
        raise ValueError('fts needs "text": the words to search for')
    return LanceRequest(op=op, table=table, params=params)


__all__ = [
    "LanceRequest",
    "METRICS",
    "OPS",
    "WRITE_OPS",
    "check_column",
    "check_table_name",
    "check_where",
    "validate_query",
]
