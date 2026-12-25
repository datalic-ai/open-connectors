"""Read guard for DuckDB connections scoped to files and object storage.

Two checks, both on the parsed tree (never on keywords):

1. db-core's AST read-only guard in the ``duckdb`` dialect
   (:func:`datalic_duckdb.read_guard.enforce_duckdb_read_only` plus the
   extra side-effect / escape functions listed here): one statement, a read
   at the root, no write or control node anywhere — so ``COPY``,
   ``ATTACH``, ``INSTALL``, ``LOAD``, ``SET``, ``PRAGMA``, ``EXPORT`` are
   all refused.
2. A path walk: every file-reading function's path argument, every quoted
   table name that looks like a file (DuckDB turns ``FROM 'x.parquet'``
   into a scan), and ``SUMMARIZE '<file>'`` must be a string literal inside
   the connection's :class:`~.path_scope.PathScope`. A table-valued
   function that is neither a scoped file reader nor on a short list of
   harmless generators is refused, so a new extension's reader cannot slip
   past by name.

The DuckDB sandbox the engine applies (``enable_external_access = false``,
``allowed_directories``, ``lock_configuration``) enforces the same roots at
runtime; this guard is what gives the caller a clear refusal before DuckDB
touches storage.
"""

from __future__ import annotations

import logging
import re
from dataclasses import dataclass

import sqlglot
from datalic_db_core.read_guard import (
    ReadOnlyQueryError,
    ReadOnlyStatement,
    enforce_read_only_sql,
)
from sqlglot import exp

from datalic_duckdb.read_guard import SIDE_EFFECT_FUNCTIONS, SQL_DIALECT
from datalic_duckdb.scoped.path_scope import PathScope, PathScopeError

logger = logging.getLogger(__name__)

#: File-reading functions, lowercased → which ``FileFamily`` they belong to.
#: The path is always the first positional argument.
FILE_FUNCTIONS: dict[str, str] = {
    "read_parquet": "files",
    "parquet_scan": "files",
    "parquet_metadata": "files",
    "parquet_schema": "files",
    "parquet_file_metadata": "files",
    "parquet_kv_metadata": "files",
    "read_csv": "files",
    "read_csv_auto": "files",
    "sniff_csv": "files",
    "read_json": "files",
    "read_json_auto": "files",
    "read_ndjson": "files",
    "read_ndjson_auto": "files",
    "read_json_objects": "files",
    "read_ndjson_objects": "files",
    "read_json_objects_auto": "files",
    "read_xlsx": "files",
    "read_text": "files",
    "read_blob": "files",
    "glob": "files",
    "iceberg_scan": "iceberg",
    "iceberg_metadata": "iceberg",
    "iceberg_snapshots": "iceberg",
    "delta_scan": "delta",
}

#: Table-valued functions that read no storage and are always allowed.
SAFE_TABLE_FUNCTIONS: frozenset[str] = frozenset({
    "range", "generate_series", "unnest", "json_each", "json_tree",
    "duckdb_tables", "duckdb_columns", "duckdb_views", "duckdb_schemas",
    "duckdb_databases", "duckdb_types", "duckdb_functions", "duckdb_constraints",
    "duckdb_keywords", "pragma_table_info", "pragma_show",
})

#: Functions refused anywhere on a scoped connection, on top of DuckDB's own
#: read-only list. Each one either runs SQL from a string (escaping the
#: tree walk), reveals configuration / credentials, or reaches a store the
#: scope does not describe. A trailing ``.`` / ``_`` is a prefix entry.
SCOPED_DENIED_FUNCTIONS: frozenset[str] = frozenset({
    "query", "query_table", "json_execute_serialized_sql",
    "from_substrait", "from_substrait_json", "get_substrait", "get_substrait_json",
    "getenv", "current_setting", "duckdb_secrets", "which_secret",
    "duckdb_settings", "duckdb_extensions", "duckdb_temporary_files",
    "load_aws_credentials", "duckdb_secret_types",
    "postgres_scan", "postgres_scan_pushdown", "postgres_query", "postgres_execute",
    "postgres_attach", "mysql_scan", "mysql_query", "mysql_execute", "sqlite_scan",
    "sqlite_attach", "ducklake_snapshots", "ducklake_table_info",
    "http_get", "http_post", "http_head",
})
_DENIED_PREFIXES: tuple[str, ...] = (
    "postgres_", "mysql_", "sqlite_", "ducklake_", "http_", "read_",
    "iceberg_", "delta_", "parquet_", "duckdb_secret",
)

# A quoted table name containing any of these is a file / URL reference.
_PATHLIKE_RE = re.compile(r"[./\\:*?]")
_EXPLAIN_HEAD_RE = re.compile(r"^\s*EXPLAIN\b", re.IGNORECASE)
_EXPLAIN_OPTS_RE = re.compile(r"^\s*\([^)]*\)")
_SHOW_SAFE_RE = re.compile(r"^[\w\s,]*$")


@dataclass(frozen=True)
class ScopedReadPolicy:
    """What a scoped connection's queries may read.

    ``families`` names which file-function families are enabled: ``files``
    (parquet / csv / json / xlsx / text / glob), ``iceberg``, ``delta``. A
    function from a disabled family is refused even with an in-scope path.
    """

    scope: PathScope
    families: frozenset[str] = frozenset({"files"})


def _refuse(reason: str, sql: str) -> ReadOnlyQueryError:
    preview = " ".join(sql.split())[:120]
    logger.warning("[scoped_guard] refused: %s | sql=%r", reason, preview)
    return ReadOnlyQueryError(f"Read-only mode: {reason}. Query: {preview}")


def _func_name(node: exp.Func) -> str:
    if isinstance(node, exp.Anonymous):
        return str(node.name or "").strip('"').lower()
    return node.sql_name().lower()


def _positional_args(node: exp.Func) -> list[exp.Expression]:
    """Positional arguments in call order (named ``k := v`` / ``k = v`` dropped)."""
    args: list[exp.Expression] = []
    this = node.args.get("this")
    if isinstance(this, exp.Expression) and not isinstance(node, exp.Anonymous):
        args.append(this)
    for e in node.args.get("expressions") or []:
        if isinstance(e, (exp.PropertyEQ, exp.EQ, exp.Kwarg)):
            continue
        args.append(e)
    return args


def _named_values(node: exp.Func) -> list[exp.Expression]:
    out: list[exp.Expression] = []
    for e in node.args.get("expressions") or []:
        if isinstance(e, (exp.PropertyEQ, exp.EQ, exp.Kwarg)):
            out.append(e.expression)
    return out


def _literal_paths(arg: exp.Expression, fn: str, sql: str) -> list[str]:
    if isinstance(arg, exp.Literal) and arg.is_string:
        return [arg.this]
    if isinstance(arg, exp.Array) and arg.expressions and all(
        isinstance(e, exp.Literal) and e.is_string for e in arg.expressions
    ):
        return [e.this for e in arg.expressions]
    raise _refuse(
        f"{fn}() needs its path as a string literal (or a list of string literals) "
        f"inside the configured roots — computed paths cannot be verified",
        sql,
    )


def _check_path(policy: ScopedReadPolicy, path: str, sql: str) -> None:
    try:
        policy.scope.check(path)
    except PathScopeError as e:
        raise _refuse(str(e), sql) from e


def _check_file_call(node: exp.Func, name: str, policy: ScopedReadPolicy, sql: str) -> None:
    family = FILE_FUNCTIONS[name]
    if family not in policy.families:
        raise _refuse(f"{name}() is not available on this connection", sql)
    if policy.scope.is_empty:
        raise _refuse(f"{name}() is not available: this connection reads no files", sql)
    args = _positional_args(node)
    if not args:
        raise _refuse(f"{name}() needs a path", sql)
    for path in _literal_paths(args[0], name, sql):
        _check_path(policy, path, sql)
    # Named options must be constants: a subquery there would be a second
    # place to smuggle a path or a scan.
    for value in _named_values(node):
        if value.find(exp.Query) is not None:
            raise _refuse(f"{name}() options must be constants", sql)


def _is_denied(name: str) -> bool:
    if name in SCOPED_DENIED_FUNCTIONS:
        return True
    if name in FILE_FUNCTIONS:
        return False
    return any(name.startswith(p) for p in _DENIED_PREFIXES)


def check_scoped_tree(root: exp.Expression, policy: ScopedReadPolicy, sql: str) -> None:
    """Walk a parsed statement and refuse any out-of-scope storage access."""
    if isinstance(root, exp.Summarize):
        target = root.this
        if isinstance(target, exp.Literal) and target.is_string:
            _check_path(policy, target.this, sql)
    for node in root.walk():
        node = node[0] if isinstance(node, tuple) else node
        if isinstance(node, exp.Func):
            name = _func_name(node)
            if name in FILE_FUNCTIONS:
                _check_file_call(node, name, policy, sql)
            elif _is_denied(name):
                raise _refuse(f"function {name}() is not allowed on this connection", sql)
        if isinstance(node, exp.Table):
            source = node.this
            if isinstance(source, exp.Func):
                name = _func_name(source)
                if name not in FILE_FUNCTIONS and name not in SAFE_TABLE_FUNCTIONS:
                    raise _refuse(
                        f"table function {name}() is not allowed on this connection", sql,
                    )
            elif isinstance(source, exp.Identifier):
                if _PATHLIKE_RE.search(source.name or ""):
                    if policy.scope.is_empty:
                        raise _refuse(
                            f"{source.name!r} looks like a file path; this connection "
                            f"reads no files",
                            sql,
                        )
                    _check_path(policy, source.name, sql)
            elif isinstance(source, exp.Literal) and source.is_string:
                _check_path(policy, source.this, sql)


def enforce_scoped_read(
    sql: str, policy: ScopedReadPolicy, *, extra_denied: frozenset[str] = frozenset(),
) -> ReadOnlyStatement:
    """Refuse ``sql`` unless it is one read-only DuckDB statement within ``policy``.

    Raises :class:`~datalic_db_core.read_guard.ReadOnlyQueryError` (a
    ``ValueError``) with the reason; returns the accepted statement.
    """
    statement = enforce_read_only_sql(
        sql,
        dialect=SQL_DIALECT,
        denied_functions=SIDE_EFFECT_FUNCTIONS | SCOPED_DENIED_FUNCTIONS | extra_denied,
    )
    root = statement.root
    if isinstance(root, exp.Command):
        verb = str(root.this or "").upper()
        raw_body = root.expression
        body = raw_body.name if isinstance(raw_body, exp.Expression) else str(raw_body or "")
        if verb == "SHOW":
            if not _SHOW_SAFE_RE.match(body or ""):
                raise _refuse("SHOW may only name catalog objects on this connection", sql)
            return statement
        if verb == "EXPLAIN":
            inner = _EXPLAIN_HEAD_RE.sub("", sql, count=1)
            inner = _EXPLAIN_OPTS_RE.sub("", inner, count=1)
            try:
                parsed = sqlglot.parse_one(inner, dialect=SQL_DIALECT)
            except (sqlglot.errors.ParseError, sqlglot.errors.TokenError) as e:
                raise _refuse("the explained statement could not be parsed", sql) from e
            check_scoped_tree(parsed, policy, sql)
            return statement
        raise _refuse(f"statement {verb} is not allowed on this connection", sql)
    check_scoped_tree(root, policy, sql)
    return statement


def direct_storage_reads(sql: str) -> list[str]:
    """Every place ``sql`` reads storage itself rather than a catalog object.

    A file-reading function call, a quoted path used as a table
    (``FROM 'x.csv'``, ``FROM "data/*.parquet"``) and ``SUMMARIZE '<file>'``.
    The governed path refuses these: the access policy is applied to the
    catalog views, so a direct read would bypass it. An unparsable query
    reports itself (the read guard refuses it anyway) — never an empty,
    permissive answer.
    """
    try:
        root = sqlglot.parse_one(sql, dialect=SQL_DIALECT)
    except (sqlglot.errors.ParseError, sqlglot.errors.TokenError):
        return ["an unparsable statement"]
    if root is None:
        return []
    found: list[str] = []
    if isinstance(root, exp.Summarize):
        target = root.this
        if isinstance(target, exp.Literal) and target.is_string:
            found.append(repr(target.this))
    for node in root.walk():
        node = node[0] if isinstance(node, tuple) else node
        if isinstance(node, exp.Func):
            name = _func_name(node)
            if name in FILE_FUNCTIONS:
                found.append(f"{name}()")
        if isinstance(node, exp.Table):
            source = node.this
            if isinstance(source, exp.Identifier) and _PATHLIKE_RE.search(source.name or ""):
                found.append(repr(source.name))
            elif isinstance(source, exp.Literal) and source.is_string:
                found.append(repr(source.this))
    return list(dict.fromkeys(found))


def referenced_table_names(sql: str) -> set[str]:
    """Table names a query references (unqualified CTE names excluded), lowercased.

    Used by the engine to create catalog views on demand. Never raises:
    an unparsable query simply references nothing (the guard refuses it).
    """
    try:
        root = sqlglot.parse_one(sql, dialect=SQL_DIALECT)
    except (sqlglot.errors.ParseError, sqlglot.errors.TokenError):
        return set()
    if root is None:
        return set()
    ctes = {c.alias_or_name.lower() for c in root.find_all(exp.CTE)}
    names: set[str] = set()
    for table in root.find_all(exp.Table):
        if isinstance(table.this, exp.Identifier):
            name = (table.name or "").lower()
            # A CTE shadows only unqualified references: ``main.x`` inside a
            # CTE named ``x`` (the governed scoped read) is the catalog object.
            if name and (table.db or name not in ctes):
                names.add(name if not table.db else f"{table.db.lower()}.{name}")
    return names


__all__ = [
    "FILE_FUNCTIONS",
    "SAFE_TABLE_FUNCTIONS",
    "SCOPED_DENIED_FUNCTIONS",
    "ScopedReadPolicy",
    "check_scoped_tree",
    "direct_storage_reads",
    "enforce_scoped_read",
    "referenced_table_names",
]
