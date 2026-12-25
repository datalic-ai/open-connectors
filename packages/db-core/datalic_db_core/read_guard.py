"""AST-based read-only guard for the SQL family.

Every SQL-family connector runs a query the agent (or an SDK caller)
wrote on a connection that promised to be read-only. Before this module,
that promise rested on keyword matching: a regex looked for ``DROP`` /
``DELETE`` / ... at the start of the text. Keyword matching cannot see
structure, so all of these slipped through as "reads":

* ``WITH d AS (DELETE FROM orders RETURNING *) SELECT * FROM d`` —
  a data-modifying CTE behind a SELECT.
* ``EXPLAIN ANALYZE DELETE FROM t`` — ANALYZE really runs the DELETE.
* ``SELECT * INTO copy FROM t`` — creates a table.
* ``COPY t TO PROGRAM '...'`` / ``CALL p()`` / ``DO $$ ... $$`` —
  statements that are not DML keywords at all.
* ``SELECT pg_terminate_backend(...)`` — a side effect wearing a SELECT.

The guard here parses the text with sqlglot in the connection's dialect
and decides on the tree, not the text:

1. The text must parse. Anything sqlglot cannot parse is refused — a
   statement we cannot read is a statement we cannot vouch for.
2. Exactly one statement. ``SELECT 1; DROP TABLE t`` is refused.
3. The root must be a read: SELECT (including WITH ... SELECT),
   UNION / INTERSECT / EXCEPT, VALUES, a parenthesised query, SHOW,
   DESCRIBE, SUMMARIZE, or EXPLAIN without ANALYZE whose body is
   itself a read.
4. The whole tree is walked. Any write or control node anywhere —
   INSERT / UPDATE / DELETE / MERGE inside a CTE, SELECT ... INTO,
   row locks (FOR UPDATE), COPY, SET, transaction control, opaque
   commands — is refused.
5. Every function call is checked against a denylist of side-effecting
   functions: a small generic set here plus the connector's own
   dialect list (sequence bumps, sleeps, backend kills, file and
   network access). Dialect lists live in each connector's package —
   this module is the mechanism, the connector owns its vocabulary.

The guard is one layer. Connectors that can also ask the database
itself for a read-only session (Postgres ``READ ONLY`` transactions,
MySQL ``START TRANSACTION READ ONLY``, SQLite ``query_only``) do so as
defence in depth; the guard is what protects the engines that cannot.
"""

from __future__ import annotations

import logging
import re
from dataclasses import dataclass
from typing import Any, Iterable

import sqlglot
from sqlglot import expressions as exp

logger = logging.getLogger(__name__)


class ReadOnlyQueryError(ValueError):
    """Raised when a query is not provably a single read-only statement.

    Subclasses ``ValueError`` so existing callers that caught the old
    keyword guard's ``ValueError`` keep working unchanged.
    """


#: Functions whose name means a side effect in several SQL dialects at
#: once. Connector packages extend this with their own dialect's list.
GENERIC_SIDE_EFFECT_FUNCTIONS: frozenset[str] = frozenset({
    "sleep",    # MySQL / MariaDB / ClickHouse: stalls a worker
    "nextval",  # Postgres family / DuckDB: advances a sequence
    "setval",   # Postgres family / DuckDB: rewrites a sequence
})

# Connection-type names Datalic uses → sqlglot dialect names. A name
# that is already a sqlglot dialect passes through unchanged.
_DIALECT_ALIASES: dict[str, str] = {
    "": "",
    "sql": "",
    "ansi": "",
    "generic": "",
    "generic-sql": "",
    "postgresql": "postgres",
    "cockroachdb": "postgres",
    "timescaledb": "postgres",
    "supabase": "postgres",
    "neon": "postgres",
    "mariadb": "mysql",
    "duckdb-file": "duckdb",  # the agent's file-backed exec tool
    "sqlserver": "tsql",
    "mssql": "tsql",
    # Wire-compatible wrapper keys parse in their family's dialect.
    "tidb": "mysql",
    "singlestore": "mysql",
    "planetscale": "mysql",
    "starrocks": "mysql",
    "doris": "mysql",
    "aurora-mysql": "mysql",
    "yugabytedb": "postgres",
    "greenplum": "postgres",
    "alloydb": "postgres",
    "aurora-postgres": "postgres",
    "synapse": "tsql",
    "fabric": "tsql",
    "motherduck": "duckdb",
    # Engines whose SQL is a close relative of a sqlglot dialect.
    "spanner": "bigquery",   # Spanner GoogleSQL
    "timestream": "trino",   # Timestream for LiveAnalytics SQL (Presto/Trino-based)
    "impala": "hive",        # Impala SQL (HiveQL family)
    # Files and lakes run on a scoped DuckDB engine.
    "files": "duckdb",
    "objectstore": "duckdb",
    "s3": "duckdb",
    "gcs": "duckdb",
    "azureblob": "duckdb",
    "iceberg": "duckdb",
    "delta": "duckdb",
    "googlesheets": "duckdb",
}


def _sqlglot_dialect_names() -> frozenset[str]:
    from sqlglot.dialects.dialect import Dialect

    return frozenset(name for name in Dialect.classes if name)


def resolve_sql_dialect(name: str | None) -> str:
    """Map a Datalic connection-type name to a sqlglot dialect name.

    Accepts sqlglot names (``postgres``, ``tsql``) and Datalic names
    (``postgresql``, ``sqlserver``, ``mariadb``). Empty / ``None`` /
    ``generic-sql`` mean sqlglot's generic ANSI parser.

    Raises ``ValueError`` for a name that is neither — guessing a parser
    for an unknown engine would make the guard's verdict meaningless.
    """
    key = (name or "").strip().lower()
    if key in _DIALECT_ALIASES:
        return _DIALECT_ALIASES[key]
    if key in _sqlglot_dialect_names():
        return key
    raise ValueError(f"unknown SQL dialect for the read-only guard: {name!r}")


# Root statement types that read and nothing else. Everything else at the
# root is refused (allowlist, not denylist).
_READ_ROOTS: tuple[type, ...] = tuple(
    cls
    for cls in (
        getattr(exp, "Select", None),
        getattr(exp, "SetOperation", None),  # UNION / INTERSECT / EXCEPT
        getattr(exp, "Union", None),
        getattr(exp, "Intersect", None),
        getattr(exp, "Except", None),
        getattr(exp, "Values", None),
        getattr(exp, "Subquery", None),       # (SELECT ...)
        getattr(exp, "Show", None),
        getattr(exp, "Describe", None),       # DESCRIBE / MySQL EXPLAIN
        getattr(exp, "Summarize", None),      # DuckDB SUMMARIZE
    )
    if cls is not None
)

# Node types refused anywhere in the tree, with the word used in the
# refusal message. getattr keeps the guard importable across sqlglot
# minor versions that add or rename a class.
_FORBIDDEN_NODE_NAMES: dict[str, str] = {
    "Insert": "INSERT",
    "Update": "UPDATE",
    "Delete": "DELETE",
    "Merge": "MERGE",
    "Create": "CREATE",
    "Drop": "DROP",
    "Alter": "ALTER",
    "AlterColumn": "ALTER",
    "TruncateTable": "TRUNCATE",
    "Grant": "GRANT",
    "Revoke": "REVOKE",
    "Use": "USE",
    "Set": "SET",
    "Copy": "COPY",
    "LoadData": "LOAD DATA",
    "Command": "an unmodelled command",
    "Transaction": "transaction control",
    "Commit": "transaction control",
    "Rollback": "transaction control",
    "Pragma": "PRAGMA",
    "Attach": "ATTACH",
    "Detach": "DETACH",
    "Install": "INSTALL",
    "Analyze": "ANALYZE",
    "Comment": "COMMENT",
    "Execute": "EXECUTE",
    "ExecuteSql": "EXECUTE",
    "Export": "EXPORT",
    "Declare": "DECLARE",
    "Kill": "KILL",
    "Refresh": "REFRESH",
    "Cache": "CACHE",
    "Uncache": "UNCACHE",
    "StoredProcedure": "a stored procedure",
    "Put": "PUT",
    "Get": "GET",
    "Into": "SELECT ... INTO",
    "Lock": "a row lock (FOR UPDATE / FOR SHARE)",
    # Hive / Spark / Databricks ``SELECT TRANSFORM(...) USING '<program>'``
    # pipes every row through an arbitrary program on the cluster — a shell
    # command wearing a SELECT. (The higher-order ``transform(array, x -> ...)``
    # function is a different node, ``Transform``, and stays allowed.)
    "QueryTransform": "SELECT TRANSFORM ... USING (it runs an external program)",
}
_FORBIDDEN_NODES: tuple[tuple[type, str], ...] = tuple(
    (getattr(exp, cls_name), label)
    for cls_name, label in _FORBIDDEN_NODE_NAMES.items()
    if getattr(exp, cls_name, None) is not None
)
_FORBIDDEN_TYPES: tuple[type, ...] = tuple(cls for cls, _ in _FORBIDDEN_NODES)

# Leading EXPLAIN options, as they appear across Postgres, MySQL, DuckDB,
# SQLite, Snowflake, ClickHouse, Trino and Databricks. Any option that
# spells ANALYZE executes the statement and is refused.
_EXPLAIN_OPTION_RE = re.compile(
    r"""^\s*(
        ANALY[SZ]E | VERBOSE | EXTENDED | FORMATTED | CODEGEN | COST
      | LOGICAL | DISTRIBUTED | IO | VALIDATE | AST | SYNTAX | PIPELINE
      | ESTIMATE | QUERY\s+TREE | QUERY\s+PLAN | PLAN
      | USING\s+\w+
      | FORMAT\s*=\s*\w+ | FORMAT\s+\w+
      | TYPE\s+\w+
    )\b""",
    re.IGNORECASE | re.VERBOSE,
)
_SHOW_BODY_RE = re.compile(r"^[\w\s.,\"'`=*%$-]*$")


@dataclass(frozen=True)
class ReadOnlyStatement:
    """A statement the guard accepted.

    Carries the parsed tree so a connector can reuse it (for example to
    decide whether the statement already has a top-level row limit)
    without parsing twice.
    """

    sql: str
    dialect: str
    kind: str
    root: Any

    @property
    def has_row_limit(self) -> bool:
        """True when the top-level statement already caps its rows.

        Only the outermost LIMIT / FETCH FIRST / TOP counts — a LIMIT
        inside a subquery or a string literal does not cap the result.
        """
        return statement_has_row_limit(self.root)


def statement_has_row_limit(root: Any) -> bool:
    """Return True when ``root`` (a sqlglot tree) has a top-level row cap.

    Checks the root's own ``limit`` / ``fetch`` arguments (sqlglot stores
    ``LIMIT n``, ``FETCH FIRST n ROWS`` and T-SQL ``TOP n`` there). A
    parenthesised query is unwrapped one level at a time.
    """
    node = root
    while isinstance(node, exp.Subquery) and not (
        node.args.get("limit") or node.args.get("fetch")
    ):
        node = node.this
    if not isinstance(node, exp.Expression):
        return False
    return bool(node.args.get("limit") or node.args.get("fetch"))


def _refuse(reason: str, sql: str) -> ReadOnlyQueryError:
    preview = " ".join(sql.split())[:120]
    logger.warning("[read_guard] refused: %s | sql=%r", reason, preview)
    return ReadOnlyQueryError(f"Read-only mode: {reason}. Query: {preview}")


def _function_names(node: exp.Func, dialect: str) -> set[str]:
    """Every spelling a denylist entry could use for this call, lowercased.

    Covers the bare name (``pg_sleep``), sqlglot's canonical name for a
    typed function, and the package-qualified name when the call is
    written ``pkg.fn(...)`` (``dbms_pipe.receive_message``).
    """
    names: set[str] = set()
    if isinstance(node, exp.Anonymous):
        base = str(node.name or "")
    else:
        base = node.sql_name()
        names.add(node.key.lower())
    base = base.strip('"`[]').lower()
    if base:
        names.add(base)
    parent = node.parent
    if isinstance(parent, exp.Dot) and parent.expression is node and base:
        qualifier = parent.this.sql(dialect=dialect or None)
        qualifier = qualifier.replace('"', "").replace("`", "").replace("[", "").replace("]", "")
        names.add(f"{qualifier.lower()}.{base}")
    return names


def _matches_denied(names: set[str], denied: frozenset[str]) -> str | None:
    for name in names:
        if name in denied:
            return name
        # Package prefixes: an entry ending in "." denies every function
        # in that package (``utl_http.`` covers ``utl_http.request``).
        for entry in denied:
            if entry.endswith(".") and name.startswith(entry):
                return name
            # A qualified name also matches its bare denylist entry:
            # ``pg_catalog.pg_sleep`` is ``pg_sleep``.
            if "." in name and name.rsplit(".", 1)[1] == entry:
                return name
    return None


def _split_explain(body: str, sql: str) -> str:
    """Strip EXPLAIN options from ``body`` and return the explained query.

    Refuses when any option is ANALYZE / ANALYSE — those variants execute
    the statement rather than plan it.
    """
    rest = body.strip()
    if rest.startswith("("):
        depth = 0
        for i, ch in enumerate(rest):
            if ch == "(":
                depth += 1
            elif ch == ")":
                depth -= 1
                if depth == 0:
                    options = rest[1:i]
                    if re.search(r"\banaly[sz]e\b", options, re.IGNORECASE):
                        raise _refuse("EXPLAIN ANALYZE executes the statement", sql)
                    rest = rest[i + 1:].strip()
                    break
        else:
            raise _refuse("EXPLAIN option list is not closed", sql)
    while True:
        match = _EXPLAIN_OPTION_RE.match(rest)
        if not match:
            break
        if re.match(r"analy[sz]e", match.group(1), re.IGNORECASE):
            raise _refuse("EXPLAIN ANALYZE executes the statement", sql)
        rest = rest[match.end():].strip()
    return rest


def _check_tree(
    root: exp.Expression, sql: str, dialect: str, denied: frozenset[str],
) -> None:
    for node in root.walk():
        target = node[0] if isinstance(node, tuple) else node
        if isinstance(target, _FORBIDDEN_TYPES):
            for cls, label in _FORBIDDEN_NODES:
                if isinstance(target, cls):
                    raise _refuse(f"{label} is not allowed on a read-only connection", sql)
        if isinstance(target, exp.Func):
            hit = _matches_denied(_function_names(target, dialect), denied)
            if hit:
                raise _refuse(
                    f"function {hit}() has side effects and is blocked on a "
                    f"read-only connection",
                    sql,
                )


def _guard_root(
    root: exp.Expression, sql: str, dialect: str, denied: frozenset[str], depth: int,
) -> str:
    """Validate one parsed root statement; return its kind for the caller."""
    if isinstance(root, exp.Command):
        verb = str(root.this or "").upper()
        body = root.expression.name if isinstance(root.expression, exp.Expression) else ""
        if verb == "EXPLAIN" and depth == 0:
            explained = _split_explain(body, sql)
            if not explained:
                raise _refuse("EXPLAIN has no statement to explain", sql)
            inner = _parse_single(explained, sql, dialect)
            _guard_root(inner, sql, dialect, denied, depth + 1)
            return "EXPLAIN"
        if verb == "SHOW" and _SHOW_BODY_RE.match(body or ""):
            return "SHOW"
        raise _refuse(
            f"statement {verb or 'command'} is not allowed on a read-only connection "
            f"(only SELECT / WITH / VALUES / SHOW / DESCRIBE / EXPLAIN are reads)",
            sql,
        )

    if not isinstance(root, _READ_ROOTS):
        raise _refuse(
            f"statement {type(root).__name__.upper()} is not allowed on a read-only "
            f"connection (only SELECT / WITH / VALUES / SHOW / DESCRIBE / EXPLAIN are reads)",
            sql,
        )
    if isinstance(root, exp.Describe):
        style = str(root.args.get("style") or "").upper()
        if "ANALY" in style:
            raise _refuse("EXPLAIN ANALYZE executes the statement", sql)
    _check_tree(root, sql, dialect, denied)
    if isinstance(root, exp.Describe):
        return "DESCRIBE"
    if isinstance(root, getattr(exp, "Show", ())):
        return "SHOW"
    return "SELECT"


def _parse_single(text: str, sql: str, dialect: str) -> exp.Expression:
    try:
        statements = sqlglot.parse(text, dialect=dialect or None)
    except (sqlglot.errors.ParseError, sqlglot.errors.TokenError) as e:
        raise _refuse(
            f"the query could not be parsed as {dialect or 'SQL'}, so it cannot be "
            f"verified as read-only ({str(e).splitlines()[0][:160]})",
            sql,
        ) from e
    statements = [s for s in statements if s is not None]
    if not statements:
        raise _refuse("the query is empty", sql)
    if len(statements) > 1:
        raise _refuse(
            f"exactly one statement is allowed, got {len(statements)}", sql,
        )
    return statements[0]


def enforce_read_only_sql(
    sql: str,
    *,
    dialect: str = "",
    denied_functions: Iterable[str] = (),
) -> ReadOnlyStatement:
    """Refuse ``sql`` unless it is exactly one read-only statement.

    Args:
        sql: The query text as the caller will send it.
        dialect: sqlglot dialect or Datalic connection-type name
            (``postgres`` / ``postgresql``, ``mysql``, ``sqlite``,
            ``duckdb``, ``snowflake``, ``bigquery``, ``tsql`` /
            ``sqlserver``, ``oracle``, ``clickhouse``, ``trino``, ...).
            Empty means sqlglot's generic parser.
        denied_functions: The connector's dialect-specific side-effecting
            functions, lowercased. A trailing ``.`` denies a whole package
            (``utl_http.``). Added to :data:`GENERIC_SIDE_EFFECT_FUNCTIONS`.

    Returns:
        The accepted statement, with its parsed tree.

    Raises:
        ReadOnlyQueryError: the query does not parse, holds more than one
            statement, is not a read at its root, contains a write /
            control node anywhere, or calls a denied function.
        ValueError: ``dialect`` is not a known SQL dialect.
    """
    if not isinstance(sql, str):
        raise ReadOnlyQueryError(
            f"Read-only mode: SQL must be a string, got {type(sql).__name__}"
        )
    if not sql.strip():
        raise ReadOnlyQueryError("Read-only mode: the query is empty")
    resolved = resolve_sql_dialect(dialect)
    denied = GENERIC_SIDE_EFFECT_FUNCTIONS | frozenset(
        f.strip().lower() for f in denied_functions if f and f.strip()
    )
    root = _parse_single(sql, sql, resolved)
    kind = _guard_root(root, sql, resolved, denied, depth=0)
    return ReadOnlyStatement(sql=sql, dialect=resolved, kind=kind, root=root)


def is_read_only_sql(
    sql: str,
    *,
    dialect: str = "",
    denied_functions: Iterable[str] = (),
) -> bool:
    """Boolean form of :func:`enforce_read_only_sql` (True = accepted)."""
    try:
        enforce_read_only_sql(sql, dialect=dialect, denied_functions=denied_functions)
    except ReadOnlyQueryError:
        return False
    return True


def find_denied_key(payload: Any, denied_keys: frozenset[str], path: str = "$") -> str | None:
    """Walk a JSON-shaped payload at any depth; return the path of the first
    dict key in ``denied_keys``, or None.

    The mechanism non-SQL connectors use to validate nested query
    documents (Mongo pipelines inside ``$lookup`` / ``$facet`` /
    ``$unionWith``, Elasticsearch bodies). The key vocabulary belongs to
    the connector; this function only walks.
    """
    if isinstance(payload, dict):
        for key, value in payload.items():
            here = f"{path}.{key}"
            if isinstance(key, str) and key in denied_keys:
                return here
            hit = find_denied_key(value, denied_keys, here)
            if hit:
                return hit
    elif isinstance(payload, (list, tuple)):
        for i, item in enumerate(payload):
            hit = find_denied_key(item, denied_keys, f"{path}[{i}]")
            if hit:
                return hit
    return None


def native_read_guard(dialect: str, connector: Any = None) -> Any:
    """The dialect connector's own read guard for non-SQL query text, or None.

    Cypher, Flux and the other native query languages cannot be parsed
    here, so their write detection lives in the dialect's connector package and is published as the connector's
    ``read_only_guard`` attribute: a callable taking the query that raises
    on anything it cannot prove is a read. This function finds that guard —
    on ``connector`` (a class or instance) when given, otherwise on the
    dialect's connector in :class:`~datalic_db_core.registry.ConnectorRegistry`.
    """
    guard = getattr(connector, "read_only_guard", None) if connector is not None else None
    if guard is None:
        from datalic_db_core.registry import ConnectorRegistry

        registered = ConnectorRegistry.get((dialect or "").strip().lower())
        guard = getattr(registered, "read_only_guard", None) if registered is not None else None
    return guard if callable(guard) else None


def enforce_read_only_native(
    query: Any,
    dialect: str,
    *,
    connector: Any = None,
    required: bool = False,
) -> bool:
    """Refuse a native (non-SQL) query unless the dialect's own guard passes it.

    The one entry point for Cypher / Flux / ... write detection, so the
    vocabulary is implemented once — in the dialect's connector — and
    reached the same way everywhere.

    Returns True when a dialect guard ran and accepted ``query``, False when
    no guard is registered for ``dialect`` and ``required`` is False.

    Raises:
        ReadOnlyQueryError: the guard refused the query (its reason is kept),
            or ``required`` is True and no guard is installed for the
            dialect (fail closed: a query nobody can check is not a read).
    """
    guard = native_read_guard(dialect, connector)
    if guard is None:
        if required:
            raise ReadOnlyQueryError(
                f"Read-only mode: no read-only guard is installed for {dialect!r}, "
                f"so the query cannot be proven read-only"
            )
        return False
    try:
        guard(query)
    except ReadOnlyQueryError:
        raise
    except Exception as e:  # noqa: BLE001 - any failure to vouch is a refusal (fail closed)
        logger.warning("[read_guard] %s guard refused: %s", dialect, e)
        raise ReadOnlyQueryError(str(e) or f"Read-only mode: {dialect} query refused") from e
    return True


__all__ = [
    "GENERIC_SIDE_EFFECT_FUNCTIONS",
    "ReadOnlyQueryError",
    "ReadOnlyStatement",
    "enforce_read_only_native",
    "enforce_read_only_sql",
    "find_denied_key",
    "is_read_only_sql",
    "native_read_guard",
    "resolve_sql_dialect",
    "statement_has_row_limit",
]
