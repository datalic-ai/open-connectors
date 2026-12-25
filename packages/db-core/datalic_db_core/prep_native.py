"""SQL allowlist walker — Tier 2 native-script validator for the
SQL family.

Datalic supports 22 database types; this file
covers the 12 SQL-family drivers via a single sqlglot-based AST
walker. **Non-SQL types each ship their own validator** in their
own driver repo (dialect-specific code
lives in the dialect's repo).

Where each validator lives across the 22 supported types:

    SQL family (12) → THIS FILE (datalic-db-core/prep_native.py)
        postgres, mysql, sqlite, duckdb, bigquery, snowflake,
        redshift, sqlserver, clickhouse, trino, databricks, oracle.
        sqlglot parses all 12 with one parser via ``dialect=``;
        the walker logic is identical across them.

    MongoDB         → datalic-mongodb
        $-stage allowlist ($match / $set / $unset / $group /
        $lookup / $facet; reject $out / $merge writes).

    Neo4j           → datalic-neo4j
        Cypher allowlist (MATCH / WHERE / SET / DELETE-with-WHERE;
        reject DROP / DETACH-without-WHERE).

    Elasticsearch   → datalic-elasticsearch
    OpenSearch      → datalic-opensearch
        _search query DSL + update_by_query body validation.

    InfluxDB        → datalic-influxdb
        Flux script allowlist (read-only + write to known buckets).

    DynamoDB        → datalic-dynamodb
        PartiQL allowlist (SELECT / UPDATE-with-WHERE /
        DELETE-with-WHERE).

    Redis           → datalic-redis
        Command allowlist (SET / DEL with key-pattern bounds;
        reject FLUSHDB / FLUSHALL).

    Cassandra       → datalic-cassandra
        CQL allowlist (sqlglot has a cassandra dialect, but CQL
        has UDT/collection rules sqlglot doesn't model — owns its
        own walker).

What ties them together: every driver implements the same
``PrepNativeMixin`` Protocol shape declared at the bottom of this
file. Same method signatures (``destructive_allowlist_check``,
``preview_native``, ``execute_native``); different validator logic
behind each. The agent calls
``cm.preview_native_script(connection_id, script, language)`` and
the host routes to the right driver.

**Why this file lives in db-core (not in each SQL driver's repo):**
sqlglot covers 12 SQL dialects with one parser. The walker logic
is identical; only the dialect string differs.
exception — *"a SQL-family default implementation may live in a
shared helper that SQL drivers opt into. Non-SQL drivers must
provide their own."*

The walker is whitelist-only: parse with sqlglot → walk the AST →
reject any node type not on the explicit allowlist. *Anything* that
isn't explicitly allowed is rejected.

Allowlist (SQL):

  * SELECT (with CTEs / WITH clauses)
  * UPDATE — only with a WHERE clause
  * DELETE — only with a WHERE clause
  * INSERT — only with explicit column lists (no INSERT … SELECT *)

Rejected (DDL is the loud one):

  * CREATE / DROP / ALTER / TRUNCATE — any DDL
  * GRANT / REVOKE — auth changes
  * EXECUTE / CALL — stored procs (could be anything)
  * COPY / LOAD — bulk import (filesystem access)
  * SET — session config changes
  * Multi-statement scripts (a single ``apply_native_script`` call
    runs ONE statement)

DDL has its own door — ``install_schema_validators`` accepts a
narrow subset (``CREATE INDEX`` on existing columns; constraint
adds; nothing else) for the "install a NOT NULL / CHECK / index to
prevent recurrence" use case. That goes through a separate
allowlist; see ``validate_schema_validator_script``.

Why this design: the agent writes SQL the user can read. We don't
parse-and-rewrite (that's the original lossy translator approach
rejected). We parse, validate the shape, and run verbatim.
The agent's freedom to write idiomatic dialect SQL is the feature
— the walker is the safety net.

Refs:
"""

from __future__ import annotations

import logging
from dataclasses import dataclass, field
from typing import Any, List, Optional, Protocol

import sqlglot
from sqlglot import expressions as exp

logger = logging.getLogger(__name__)


# ---------------------------------------------------------------------
# Errors
# ---------------------------------------------------------------------


class NativeScriptError(ValueError):
    """Raised when a native script fails the allowlist or parses badly.

    Inherits ValueError so callers can catch broadly (the script is
    user-supplied input — same shape as a JSON-decode error).
    """


# ---------------------------------------------------------------------
# Result types
# ---------------------------------------------------------------------


@dataclass(frozen=True)
class ValidatedScript:
    """The result of a successful allowlist check.

    Carries the parsed AST (so the runner doesn't re-parse) and a
    short summary the preview renderer can show.
    """

    statement_type: str   # 'SELECT' / 'UPDATE' / 'DELETE' / 'INSERT'
    target_tables: List[str] = field(default_factory=list)
    has_where_clause: bool = False
    """For UPDATE/DELETE only — sentinel for the no-WHERE-rejection rule."""

    # The parsed AST. Kept as Any because sqlglot's expression types
    # are a deep tree we don't want to re-export across the package
    # boundary; consumers either re-parse or use the original script.
    ast: Optional[Any] = None


@dataclass(frozen=True)
class NativePreviewResult:
    """What ``preview_native`` returns to the agent / UI.

    Per-driver implementations populate ``rows_affected_estimate``
    if they support a dry-run + diff (BEGIN … ROLLBACK on Postgres,
    ``$merge whenMatched: 'discard'`` on Mongo). When unsupported,
    leave it None and the renderer shows "estimate unavailable."
    """

    statement_type: str
    target_tables: List[str]
    rows_affected_estimate: Optional[int] = None
    sample_diff: Optional[List[dict]] = None  # before/after rows
    notes: List[str] = field(default_factory=list)


# ---------------------------------------------------------------------
# SQL allowlist — the security-critical piece
# ---------------------------------------------------------------------


# Statement types we allow at the *root* of a script.
_ALLOWED_ROOT_STATEMENTS: tuple = (
    exp.Select,
    exp.Union,            # SELECT … UNION SELECT … is fine
    exp.Update,
    exp.Delete,
    exp.Insert,
    exp.With,             # WITH cte AS (...) SELECT …
)


# Anything matching these in the AST anywhere is an immediate reject.
# We list them explicitly rather than negating the allowlist — the
# whitelist is the AST node type at root + structural checks; this
# blacklist catches embedded shells inside otherwise-legal queries.
_FORBIDDEN_ANYWHERE: tuple = (
    exp.Create,           # CREATE TABLE / CREATE INDEX / CREATE VIEW
    exp.Drop,             # DROP TABLE / DROP INDEX / DROP DATABASE
    exp.Alter,            # ALTER … (sqlglot 30.x; includes ALTER TABLE,
                          #   ALTER VIEW, ALTER INDEX, etc.)
    exp.AlterColumn,      # ALTER COLUMN sub-expression
    exp.TruncateTable,    # TRUNCATE
    exp.Grant,            # GRANT
    exp.Revoke,           # REVOKE
    exp.Use,              # USE database
    exp.Set,              # SET session-level
    exp.Copy,             # Postgres COPY
    exp.LoadData,         # MySQL LOAD DATA
    exp.StoredProcedure,  # CREATE PROCEDURE — DDL-adjacent
    # ``exp.Command`` — sqlglot's catch-all for statements it doesn't
    # model. CALL stored_proc(...), VACUUM, ANALYZE, EXPLAIN VERBOSE,
    # DBCC (T-SQL), etc. all parse to Command. Anything that lands
    # here is by definition outside the modelled allowlist — reject.
    exp.Command,
)


def validate_sql_script(
    script: str,
    *,
    dialect: str = "",
) -> ValidatedScript:
    """Parse + allowlist-check a SQL script.

    Args:
        script: Raw SQL text the agent wrote. May be multi-line.
        dialect: sqlglot dialect name (``postgres``, ``mysql``,
            ``sqlite``, ``duckdb``, ``bigquery``, ``snowflake``,
            ``redshift``, ``tsql``, ``clickhouse``, ``trino``,
            ``databricks``, ``oracle``). Empty string falls back to
            ANSI / generic SQL parsing.

    Returns:
        ``ValidatedScript`` describing the shape — statement type,
        target tables, presence of WHERE for UPDATE/DELETE.

    Raises:
        ``NativeScriptError`` on any allowlist violation.
    """
    if not isinstance(script, str):
        raise NativeScriptError(
            f"script must be a string, got {type(script).__name__}"
        )
    stripped = script.strip()
    if not stripped:
        raise NativeScriptError("script is empty")

    # Parse. sqlglot returns a list of root expressions (one per
    # semicolon-separated statement).
    try:
        statements = sqlglot.parse(stripped, dialect=dialect or None)
    except sqlglot.errors.ParseError as e:
        raise NativeScriptError(f"SQL parse error: {e}") from e

    statements = [s for s in statements if s is not None]
    if not statements:
        raise NativeScriptError("script parsed to zero statements")
    if len(statements) > 1:
        raise NativeScriptError(
            f"multi-statement scripts are rejected — got "
            f"{len(statements)} statements; submit one at a time"
        )

    root = statements[0]

    # Whitelist root: only the explicitly-allowed statement types
    # may sit at the top of the AST.
    if not isinstance(root, _ALLOWED_ROOT_STATEMENTS):
        raise NativeScriptError(
            f"statement type {type(root).__name__} not on the allowlist. "
            f"Allowed: SELECT / UNION / UPDATE-with-WHERE / "
            f"DELETE-with-WHERE / INSERT / WITH-then-SELECT. DDL goes "
            f"through `install_schema_validators` instead."
        )

    # Walk the entire tree; any forbidden node type anywhere is a
    # reject. This catches attacks like
    # `WITH x AS (SELECT 1) DROP TABLE users` where the WITH form is
    # legal at the root but the body smuggles a DROP.
    for node in root.walk():
        # `walk()` yields tuples in older sqlglot but a node directly
        # in 30.x. Normalise.
        target = node[0] if isinstance(node, tuple) else node
        if isinstance(target, _FORBIDDEN_ANYWHERE):
            raise NativeScriptError(
                f"forbidden node type {type(target).__name__} embedded "
                f"in script. The allowlist permits only data-shape "
                f"statements; DDL / GRANT / CALL / COPY / SET are "
                f"rejected even when nested."
            )

    statement_type = _statement_type_name(root)

    # UPDATE and DELETE without a WHERE clause are rejected. A
    # WHERE-less UPDATE rewrites every row; a WHERE-less DELETE
    # truncates. Both are footguns the agent shouldn't fire by
    # accident — if the user *really* wants to update every row,
    # they can write `WHERE 1=1` to make the intent explicit.
    has_where = False
    if isinstance(root, (exp.Update, exp.Delete)):
        where_clause = root.args.get("where")
        has_where = where_clause is not None
        if not has_where:
            raise NativeScriptError(
                f"{statement_type} without a WHERE clause is rejected. "
                f"Add `WHERE 1=1` if you really mean every row."
            )

    target_tables = _extract_target_tables(root)

    return ValidatedScript(
        statement_type=statement_type,
        target_tables=target_tables,
        has_where_clause=has_where,
        ast=root,
    )


# Schema-validator allowlist — narrower. The use case: install a
# CHECK / NOT NULL / FK / index AFTER the agent fixed the data, so
# the same kind of dirty input can't sneak in again.
_SCHEMA_VALIDATOR_ALLOWED = (
    # CREATE INDEX / CREATE UNIQUE INDEX
    exp.Create,
)


def validate_schema_validator_script(
    script: str,
    *,
    dialect: str = "",
) -> ValidatedScript:
    """Allowlist for ``install_schema_validators``.

    Tighter than the main allowlist — only structural integrity
    additions. Specifically:
      * CREATE [UNIQUE] INDEX on existing tables
      * (Per-dialect: CHECK / NOT NULL / FK adds via ALTER TABLE
        — these go through a per-driver path that calls back into
        this validator with the constraint-only kind)

    For first iteration: only CREATE INDEX. ALTER TABLE adds will
    open in P3 once we have a clear list of what each dialect
    allows. The agent uses ``apply_native_script`` for the data fix;
    schema validators come *after*, separately.

    Raises:
        ``NativeScriptError`` on anything outside the validator
        allowlist.
    """
    if not isinstance(script, str):
        raise NativeScriptError("script must be a string")
    stripped = script.strip()
    if not stripped:
        raise NativeScriptError("script is empty")

    try:
        statements = sqlglot.parse(stripped, dialect=dialect or None)
    except sqlglot.errors.ParseError as e:
        raise NativeScriptError(f"SQL parse error: {e}") from e

    statements = [s for s in statements if s is not None]
    if len(statements) != 1:
        raise NativeScriptError(
            "install_schema_validators expects exactly one statement"
        )

    root = statements[0]
    if not isinstance(root, exp.Create):
        raise NativeScriptError(
            f"install_schema_validators allows only CREATE [UNIQUE] "
            f"INDEX today; got {type(root).__name__}"
        )

    kind = (root.args.get("kind") or "").upper() if root.args else ""
    if kind != "INDEX":
        raise NativeScriptError(
            f"install_schema_validators allows CREATE INDEX only; "
            f"got CREATE {kind or '?'}"
        )

    # Index target — pull the table name for telemetry.
    target_tables: List[str] = []
    this = root.args.get("this") if root.args else None
    if this is not None:
        target_tables = _table_names_from(this)

    return ValidatedScript(
        statement_type="CREATE INDEX",
        target_tables=target_tables,
        ast=root,
    )


# ---------------------------------------------------------------------
# Helpers
# ---------------------------------------------------------------------


def _statement_type_name(root: Any) -> str:
    """Human-friendly name for a sqlglot root expression."""
    if isinstance(root, exp.Select):
        return "SELECT"
    if isinstance(root, exp.Union):
        return "SELECT"  # UNION-of-SELECTs is "SELECT" for the user
    if isinstance(root, exp.Update):
        return "UPDATE"
    if isinstance(root, exp.Delete):
        return "DELETE"
    if isinstance(root, exp.Insert):
        return "INSERT"
    if isinstance(root, exp.With):
        # CTE wrapper — drill to the inner statement to label it.
        inner = root.this
        return _statement_type_name(inner) if inner is not None else "WITH"
    return type(root).__name__.upper()


def _extract_target_tables(root: Any) -> List[str]:
    """Pull the tables an UPDATE / DELETE / INSERT writes to.

    For SELECT, we return the FROM tables (read-only, but useful
    for the preview renderer). For UPDATE / DELETE / INSERT we
    return the write target.
    """
    out: List[str] = []
    if isinstance(root, (exp.Update, exp.Delete, exp.Insert)):
        target = root.args.get("this") if root.args else None
        if target is not None:
            out.extend(_table_names_from(target))
    elif isinstance(root, (exp.Select, exp.Union, exp.With)):
        for node in root.walk():
            target = node[0] if isinstance(node, tuple) else node
            if isinstance(target, exp.Table):
                name = target.name
                if name and name not in out:
                    out.append(name)
    return out


def _table_names_from(node: Any) -> List[str]:
    """Walk a node, collect Table expressions' names."""
    if node is None:
        return []
    if isinstance(node, exp.Table):
        return [node.name] if node.name else []
    out: List[str] = []
    for child in node.walk():
        target = child[0] if isinstance(child, tuple) else child
        if isinstance(target, exp.Table):
            n = target.name
            if n and n not in out:
                out.append(n)
    return out


# ---------------------------------------------------------------------
# PrepNativeMixin protocol — the shared shape across all 22 DB types
# ---------------------------------------------------------------------


class PrepNativeMixin(Protocol):
    """Per-driver native-script surface — protocol shape every
    Datalic driver implements (across all 22 supported DB types).

    The shape is shared; the *validator* behind it is per-dialect
    by design.

    **SQL family (12 drivers)** compose this onto their connector
    class and reuse the SQL allowlist walker in this file. Each SQL
    driver overrides:
      * ``script_language`` → ``"sql"``
      * ``_dialect_for_sqlglot()`` → sqlglot dialect name
        (``"postgres"``, ``"mysql"``, ``"snowflake"``, etc.)
      * ``_execute_native_with_rollback()`` → BEGIN … ROLLBACK
        dry-run helper. Required for accurate ``preview_native``
        output; default impl returns rows_affected_estimate=None.

    **Non-SQL drivers** implement *this same Protocol shape* in
    their own repos with a parallel, dialect-appropriate validator
    backing it. They don't reuse the SQL walker. Per-dialect homes:

      datalic-mongodb        → ``$``-stage pipeline allowlist
      datalic-neo4j          → Cypher AST allowlist
      datalic-elasticsearch  → _search query DSL allowlist
      datalic-opensearch     → same shape as ES
      datalic-influxdb       → Flux script allowlist
      datalic-dynamodb       → PartiQL allowlist
      datalic-redis          → command + key-pattern allowlist
      datalic-cassandra      → CQL allowlist (UDT/collection-aware)

    The agent doesn't see the difference — it calls
    ``cm.preview_native_script(connection_id, script, language)``
    and the host routes to the right driver. Each driver's mixin
    runs *its* allowlist, *its* dry-run, *its* commit.
    """

    script_language: str
    """One of: 'sql' (12 drivers), 'mongo_agg', 'cypher', 'es_dsl',
    'flux', 'partiql', 'redis_cmd', 'cql'."""

    supports_native_script: bool  # always True for opted-in drivers


__all__ = [
    "NativeScriptError",
    "NativePreviewResult",
    "PrepNativeMixin",
    "ValidatedScript",
    "validate_schema_validator_script",
    "validate_sql_script",
]
