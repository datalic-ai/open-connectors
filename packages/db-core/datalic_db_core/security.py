"""
Security utilities for all datalic-* database connectors.

Provides:
- Identifier validation (prevent SQL injection via table/schema names)
- Read-only query enforcement (SQL via the AST guard in read_guard.py)
- Path validation (prevent SQLite path traversal)
- Credential scrubbing (prevent password leakage in logs)
"""

from __future__ import annotations

import re
from pathlib import Path
from typing import Iterable

# Single source of truth for destructive SQL keywords. Lives in this
# package (datalic-db-core) — the keyword set is conceptually a SQL-family
# concept and all SQL-family connectors (postgres/mysql/bigquery/...)
# already depend on datalic-db-core. Putting it here keeps the dependency
# graph acyclic.
#
# Non-SQL dialects (Mongo, Redis, Cypher, ES, ...) ship their own native
# enforcement and do not import from here.
from datalic_db_core.read_guard import enforce_read_only_sql, find_denied_key
from datalic_db_core.sql_keywords import DESTRUCTIVE_SQL_KEYWORDS


# ---------------------------------------------------------------------------
# Identifier Validation
# ---------------------------------------------------------------------------
#
# Datalic's primary use case is cleaning dirty CSV / Excel / Sheets data.
# Real-world column names from those sources include "Order Date",
# "Customer Name", "Total ($)", "% Discount", "2024 Revenue", etc. The
# old regex (^[A-Za-z_][A-Za-z0-9_.\-]{0,127}$) rejected every one of
# them, breaking the product's main flow (a report run on a dirty CSV
# failed with "Invalid column name: 'Order Date'" on every column with
# a space).
#
# The validator's job is to block SQL injection, not to enforce the
# old C-style identifier shape. Connectors quote identifiers via
# `_quote(name)` (e.g., DuckDB: `"Order Date"`, MySQL: `\`Order Date\``,
# SQL Server: `[Order Date]`); spaces and most punctuation are fine
# inside quoted identifiers in every dialect we support.
#
# Rejected characters are limited to the ones that break the quoting
# itself or terminate statements:
#
#   "  '  `  [  ]   — would break the surrounding quote
#   ;              — statement terminator
#   \              — escape char in several dialects
#   \x00..\x1f     — control chars + NULL byte
#
# Dialect-specific tools catch destructive keywords separately;
# this layer is the structural injection gate only.

_DANGEROUS_CHARS = set('"\'`;\\[]') | {chr(c) for c in range(32)} | {chr(127)}


def validate_identifier(name: str, label: str = "identifier") -> str:
    """Validate a database identifier (table / schema / column name).

    Accepts any reasonable string the user might encounter in a CSV
    or spreadsheet header — including spaces, parentheses, percent
    signs, dollar signs, currency symbols, and Unicode letters.
    Connectors quote the value before substituting into SQL.

    Raises ``ValueError`` when ``name`` is empty, too long, or
    contains characters that would break identifier quoting (",
    ', `, [, ], ;, \\, control bytes).

    Returns ``name`` unchanged.
    """
    if not isinstance(name, str) or not name:
        raise ValueError(f"Empty {label}")

    if len(name) > 128:
        raise ValueError(f"{label} too long (max 128 chars): {name[:20]}...")

    dangerous_found = _DANGEROUS_CHARS & set(name)
    if dangerous_found:
        # Render a printable list — control chars become \x escapes so
        # the error message is readable.
        rendered = sorted(
            repr(c) if c.isprintable() else f"\\x{ord(c):02x}"
            for c in dangerous_found
        )
        raise ValueError(
            f"Invalid {label}: contains forbidden characters "
            f"{', '.join(rendered)}. Identifiers may include spaces "
            f"and most printable characters; only quote / bracket / "
            f"semicolon / backslash / control bytes are blocked."
        )

    return name


def quote_identifier(name: str, quote_char: str = '"') -> str:
    """
    Quote a database identifier after validation.

    Args:
        name: Pre-validated identifier
        quote_char: Quote character ('"' for PG/Oracle, '`' for MySQL/ClickHouse, '[' for SQL Server)
    """
    # Validate first
    validate_identifier(name)

    if quote_char == "[":
        return f"[{name}]"
    return f"{quote_char}{name}{quote_char}"


# ---------------------------------------------------------------------------
# Read-Only Query Enforcement
# ---------------------------------------------------------------------------
#
# SQL goes through the AST guard in ``datalic_db_core.read_guard``: the
# query is parsed in the connection's dialect, must be exactly one read
# statement, and the whole tree is walked for writes and side-effecting
# functions. The keyword regex that used to live here accepted
# data-modifying CTEs, ``SELECT ... INTO``, ``EXPLAIN ANALYZE <write>``,
# ``COPY``, ``CALL`` and ``DO`` blocks as reads.
#
# Cypher and Flux are not SQL and cannot be parsed by sqlglot. Their
# connectors (datalic-neo4j, datalic-influxdb) own their real enforcement
# and publish it as ``read_only_guard``; callers reach it through
# ``read_guard.enforce_read_only_native``. The keyword patterns below stay
# only as the extra layer those connectors already call through
# ``query_type="cypher" / "flux"``.

_DESTRUCTIVE_KEYWORD_ALT = "|".join(re.escape(k) for k in DESTRUCTIVE_SQL_KEYWORDS)

_DESTRUCTIVE_OBJECT_TYPES_ALT = (
    r"TABLE|DATABASE|SCHEMA|INDEX|VIEW|FUNCTION|PROCEDURE|TRIGGER|USER|ROLE"
)

_NON_SQL_KEYWORD_PATTERNS = [
    rf"^\s*({_DESTRUCTIVE_KEYWORD_ALT})\b",
    r"^\s*SET\s+(ROLE|SESSION\s+AUTHORIZATION)\b",
    rf"\b({_DESTRUCTIVE_KEYWORD_ALT})\s+({_DESTRUCTIVE_OBJECT_TYPES_ALT})\b",
]

_COMPILED_NON_SQL_KEYWORDS = [
    re.compile(p, re.IGNORECASE | re.MULTILINE) for p in _NON_SQL_KEYWORD_PATTERNS
]

# MongoDB stages / operators that write or run server-side JavaScript.
# The mongodb connector owns the full Mongo surface; this set backs the
# legacy ``enforce_read_only_mongo`` entry point.
_MONGO_DENIED_KEYS = frozenset({
    "$out", "$merge", "$where", "$function", "$accumulator",
})

# Redis write commands
REDIS_DANGEROUS_COMMANDS = frozenset({
    "FLUSHDB", "FLUSHALL", "CONFIG SET", "CONFIG REWRITE",
    "DEBUG", "SHUTDOWN", "SLAVEOF", "REPLICAOF",
    "MODULE LOAD", "MODULE UNLOAD", "ACL SETUSER", "ACL DELUSER",
})


def enforce_read_only(
    query: str,
    query_type: str = "sql",
    *,
    dialect: str = "",
    denied_functions: Iterable[str] = (),
) -> None:
    """Enforce read-only mode on a query. Raises ValueError if it is not a read.

    Args:
        query: The query string to check.
        query_type: ``"sql"`` (AST guard), ``"cypher"`` / ``"flux"``
            (keyword layer only — the dialect connector owns the real
            check), or ``"redis_command"``.
        dialect: sqlglot / Datalic dialect name for ``query_type="sql"``.
        denied_functions: the connector's side-effecting SQL functions.

    Raises:
        ReadOnlyQueryError (a ``ValueError``) for SQL that is not one
        read-only statement; ``ValueError`` for the other query types.
    """
    if not query or not query.strip():
        return

    if query_type == "sql":
        enforce_read_only_sql(query, dialect=dialect, denied_functions=denied_functions)
        return

    if query_type == "redis_command":
        cmd = query.strip().split()[0].upper()
        if cmd in REDIS_DANGEROUS_COMMANDS:
            raise ValueError(f"Blocked dangerous Redis command: {cmd}")
        return

    if query_type in ("cypher", "flux"):
        q = query.strip()
        for pattern in _COMPILED_NON_SQL_KEYWORDS:
            if pattern.search(q):
                raise ValueError(
                    f"Read-only mode: destructive operation blocked. "
                    f"Query starts with: {q[:80]}..."
                )
        return

    raise ValueError(f"unknown query_type for read-only enforcement: {query_type!r}")


def enforce_read_only_mongo(pipeline: list[dict] | dict) -> None:
    """Enforce read-only mode on a MongoDB pipeline or filter, at any depth.

    Refuses ``$out`` / ``$merge`` (writes) and ``$where`` / ``$function`` /
    ``$accumulator`` (server-side JavaScript) wherever they appear —
    including inside ``$lookup.pipeline``, ``$facet``, ``$unionWith``
    and ``$expr``.
    """
    hit = find_denied_key(pipeline, _MONGO_DENIED_KEYS)
    if hit:
        key = hit.rsplit(".", 1)[-1]
        raise ValueError(
            f"Read-only mode: MongoDB operator '{key}' blocked (at {hit})."
        )


# ---------------------------------------------------------------------------
# Path Validation (SQLite)
# ---------------------------------------------------------------------------

# Allowed base directories for SQLite databases
_ALLOWED_SQLITE_DIRS: list[Path] = [
    Path.home(),
    Path("/tmp"),
]


def validate_sqlite_path(path: str) -> str:
    """
    Validate SQLite database path to prevent path traversal.

    Allows:
    - ":memory:" (always)
    - Files under user home directory
    - Files under /tmp
    - Relative paths (resolved to cwd)

    Blocks:
    - Paths outside allowed directories
    - System paths (/etc, /var, /usr, /root, /proc, /sys)
    """
    if path == ":memory:":
        return path

    resolved = Path(path).resolve()

    # Block known system directories (resolve symlinks: macOS /etc → /private/etc)
    blocked_raw = ["/etc", "/var/lib", "/usr", "/root", "/proc", "/sys", "/boot", "/dev"]
    blocked = set()
    for b in blocked_raw:
        blocked.add(b)
        try:
            blocked.add(str(Path(b).resolve()))
        except OSError:
            pass

    resolved_str = str(resolved)
    for b in blocked:
        if resolved_str.startswith(b + "/") or resolved_str == b:
            raise ValueError(
                f"SQLite path blocked: cannot access system directory"
            )

    # Must be under an allowed directory
    for allowed in _ALLOWED_SQLITE_DIRS:
        try:
            resolved.relative_to(allowed.resolve())
            return str(resolved)
        except ValueError:
            continue

    # Also allow cwd
    try:
        resolved.relative_to(Path.cwd().resolve())
        return str(resolved)
    except ValueError:
        pass

    raise ValueError(
        f"SQLite path blocked: '{path}' is not under home directory or /tmp"
    )


# ---------------------------------------------------------------------------
# Credential Scrubbing
# ---------------------------------------------------------------------------

_SENSITIVE_KEYS = frozenset({
    "password", "passwd", "pwd", "secret", "token", "api_key", "apikey",
    "access_key", "secret_key", "private_key", "auth_token",
    "aws_secret_access_key", "credentials_json",
})


def scrub_config(config: dict) -> dict:
    """
    Return a copy of config with sensitive values replaced by '***'.

    Use this before logging config dicts.
    """
    scrubbed = {}
    for key, value in config.items():
        if key.lower() in _SENSITIVE_KEYS:
            scrubbed[key] = "***"
        elif isinstance(value, dict):
            scrubbed[key] = scrub_config(value)
        else:
            scrubbed[key] = value
    return scrubbed
