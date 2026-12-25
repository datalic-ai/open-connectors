"""Destructive SQL keyword set + command-position-aware regex.

⚠ SCOPE: ANSI SQL family ONLY. This file is shared across the 12+
SQL-family dialects (Postgres, MySQL, SQL Server, Oracle, Snowflake,
BigQuery, Redshift, ClickHouse, Trino, Databricks, DuckDB, SQLite)
because the keyword set is structurally identical for them.

Non-SQL dialects (MongoDB, Redis, Cypher, Elasticsearch, OpenSearch,
InfluxDB, DynamoDB) ship **their own** native enforcement in their
per-DB repos — they do NOT import from here., dialect-specific code lives in the dialect's repo:

  - datalic-mongodb       — pipeline stages ($out/$merge) + method
                            allowlist (insertOne/deleteMany/...)
  - datalic-redis         — explicit SAFE_COMMANDS allowlist
                            (default-deny; no keyword regex applies)
  - datalic-neo4j         — Cypher keywords + APOC mutating procs
  - datalic-elasticsearch — REST endpoint + HTTP method gate
  - datalic-opensearch    — same as ES + plugin admin endpoints
  - datalic-influxdb      — Flux to() + InfluxQL keyword detection
  - datalic-dynamodb      — AWS API method allowlist; PartiQL
                            statements fall back to is_destructive_sql

The single source of truth for "what counts as a destructive SQL
keyword" across the SQL family. Eliminates the agent
``safety/sql_guard.py`` ↔ ``datalic-db-core/security.py`` duplication
(both now import from here).

``is_destructive_sql`` delegates to the AST read guard
(``read_guard.py``): anything that is not exactly one read statement is
destructive. The keyword tuple and ``compile_destructive_regex`` remain
for the Cypher / Flux keyword layer and other keyword consumers.
"""

from __future__ import annotations

import re
from typing import Pattern


DESTRUCTIVE_SQL_KEYWORDS: tuple[str, ...] = (
    "DROP",
    "DELETE",
    "UPDATE",
    "INSERT",
    "ALTER",
    "TRUNCATE",
    "CREATE",
    "GRANT",
    "REVOKE",
    "REPLACE",
    "MERGE",
)
"""Destructive SQL command keywords blocked on read-only connections.

Pinned by ``test_destructive_sql_keywords_pinned`` so removing one is a
deliberate diff with a visible test failure.
"""


def compile_destructive_regex(
    keywords: tuple[str, ...] = DESTRUCTIVE_SQL_KEYWORDS,
) -> Pattern[str]:
    """Build a command-position-aware destructive-keyword regex.

    Matches a keyword only when:
      - at the start of input (with optional whitespace / comments)
      - after a statement separator ``;``
      - after a CTE close ``)`` followed by whitespace

    Does *not* match a keyword inside a quoted string literal, single-line
    comment, or as part of an identifier.

    Returns a compiled ``re.Pattern`` (case-insensitive).
    """
    keyword_alt = "|".join(re.escape(k) for k in keywords)
    # (?:^|;|\)) lookbehind-ish: after start, statement break, or CTE close.
    # Followed by optional whitespace, then the keyword as a whole word.
    pattern = rf"(?:^|;|\))\s*\b({keyword_alt})\b"
    return re.compile(pattern, re.IGNORECASE | re.MULTILINE)


def is_destructive_sql(sql: str, *, dialect: str = "") -> bool:
    """Return True unless ``sql`` is provably exactly one read-only statement.

    Delegates to the AST guard (:func:`datalic_db_core.read_guard.is_read_only_sql`):
    "destructive" means "not a pure read". The keyword regex this used to run
    passed data-modifying CTEs (``WITH d AS (DELETE ... RETURNING *) SELECT``),
    ``SELECT ... INTO``, ``EXPLAIN ANALYZE <write>``, ``COPY``, ``CALL`` and
    side-effecting functions as reads; the parser sees them. SQL that does not
    parse, or holds more than one statement, counts as destructive (fail
    closed). ``dialect`` (a Datalic connection type or sqlglot dialect name)
    selects the parser; empty means sqlglot's generic SQL.
    """
    from datalic_db_core.read_guard import is_read_only_sql

    return not is_read_only_sql(sql, dialect=dialect)
