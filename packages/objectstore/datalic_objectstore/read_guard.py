"""Object-store read guard — the dialect half of db-core's AST guard.

db-core's guard (``duckdb`` dialect) proves the query is one read; the
scoped DuckDB guard adds the path allowlist: file functions only over the
configured ``scheme://bucket/prefix/`` roots — never another bucket, an
http(s) URL, a local path, or a URL carrying query parameters.
"""

from __future__ import annotations

from datalic_db_core.read_guard import ReadOnlyStatement
from datalic_duckdb.scoped.guard import ScopedReadPolicy, enforce_scoped_read
from datalic_duckdb.scoped.path_scope import PathScope

#: sqlglot dialect used to parse queries for this connector.
SQL_DIALECT = "duckdb"

#: File-function families an object-store query may call.
FAMILIES: frozenset[str] = frozenset({"files"})


def enforce_objectstore_read_only(sql: str, scope: PathScope) -> ReadOnlyStatement:
    """Refuse ``sql`` unless it is one read inside ``scope`` (raises ``ReadOnlyQueryError``)."""
    return enforce_scoped_read(sql, ScopedReadPolicy(scope=scope, families=FAMILIES))


__all__ = ["FAMILIES", "SQL_DIALECT", "enforce_objectstore_read_only"]
