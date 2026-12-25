"""Google Sheets read guard — the dialect half of db-core's AST guard.

db-core's guard (``duckdb`` dialect) proves the query is one read. The
snapshot lives in memory, so the scope is empty: every file-reading
function and every path-like table name is refused.
"""

from __future__ import annotations

from datalic_db_core.read_guard import ReadOnlyStatement
from datalic_duckdb.scoped.guard import ScopedReadPolicy, enforce_scoped_read
from datalic_duckdb.scoped.path_scope import PathScope

#: sqlglot dialect used to parse queries for this connector.
SQL_DIALECT = "duckdb"

#: No file-function family is enabled: a Sheets connection reads no files.
FAMILIES: frozenset[str] = frozenset()

#: The (empty) path scope of every Sheets connection.
NO_FILES = PathScope()


def enforce_sheets_read_only(sql: str) -> ReadOnlyStatement:
    """Refuse ``sql`` unless it is one read touching no files (raises ``ReadOnlyQueryError``)."""
    return enforce_scoped_read(sql, ScopedReadPolicy(scope=NO_FILES, families=FAMILIES))


__all__ = ["FAMILIES", "NO_FILES", "SQL_DIALECT", "enforce_sheets_read_only"]
