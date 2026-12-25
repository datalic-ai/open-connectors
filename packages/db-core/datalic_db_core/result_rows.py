"""Case-tolerant access to catalog query result rows.

Database drivers return result-column names in whatever case the server uses,
and it is NOT consistent across the SQL family:

- Postgres / DuckDB / SQLite return ``information_schema`` columns lowercase.
- MySQL / MariaDB return them UPPERCASE on many builds (``SCHEMA_NAME``).
- Oracle folds dictionary columns to UPPERCASE (``TABLE_NAME``).
- Snowflake ``INFORMATION_SCHEMA`` returns UPPERCASE.

Object-list / stats handlers that index a row by a hardcoded-case key
(``row["table_name"]``) therefore raise ``KeyError`` and the navigator silently
lists nothing whenever the driver's casing differs from the literal in the code
— exactly the regression that took MySQL's whole object tree down.

Read catalog result columns through :func:`row_get` instead of ``row[key]`` so a
server's column-name casing can't break listing. This is the SQL-family
companion to the dialect-placement rule: the *shape* of "read a column from a
result row" is dialect-agnostic and lives here; the queries stay per-dialect.
"""

from __future__ import annotations

from typing import Any, Mapping

_MISSING = object()


def row_get(row: Mapping[str, Any], *keys: str, default: Any = _MISSING) -> Any:
    """Return the first of ``keys`` present in ``row``, case-insensitively.

    Tries an exact match first (fast path), then a case-insensitive match. If no
    candidate key is present and no ``default`` is given, raises ``KeyError``
    with the available column names — a loud, debuggable failure instead
    of the bare ``KeyError: 'schema_name'`` that gave no context.

    >>> row_get({"SCHEMA_NAME": "shop"}, "schema_name")
    'shop'
    >>> row_get({"name": "x"}, "title", default=None) is None
    True
    """
    for k in keys:
        if k in row:
            return row[k]
    lowered = {str(rk).lower(): rv for rk, rv in row.items()}
    for k in keys:
        hit = lowered.get(str(k).lower(), _MISSING)
        if hit is not _MISSING:
            return hit
    if default is not _MISSING:
        return default
    raise KeyError(
        f"none of {keys!r} found in result row; available columns: {sorted(row)}"
    )
