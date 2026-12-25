"""Query-writing guidance for Delta Lake connections, shown to the model
that authors a query. Structure-only text; it lives here because the
accepted query shape belongs to this connector's ``execute()``.
"""

from __future__ import annotations

AUTHORING_GUIDANCE = (
    "This connection is DuckDB SQL over Delta Lake tables. Each table is "
    "queried by its bare table name from the listing, e.g. SELECT <column>, "
    "COUNT(*) FROM <table> GROUP BY 1; it reads the latest version. "
    "Read-only: only SELECT / WITH / DESCRIBE / SUMMARIZE / EXPLAIN are "
    "accepted; COPY, ATTACH, INSTALL, LOAD, SET and PRAGMA are refused. "
    "delta_scan accepts only a literal path of a listed table's location; "
    "other paths and URLs are refused."
)

__all__ = ["AUTHORING_GUIDANCE"]
