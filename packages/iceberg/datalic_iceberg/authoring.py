"""Query-writing guidance for Iceberg connections, shown to the model that
authors a query. Structure-only text; it lives here because the accepted
query shape belongs to this connector's ``execute()``.
"""

from __future__ import annotations

AUTHORING_GUIDANCE = (
    "This connection is DuckDB SQL over Apache Iceberg tables. Each catalog "
    "table is queried by its bare table name from the listing (the "
    "namespace is shown in the listing but not written in the query), e.g. "
    "SELECT <column>, COUNT(*) FROM <table> GROUP BY 1. The table reads its "
    "current snapshot. Read-only: only SELECT / WITH / DESCRIBE / SUMMARIZE / "
    "EXPLAIN are accepted; COPY, ATTACH, INSTALL, LOAD, SET and PRAGMA are "
    "refused. iceberg_scan / iceberg_snapshots accept only a literal path "
    "inside a listed table's location; other paths and URLs are refused."
)

__all__ = ["AUTHORING_GUIDANCE"]
