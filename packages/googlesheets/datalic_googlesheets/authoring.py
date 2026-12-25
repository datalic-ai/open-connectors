"""Query-writing guidance for Google Sheets connections, shown to the model
that authors a query. Structure-only text; it lives here because the
accepted query shape belongs to this connector's ``execute()``.
"""

from __future__ import annotations

AUTHORING_GUIDANCE = (
    "This connection is DuckDB SQL over a snapshot of Google Sheets. Each "
    "sheet is a table — query it by the bare table name from the listing; "
    "column names are the sheet's header cells, so quote them with double "
    "quotes when they contain spaces or capitals, e.g. SELECT \"<Column "
    "Name>\", COUNT(*) FROM <table> GROUP BY 1. Read-only: only SELECT / "
    "WITH / DESCRIBE / SUMMARIZE / EXPLAIN are accepted; file-reading "
    "functions, COPY, ATTACH, INSTALL, LOAD, SET and PRAGMA are refused."
)

__all__ = ["AUTHORING_GUIDANCE"]
