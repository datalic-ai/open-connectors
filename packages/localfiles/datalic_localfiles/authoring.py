"""Query-writing guidance for the local-files connection, shown to the model
that authors a query. The text is structure-only (placeholders, no business
vocabulary) and lives here because the accepted query shape belongs to this
connector's ``execute()``.
"""

from __future__ import annotations

AUTHORING_GUIDANCE = (
    "This connection is DuckDB SQL over files in configured folders. Each "
    "file (or Hive-partitioned folder, or Excel sheet) is a table — query it "
    "by the bare table name from the listing, e.g. SELECT <column>, COUNT(*) "
    "FROM <table> GROUP BY 1. Read-only: only SELECT / WITH / DESCRIBE / "
    "SUMMARIZE / EXPLAIN are accepted; COPY, ATTACH, INSTALL, LOAD, SET and "
    "PRAGMA are refused. read_parquet / read_csv_auto / read_json_auto / "
    "read_xlsx are accepted only with a literal absolute path inside the "
    "configured folders (globs like '<folder>/*.parquet' are fine); any other "
    "path, relative path or URL is refused."
)

__all__ = ["AUTHORING_GUIDANCE"]
