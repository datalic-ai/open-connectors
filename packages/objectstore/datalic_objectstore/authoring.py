"""Query-writing guidance for object-storage connections, shown to the model
that authors a query. Structure-only text; it lives here because the
accepted query shape belongs to this connector's ``execute()``.
"""

from __future__ import annotations

AUTHORING_GUIDANCE = (
    "This connection is DuckDB SQL over files in a bucket. Each file (or "
    "Hive-partitioned folder) under the configured bucket / prefix is a "
    "table — query it by the bare table name from the listing, e.g. SELECT "
    "<column>, COUNT(*) FROM <table> GROUP BY 1. Read-only: only SELECT / "
    "WITH / DESCRIBE / SUMMARIZE / EXPLAIN are accepted; COPY, ATTACH, "
    "INSTALL, LOAD, SET and PRAGMA are refused. read_parquet / read_csv_auto / "
    "read_json_auto accept only a literal '<scheme>://<bucket>/<prefix>/...' "
    "path inside the configured roots ('*' and '**' globs are fine; '?', '#', "
    "'%' and '..' are refused); other buckets, http(s) URLs and local paths "
    "are refused."
)

__all__ = ["AUTHORING_GUIDANCE"]
