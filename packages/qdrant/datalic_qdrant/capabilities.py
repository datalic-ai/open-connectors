"""Qdrant feature capabilities."""

from datalic_db_core import FeatureCapability

# vector_search: query_points over caller-supplied vectors.
# sample: served by the scroll op (metadata paging, no vector needed).
# paging: execute() pages scroll results by an opaque cursor
#         (QueryResponse.next_cursor <-> execute(cursor=...)).
# database_stats: get_database_stats reports collections count + total points.
# Everything else (explain, DDL, writes, table stats, ...) is off: the
# connector is read-only in v1 and Qdrant has no notion of those features.
CAPABILITIES = FeatureCapability(
    vector_search=True,
    sample=True,
    paging=True,
    database_stats=True,
)
