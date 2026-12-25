"""LanceDB feature capabilities."""

from datalic_db_core import FeatureCapability

# vector_search: ANN / flat kNN over fixed-size-list columns; full_text_search:
# the fts op over columns with an FTS index; paging: scan offset / limit.
# No aggregation op. Read-only: no table mutations are ever called.
CAPABILITIES = FeatureCapability(
    sample=True,
    vector_search=True,
    full_text_search=True,
    paging=True,
    database_stats=True,
    table_stats=True,
)
