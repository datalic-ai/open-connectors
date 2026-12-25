"""Algolia feature capabilities."""

from datalic_db_core import FeatureCapability

# full_text_search: Algolia's keyword search; aggregation: facet counts and
# numeric facet stats; paging: page/hitsPerPage and browse cursors.
# vector_search is off: Algolia has no raw-vector query. Read-only.
CAPABILITIES = FeatureCapability(
    sample=True,
    aggregation=True,
    full_text_search=True,
    paging=True,
    database_stats=True,
)
