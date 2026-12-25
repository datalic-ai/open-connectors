"""Typesense feature capabilities."""

from datalic_db_core import FeatureCapability

# full_text_search: typo-tolerant keyword search; vector_search: vector_query
# kNN over float[] fields; aggregation: facet counts + numeric facet stats and
# group_by; paging: per_page/page (and offset). Read-only: no write / DDL.
CAPABILITIES = FeatureCapability(
    sample=True,
    aggregation=True,
    full_text_search=True,
    vector_search=True,
    paging=True,
    database_stats=True,
)
