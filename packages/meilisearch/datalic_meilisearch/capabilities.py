"""Meilisearch feature capabilities."""

from datalic_db_core import FeatureCapability

# full_text_search: typo-tolerant keyword search is the engine's core.
# vector_search: kNN / hybrid search over an index's configured embedder.
# aggregation: facet counts (facetDistribution) and numeric facet min/max.
# paging: execute() honours offset (Meilisearch offset/limit).
# Everything else (writes, DDL, explain, ...) is off: the connector is read-only.
CAPABILITIES = FeatureCapability(
    sample=True,
    aggregation=True,
    full_text_search=True,
    vector_search=True,
    paging=True,
    database_stats=True,
    table_stats=True,
)
