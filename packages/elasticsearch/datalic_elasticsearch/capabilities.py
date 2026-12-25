"""Elasticsearch feature capabilities."""

from datalic_db_core import FeatureCapability

CAPABILITIES = FeatureCapability(
    table_stats=True,
    database_stats=True,
    sample=True,
    aggregation=True,
    full_text_search=True,
    vector_search=True,
    write=False,
)
