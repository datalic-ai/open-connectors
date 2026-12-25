"""Apache Solr feature capabilities."""

from datalic_db_core import FeatureCapability

# full_text_search: Lucene / edismax search; aggregation: JSON Facet API and
# stats; vector_search: {!knn} over DenseVectorField; paging: offset / limit.
# Read-only: no update handlers, no admin writes.
CAPABILITIES = FeatureCapability(
    sample=True,
    aggregation=True,
    full_text_search=True,
    vector_search=True,
    paging=True,
    database_stats=True,
)
