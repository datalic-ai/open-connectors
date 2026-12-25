"""Weaviate feature capabilities."""

from datalic_db_core import FeatureCapability

# vector_search: near_vector / hybrid over caller-supplied vectors.
# full_text_search: bm25 keyword search (and the keyword side of hybrid).
# sample: served by the fetch op (metadata read, no vector needed).
# paging: execute() pages fetch results by offset (Weaviate is
#         offset-addressable, unlike cursor-only vector stores).
# database_stats: get_database_stats reports collection count + total objects.
# Everything else (explain, DDL, writes, table stats surfaced as a
# capability, ...) is off: the connector is read-only in v1.
CAPABILITIES = FeatureCapability(
    vector_search=True,
    full_text_search=True,
    sample=True,
    paging=True,
    database_stats=True,
)
