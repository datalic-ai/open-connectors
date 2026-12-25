"""Pinecone feature capabilities.

Pinecone is a pure vector store: similarity search plus id-addressed reads.
Everything else stays off:

- ``aggregation`` is False and the connector REFUSES aggregation ops with an
  actionable error — Pinecone has no server-side aggregations at all.
- ``sample`` is False: sampling requires either id enumeration (the ``list``
  op, which Pinecone offers on serverless indexes only) or a query vector
  (which needs an embedding). There is no uniform "give me N rows" that works
  on every index, so the flag stays off rather than advertising a feature
  that fails on pod-based indexes. ``describe_table`` still samples metadata
  fields best-effort, per index, using whichever path the index supports.
- ``paging`` is False for the same per-index gate: only the ``list`` op on
  serverless indexes pages (by opaque cursor → ``QueryResponse.next_cursor``);
  ``query`` results are a single ranked top-k, never paged.
- ``write`` is False — upsert/delete ops are refused as read-only violations.
"""

from datalic_db_core import FeatureCapability

CAPABILITIES = FeatureCapability(
    database_stats=True,
    table_stats=False,
    sample=False,
    write=False,
    paging=False,
    aggregation=False,
    full_text_search=False,
    vector_search=True,
)
