"""MongoDB feature capabilities."""

from datalic_db_core import FeatureCapability

CAPABILITIES = FeatureCapability(
    explain=True,
    indexes=True,
    table_stats=True,
    database_stats=True,
    running_queries=True,
    sample=True,
    aggregation=True,
    write=False,
)

# Amazon DocumentDB 5.0. Every coarse flag matches plain MongoDB: the
# AWS supported-operations table says explain, index commands, collStats,
# dbStats, currentOp, $sample, aggregate, and writes are all supported.
# What differs is finer-grained than these flags — individual aggregation
# stages — and that is enforced by the connector's stage guard
# (connector.UNSUPPORTED_STAGES), not here. Kept as a separate instance
# so a DocumentDB-only flag change never touches MongoDB.
DOCUMENTDB_CAPABILITIES = FeatureCapability(
    explain=True,
    indexes=True,
    table_stats=True,
    database_stats=True,
    running_queries=True,
    sample=True,
    aggregation=True,
    write=False,
)
