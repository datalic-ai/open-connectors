"""Neo4j feature capabilities."""

from datalic_db_core import FeatureCapability

CAPABILITIES = FeatureCapability(
    explain=True,
    indexes=True,
    constraints=True,
    running_queries=True,
    sample=True,
    paging=True,  # SKIP/LIMIT offset paging in execute()
    write=True,  # editable-grid row writes via SupportsRowWrite (MATCH…SET / CREATE / DETACH DELETE)
)

# Memgraph is served by the same driver and every surface above works on it
# (with Memgraph's own catalog statements behind the same methods), so it
# shares the flag set. A distinct name keeps the per-key export symmetric
# with the other families and gives a single place to diverge later.
MEMGRAPH_CAPABILITIES = CAPABILITIES
