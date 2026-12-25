"""Milvus feature capabilities.

Only ``vector_search`` and ``sample`` (served by the ``query`` op with a
limit) are enabled — the card's contract for the vector connectors.
``database_stats`` is deliberately off even though the connector implements
``get_database_stats`` for the protocol: Milvus's roll-up (collection count
+ total entities) is a thin summary, not a monitoring surface. The ``query``
op accepts a native ``offset``, but ``paging`` stays off with the rest of
the flags per the same contract.
"""

from datalic_db_core import FeatureCapability

CAPABILITIES = FeatureCapability(
    vector_search=True,
    sample=True,
    database_stats=False,
    write=False,
)
