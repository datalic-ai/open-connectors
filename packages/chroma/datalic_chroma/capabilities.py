"""Chroma feature capabilities.

Only ``vector_search`` and ``sample`` (backed by the collection ``peek``)
are enabled. ``database_stats`` is deliberately off even though the
connector implements ``get_database_stats`` for the protocol — the flag set
here is the card's contract (vector_search + sample true, everything else
false), and Chroma's stats are a thin roll-up rather than a monitoring
surface.
"""

from datalic_db_core import FeatureCapability

CAPABILITIES = FeatureCapability(
    vector_search=True,
    sample=True,
    database_stats=False,
    write=False,
)
