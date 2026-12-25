"""Datalic Memgraph connector — a thin wrapper package.

Memgraph speaks Bolt and openCypher, so the driver lives in the family package
``datalic-neo4j``. This package only re-exports the already implemented
:class:`MemgraphConnector` and registers the ``memgraph`` connector key, so
Memgraph is installable on its own:

    pip install datalic-memgraph

Never add driver logic here — one shared driver means no behavior drift
between wire-compatible providers.
"""

from datalic_neo4j import MemgraphConnector

__all__ = ["MemgraphConnector"]
