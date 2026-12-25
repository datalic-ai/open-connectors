"""
Datalic Neo4j — Bolt / Cypher graph database connector family.

Supports Cypher queries, explain/profile, indexes, constraints, and sampling.
Also serves Memgraph (``MemgraphConnector``, key ``memgraph``), which speaks
the same Bolt protocol; the ``datalic-memgraph`` wrapper registers that key.
"""

__version__ = "0.1.0"

from datalic_neo4j.connector import Neo4jConnector
from datalic_neo4j.memgraph import MemgraphConnector
from datalic_neo4j.capabilities import CAPABILITIES, MEMGRAPH_CAPABILITIES

__all__ = ["Neo4jConnector", "MemgraphConnector", "CAPABILITIES", "MEMGRAPH_CAPABILITIES"]
