"""Datalic ArangoDB — read-only AQL connector over the ArangoDB HTTP API."""

__version__ = "0.1.1"

from datalic_arangodb.capabilities import CAPABILITIES
from datalic_arangodb.connector import ArangoDBConnector

__all__ = ["ArangoDBConnector", "CAPABILITIES"]
