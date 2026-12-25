"""
Datalic Cosmos DB — read-only Azure Cosmos DB for NoSQL connector.

Cosmos SQL (SELECT-only) queries behind a strict allowlist read guard,
sampled schema inference, and server-side column profiling.
"""

__version__ = "0.1.0"

from datalic_cosmosdb.capabilities import CAPABILITIES
from datalic_cosmosdb.connector import CosmosDBConnector

__all__ = ["CosmosDBConnector", "CAPABILITIES"]
