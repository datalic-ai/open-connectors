"""Datalic Qdrant — vector similarity search over Qdrant collections."""

__version__ = "0.1.0"

from datalic_qdrant.capabilities import CAPABILITIES
from datalic_qdrant.connector import QdrantConnector

__all__ = ["QdrantConnector", "CAPABILITIES"]
