"""Datalic Weaviate — vector, keyword (BM25), and hybrid search over
Weaviate collections."""

__version__ = "0.1.1"

from datalic_weaviate.capabilities import CAPABILITIES
from datalic_weaviate.connector import WeaviateConnector

__all__ = ["WeaviateConnector", "CAPABILITIES"]
