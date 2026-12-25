"""Datalic Pinecone — vector search over Pinecone indexes and namespaces."""

__version__ = "0.1.0"

from datalic_pinecone.connector import PineconeConnector
from datalic_pinecone.capabilities import CAPABILITIES

__all__ = ["PineconeConnector", "CAPABILITIES"]
