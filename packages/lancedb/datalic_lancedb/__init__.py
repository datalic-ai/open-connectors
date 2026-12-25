"""Datalic LanceDB — read-only vector, full-text and scan queries."""

__version__ = "0.1.1"

from datalic_lancedb.capabilities import CAPABILITIES
from datalic_lancedb.connector import LanceDBConnector

__all__ = ["LanceDBConnector", "CAPABILITIES"]
