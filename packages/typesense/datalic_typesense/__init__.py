"""Datalic Typesense — read-only search, facets and vector search."""

__version__ = "0.1.1"

from datalic_typesense.capabilities import CAPABILITIES
from datalic_typesense.connector import TypesenseConnector

__all__ = ["TypesenseConnector", "CAPABILITIES"]
