"""Datalic Algolia — read-only search and facets."""

__version__ = "0.1.0"

from datalic_algolia.capabilities import CAPABILITIES
from datalic_algolia.connector import AlgoliaConnector

__all__ = ["AlgoliaConnector", "CAPABILITIES"]
