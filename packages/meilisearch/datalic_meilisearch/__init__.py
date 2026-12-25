"""Datalic Meilisearch — read-only search, facets and vector search."""

__version__ = "0.1.1"

from datalic_meilisearch.capabilities import CAPABILITIES
from datalic_meilisearch.connector import MeilisearchConnector

__all__ = ["MeilisearchConnector", "CAPABILITIES"]
