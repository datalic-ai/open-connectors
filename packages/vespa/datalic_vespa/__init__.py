"""Datalic Vespa — read-only YQL search, grouping and nearest-neighbor search."""

__version__ = "0.1.1"

from datalic_vespa.capabilities import CAPABILITIES
from datalic_vespa.connector import VespaConnector

__all__ = ["VespaConnector", "CAPABILITIES"]
