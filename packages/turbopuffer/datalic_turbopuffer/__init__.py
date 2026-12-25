"""Datalic turbopuffer — read-only vector, BM25 and aggregate queries."""

__version__ = "0.1.1"

from datalic_turbopuffer.capabilities import CAPABILITIES
from datalic_turbopuffer.connector import TurbopufferConnector

__all__ = ["TurbopufferConnector", "CAPABILITIES"]
