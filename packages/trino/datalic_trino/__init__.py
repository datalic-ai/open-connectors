"""
Datalic Trino — distributed SQL query connector.

Supports Trino's federated query engine with explain, stats, and sampling.
"""

__version__ = "0.1.0"

from datalic_trino.connector import TrinoConnector, PrestoConnector
from datalic_trino.capabilities import CAPABILITIES

__all__ = ["TrinoConnector", "PrestoConnector", "CAPABILITIES"]
