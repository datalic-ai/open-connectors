"""Datalic Azure Data Explorer (Kusto) — read-only KQL queries."""

__version__ = "0.1.0"

from datalic_kusto.connector import KustoConnector, KustoQueryError
from datalic_kusto.read_guard import KqlQueryRefused, assert_read_only

__all__ = ["KqlQueryRefused", "KustoConnector", "KustoQueryError", "assert_read_only"]
