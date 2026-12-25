"""Datalic Kafka (ksqlDB) — read-only pull and bounded push queries."""

__version__ = "0.1.0"

from datalic_ksqldb.connector import KsqlDBConnector, KsqlError
from datalic_ksqldb.read_guard import KsqlQueryRefused, assert_read_only

__all__ = ["KsqlDBConnector", "KsqlError", "KsqlQueryRefused", "assert_read_only"]
