"""Datalic kdb+ — read-only q select / exec over IPC."""

__version__ = "0.1.1"

from datalic_kdb.connector import KdbConnector
from datalic_kdb.read_guard import QQueryRefused, assert_read_only

__all__ = ["KdbConnector", "QQueryRefused", "assert_read_only"]
