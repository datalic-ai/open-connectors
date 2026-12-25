"""Datalic Amazon Timestream — read-only SQL over Timestream for LiveAnalytics."""

__version__ = "0.1.0"

from datalic_timestream.connector import TimestreamConnector, TimestreamQueryError
from datalic_timestream.read_guard import enforce_timestream_read_only

__all__ = ["TimestreamConnector", "TimestreamQueryError", "enforce_timestream_read_only"]
