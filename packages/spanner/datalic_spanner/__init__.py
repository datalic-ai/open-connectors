"""Datalic Spanner — read-only Google Cloud Spanner connector."""

__version__ = "0.1.0"

from datalic_spanner.connector import SpannerConnector, SpannerQueryError
from datalic_spanner.read_guard import enforce_spanner_read_only

__all__ = ["SpannerConnector", "SpannerQueryError", "enforce_spanner_read_only"]
