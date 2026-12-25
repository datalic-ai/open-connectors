"""Datalic Apache Pinot — read-only Pinot SQL connector (broker + controller HTTP APIs)."""

__version__ = "0.1.0"

from datalic_pinot.capabilities import CAPABILITIES
from datalic_pinot.connector import PinotConnector, PinotQueryError

__all__ = ["CAPABILITIES", "PinotConnector", "PinotQueryError"]
