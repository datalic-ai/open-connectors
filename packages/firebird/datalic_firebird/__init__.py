"""Datalic Firebird — read-only Firebird connector over ``firebird-driver``."""

__version__ = "0.1.0"

from datalic_firebird.capabilities import CAPABILITIES
from datalic_firebird.connector import FirebirdConnector

__all__ = ["CAPABILITIES", "FirebirdConnector"]
