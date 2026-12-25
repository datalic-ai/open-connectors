"""Datalic Firebolt — read-only Firebolt cloud data warehouse connector."""

__version__ = "0.1.0"

from datalic_firebolt.capabilities import CAPABILITIES
from datalic_firebolt.connector import FireboltConnector

__all__ = ["CAPABILITIES", "FireboltConnector"]
