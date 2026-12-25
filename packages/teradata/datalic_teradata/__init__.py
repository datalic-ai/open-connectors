"""Datalic Teradata — read-only Teradata Vantage connector over ``teradatasql``."""

__version__ = "0.1.0"

from datalic_teradata.capabilities import CAPABILITIES
from datalic_teradata.connector import TeradataConnector

__all__ = ["CAPABILITIES", "TeradataConnector"]
