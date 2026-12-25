"""Datalic Vertica — read-only Vertica connector over ``vertica-python``."""

__version__ = "0.1.0"

from datalic_vertica.capabilities import CAPABILITIES
from datalic_vertica.connector import VerticaConnector

__all__ = ["CAPABILITIES", "VerticaConnector"]
