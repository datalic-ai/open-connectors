"""Datalic Db2 — read-only IBM Db2 (LUW) connector over ``ibm_db``."""

__version__ = "0.1.0"

from datalic_db2.capabilities import CAPABILITIES
from datalic_db2.connector import Db2Connector

__all__ = ["CAPABILITIES", "Db2Connector"]
