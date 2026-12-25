"""Datalic Informix — read-only IBM Informix connector (``ibm_db`` over DRDA)."""

__version__ = "0.1.0"

from datalic_informix.capabilities import CAPABILITIES
from datalic_informix.connector import InformixConnector

__all__ = ["CAPABILITIES", "InformixConnector"]
