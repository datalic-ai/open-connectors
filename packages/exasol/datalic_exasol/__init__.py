"""Datalic Exasol — read-only Exasol connector over ``pyexasol``."""

__version__ = "0.1.0"

from datalic_exasol.capabilities import CAPABILITIES
from datalic_exasol.connector import ExasolConnector

__all__ = ["CAPABILITIES", "ExasolConnector"]
