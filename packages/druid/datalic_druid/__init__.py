"""Datalic Apache Druid — read-only Druid SQL connector over the HTTP API."""

__version__ = "0.1.0"

from datalic_druid.capabilities import CAPABILITIES
from datalic_druid.connector import DruidConnector, DruidQueryError

__all__ = ["CAPABILITIES", "DruidConnector", "DruidQueryError"]
