"""Datalic SAP HANA — read-only SAP HANA connector over ``hdbcli``."""

__version__ = "0.1.0"

from datalic_saphana.capabilities import CAPABILITIES
from datalic_saphana.connector import SapHanaConnector

__all__ = ["CAPABILITIES", "SapHanaConnector"]
