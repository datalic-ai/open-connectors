"""Datalic Dremio — read-only Dremio SQL connector over Arrow Flight."""

__version__ = "0.1.0"

from datalic_dremio.capabilities import CAPABILITIES
from datalic_dremio.connector import (
    DremioConnector,
    DremioQueryError,
    FlightTransport,
    QueryResult,
)

__all__ = [
    "CAPABILITIES",
    "DremioConnector",
    "DremioQueryError",
    "FlightTransport",
    "QueryResult",
]
