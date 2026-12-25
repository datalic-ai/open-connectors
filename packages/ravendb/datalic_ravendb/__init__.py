"""
Datalic RavenDB — read-only RavenDB connector (RQL over the HTTP API).
"""

__version__ = "0.1.1"

from datalic_ravendb.capabilities import CAPABILITIES
from datalic_ravendb.connector import RavenDBConnector

__all__ = ["RavenDBConnector", "CAPABILITIES"]
