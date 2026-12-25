"""
Datalic CouchDB — read-only CouchDB connector (Mango finds and view reads over HTTP).
"""

__version__ = "0.1.1"

from datalic_couchdb.capabilities import CAPABILITIES
from datalic_couchdb.connector import CouchDBConnector

__all__ = ["CouchDBConnector", "CAPABILITIES"]
