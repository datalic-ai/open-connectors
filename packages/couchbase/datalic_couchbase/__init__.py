"""
Datalic Couchbase — read-only SQL++ (N1QL) connector.

Talks to the Couchbase Query Service and cluster management REST APIs.
Every statement passes :mod:`datalic_couchbase.read_guard` and is sent with
``readonly: true``.
"""

__version__ = "0.1.0"

from datalic_couchbase.capabilities import CAPABILITIES
from datalic_couchbase.connector import CouchbaseConnector

__all__ = ["CAPABILITIES", "CouchbaseConnector"]
