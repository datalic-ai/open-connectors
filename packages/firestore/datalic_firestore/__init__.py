"""
Datalic Firestore — read-only Google Cloud Firestore connector.

Structured JSON queries (filters, ordering, projection, server-side
count/sum/avg), sampled schema inference, and a strict read-only guard.
"""

__version__ = "0.1.0"

from datalic_firestore.capabilities import CAPABILITIES
from datalic_firestore.connector import FirestoreConnector

__all__ = ["FirestoreConnector", "CAPABILITIES"]
