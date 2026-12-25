"""
Datalic MongoDB — full-featured MongoDB connector.


"""

__version__ = "0.1.0"

from datalic_mongodb.connector import DocumentDBConnector, MongoDBConnector
from datalic_mongodb.capabilities import CAPABILITIES, DOCUMENTDB_CAPABILITIES

__all__ = [
    "MongoDBConnector",
    "DocumentDBConnector",
    "CAPABILITIES",
    "DOCUMENTDB_CAPABILITIES",
]
