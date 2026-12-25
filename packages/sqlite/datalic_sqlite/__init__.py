"""
Datalic SQLite — lightweight connector for SQLite databases.


"""

__version__ = "0.1.0"

from datalic_sqlite.connector import SQLiteConnector
from datalic_sqlite.capabilities import CAPABILITIES

__all__ = ["SQLiteConnector", "CAPABILITIES"]
