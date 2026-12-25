"""Datalic Redshift — PG wire-compatible, uses asyncpg."""
__version__ = "0.1.0"
from datalic_redshift.connector import RedshiftConnector
from datalic_redshift.capabilities import CAPABILITIES
__all__ = ["RedshiftConnector", "CAPABILITIES"]
