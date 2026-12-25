"""Datalic Delta Lake — read-only DuckDB SQL over Delta tables.

Connection key ``delta``. deltalake (delta-rs) reads each table's log for
versions, partitions and file stats; DuckDB's ``delta`` extension scans the
data, sandboxed to the tables' own locations.
"""

__version__ = "0.1.0"

from datalic_delta.capabilities import CAPABILITIES
from datalic_delta.connector import DeltaConnector

__all__ = ["CAPABILITIES", "DeltaConnector"]
