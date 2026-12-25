"""Datalic local files — read-only DuckDB SQL over folders of data files.

Connection key ``files``. Each configured root folder is listed; every
CSV / TSV / JSON / JSONL / Parquet / Excel file (and every Hive-partitioned
directory) becomes a table, queried through a sandboxed DuckDB that can
read only those roots.
"""

__version__ = "0.1.0"

from datalic_localfiles.capabilities import CAPABILITIES
from datalic_localfiles.connector import LocalFilesConnector

__all__ = ["CAPABILITIES", "LocalFilesConnector"]
