"""Datalic Google Sheets — read-only DuckDB SQL over spreadsheet snapshots.

Connection key ``googlesheets``. Each sheet is fetched through the Sheets
API (read-only scopes), its header row detected and its columns typed, and
the snapshot is loaded into an in-memory DuckDB that can read no files.
"""

__version__ = "0.1.0"

from datalic_googlesheets.capabilities import CAPABILITIES
from datalic_googlesheets.connector import GoogleSheetsConnector

__all__ = ["CAPABILITIES", "GoogleSheetsConnector"]
