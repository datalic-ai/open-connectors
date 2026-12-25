"""
Datalic QuestDB — read-only time-series SQL connector.

Talks to QuestDB's HTTP API (``/exec``). Every statement passes the
token-level read guard in :mod:`datalic_questdb.read_guard` first.
"""

__version__ = "0.1.0"

from datalic_questdb.capabilities import CAPABILITIES
from datalic_questdb.connector import QuestDBConnector

__all__ = ["CAPABILITIES", "QuestDBConnector"]
