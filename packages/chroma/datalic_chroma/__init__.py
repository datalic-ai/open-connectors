"""Datalic Chroma — vector similarity search and metadata reads over Chroma collections."""

__version__ = "0.1.1"

from datalic_chroma.connector import ChromaConnector, SCORE_KIND
from datalic_chroma.capabilities import CAPABILITIES

__all__ = ["ChromaConnector", "CAPABILITIES", "SCORE_KIND"]
