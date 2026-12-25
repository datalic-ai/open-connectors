"""Datalic Neptune — read-only Amazon Neptune connector (openCypher + Gremlin over HTTPS)."""

__version__ = "0.1.1"

from datalic_neptune.capabilities import CAPABILITIES
from datalic_neptune.connector import NeptuneConnector

__all__ = ["NeptuneConnector", "CAPABILITIES"]
