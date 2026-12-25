"""Datalic Bigtable — read-only row-key reads over Google Cloud Bigtable."""

__version__ = "0.1.1"

from datalic_bigtable.authoring import AUTHORING_GUIDANCE
from datalic_bigtable.connector import BigtableConnector
from datalic_bigtable.read_guard import BigtableWriteRefused, validate_read

__all__ = ["AUTHORING_GUIDANCE", "BigtableConnector", "BigtableWriteRefused", "validate_read"]
