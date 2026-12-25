"""Datalic HBase — read-only row-key reads over Apache HBase (Thrift)."""

__version__ = "0.1.1"

from datalic_hbase.authoring import AUTHORING_GUIDANCE
from datalic_hbase.connector import HBaseConnector
from datalic_hbase.read_guard import HBaseWriteRefused, validate_read

__all__ = ["AUTHORING_GUIDANCE", "HBaseConnector", "HBaseWriteRefused", "validate_read"]
