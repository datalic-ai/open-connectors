"""Datalic Aerospike — read-only record reads (get, batch, secondary-index query, scan)."""

__version__ = "0.1.1"

from datalic_aerospike.authoring import AUTHORING_GUIDANCE
from datalic_aerospike.connector import AerospikeConnector
from datalic_aerospike.read_guard import AerospikeWriteRefused, validate_read

__all__ = ["AUTHORING_GUIDANCE", "AerospikeConnector", "AerospikeWriteRefused", "validate_read"]
