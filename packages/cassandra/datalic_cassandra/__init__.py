"""Datalic Cassandra — read-only CQL over Apache Cassandra and ScyllaDB (the ``scylladb`` key)."""

__version__ = "0.1.0"

from datalic_cassandra.connector import CassandraConnector, ScyllaDBConnector, assert_cql_read_only

__all__ = ["CassandraConnector", "ScyllaDBConnector", "assert_cql_read_only"]
