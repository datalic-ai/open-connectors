"""Every registered database type refuses writes before it connects to anything. Needs all packages, no database."""
from __future__ import annotations

import pytest

from datalic_db_core import ConnectorRegistry

ConnectorRegistry.discover()
KEYS = sorted(ConnectorRegistry.list_available())

BASE = {"host": "h", "database": "d", "user": "u", "password": "p", "url": "http://h", "uri": "http://h", "project": "p",
        "instance": "i", "path": ":memory:", "account": "a", "region": "r", "schema": "s", "index": "t", "warehouse": "w",
        "keyspace": "k", "token": "t", "read_only": True}
#: Types whose settings are checked when the connector is made.
OWN = {
    "azuretable": {"connection_string": "DefaultEndpointsProtocol=https;AccountName=a;AccountKey=YQ==;EndpointSuffix=x"},
    "googlesheets": {"spreadsheet_ids": ["a"]},
}
#: These work out what a query may read while they connect, and refuse it then: see their own tests.
AFTER_CONNECT = {"files", "objectstore", "s3", "gcs", "azureblob", "delta", "iceberg"}
#: PromQL has no statement that writes; anything else is a syntax error at the server's query address.
CANNOT_WRITE = {"prometheus", "victoriametrics"}

SQL = ["DELETE FROM t", "DROP TABLE t", "INSERT INTO t VALUES (1)", "UPDATE t SET a = 1", "CREATE TABLE x (a INT)",
       "SELECT 1; DROP TABLE t"]
CYPHER = ["MATCH (n) DETACH DELETE n", "CREATE (:Evil)", "INSERT (:Evil)", "MATCH (n) SET n.x = 1", "MERGE (:Evil)"]
KQL = [".drop table t", ".create table x (a: string)", ".set-or-append t <| u", "t | take 1; .drop table t"]
WRITES = {"neo4j": CYPHER, "memgraph": CYPHER, "kusto": KQL}


class Connected(Exception):
    """The query got as far as the database."""


async def connect(self, *args, **kwargs):
    raise Connected


@pytest.mark.parametrize("key", [k for k in KEYS if k not in AFTER_CONNECT | CANNOT_WRITE])
async def test_a_write_is_refused_before_connecting(key, monkeypatch):
    cls = ConnectorRegistry.get(key)
    monkeypatch.setattr(cls, "connect", connect)
    connector = cls(OWN.get(key, BASE))
    for query in WRITES.get(key, SQL):
        with pytest.raises((PermissionError, ValueError)):
            await connector.execute(query)


def test_every_package_registers_a_type():
    assert len(KEYS) >= 96
