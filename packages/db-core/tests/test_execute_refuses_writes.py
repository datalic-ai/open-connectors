"""Every connector refuses a write through ``execute()`` before it runs.

A cross-connector contract like the analyze_column gate: for each connector
key, a write in that dialect's own query shape goes through the public
``execute()`` and must be refused by the connector's read guard — not by a
connection failure, which would mean the write was on its way to the server.
Wrapper keys (TiDB on MySQL, Synapse on SQL Server, MotherDuck on DuckDB, …)
are listed separately so a wrapper that overrode ``execute`` without calling
its family guard fails here.

The configs point at an unroutable endpoint: a guard that runs first refuses
in microseconds, and a guard that runs late shows up as a timeout or a
connection error instead of a refusal.
"""

from __future__ import annotations

import asyncio
import re
from importlib.metadata import entry_points

import pytest

SQL_WRITE = "DELETE FROM t"

_ENDPOINT = {
    "host": "127.0.0.1", "port": 1, "url": "http://127.0.0.1:1",
    "endpoint": "http://127.0.0.1:1", "user": "u", "username": "u", "password": "p",
    "token": "x", "api_key": "x", "key": "eA==", "database": "d", "project": "p",
    "project_id": "p", "instance": "i", "account": "a", "app_id": "a",
    "client_id": "a", "client_secret": "b", "keyspace": "ks", "namespace": "n",
    "collection": "c", "region": "us-east-1", "read_only": True,
}

#: key → (extra config, write payload in that dialect's shape)
CASES: dict[str, tuple[dict, object]] = {
    # SQL families and wrapper keys
    **{k: ({}, SQL_WRITE) for k in (
        "tidb", "singlestore", "planetscale", "starrocks", "doris", "aurora-mysql",
        "yugabytedb", "greenplum", "alloydb", "aurora-postgres", "synapse", "fabric",
        "motherduck", "saphana", "db2", "teradata", "vertica", "exasol", "firebird",
        "informix", "druid", "pinot", "dremio", "hive", "spark", "impala", "firebolt",
        "spanner", "timestream",
    )},
    "questdb": ({}, "DROP TABLE t"),
    "tdengine": ({}, "INSERT INTO t VALUES (now, 1)"),
    "files": ({"roots": ["__TMP__"]}, SQL_WRITE),
    "delta": ({"root": "__TMP__"}, SQL_WRITE),
    "iceberg": ({"catalog": {"type": "sql", "uri": "sqlite:///__TMP__/c.db",
                             "warehouse": "file://__TMP__"}}, SQL_WRITE),
    # Non-SQL
    "cassandra": ({}, "INSERT INTO ks.t (a) VALUES (1)"),
    "scylladb": ({}, "INSERT INTO ks.t (a) VALUES (1)"),
    "couchbase": ({}, "DELETE FROM `b`"),
    "cosmosdb": ({}, {"container": "c", "query": "DELETE FROM c"}),
    "firestore": ({}, {"collection": "c", "write": {"a": 1}}),
    "arangodb": ({}, "FOR d IN c REMOVE d IN c"),
    "neptune": ({}, "CREATE (n:X) RETURN n"),
    "memgraph": ({}, "CREATE (n:X) RETURN n"),
    "couchdb": ({}, {"database": "d", "docs": [{}]}),
    "ravendb": ({}, "from Orders update { this.x = 1 }"),
    "dragonfly": ({}, "SET k v"),
    "keydb": ({}, "SET k v"),
    "solr": ({}, {"collection": "c", "delete": {"query": "*:*"}}),
    "meilisearch": ({}, {"index": "i", "documents": [{}]}),
    "typesense": ({}, {"collection": "c", "method": "DELETE", "path": "/collections/c"}),
    "algolia": ({}, {"index": "i", "method": "DELETE", "path": "/1/indexes/i"}),
    "vespa": ({}, {"method": "DELETE", "path": "/document/v1/x"}),
    "lancedb": ({}, {"table": "t", "add": [{}]}),
    "turbopuffer": ({}, {"namespace": "n", "deletes": [1]}),
    "bigtable": ({}, {"table": "t", "mutations": []}),
    "hbase": ({}, {"table": "t", "put": {}}),
    "aerospike": ({}, {"op": "put", "namespace": "n", "set": "s"}),
    "azuretable": ({"connection_string": (
        "DefaultEndpointsProtocol=http;AccountName=a;AccountKey=eA==;"
        "TableEndpoint=http://127.0.0.1:1/a;")}, {"op": "upsert_entity", "table": "Readings"}),
    "prometheus": ({}, {"path": "/api/v1/admin/tsdb/delete_series"}),
    "victoriametrics": ({}, {"path": "/api/v1/import"}),
    "kdb": ({}, "delete from `t"),
    "kusto": ({"cluster": "http://127.0.0.1:1"}, ".drop table T"),
    "ksqldb": ({}, "DROP STREAM s DELETE TOPIC;"),
}

# The object-store / Sheets keys build their scope from the remote catalog in
# connect(), so a refusal there needs a reachable bucket / spreadsheet; their
# guard is the same scoped DuckDB guard ``files`` / ``delta`` / ``iceberg``
# exercise above, and their own suites cover it against fixtures.
NOT_OFFLINE = frozenset({"objectstore", "s3", "gcs", "azureblob", "googlesheets"})

_REFUSAL = re.compile(
    r"read.?only|refused|refuse|blocked|not a read|not allowed|guard|write|unknown read op",
    re.IGNORECASE,
)


def _connector_classes() -> dict[str, object]:
    return {ep.name: ep for ep in entry_points().select(group="datalic.connectors")}


@pytest.mark.parametrize("key", sorted(CASES))
async def test_execute_refuses_a_write(key, tmp_path):
    eps = _connector_classes()
    if key not in eps:
        pytest.skip(f"{key} connector not installed")
    cls = eps[key].load()
    extra, payload = CASES[key]
    raw = repr(extra).replace("__TMP__", str(tmp_path))
    config = {**_ENDPOINT, **eval(raw)}  # noqa: S307 — test-local literal
    conn = cls(config)
    with pytest.raises(Exception) as info:
        await asyncio.wait_for(conn.execute(payload), timeout=10)
    err = info.value
    # ReadOnlyViolationError is a PermissionError (an OSError), so only the
    # network-shaped errors count as "tried to reach the server".
    assert not isinstance(err, (TimeoutError, asyncio.TimeoutError, ConnectionError)), (
        f"{key}: execute() tried to reach the server with a write instead of refusing it: {err!r}"
    )
    assert _REFUSAL.search(f"{type(err).__name__}: {err}"), (
        f"{key}: execute() failed, but not with a read-only refusal: {err!r}"
    )


def test_every_new_connector_key_is_covered():
    """A connector key added later must add its write case here."""
    covered = set(CASES) | NOT_OFFLINE
    legacy = {
        "postgresql", "mysql", "mariadb", "sqlite", "duckdb", "sqlserver", "oracle",
        "snowflake", "bigquery", "redshift", "clickhouse", "databricks", "cockroachdb",
        "trino", "presto", "athena", "timescaledb", "supabase", "neon", "mongodb",
        "documentdb", "dynamodb", "elasticsearch", "opensearch", "neo4j", "influxdb",
        "redis", "valkey", "pinecone", "weaviate", "qdrant", "milvus", "chroma",
    }
    missing = sorted(set(_connector_classes()) - covered - legacy)
    assert not missing, f"connector keys without a write-refusal case: {missing}"
