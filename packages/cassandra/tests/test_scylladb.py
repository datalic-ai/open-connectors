"""The ``scylladb`` key: same CQL driver, ScyllaDB's protocol, version, keyspace and index differences.

Unit tests always run (a fake ``_run`` stands in for the server). Live tests
run with ``DATALIC_INTEGRATION=1`` and a node at ``SCYLLA_TEST_HOST:SCYLLA_TEST_PORT``
(default ``127.0.0.1:19042`` — ``scylladb/examples/docker-compose.yml`` plus
``scylladb/examples/seed.py``).
"""
from __future__ import annotations

import os
from typing import Any

import pytest

from datalic_cassandra import CassandraConnector, ScyllaDBConnector, assert_cql_read_only
from datalic_cassandra.authoring import AUTHORING_GUIDANCE
from datalic_cassandra.connector import CqlWriteRefused


class _Canned:
    """Answers ``_run`` from a map of CQL prefix -> rows, recording every statement."""

    def __init__(self, answers: dict[str, list[dict[str, Any]]]) -> None:
        self.answers = answers
        self.seen: list[str] = []

    async def __call__(self, cql: str, params: Any = None, fetch: int | None = None) -> list[dict[str, Any]]:
        self.seen.append(cql)
        for prefix, rows in self.answers.items():
            if cql.startswith(prefix):
                return rows
        raise AssertionError(f"unexpected CQL: {cql}")


def _with_rows(conn: CassandraConnector, answers: dict[str, list[dict[str, Any]]]) -> _Canned:
    fake = _Canned(answers)
    conn._run = fake  # type: ignore[method-assign]
    return fake


# --- identity and protocol ---------------------------------------------------

def test_scylla_is_its_own_key_on_the_family_driver() -> None:
    assert ScyllaDBConnector.database_type == "scylladb"
    assert issubclass(ScyllaDBConnector, CassandraConnector)
    assert CassandraConnector.database_type == "cassandra"


def test_scylla_pins_protocol_v4_and_cassandra_keeps_v5() -> None:
    """A v5 pin makes the ScyllaDB handshake fail (the driver never negotiates a pinned version down)."""
    assert ScyllaDBConnector({})._protocol_version == 4
    assert CassandraConnector({})._protocol_version == 5


def test_protocol_version_config_overrides_the_engine_default() -> None:
    assert ScyllaDBConnector({"protocol_version": "3"})._protocol_version == 3
    assert CassandraConnector({"protocol_version": 4})._protocol_version == 4


@pytest.mark.parametrize("bad", [6, "five", True, 2])
def test_unknown_protocol_version_is_refused(bad: Any) -> None:
    with pytest.raises(ValueError, match="protocol_version"):
        ScyllaDBConnector({"protocol_version": bad})


# --- version -----------------------------------------------------------------

async def test_scylla_version_comes_from_system_versions_not_the_compat_release() -> None:
    conn = ScyllaDBConnector({})
    fake = _with_rows(conn, {"SELECT version FROM system.versions": [{"version": "6.2.3-0.20250119.bff9ddde1283"}]})
    assert await conn.get_version() == "ScyllaDB 6.2.3"
    assert fake.seen == ["SELECT version FROM system.versions"]


async def test_scylla_version_refuses_a_node_without_system_versions_rows() -> None:
    conn = ScyllaDBConnector({})
    _with_rows(conn, {"SELECT version FROM system.versions": []})
    with pytest.raises(RuntimeError, match="ScyllaDB"):
        await conn.get_version()


async def test_cassandra_version_unchanged() -> None:
    conn = CassandraConnector({})
    _with_rows(conn, {"SELECT release_version FROM system.local": [{"release_version": "5.0.2"}]})
    assert await conn.get_version() == "Apache Cassandra 5.0.2"


# --- keyspaces -----------------------------------------------------------------

_TABLES = [
    {"keyspace_name": "shop", "table_name": "orders"},
    {"keyspace_name": "system_replicated_keys", "table_name": "encrypted_keys"},
    {"keyspace_name": "system_auth_v2", "table_name": "roles"},
    {"keyspace_name": "system_schema", "table_name": "tables"},
]


async def test_scylla_hides_its_internal_keyspaces() -> None:
    conn = ScyllaDBConnector({})
    _with_rows(conn, {"SELECT keyspace_name, table_name FROM system_schema.tables": _TABLES})
    assert [t["fully_qualified"] for t in await conn.list_tables()] == ["shop.orders"]
    scope = await conn.introspect_scope()
    assert [d["name"] for d in scope["databases"]] == ["shop"]


async def test_cassandra_does_not_hide_scylla_only_names() -> None:
    """The extra names are ScyllaDB's; a Cassandra keyspace that happens to share one stays visible."""
    conn = CassandraConnector({})
    _with_rows(conn, {"SELECT keyspace_name, table_name FROM system_schema.tables": _TABLES})
    assert "system_auth_v2.roles" in [t["fully_qualified"] for t in await conn.list_tables()]


# --- responses and indexes ---------------------------------------------------------

async def test_query_responses_are_labelled_with_the_connection_key() -> None:
    conn = ScyllaDBConnector({})
    _with_rows(conn, {"SELECT": [{"k": 1}]})
    assert (await conn.execute("SELECT k FROM shop.t")).database_type == "scylladb"
    plain = CassandraConnector({})
    _with_rows(plain, {"SELECT": [{"k": 1}]})
    assert (await plain.execute("SELECT k FROM shop.t")).database_type == "cassandra"


@pytest.mark.parametrize("kind, options, label", [
    ("COMPOSITES", {"target": "status"}, "global secondary"),
    ("COMPOSITES", {"target": '{"pk":["customer_id"],"ck":["status"]}'}, "local secondary"),
    ("CUSTOM", {"class_name": "vector_index", "target": "embedding"}, "vector_index"),
])
def test_scylla_index_labels(kind: str, options: dict[str, str], label: str) -> None:
    assert ScyllaDBConnector({})._index_type(kind, options) == label


def test_cassandra_index_labels_unchanged() -> None:
    conn = CassandraConnector({})
    assert conn._index_type("CUSTOM", {"class_name": "StorageAttachedIndex"}) == "SAI (storage-attached index)"
    assert conn._index_type("COMPOSITES", {}) == "COMPOSITES"


# --- read-only guard on ScyllaDB-only statements ---------------------------------------

@pytest.mark.parametrize("cql", [
    "PRUNE MATERIALIZED VIEW shop.v WHERE k = 1",
    "INSERT INTO shop.t JSON '{\"k\": 1}'",
    "UPDATE shop.t USING TIMEOUT 5s SET v = 'x' WHERE k = 1",
    "CREATE MATERIALIZED VIEW shop.v AS SELECT * FROM shop.t WHERE k IS NOT NULL PRIMARY KEY (k)",
    "SELECT * FROM shop.t; DELETE FROM shop.t WHERE k = 1",
])
def test_scylla_write_syntax_is_refused(cql: str) -> None:
    with pytest.raises(CqlWriteRefused):
        assert_cql_read_only(cql)


@pytest.mark.parametrize("cql", [
    "SELECT * FROM shop.t WHERE k = 1 BYPASS CACHE",
    "SELECT * FROM shop.t USING TIMEOUT 5s",
    "SELECT JSON k, v FROM shop.t PER PARTITION LIMIT 2",
])
def test_scylla_read_syntax_passes(cql: str) -> None:
    assert assert_cql_read_only(cql).startswith("SELECT")


# --- authoring note ----------------------------------------------------------------

def test_both_keys_carry_the_cql_authoring_note() -> None:
    assert CassandraConnector.authoring_guidance == AUTHORING_GUIDANCE
    assert ScyllaDBConnector.authoring_guidance == AUTHORING_GUIDANCE


# --- live ----------------------------------------------------------------------------

live = pytest.mark.skipif(
    os.environ.get("DATALIC_INTEGRATION") != "1" or not os.environ.get("SCYLLA_TEST_PORT"),
    reason="needs DATALIC_INTEGRATION=1, SCYLLA_TEST_PORT and the seeded ScyllaDB example node",
)


@live
async def test_live_scylla_end_to_end() -> None:
    c = ScyllaDBConnector({"host": os.environ.get("SCYLLA_TEST_HOST", "127.0.0.1"),
                           "port": int(os.environ["SCYLLA_TEST_PORT"]), "keyspace": "shop"})
    try:
        assert (await c.get_version()).startswith("ScyllaDB ")
        assert [t["name"] for t in await c.list_tables()] == ["orders_by_customer"]
        cols = {col.name: col.native_type for col in (await c.describe_table("orders_by_customer")).columns}
        assert cols["customer_id"] == "int · partition key" and cols["order_ts"].endswith("clustering DESC")
        r = await c.read_partition("orders_by_customer", "1", limit=50)
        assert r.rows and r.database_type == "scylladb" and all(x["customer_id"] == 1 for x in r.rows)
        assert len(await c.partition_keys("orders_by_customer", limit=3)) == 3
        idx = {i.name: i.index_type for i in await c.get_indexes("orders_by_customer")}
        assert idx["PRIMARY KEY"] == "partition + clustering"
        assert idx["orders_by_status"] == "global secondary"
        assert idx["orders_by_customer_status"] == "local secondary"
        assert "CREATE TABLE shop.orders_by_customer" in await c.get_ddl("orders_by_customer")
        scope = await c.introspect_scope()
        assert [d["name"] for d in scope["databases"]] == ["shop"]
        with pytest.raises(CqlWriteRefused):
            await c.execute("DELETE FROM shop.orders_by_customer WHERE customer_id = 1")
    finally:
        await c.disconnect()
