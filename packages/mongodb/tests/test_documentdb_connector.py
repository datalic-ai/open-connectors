"""Unit tests for the Amazon DocumentDB connector.

DocumentDB itself is VPC-only and not reachable from CI, so everything
here runs against fakes (and, when DATALIC_MONGODB_TEST_URI is set,
against a plain local mongod — DocumentDB speaks the same wire
protocol). One live-DocumentDB test at the bottom is skipped unless
DOCUMENTDB_URI is set.
"""

import asyncio
import os

import pytest

from datalic_mongodb import (
    CAPABILITIES,
    DOCUMENTDB_CAPABILITIES,
    DocumentDBConnector,
    MongoDBConnector,
)
from datalic_mongodb.connector import (
    DOCUMENTDB_COMPAT_VERSION,
    UNSUPPORTED_STAGES,
    _refuse_unsupported_documentdb_stages,
)


def _run(coro):
    return asyncio.new_event_loop().run_until_complete(coro)


# --- Fakes -----------------------------------------------------------


class _FakeAdmin:
    def __init__(self, build_info: dict | None = None):
        self._build_info = build_info or {}

    async def command(self, name, *args, **kwargs):
        if name == "ping":
            return {"ok": 1}
        if name == "buildInfo":
            return dict(self._build_info)
        raise AssertionError(f"unexpected admin command: {name}")


class _FakeMotorClient:
    """Captures constructor args so tests can assert the TLS preset."""

    last_args: tuple = ()
    last_kwargs: dict = {}

    def __init__(self, *args, **kwargs):
        type(self).last_args = args
        type(self).last_kwargs = kwargs
        self.admin = _FakeAdmin()

    def close(self):
        pass


class _FakeCursor:
    def __init__(self, docs):
        self._docs = docs

    async def to_list(self, n):
        return list(self._docs)[: n or len(self._docs)]


class _FakeCollection:
    def __init__(self, docs=None):
        self.docs = docs or []
        self.seen_pipelines: list[list] = []

    def aggregate(self, pipeline, **kwargs):
        self.seen_pipelines.append(pipeline)
        return _FakeCursor(self.docs)


class _FakeDB:
    def __init__(self, collections: dict[str, _FakeCollection]):
        self._collections = collections
        self.name = "testdb"

    def __getitem__(self, name):
        return self._collections[name]


def _connector_with(collections: dict[str, _FakeCollection]) -> DocumentDBConnector:
    conn = DocumentDBConnector({"database": "testdb"})
    conn._client = {"testdb": _FakeDB(collections)}
    return conn


# --- Connection preset -----------------------------------------------


class TestConnectionPreset:
    def _connect(self, monkeypatch, config):
        import motor.motor_asyncio

        monkeypatch.setattr(
            motor.motor_asyncio, "AsyncIOMotorClient", _FakeMotorClient
        )
        conn = DocumentDBConnector(config)
        _run(conn.connect())
        return _FakeMotorClient.last_args, _FakeMotorClient.last_kwargs

    def test_tls_on_by_default(self, monkeypatch):
        _, kwargs = self._connect(monkeypatch, {"database": "mydb"})
        assert kwargs["tls"] is True

    def test_retry_writes_always_false(self, monkeypatch):
        """DocumentDB rejects retryable writes; the driver must never ask."""
        _, kwargs = self._connect(monkeypatch, {"database": "mydb"})
        assert kwargs["retryWrites"] is False

    def test_ca_bundle_forwarded(self, monkeypatch):
        _, kwargs = self._connect(
            monkeypatch,
            {"database": "mydb", "tls_ca_file": "/etc/ssl/global-bundle.pem"},
        )
        assert kwargs["tlsCAFile"] == "/etc/ssl/global-bundle.pem"

    def test_no_ca_bundle_key_when_unset(self, monkeypatch):
        _, kwargs = self._connect(monkeypatch, {"database": "mydb"})
        assert "tlsCAFile" not in kwargs

    def test_direct_connection_only_when_configured(self, monkeypatch):
        _, kwargs = self._connect(monkeypatch, {"database": "mydb"})
        assert "directConnection" not in kwargs
        _, kwargs = self._connect(
            monkeypatch, {"database": "mydb", "direct_connection": True}
        )
        assert kwargs["directConnection"] is True

    def test_tls_can_be_disabled_for_test_rigs(self, monkeypatch):
        _, kwargs = self._connect(monkeypatch, {"database": "mydb", "tls": False})
        assert kwargs["tls"] is False

    def test_plain_mongodb_gets_no_preset(self, monkeypatch):
        """The base connector's motor call must stay kwargs-free — the
        preset belongs to the DocumentDB subclass only."""
        import motor.motor_asyncio

        monkeypatch.setattr(
            motor.motor_asyncio, "AsyncIOMotorClient", _FakeMotorClient
        )
        conn = MongoDBConnector({"database": "mydb"})
        _run(conn.connect())
        assert _FakeMotorClient.last_kwargs == {}


# --- Stage guard ------------------------------------------------------


class TestStageGuard:
    def test_unsupported_stage_refused_with_name_and_version(self):
        conn = _connector_with({"orders": _FakeCollection()})
        with pytest.raises(ValueError) as exc:
            _run(conn.execute({
                "collection": "orders",
                "pipeline": [{"$facet": {"a": [{"$count": "n"}]}}],
            }))
        assert "$facet" in str(exc.value)
        assert DOCUMENTDB_COMPAT_VERSION in str(exc.value)

    def test_supported_pipeline_passes_through(self):
        coll = _FakeCollection(docs=[{"_id": "x", "total": 5}])
        conn = _connector_with({"orders": coll})
        resp = _run(conn.execute({
            "collection": "orders",
            "pipeline": [
                {"$match": {"status": "done"}},
                {"$group": {"_id": "$region", "total": {"$sum": "$amount"}}},
                {"$sort": {"total": -1}},
            ],
        }))
        assert resp.row_count == 1
        assert len(coll.seen_pipelines) == 1

    def test_nested_lookup_pipeline_is_scanned(self):
        conn = _connector_with({"orders": _FakeCollection()})
        with pytest.raises(ValueError) as exc:
            _run(conn.execute({
                "collection": "orders",
                "pipeline": [{
                    "$lookup": {
                        "from": "items",
                        "pipeline": [{"$sortByCount": "$sku"}],
                        "as": "top_items",
                    },
                }],
            }))
        assert "$sortByCount" in str(exc.value)

    def test_count_query_guarded(self):
        conn = _connector_with({"orders": _FakeCollection()})
        with pytest.raises(ValueError) as exc:
            _run(conn.count_query({
                "collection": "orders",
                "pipeline": [{"$bucketAuto": {"groupBy": "$a", "buckets": 3}}],
            }))
        assert "$bucketAuto" in str(exc.value)

    def test_plain_mongodb_unaffected(self):
        """The guard lives on the subclass; plain MongoDB still accepts
        every stage DocumentDB refuses."""
        coll = _FakeCollection(docs=[])
        conn = MongoDBConnector({"database": "testdb"})
        conn._client = {"testdb": _FakeDB({"orders": coll})}
        _run(conn.execute({
            "collection": "orders",
            "pipeline": [{"$facet": {"a": [{"$count": "n"}]}}],
        }))
        assert len(coll.seen_pipelines) == 1

    def test_non_dict_stage_tolerated(self):
        # Malformed stages are the server's problem; the guard must not
        # crash on them.
        _refuse_unsupported_documentdb_stages(["not-a-stage", 42])


class TestUnsupportedStagesSet:
    def test_stages_aws_marks_unsupported_are_listed(self):
        # DocumentDB 5.0 column = "No" in the AWS supported-operations table.
        expected = {
            "$bucket", "$bucketAuto", "$facet", "$graphLookup",
            "$listLocalSessions", "$listSessions", "$merge",
            "$planCacheStats", "$replaceWith", "$set", "$setWindowFields",
            "$sortByCount", "$unionWith", "$unset", "$vectorSearch",
        }
        assert UNSUPPORTED_STAGES == frozenset(expected)

    def test_common_supported_stages_not_blocked(self):
        # DocumentDB 5.0 column = "Yes" — wrongly blocking a supported
        # stage is worse than letting an unsupported one fail loudly at
        # the server.
        for stage in (
            "$addFields", "$changeStream", "$collStats", "$count",
            "$currentOp", "$geoNear", "$group", "$indexStats", "$limit",
            "$lookup", "$match", "$out", "$project", "$redact",
            "$replaceRoot", "$sample", "$search", "$skip", "$sort",
            "$unwind",
        ):
            assert stage not in UNSUPPORTED_STAGES, stage


# --- Version string ---------------------------------------------------


class TestVersionString:
    def _version_for(self, build_info):
        conn = DocumentDBConnector({"database": "testdb"})

        class _Client:
            admin = _FakeAdmin(build_info)

        conn._client = _Client()
        return _run(conn.get_version())

    def test_version_surfaces_compat_family(self):
        assert self._version_for({"version": "5.0.0"}) == (
            "DocumentDB 5.0 (MongoDB 5.0.0 compatible)"
        )

    def test_missing_version_does_not_crash(self):
        assert self._version_for({}) == "DocumentDB (unknown compatibility version)"


# --- Identity ---------------------------------------------------------


class TestIdentity:
    def test_database_type(self):
        conn = DocumentDBConnector({"database": "testdb"})
        assert conn.database_type == "documentdb"

    def test_query_response_labeled_documentdb(self):
        conn = _connector_with({"orders": _FakeCollection(docs=[{"a": 1}])})
        resp = _run(conn.execute({
            "collection": "orders",
            "pipeline": [{"$match": {}}],
        }))
        assert resp.database_type == "documentdb"

    def test_capability_flags_match_mongodb(self):
        # Coarse flags are identical for DocumentDB 5.0; the differences
        # are stage-level and enforced by UNSUPPORTED_STAGES.
        assert DOCUMENTDB_CAPABILITIES == CAPABILITIES

    def test_registry_create(self):
        from datalic_db_core import ConnectorRegistry

        ConnectorRegistry.reset()
        ConnectorRegistry.register("documentdb", DocumentDBConnector)
        instance = ConnectorRegistry.create("documentdb", {"database": "mydb"})
        assert isinstance(instance, DocumentDBConnector)
        assert isinstance(instance, MongoDBConnector)


# --- Integration: plain mongod (wire-compatible stand-in) -------------

_MONGO_TEST_URI = os.environ.get("DATALIC_MONGODB_TEST_URI")


@pytest.mark.skipif(
    not _MONGO_TEST_URI,
    reason="set DATALIC_MONGODB_TEST_URI (e.g. mongodb://localhost:27018) "
    "to run against a local mongod",
)
class TestAgainstLocalMongod:
    """DocumentDB is VPC-only, so end-to-end plumbing (connect, list,
    describe, execute) is exercised against a plain mongod with the TLS
    preset relaxed. The preset and stage guard are still the subclass's."""

    def _connector(self):
        return DocumentDBConnector({
            "uri": f"{_MONGO_TEST_URI}/docdbtest",
            "database": "docdbtest",
            "tls": False,
        })

    def _seed(self):
        async def seed():
            conn = self._connector()
            await conn.connect()
            coll = conn._db["orders"]
            await coll.delete_many({})
            await coll.insert_many([
                {"region": "north", "amount": 10},
                {"region": "north", "amount": 5},
                {"region": "south", "amount": 7},
            ])
            return conn

        return seed

    def test_connect_list_describe_execute(self):
        async def flow():
            conn = await self._seed()()
            tables = await conn.list_tables()
            assert any(t["name"] == "orders" for t in tables)

            schema = await conn.describe_table("orders")
            assert schema.database_type == "documentdb"
            assert any(c.name == "region" for c in schema.columns)

            resp = await conn.execute({
                "collection": "orders",
                "pipeline": [
                    {"$group": {"_id": "$region", "total": {"$sum": "$amount"}}},
                    {"$sort": {"total": -1}},
                ],
            })
            assert resp.database_type == "documentdb"
            totals = {r["_id"]: r["total"] for r in resp.rows}
            assert totals == {"north": 15, "south": 7}

            with pytest.raises(ValueError) as exc:
                await conn.execute({
                    "collection": "orders",
                    "pipeline": [{"$sortByCount": "$region"}],
                })
            assert "$sortByCount" in str(exc.value)
            await conn.disconnect()

        _run(flow())


# --- Live Amazon DocumentDB (skip unless credentials provided) --------


@pytest.mark.skipif(
    not os.environ.get("DOCUMENTDB_URI"),
    reason="set DOCUMENTDB_URI (and optionally DOCUMENTDB_CA_FILE, "
    "DOCUMENTDB_DATABASE) to run against a real DocumentDB cluster; "
    "requires network access into the cluster's VPC",
)
class TestLiveDocumentDB:
    def test_connect_and_version(self):
        async def flow():
            conn = DocumentDBConnector({
                "uri": os.environ["DOCUMENTDB_URI"],
                "database": os.environ.get("DOCUMENTDB_DATABASE", "test"),
                "tls_ca_file": os.environ.get("DOCUMENTDB_CA_FILE"),
            })
            await conn.connect()
            version = await conn.get_version()
            assert version.startswith("DocumentDB ")
            assert "compatible" in version
            await conn.list_tables()
            await conn.disconnect()

        _run(flow())
