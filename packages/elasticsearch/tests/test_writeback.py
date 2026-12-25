"""Tests for Elasticsearch write-back methods (stubbed AsyncElasticsearch)."""

from __future__ import annotations

import asyncio

import pytest

from datalic_elasticsearch.writeback import (
    ElasticsearchWriteMixin,
    WriteTargetSpec,
)


def run(coro):
    return asyncio.run(coro)


# ─── Stub elasticsearch-py AsyncElasticsearch ───────────────────────────────


class StubIndicesAPI:
    def __init__(self, client: "StubClient"):
        self._c = client

    async def exists(self, *, index):
        return index in self._c.indices_data

    async def create(self, *, index, mappings=None):
        self._c.indices_data[index] = {"mappings": mappings, "docs": []}
        self._c.calls.append(("indices.create", index))

    async def delete(self, *, index):
        self._c.indices_data.pop(index, None)
        self._c.calls.append(("indices.delete", index))


class StubClient:
    def __init__(self):
        self.indices_data: dict[str, dict] = {}
        self.calls: list[tuple] = []
        self.indices = StubIndicesAPI(self)

    async def bulk(self, *, operations, refresh=True):
        # operations alternates {"index":{"_index":...}} and doc
        i = 0
        while i < len(operations):
            meta = operations[i]
            doc = operations[i + 1]
            idx = meta["index"]["_index"]
            self.indices_data.setdefault(idx, {"docs": []})["docs"].append(doc)
            i += 2
        self.calls.append(("bulk", len(operations) // 2))

    async def reindex(self, *, source, dest, refresh=True):
        src = source["index"]
        dst = dest["index"]
        src_docs = self.indices_data.get(src, {}).get("docs", [])
        self.indices_data[dst] = {"docs": list(src_docs)}
        self.calls.append(("reindex", src, dst))

    async def delete_by_query(self, *, index, query, refresh=True):
        if index in self.indices_data:
            self.indices_data[index]["docs"] = []
        self.calls.append(("delete_by_query", index))


class Harness(ElasticsearchWriteMixin):
    def __init__(self, client):
        self._client = client


@pytest.fixture
def harness():
    c = StubClient()
    return Harness(c), c


class TestElasticsearchWriteBack:
    def test_supports(self, harness):
        h, _ = harness
        assert h.supports_write() == {"new", "replace", "in_place"}

    def test_new_create_and_bulk(self, harness):
        h, c = harness
        target = WriteTargetSpec(
            table="orders",
            columns=(("id", "integer"), ("name", "string")),
        )
        result = run(
            h.write_new(target, [{"id": 1, "name": "A"}, {"id": 2, "name": "B"}])
        )
        assert result.rows_written == 2
        assert result.mode == "new"
        assert ("indices.create", "orders") in c.calls
        assert c.indices_data["orders"]["docs"] == [
            {"id": 1, "name": "A"}, {"id": 2, "name": "B"}
        ]
        # Mapping translated
        mapping = c.indices_data["orders"]["mappings"]
        assert mapping["properties"]["id"]["type"] == "long"
        assert mapping["properties"]["name"]["type"] == "text"

    def test_new_existing_fails(self, harness):
        h, c = harness
        c.indices_data["orders"] = {"docs": []}
        with pytest.raises(ValueError, match="already exists"):
            run(h.write_new(WriteTargetSpec(table="orders"), [{"x": 1}]))

    def test_replace_reindex_backup(self, harness):
        h, c = harness
        c.indices_data["orders"] = {"docs": [{"old": True}]}
        result = run(
            h.write_replace(WriteTargetSpec(table="orders"), [{"new": True}])
        )
        assert result.backup is not None
        assert "bak_" in result.backup.identifier
        # Reindex happened before delete
        reindex_idx = next(i for i, c_ in enumerate(c.calls) if c_[0] == "reindex")
        delete_idx = next(i for i, c_ in enumerate(c.calls) if c_[0] == "indices.delete")
        assert reindex_idx < delete_idx
        # Backup preserved original doc
        assert c.indices_data[result.backup.identifier]["docs"] == [{"old": True}]
        # Target has new doc
        assert c.indices_data["orders"]["docs"] == [{"new": True}]

    def test_replace_without_backup_deletes(self, harness):
        h, c = harness
        c.indices_data["orders"] = {"docs": [{"old": True}]}
        result = run(
            h.write_replace(
                WriteTargetSpec(table="orders"), [{"new": True}], backup=False
            )
        )
        assert result.backup is None
        # No reindex call
        assert not any(call[0] == "reindex" for call in c.calls)
        assert ("indices.delete", "orders") in c.calls

    def test_in_place_snapshots_and_replaces(self, harness):
        h, c = harness
        c.indices_data["orders"] = {"docs": [{"old": True}]}
        result = run(
            h.write_in_place(WriteTargetSpec(table="orders"), [{"new": 1}])
        )
        assert result.backup is not None
        assert result.backup.extra.get("mode") == "snapshot"
        # Snapshot contains original
        assert c.indices_data[result.backup.identifier]["docs"] == [{"old": True}]
        # Target has new docs (delete_by_query then bulk)
        dbq_idx = next(i for i, c_ in enumerate(c.calls) if c_[0] == "delete_by_query")
        reindex_idx = next(i for i, c_ in enumerate(c.calls) if c_[0] == "reindex")
        assert reindex_idx < dbq_idx
        assert c.indices_data["orders"]["docs"] == [{"new": 1}]

    def test_in_place_missing_fails(self, harness):
        h, _ = harness
        with pytest.raises(ValueError, match="existing target"):
            run(h.write_in_place(WriteTargetSpec(table="orders"), [{"x": 1}]))

    def test_requires_index_name(self, harness):
        h, _ = harness
        with pytest.raises(ValueError, match="target.table"):
            run(h.write_new(WriteTargetSpec(), []))

    def test_connector_inherits_mixin(self):
        from datalic_elasticsearch import ElasticsearchConnector

        assert issubclass(ElasticsearchConnector, ElasticsearchWriteMixin)

    def test_type_mapping(self, harness):
        h, c = harness
        target = WriteTargetSpec(
            table="t",
            columns=(
                ("s", "string"),
                ("i", "integer"),
                ("f", "float"),
                ("b", "boolean"),
                ("ts", "timestamp"),
                ("j", "json"),
                ("bin", "binary"),
            ),
        )
        run(h.write_new(target, []))
        props = c.indices_data["t"]["mappings"]["properties"]
        assert props["s"]["type"] == "text"
        assert props["i"]["type"] == "long"
        assert props["f"]["type"] == "double"
        assert props["b"]["type"] == "boolean"
        assert props["ts"]["type"] == "date"
        assert props["j"]["type"] == "object"
        assert props["bin"]["type"] == "binary"
