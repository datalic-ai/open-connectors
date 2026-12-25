"""Tests for Neo4j write-back (stubbed async session)."""

from __future__ import annotations

import asyncio

import pytest

from datalic_neo4j.writeback import Neo4jWriteMixin, WriteTargetSpec


def run(coro):
    return asyncio.run(coro)


class StubResult:
    def __init__(self, record):
        self._record = record

    async def single(self):
        return self._record


class StubRecord(dict):
    def __getitem__(self, key):
        return dict.__getitem__(self, key)


class StubSession:
    def __init__(self, driver):
        self.driver = driver

    async def run(self, query, **params):
        self.driver.queries.append((query, params))
        if "count(n)" in query:
            # Return current node count under the label
            label = query.split(":")[1].split(")")[0]
            count = self.driver.label_counts.get(label, 0)
            return StubResult(StubRecord(c=count))
        if "UNWIND" in query and "CREATE (n:" in query:
            label = query.split("CREATE (n:")[1].split(")")[0]
            rows = params.get("rows", [])
            self.driver.created.extend((label, dict(r)) for r in rows)
            self.driver.label_counts[label] = (
                self.driver.label_counts.get(label, 0) + len(rows)
            )
        if "CREATE (b:" in query and "MATCH (n:" in query:
            src = query.split("MATCH (n:")[1].split(")")[0]
            dst = query.split("CREATE (b:")[1].split(")")[0]
            self.driver.label_counts[dst] = self.driver.label_counts.get(src, 0)
        if "DETACH DELETE" in query:
            label = query.split(":")[1].split(")")[0]
            self.driver.label_counts[label] = 0
        return StubResult(None)

    async def __aenter__(self):
        return self

    async def __aexit__(self, *a):
        pass


class StubDriver:
    def __init__(self, label_counts=None):
        self.queries = []
        self.created = []
        self.label_counts = label_counts or {}

    def session(self):
        return StubSession(self)


class Harness(Neo4jWriteMixin):
    def __init__(self, label_counts=None):
        self._driver = StubDriver(label_counts)


class TestNeo4jWriteBack:
    def test_supports(self):
        assert Harness().supports_write() == {"new", "replace", "in_place"}

    def test_new_creates_nodes(self):
        h = Harness()
        target = WriteTargetSpec(
            table="Order",
            columns=(("id", "integer"), ("name", "string")),
        )
        res = run(h.write_new(target, [{"id": 1, "name": "A"}, {"id": 2, "name": "B"}]))
        assert res.rows_written == 2
        assert res.destination == ":Order"
        created_labels = [label for label, _ in h._driver.created]
        assert all(l == "Order" for l in created_labels)
        assert len(h._driver.created) == 2

    def test_new_existing_fails(self):
        h = Harness(label_counts={"Order": 5})
        with pytest.raises(ValueError, match="already exists"):
            run(h.write_new(
                WriteTargetSpec(table="Order", columns=(("id", "integer"),)),
                [{"id": 1}],
            ))

    def test_replace_snapshots_to_backup(self):
        h = Harness(label_counts={"Order": 3})
        res = run(h.write_replace(
            WriteTargetSpec(table="Order", columns=(("id", "integer"),)),
            [{"id": 99}],
        ))
        assert res.backup is not None
        assert ":Order_bak_" in res.backup.identifier
        # Snapshot query should MATCH before DETACH DELETE
        qs = [q for q, _ in h._driver.queries]
        snap = next(i for i, q in enumerate(qs) if "CREATE (b:" in q and "properties(n)" in q)
        delete = next(i for i, q in enumerate(qs) if "DETACH DELETE" in q)
        assert snap < delete

    def test_replace_without_backup(self):
        h = Harness(label_counts={"Order": 3})
        res = run(h.write_replace(
            WriteTargetSpec(table="Order", columns=(("id", "integer"),)),
            [{"id": 1}], backup=False,
        ))
        assert res.backup is None
        qs = [q for q, _ in h._driver.queries]
        assert any("DETACH DELETE" in q for q in qs)
        assert not any("CREATE (b:" in q for q in qs)

    def test_in_place_snapshots_and_replaces(self):
        h = Harness(label_counts={"Order": 3})
        res = run(h.write_in_place(
            WriteTargetSpec(table="Order", columns=(("id", "integer"),)),
            [{"id": 1}],
        ))
        assert res.backup.extra.get("mode") == "snapshot"

    def test_in_place_missing_fails(self):
        h = Harness()
        with pytest.raises(ValueError, match="existing target"):
            run(h.write_in_place(
                WriteTargetSpec(table="Order", columns=(("id", "integer"),)),
                [{"id": 1}],
            ))

    def test_invalid_label_rejected(self):
        h = Harness()
        with pytest.raises(ValueError, match="Invalid Neo4j label"):
            run(h.write_new(
                WriteTargetSpec(table="bad-label", columns=(("id", "integer"),)),
                [{"id": 1}],
            ))

    def test_connector_inherits_mixin(self):
        from datalic_neo4j import Neo4jConnector
        assert issubclass(Neo4jConnector, Neo4jWriteMixin)
