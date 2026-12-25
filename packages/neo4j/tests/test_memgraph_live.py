"""Live Memgraph tests — opt-in, against a real server.

Run when ``MEMGRAPH_TEST_URI`` points at a Memgraph Bolt endpoint seeded by
``memgraph/examples/seed.py`` (skipped otherwise):

    docker compose -p p7wrap-memgraph -f memgraph/examples/docker-compose.yml up -d --wait
    MEMGRAPH_TEST_URI=bolt://127.0.0.1:17688 python memgraph/examples/seed.py
    MEMGRAPH_TEST_URI=bolt://127.0.0.1:17688 neo4j/.venv/bin/python -m pytest \\
        neo4j/tests/test_memgraph_live.py -q

Each test pins one place the Memgraph server differs from Neo4j and that the
unit fakes can only assume.
"""

from __future__ import annotations

import asyncio
import os
from typing import Any, Awaitable, Callable, TypeVar

import pytest

from datalic_db_core.read_only import ReadOnlyViolationError
from datalic_db_core import AccessPolicy, ObjectPolicy, ObjectRef, Permission, VECTOR_NATIVE
from datalic_neo4j import MemgraphConnector

pytestmark = pytest.mark.skipif(
    not os.environ.get("MEMGRAPH_TEST_URI"),
    reason="set MEMGRAPH_TEST_URI to run live Memgraph tests",
)

T = TypeVar("T")


def _with_conn(fn: Callable[[MemgraphConnector], Awaitable[T]]) -> T:
    async def go() -> T:
        conn = MemgraphConnector({"uri": os.environ["MEMGRAPH_TEST_URI"]})
        await conn.connect()
        try:
            return await fn(conn)
        finally:
            await conn.disconnect()

    return asyncio.run(go())


def test_version_names_memgraph() -> None:
    version = _with_conn(lambda c: c.get_version())
    assert version.startswith("Memgraph ") and version != "Memgraph (unknown version)"


def test_labels_and_types_without_db_procedures() -> None:
    async def go(c: MemgraphConnector) -> tuple[list[str], list[str]]:
        return [t["name"] for t in await c.list_tables()], await c.get_relationship_types()

    labels, types = _with_conn(go)
    assert {"Person", "Movie", "Doc"} <= set(labels)
    assert "ACTED_IN" in types


def test_read_paging_and_count_through_inherited_paths() -> None:
    async def go(c: MemgraphConnector) -> tuple[Any, Any, int, Any]:
        page = await c.read_rows("Person", limit=2, offset=1, order_by="name")
        q = await c.execute("MATCH (p:Person) RETURN p.name AS name", max_rows=2, order_by="name", offset=1)
        n = await c.count_query("MATCH (p:Person) RETURN p")
        desc = await c.describe_table("Person")
        return page, q, n, desc

    page, q, n, desc = _with_conn(go)
    assert page.database_type == "memgraph" and page.row_count == 2
    assert [r["name"] for r in q.rows] == ["Bob", "Chen"]
    assert n == 3
    assert {"name", "born"} <= {c.name for c in desc.columns}


def test_indexes_constraints_and_ddl() -> None:
    async def go(c: MemgraphConnector) -> tuple[Any, Any, str]:
        idx = await c.get_indexes("Person")
        cons = await c.get_constraints("Person")
        ddl = await c.get_object_ddl(idx[0].name, "indexes")
        return idx, cons, ddl

    idx, cons, ddl = _with_conn(go)
    assert idx[0].columns == ["name"]
    assert cons and cons[0]["properties"] == ["email"]
    assert ddl == "CREATE INDEX ON :Person(name);"


def test_explain_and_profile_return_plan_rows() -> None:
    async def go(c: MemgraphConnector) -> tuple[str, str]:
        e = await c.explain("MATCH (p:Person) RETURN p.name")
        p = await c.explain("MATCH (p:Person) RETURN p.name", analyze=True)
        return e.plan_text, p.plan_text

    plan, profile = _with_conn(go)
    assert "Produce" in plan
    assert "Produce" in profile


def test_stats_scope_objects_and_transactions() -> None:
    async def go(c: MemgraphConnector) -> tuple[Any, dict, list, list]:
        return (await c.get_database_stats(), await c.introspect_scope(),
                await c.list_objects("procedures"), await c.get_running_queries())

    stats, scope, procs, running = _with_conn(go)
    assert stats.database_type == "memgraph" and stats.extra["total_nodes"] >= 5
    assert scope["databases"][0]["name"] == "memgraph"
    assert any(o.name == "mg.procedures" for o in procs)
    assert isinstance(running, list)


def test_writes_are_refused_before_the_server() -> None:
    async def go(c: MemgraphConnector) -> None:
        for cypher in ("MATCH (n) DETACH DELETE n", "STORAGE MODE IN_MEMORY_ANALYTICAL", "FREE MEMORY"):
            with pytest.raises(ReadOnlyViolationError):
                await c.execute(cypher)

    _with_conn(go)
    assert _with_conn(lambda c: c.count_rows("Person")) == 3


def test_vector_search_through_memgraph_index() -> None:
    async def go(c: MemgraphConnector) -> Any:
        await c.detect_vector_search()
        assert c.VECTOR_SEARCH_MODE == VECTOR_NATIVE
        doc = ObjectRef(database="memgraph", name="Doc")
        policy = AccessPolicy(
            objects={doc: ObjectPolicy(permission=Permission.READ)},
            default_permission=Permission.NONE,
        )
        return await c.search_vector(
            doc, [1.0, 0.0, 0.0], policy,
            ["title", "emb"], "emb", columns=["title"], top_k=2,
        )

    resp = _with_conn(go)
    assert resp.database_type == "memgraph"
    assert resp.rows[0]["title"] == "x-axis"
    assert resp.native_metadata["score_kind"] == "similarity"
