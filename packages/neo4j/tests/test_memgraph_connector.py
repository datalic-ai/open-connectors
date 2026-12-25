"""Memgraph connector-key tests (unit, with a fake query runner).

Memgraph speaks Bolt + openCypher, so ``MemgraphConnector`` reuses the Neo4j
driver and every Cypher read path. What these tests pin is where Memgraph's
server differs from Neo4j's: the catalog statements it understands, the
version / plan / transaction shapes it returns, the single-database scope,
its own write/admin statements on the read-only guard, the vector-index
procedure, and the ``memgraph`` label on every response.
"""

from __future__ import annotations

import asyncio
from typing import Any

import pytest

from datalic_db_core.read_only import ReadOnlyViolationError
from datalic_db_core import VECTOR_NATIVE, VECTOR_NONE, VectorSearchUnsupported
from datalic_neo4j import MEMGRAPH_CAPABILITIES, MemgraphConnector, Neo4jConnector
from datalic_neo4j.authoring import MEMGRAPH_AUTHORING_GUIDANCE
from datalic_neo4j.memgraph import (
    DEFAULT_MEMGRAPH_DATABASE,
    _constraint_ddl,
    _format_plan_rows,
)
from datalic_neo4j.read_guard import enforce_memgraph_read_only, is_memgraph_mutation


class _Recorder:
    """Stands in for ``_run_query``: records Cypher, answers by statement prefix."""

    def __init__(self, answers: dict[str, list[dict[str, Any]]]) -> None:
        self.answers = answers
        self.calls: list[tuple[str, dict[str, Any]]] = []

    async def __call__(self, cypher: str, **params: Any) -> list[dict[str, Any]]:
        self.calls.append((cypher, params))
        for prefix, rows in self.answers.items():
            if cypher.startswith(prefix):
                return rows
        raise AssertionError(f"unexpected Cypher: {cypher!r}")


def _conn(answers: dict[str, list[dict[str, Any]]], **config: Any) -> tuple[MemgraphConnector, _Recorder]:
    conn = MemgraphConnector({"uri": "bolt://localhost:7687", **config})
    rec = _Recorder(answers)
    conn._run_query = rec  # type: ignore[method-assign]
    return conn, rec


_LABELS = {"MATCH (n) UNWIND labels(n)": [{"label": "Person"}, {"label": "Movie"}]}
_TYPES = {"MATCH ()-[r]->()": [{"relationshipType": "ACTED_IN"}]}


class TestIdentityAndConfig:
    def test_key_and_family(self) -> None:
        assert MemgraphConnector.database_type == "memgraph"
        assert issubclass(MemgraphConnector, Neo4jConnector)
        assert MEMGRAPH_CAPABILITIES.explain and MEMGRAPH_CAPABILITIES.indexes

    def test_session_names_no_database_by_default(self) -> None:
        """Memgraph Community refuses a session naming an unknown database, and
        the Neo4j default ("neo4j") is exactly that — so none is named."""
        assert MemgraphConnector({})._database is None
        assert MemgraphConnector({"database": "tenant_a"})._database == "tenant_a"

    def test_no_credentials_by_default(self) -> None:
        """Memgraph ships with auth off; the Neo4j default user must not leak in."""
        conn = MemgraphConnector({})
        assert conn._username == "" and conn._password == ""

    def test_authoring_note_is_declared(self) -> None:
        assert MemgraphConnector.authoring_guidance == MEMGRAPH_AUTHORING_GUIDANCE
        assert getattr(Neo4jConnector, "authoring_guidance", None) is None


class TestCatalog:
    def test_labels_come_from_a_graph_scan_not_db_labels(self) -> None:
        conn, rec = _conn(_LABELS)
        tables = asyncio.run(conn.list_tables())
        assert [t["name"] for t in tables] == ["Person", "Movie"]
        assert tables[0] == {"name": "Person", "schema": None, "fully_qualified": "Person"}
        assert "db.labels" not in rec.calls[0][0]
        assert "LIMIT" in rec.calls[0][0]

    def test_relationship_types_come_from_a_graph_scan(self) -> None:
        conn, rec = _conn(_TYPES)
        assert asyncio.run(conn.get_relationship_types()) == ["ACTED_IN"]
        assert "db.relationshipTypes" not in rec.calls[0][0]

    def test_version_from_show_version(self) -> None:
        conn, _ = _conn({"SHOW VERSION": [{"version": "3.2.1"}]})
        assert asyncio.run(conn.get_version()) == "Memgraph 3.2.1"

    def test_version_unknown_when_server_answers_nothing(self) -> None:
        conn, _ = _conn({"SHOW VERSION": []})
        assert asyncio.run(conn.get_version()) == "Memgraph (unknown version)"

    def test_indexes_from_show_index_info(self) -> None:
        conn, _ = _conn({"SHOW INDEX INFO": [
            {"index type": "label+property", "label": "Person", "property": "name", "count": 3},
            {"index type": "label", "label": "Movie", "property": None, "count": 2},
        ]})
        idx = asyncio.run(conn.get_indexes("Person"))
        assert len(idx) == 1
        assert idx[0].name == ":Person(name)"
        assert idx[0].columns == ["name"]
        assert idx[0].index_type == "label+property"

    def test_constraints_from_show_constraint_info(self) -> None:
        conn, _ = _conn({"SHOW CONSTRAINT INFO": [
            {"constraint type": "unique", "label": "Person", "properties": ["email"]},
            {"constraint type": "exists", "label": "Movie", "properties": "title"},
        ]})
        all_c = asyncio.run(conn.get_constraints())
        assert [c["type"] for c in all_c] == ["unique", "exists"]
        assert all_c[1]["properties"] == ["title"]
        assert [c["labels"] for c in asyncio.run(conn.get_constraints("Person"))] == [["Person"]]

    def test_object_ddl_is_rebuilt_from_the_catalog_row(self) -> None:
        conn, _ = _conn({
            "SHOW INDEX INFO": [{"index type": "label+property", "label": "Person", "property": "name"}],
            "SHOW CONSTRAINT INFO": [{"constraint type": "unique", "label": "Person", "properties": ["email"]}],
        })
        assert asyncio.run(conn.get_object_ddl(":Person(name)", "indexes")) == "CREATE INDEX ON :Person(name);"
        assert asyncio.run(conn.get_object_ddl("unique :Person(email)", "constraints")) == (
            "CREATE CONSTRAINT ON (n:Person) ASSERT n.email IS UNIQUE;"
        )
        with pytest.raises(ValueError, match="not found"):
            asyncio.run(conn.get_object_ddl(":Nope(x)", "indexes"))
        with pytest.raises(ValueError, match="no DDL"):
            asyncio.run(conn.get_object_ddl("Person", "node_labels"))

    def test_constraint_ddl_unknown_kind_raises(self) -> None:
        with pytest.raises(ValueError, match="unknown Memgraph constraint type"):
            _constraint_ddl("mystery", "L", ["p"])
        assert "IS TYPED" in _constraint_ddl("data_type", "L", ["p"])
        assert "EXISTS (n.p)" in _constraint_ddl("exists", "L", ["p"])

    def test_list_objects_uses_memgraph_statements(self) -> None:
        conn, rec = _conn({
            **_LABELS, **_TYPES,
            "MATCH (n) UNWIND keys(n)": [{"propertyKey": "name"}],
            "CALL mg.procedures()": [{"name": "mg.procedures"}],
            "CALL mg.functions()": [{"name": "toUpper"}],
            "SHOW INDEX INFO": [], "SHOW CONSTRAINT INFO": [],
        })
        for category, expected in (
            ("node_labels", ["Person", "Movie"]), ("rel_types", ["ACTED_IN"]),
            ("property_keys", ["name"]), ("procedures", ["mg.procedures"]),
            ("functions", ["toUpper"]), ("indexes", []), ("constraints", []),
        ):
            assert [o.name for o in asyncio.run(conn.list_objects(category))] == expected
        assert not any("SHOW PROCEDURES" in c or "db." in c for c, _ in rec.calls)

    def test_list_objects_unknown_category_raises(self) -> None:
        conn, _ = _conn({})
        with pytest.raises(ValueError, match="unknown object category"):
            asyncio.run(conn.list_objects("tables"))

    def test_search_objects_matches_labels_and_types(self) -> None:
        conn, _ = _conn({**_LABELS, **_TYPES, "SHOW INDEX INFO": [], "SHOW CONSTRAINT INFO": []})
        names = [o.name for o in asyncio.run(conn.search_objects("act"))]
        assert names == ["ACTED_IN"]

    def test_introspect_scope_is_one_database(self) -> None:
        """No system database or SHOW DATABASES on Memgraph Community."""
        conn, rec = _conn(_LABELS)
        conn._driver = object()  # connect() is a no-op once a driver exists
        scope = asyncio.run(conn.introspect_scope())
        assert scope["databases"] == [{"name": DEFAULT_MEMGRAPH_DATABASE, "schema_count": 1, "table_count": 2}]
        assert [o["name"] for o in scope["objects"]] == ["Person", "Movie"]
        assert not any("SHOW DATABASES" in c for c, _ in rec.calls)


class TestPlansStatsAndTransactions:
    def test_explain_reads_plan_rows(self) -> None:
        conn, rec = _conn({"EXPLAIN": [{"QUERY PLAN": " * Produce {n}"}, {"QUERY PLAN": " * Once"}]})
        result = asyncio.run(conn.explain("MATCH (n) RETURN n;"))
        assert result.plan_text == " * Produce {n}\n * Once"
        assert rec.calls[0][0] == "EXPLAIN MATCH (n) RETURN n"

    def test_profile_reads_operator_rows(self) -> None:
        conn, rec = _conn({"PROFILE": [{"OPERATOR": "* Produce", "ACTUAL HITS": 2}]})
        result = asyncio.run(conn.explain("MATCH (n) RETURN n", analyze=True))
        assert result.plan_text == "OPERATOR: * Produce | ACTUAL HITS: 2"
        assert rec.calls[0][0].startswith("PROFILE ")

    def test_explain_refuses_a_write(self) -> None:
        conn, rec = _conn({})
        with pytest.raises(ReadOnlyViolationError):
            asyncio.run(conn.explain("MATCH (n) DETACH DELETE n"))
        assert rec.calls == []

    def test_format_plan_rows_empty(self) -> None:
        assert _format_plan_rows([]) == ""

    def test_database_stats_from_storage_info(self) -> None:
        conn, _ = _conn({
            "SHOW VERSION": [{"version": "3.2.1"}], **_LABELS, **_TYPES,
            "SHOW STORAGE INFO": [
                {"storage info": "vertex_count", "value": 5},
                {"storage info": "edge_count", "value": 4},
                {"storage info": "memory_res", "value": "40.00MiB"},
            ],
        })
        stats = asyncio.run(conn.get_database_stats())
        assert stats.database_type == "memgraph"
        assert stats.database_name == "memgraph"
        assert stats.version == "Memgraph 3.2.1"
        assert stats.table_count == 2
        assert stats.extra["total_nodes"] == 5 and stats.extra["total_relationships"] == 4

    def test_running_queries_skip_the_listing_itself(self) -> None:
        conn, _ = _conn({"SHOW TRANSACTIONS": [
            {"username": "", "transaction_id": "9", "query": ["SHOW TRANSACTIONS"]},
            {"username": "ana", "transaction_id": "7", "query": ["MATCH (n) RETURN n"]},
        ]})
        running = asyncio.run(conn.get_running_queries())
        assert [(r.pid, r.query, r.user) for r in running] == [("7", "MATCH (n) RETURN n", "ana")]


class TestResponsesAreLabelledMemgraph:
    def test_execute_labels_response(self) -> None:
        conn, _ = _conn({"MATCH": [{"n": 1}]})
        resp = asyncio.run(conn.execute("MATCH (n) RETURN 1 AS n"))
        assert resp.database_type == "memgraph"
        assert resp.rows == [{"n": 1}]

    def test_describe_table_labels_response(self) -> None:
        conn, _ = _conn({"MATCH (n:`Person`) RETURN n LIMIT": [{"n": {"name": "a"}}],
                         "MATCH (n:`Person`) RETURN count": [{"cnt": 1}]})
        resp = asyncio.run(conn.describe_table("Person"))
        assert resp.database_type == "memgraph"
        assert [c.name for c in resp.columns] == ["name"]

    def test_neo4j_still_labels_neo4j(self) -> None:
        """Replacing the literal with self.database_type must not relabel Neo4j."""
        conn = Neo4jConnector({})
        conn._run_query = _Recorder({"MATCH": [{"n": 1}]})  # type: ignore[method-assign]
        assert asyncio.run(conn.execute("MATCH (n) RETURN 1 AS n")).database_type == "neo4j"


class TestReadOnlyGuard:
    @pytest.mark.parametrize("cypher", [
        "MATCH (n) RETURN n LIMIT 5",
        "MATCH (a)-[r]->(b) RETURN type(r), count(*)",
        "SHOW INDEX INFO",
        "SHOW STORAGE INFO",
        "MATCH (n) WHERE n.note = 'DROP everything' RETURN n",
        "CALL vector_search.search('idx', 5, [0.1, 0.2]) YIELD node, similarity RETURN node",
        "CALL mg.procedures() YIELD name RETURN name",
        "MATCH (n) RETURN n.created_at, n.merged_by",
    ])
    def test_reads_pass(self, cypher: str) -> None:
        assert not is_memgraph_mutation(cypher)
        enforce_memgraph_read_only(cypher)

    @pytest.mark.parametrize("cypher", [
        "CREATE (n:X)",
        "MATCH (n) DETACH DELETE n",
        "MATCH (n) SET n.x = 1",
        "DROP GRAPH",
        "DROP INDEX ON :Person(name)",
        "STORAGE MODE IN_MEMORY_ANALYTICAL",
        "FREE MEMORY",
        "LOCK DATA DIRECTORY",
        "RECOVER SNAPSHOT '/tmp/s' FORCE",
        "ANALYZE GRAPH",
        "TERMINATE TRANSACTIONS '1'",
        "START STREAM s",
        "STOP ALL STREAMS",
        "LOAD PARQUET FROM '/f.parquet' AS row RETURN row",
        "LOAD CSV FROM '/f.csv' WITH HEADER AS row RETURN row",
        "CALL mg.load('m')",
        "CALL mg.load_all()",
        "CALL create.node(['L'], {}) YIELD node RETURN node",
        "CALL periodic.iterate('MATCH (n) RETURN n', 'DELETE n', {})",
        "CALL export_util.json('/tmp/x.json')",
        "CALL migrate.mysql('t', {}) YIELD row RETURN row",
        "CALL do.when(true, 'CREATE (n)', '', {}) YIELD value RETURN value",
        "USE DATABASE other",
    ])
    def test_writes_and_admin_are_refused(self, cypher: str) -> None:
        assert is_memgraph_mutation(cypher)
        with pytest.raises(ReadOnlyViolationError):
            enforce_memgraph_read_only(cypher)

    def test_execute_refuses_before_running(self) -> None:
        """The inherited execute() only runs db-core's keyword layer, which lets
        a mid-query write through; the Memgraph path runs its own guard first."""
        conn, rec = _conn({"MATCH": []})
        with pytest.raises(ReadOnlyViolationError):
            asyncio.run(conn.execute("MATCH (n) DETACH DELETE n"))
        with pytest.raises(ReadOnlyViolationError):
            asyncio.run(conn.count_query("FREE MEMORY"))
        assert rec.calls == []

    def test_enforce_read_only_method_uses_memgraph_guard(self) -> None:
        with pytest.raises(ReadOnlyViolationError):
            MemgraphConnector({}).enforce_read_only("STORAGE MODE ON_DISK_TRANSACTIONAL")

    def test_empty_query_is_not_a_mutation(self) -> None:
        assert not is_memgraph_mutation("   ")


class TestVectorSearch:
    def test_indexes_normalised_from_show_vector_index_info(self) -> None:
        conn, _ = _conn({"SHOW VECTOR INDEX INFO": [
            {"index_name": "doc_emb", "label": "Doc", "property": "emb", "dimension": 3, "metric": "cos"},
            {"index_name": None, "label": "X", "property": "y"},
        ]})
        indexes = asyncio.run(conn.detect_vector_search())
        assert indexes == [{"name": "doc_emb", "type": "VECTOR", "labelsOrTypes": ["Doc"],
                            "properties": ["emb"], "metric": "cos", "dimension": 3}]
        assert conn.VECTOR_SEARCH_MODE == VECTOR_NATIVE

    def test_no_vector_index_reports_none(self) -> None:
        conn, _ = _conn({"SHOW VECTOR INDEX INFO": []})
        asyncio.run(conn.detect_vector_search())
        assert conn.VECTOR_SEARCH_MODE == VECTOR_NONE

    def test_listing_failure_refuses(self) -> None:
        conn = MemgraphConnector({})

        async def boom(cypher: str, **params: Any) -> list[dict[str, Any]]:
            raise RuntimeError("no such statement")

        conn._run_query = boom  # type: ignore[method-assign]
        with pytest.raises(VectorSearchUnsupported, match="memgraph database would not list"):
            asyncio.run(conn.detect_vector_search())

    def test_query_clause_is_memgraphs_procedure(self) -> None:
        clause = MemgraphConnector({})._vector_query_clause()
        assert clause.startswith("CALL vector_search.search($index, $pool, $vector)")
        assert "similarity AS score" in clause
        assert "db.index.vector" in Neo4jConnector({})._vector_query_clause()


def test_authoring_note_is_domain_agnostic() -> None:
    """The note reaches the model's prompt, so it carries placeholders only."""
    import re

    lowered = MEMGRAPH_AUTHORING_GUIDANCE.lower()
    for token in ("qoq", "yoy", "revenue", "customer", "orders", "region", "product",
                  "sales", "segment", "§", "per doc"):
        assert not re.search(rf"(?<!\w){re.escape(token)}(?!\w)", lowered), token
    assert "SHOW INDEX INFO" in MEMGRAPH_AUTHORING_GUIDANCE


class TestPagingNamesColumns:
    """Memgraph returns no columns and no rows for ``CALL { q } RETURN *`` —
    silently. Paged reads must name the subquery's columns instead."""

    def _conn(self, columns: list[str]) -> tuple[MemgraphConnector, _Recorder]:
        conn, rec = _conn({"CALL {": [{"name": "Bob"}, {"name": "Chen"}]})

        async def cols(query: str) -> list[str]:
            return columns

        conn._result_columns = cols  # type: ignore[method-assign]
        return conn, rec

    def test_paged_execute_names_columns_not_star(self) -> None:
        conn, rec = self._conn(["name", "odd`col"])
        resp = asyncio.run(conn.execute(
            "MATCH (p:Person) RETURN p.name AS name;", max_rows=2, order_by="name", offset=1))
        sent = rec.calls[0][0]
        assert "RETURN *" not in sent
        assert "RETURN name, `odd``col` AS `odd``col`" in sent
        assert sent.endswith("ORDER BY name ASC SKIP 1 LIMIT 3")
        assert [r["name"] for r in resp.rows] == ["Bob", "Chen"]

    def test_sort_on_a_column_the_query_does_not_return_is_refused(self) -> None:
        conn, rec = self._conn(["name"])
        with pytest.raises(ValueError, match="not a returned column"):
            asyncio.run(conn.execute("MATCH (p) RETURN p.name AS name", order_by="born"))
        assert rec.calls == []

    def test_bad_sort_direction_is_refused(self) -> None:
        conn, _ = self._conn(["name"])
        with pytest.raises(ValueError, match="unknown sort direction"):
            asyncio.run(conn.execute("MATCH (p) RETURN p.name AS name", order_by="name", order_dir="up"))

    def test_unpaged_execute_runs_verbatim(self) -> None:
        conn, rec = self._conn(["name"])
        asyncio.run(conn.execute("CALL { MATCH (p) RETURN p } RETURN count(*) AS c"))
        assert rec.calls[0][0] == "CALL { MATCH (p) RETURN p } RETURN count(*) AS c"
