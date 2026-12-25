"""pgvector support: a capability of postgresql, detected per connection.

Unit tests cover the pure pieces (codec functions, dimension parsing,
metric-from-index resolution, filter compilation, the plain-Postgres
gate). Integration tests — gated behind ``DATALIC_PGVECTOR_INTEGRATION=1``
— run against a real ``pgvector/pgvector`` server on
``localhost:${PGVECTOR_PORT:-15435}`` and a plain Postgres on
``localhost:${PLAINPG_PORT:-15434}`` to prove a plain connection is
completely unchanged.
"""

import asyncio
import os

import pytest

from datalic_db_core import SupportsVectorSearch
from datalic_postgresql import (
    CAPABILITIES,
    PostgreSQLConnector,
    parse_vector_dimension,
)
from datalic_postgresql.connector import _decode_vector, _encode_vector


def _run(coro):
    return asyncio.new_event_loop().run_until_complete(coro)


# ---------------------------------------------------------------------------
# Unit — no server needed
# ---------------------------------------------------------------------------

class TestCapabilityFlag:
    def test_vector_search_flag_declared(self):
        # Static flag means "may support"; the real gate is the runtime
        # isinstance check below, flipped per connection on detection.
        assert CAPABILITIES.vector_search is True


class TestPlainPostgresUnchanged:
    def test_isinstance_gate_false_before_any_connect(self):
        conn = PostgreSQLConnector({"database": "test"})
        assert not isinstance(conn, SupportsVectorSearch)
        assert not hasattr(conn, "vector_search")
        assert conn.has_pgvector is False


class TestCodec:
    def test_encode_list(self):
        assert _encode_vector([1.0, 2.5, -3.0]) == "[1.0,2.5,-3.0]"

    def test_encode_passes_string_literal_through(self):
        assert _encode_vector("[1,2,3]") == "[1,2,3]"

    def test_decode_to_floats(self):
        assert _decode_vector("[1,2.5,-3]") == [1.0, 2.5, -3.0]

    def test_round_trip(self):
        original = [0.125, -7.5, 42.0]
        assert _decode_vector(_encode_vector(original)) == original


class TestDimensionParsing:
    def test_parses_dimension(self):
        assert parse_vector_dimension("vector(1536)") == 1536

    def test_dimensionless_vector_is_none(self):
        assert parse_vector_dimension("vector") is None

    def test_non_vector_type_is_none(self):
        assert parse_vector_dimension("integer") is None


class TestMetricFromIndexes:
    _resolve = staticmethod(PostgreSQLConnector._pgvector_metric_from_indexes)

    def test_l2_opclass(self):
        defs = ["CREATE INDEX i ON t USING hnsw (embedding vector_l2_ops)"]
        assert self._resolve(defs, "embedding") == "l2"

    def test_cosine_opclass(self):
        defs = ["CREATE INDEX i ON t USING hnsw (embedding vector_cosine_ops)"]
        assert self._resolve(defs, "embedding") == "cosine"

    def test_inner_product_opclass(self):
        defs = ["CREATE INDEX i ON t USING ivfflat (embedding vector_ip_ops)"]
        assert self._resolve(defs, "embedding") == "ip"

    def test_no_index_defaults_to_l2(self):
        assert self._resolve(["CREATE INDEX i ON t (name)"], "embedding") == "l2"

    def test_other_columns_indexes_ignored(self):
        defs = ["CREATE INDEX i ON t USING hnsw (other_col vector_cosine_ops)"]
        assert self._resolve(defs, "embedding") == "l2"

    def test_conflicting_metrics_refused(self):
        defs = [
            "CREATE INDEX i1 ON t USING hnsw (embedding vector_l2_ops)",
            "CREATE INDEX i2 ON t USING hnsw (embedding vector_cosine_ops)",
        ]
        with pytest.raises(ValueError, match="conflicting metrics"):
            self._resolve(defs, "embedding")


class TestFilterCompilation:
    def _compile(self, filter):
        conn = PostgreSQLConnector({"database": "test"})
        return conn._compile_vector_filter(filter, first_param_index=2)

    def test_equality(self):
        clauses, params = self._compile({"category": "books"})
        assert clauses == ['"category" = $2']
        assert params == ["books"]

    def test_null(self):
        clauses, params = self._compile({"deleted_at": None})
        assert clauses == ['"deleted_at" IS NULL']
        assert params == []

    def test_in_list(self):
        clauses, params = self._compile({"category": {"$in": ["a", "b"]}})
        assert clauses == ['"category" = ANY($2)']
        assert params == [["a", "b"]]

    def test_comparators(self):
        clauses, params = self._compile({"price": {"$gte": 10, "$lt": 20}})
        assert clauses == ['"price" >= $2', '"price" < $3']
        assert params == [10, 20]

    def test_multiple_columns_number_params_sequentially(self):
        clauses, params = self._compile({"a": 1, "b": 2})
        assert clauses == ['"a" = $2', '"b" = $3']
        assert params == [1, 2]

    def test_unknown_operator_refused(self):
        with pytest.raises(ValueError, match="unknown filter operator"):
            self._compile({"price": {"$regex": "x"}})

    def test_empty_in_list_refused(self):
        with pytest.raises(ValueError, match="non-empty list"):
            self._compile({"category": {"$in": []}})

    def test_unsupported_value_shape_refused(self):
        with pytest.raises(ValueError, match="unsupported filter value"):
            self._compile({"category": ["a", "b"]})

    def test_malformed_column_name_refused(self):
        with pytest.raises(ValueError):
            self._compile({'x"; DROP TABLE t; --': 1})


class TestVectorSearchValidation:
    def _pgvector_connector(self) -> PostgreSQLConnector:
        conn = PostgreSQLConnector({"database": "test"})
        conn._pgvector_version = "0.7.0"
        return conn

    def test_unresolved_embed_text_is_refused(self):
        """Drivers never embed: an embed_text key reaching the driver is a
        harness bug and must raise before anything touches the server."""
        conn = self._pgvector_connector()
        with pytest.raises(ValueError, match="embed_text"):
            _run(conn._vector_search(
                "items", [1.0, 2.0], filter={"embed_text": "shoes"}
            ))

    def test_bool_vector_elements_refused(self):
        conn = self._pgvector_connector()
        with pytest.raises(ValueError, match="numbers"):
            _run(conn._vector_search("items", [True, False]))

    def test_empty_vector_refused(self):
        conn = self._pgvector_connector()
        with pytest.raises(ValueError, match="non-empty"):
            _run(conn._vector_search("items", []))

    def test_bad_top_k_refused(self):
        conn = self._pgvector_connector()
        with pytest.raises(ValueError, match="top_k"):
            _run(conn._vector_search("items", [1.0], top_k=0))

    def test_without_extension_refused(self):
        conn = PostgreSQLConnector({"database": "test"})
        with pytest.raises(ValueError, match="pgvector extension"):
            _run(conn._vector_search("items", [1.0]))


# ---------------------------------------------------------------------------
# Integration — real pgvector/pgvector and plain postgres servers
# ---------------------------------------------------------------------------

integration = pytest.mark.skipif(
    os.environ.get("DATALIC_PGVECTOR_INTEGRATION") != "1",
    reason="set DATALIC_PGVECTOR_INTEGRATION=1 with the docker databases up",
)

PGVECTOR_PORT = int(os.environ.get("PGVECTOR_PORT", "15435"))
PLAINPG_PORT = int(os.environ.get("PLAINPG_PORT", "15434"))

_CONFIG = {
    "host": "localhost",
    "database": "datalic_test",
    "user": "postgres",
    "password": "datalic",
    "ssl": "disable",
}

_ITEM_COLUMNS = (
    "item_id serial PRIMARY KEY, name text, category text, "
    "price float8, embedding vector(3)"
)

_SEED_STATEMENTS = [
    "CREATE EXTENSION IF NOT EXISTS vector",
    "DROP TABLE IF EXISTS items_l2, items_cos, items_ip, items_bare, "
    "items_conflict, items_twocols",
    f"CREATE TABLE items_l2 ({_ITEM_COLUMNS})",
    "CREATE INDEX items_l2_emb ON items_l2 USING hnsw (embedding vector_l2_ops)",
    f"CREATE TABLE items_cos ({_ITEM_COLUMNS})",
    "CREATE INDEX items_cos_emb ON items_cos USING hnsw (embedding vector_cosine_ops)",
    f"CREATE TABLE items_ip ({_ITEM_COLUMNS})",
    # lists = 1 keeps the approximate index fully exact on this tiny
    # dataset (default lists would probe past most of the 3 rows).
    "CREATE INDEX items_ip_emb ON items_ip USING ivfflat (embedding vector_ip_ops) WITH (lists = 1)",
    f"CREATE TABLE items_bare ({_ITEM_COLUMNS})",
    f"CREATE TABLE items_conflict ({_ITEM_COLUMNS})",
    "CREATE INDEX items_conflict_a ON items_conflict USING hnsw (embedding vector_l2_ops)",
    "CREATE INDEX items_conflict_b ON items_conflict USING hnsw (embedding vector_cosine_ops)",
    "CREATE TABLE items_twocols (item_id serial PRIMARY KEY, a vector(3), b vector(3))",
] + [
    f"INSERT INTO {table} (name, category, price, embedding) VALUES "
    "('alpha', 'tools', 10.0, '[1,0,0]'), "
    "('beta', 'toys', 20.0, '[0,1,0]'), "
    "('gamma', 'tools', 30.0, '[0.9,0.1,0]')"
    for table in ("items_l2", "items_cos", "items_ip", "items_bare")
]


async def _seeded_connector() -> PostgreSQLConnector:
    """Seed via a raw driver connection, then connect the connector fresh
    so extension detection runs exactly as it would for a real session."""
    import asyncpg

    raw = await asyncpg.connect(
        host=_CONFIG["host"], port=PGVECTOR_PORT, user=_CONFIG["user"],
        password=_CONFIG["password"], database=_CONFIG["database"], ssl=None,
    )
    try:
        for statement in _SEED_STATEMENTS:
            await raw.execute(statement)
    finally:
        await raw.close()

    connector = PostgreSQLConnector({**_CONFIG, "port": PGVECTOR_PORT})
    await connector.connect()
    return connector


@integration
class TestPgvectorIntegration:
    def test_end_to_end(self):
        async def flow():
            connector = await _seeded_connector()
            try:
                # Detection + per-connection protocol gate.
                assert connector.has_pgvector is True
                assert connector._pgvector_version
                assert isinstance(connector, SupportsVectorSearch)

                # Codec: vector values decode to list[float] on the normal
                # read path, and a list encodes as a bound parameter.
                result = await connector.execute(
                    "SELECT embedding FROM items_l2 WHERE name = 'alpha'"
                )
                assert result.rows[0]["embedding"] == [1.0, 0.0, 0.0]
                async with connector._pool.acquire() as conn:
                    round_tripped = await conn.fetchval(
                        "SELECT $1::vector", [0.5, 0.25, -1.0]
                    )
                assert round_tripped == [0.5, 0.25, -1.0]

                # describe_table: vector(<dim>) with a parseable dimension.
                described = await connector.describe_table("items_l2")
                by_name = {c.name: c for c in described.columns}
                assert by_name["embedding"].native_type == "vector(3)"
                assert by_name["embedding"].data_type == "array"
                assert parse_vector_dimension(
                    by_name["embedding"].native_type
                ) == 3
                assert by_name["name"].native_type == "text"

                # vector_search picks the operator from the index metric.
                for table, operator in (
                    ("items_l2", "<->"),
                    ("items_cos", "<=>"),
                    ("items_ip", "<#>"),
                    ("items_bare", "<->"),  # no index: exact scan, L2
                ):
                    response = await connector.vector_search(
                        table, [1.0, 0.0, 0.0], top_k=3
                    )
                    assert f" {operator} " in response.query, table
                    names = [r["name"] for r in response.rows]
                    assert names == ["alpha", "gamma", "beta"], table
                    scores = [r["score"] for r in response.rows]
                    assert scores == sorted(scores), table
                    assert response.native_metadata["score_kind"] == "distance"
                    row = response.rows[0]
                    assert row["id"] == 1  # single-column PK aliased to id
                    assert "embedding" not in row  # raw vectors excluded
                    assert row["category"] == "tools"  # fields flattened

                # top_k caps the result.
                response = await connector.vector_search(
                    "items_l2", [1.0, 0.0, 0.0], top_k=1
                )
                assert [r["name"] for r in response.rows] == ["alpha"]

                # Structured filter compiles to WHERE and still ranks.
                response = await connector.vector_search(
                    "items_l2", [1.0, 0.0, 0.0], top_k=5,
                    filter={"category": "tools", "price": {"$gte": 20}},
                )
                assert [r["name"] for r in response.rows] == ["gamma"]

                # Conflicting index metrics: refuse, don't guess.
                with pytest.raises(ValueError, match="conflicting metrics"):
                    await connector.vector_search(
                        "items_conflict", [1.0, 0.0, 0.0]
                    )

                # Several vector columns: ambiguous, refuse.
                with pytest.raises(ValueError, match="multiple vector"):
                    await connector.vector_search(
                        "items_twocols", [1.0, 0.0, 0.0]
                    )

                # Profiler guard: the embedding column contributes no
                # sample values / categorical stats; regular columns do.
                stats = await connector.get_column_stats("items_l2")
                assert stats["embedding"].sample_values is None
                assert stats["embedding"].distinct_count == 0
                assert stats["embedding"].is_categorical is False
                assert stats["category"].sample_values, (
                    "regular columns must keep their samples"
                )
            finally:
                async with connector._pool.acquire() as conn:
                    await conn.execute(
                        "DROP TABLE IF EXISTS items_l2, items_cos, items_ip, "
                        "items_bare, items_conflict, items_twocols"
                    )
                await connector.disconnect()

        _run(flow())


@integration
class TestPlainPostgresUnchangedLive:
    def test_no_vector_capability_on_plain_server(self):
        async def flow():
            connector = PostgreSQLConnector({**_CONFIG, "port": PLAINPG_PORT})
            await connector.connect()
            try:
                assert connector.has_pgvector is False
                assert not isinstance(connector, SupportsVectorSearch)
                assert not hasattr(connector, "vector_search")

                # Ordinary reads and describe behave exactly as before.
                async with connector._pool.acquire() as conn:
                    await conn.execute("DROP TABLE IF EXISTS plain_probe")
                    await conn.execute(
                        "CREATE TABLE plain_probe (id int PRIMARY KEY, v text)"
                    )
                    await conn.execute(
                        "INSERT INTO plain_probe VALUES (1, 'x')"
                    )
                described = await connector.describe_table("plain_probe")
                assert {c.name for c in described.columns} == {"id", "v"}
                result = await connector.execute("SELECT v FROM plain_probe")
                assert result.rows == [{"v": "x"}]
            finally:
                async with connector._pool.acquire() as conn:
                    await conn.execute("DROP TABLE IF EXISTS plain_probe")
                await connector.disconnect()

        _run(flow())
