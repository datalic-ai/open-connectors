"""execute() dispatch guards: unknown op, hard limits, read-only, embed_text."""

import asyncio

import pytest

from datalic_db_core.read_only import ReadOnlyViolationError

from tests.fakes import FakeIndex, FakePinecone, SERVERLESS_MODEL, POD_MODEL, make_connector


def _run(coro):
    return asyncio.new_event_loop().run_until_complete(coro)


def _conn():
    pc = FakePinecone(
        [SERVERLESS_MODEL, POD_MODEL],
        data={"products": FakeIndex(), "legacy": FakeIndex()},
    )
    return make_connector(pc)


class TestDispatch:
    def test_missing_op_raises(self):
        with pytest.raises(ValueError, match="requires 'op'"):
            _run(_conn().execute({"index": "products"}))

    def test_unknown_op_raises(self):
        with pytest.raises(ValueError, match="unknown op: 'scan'"):
            _run(_conn().execute({"op": "scan", "index": "products"}))

    def test_missing_index_raises(self):
        with pytest.raises(ValueError, match="must name the target index"):
            _run(_conn().execute({"op": "query", "vector": [0.1]}))

    def test_non_dict_query_raises(self):
        with pytest.raises(ValueError, match="op dicts"):
            _run(_conn().execute([1, 2, 3]))

    def test_json_string_query_accepted(self):
        response = _run(_conn().execute(
            '{"op": "describe_stats", "index": "products"}'
        ))
        assert response.database_type == "pinecone"


class TestAggregationRefusal:
    @pytest.mark.parametrize("op", ["group", "aggregate", "aggregation"])
    def test_aggregation_ops_raise_with_actionable_message(self, op):
        with pytest.raises(ValueError, match="Pinecone has no aggregations"):
            _run(_conn().execute({"op": op, "index": "products"}))

    def test_message_points_to_client_side_summary(self):
        with pytest.raises(
            ValueError, match="use fetch/query plus client-side summary"
        ):
            _run(_conn().execute({"op": "group", "index": "products"}))


class TestReadOnly:
    @pytest.mark.parametrize("op", ["upsert", "delete", "update"])
    def test_write_ops_refused(self, op):
        with pytest.raises(ReadOnlyViolationError):
            _run(_conn().execute({"op": op, "index": "products"}))


class TestEmbedText:
    def test_unresolved_embed_text_raises(self):
        """The driver never embeds; an unresolved embed_text reaching it is a
        harness bug and must fail loudly (vector-family design contract)."""
        with pytest.raises(ValueError, match="embed_text"):
            _run(_conn().execute(
                {"op": "query", "index": "products", "embed_text": "shoes"}
            ))


class TestQueryHardLimits:
    def test_query_without_vector_raises_with_guidance(self):
        with pytest.raises(ValueError, match="requires a 'vector'"):
            _run(_conn().execute({"op": "query", "index": "products"}))

    def test_query_without_vector_mentions_list_fetch_path(self):
        with pytest.raises(ValueError, match="'list'.*'fetch'|list.*fetch"):
            _run(_conn().execute({"op": "query", "index": "products"}))

    def test_top_k_over_cap_raises(self):
        with pytest.raises(ValueError, match="10000"):
            _run(_conn().execute({
                "op": "query", "index": "products",
                "vector": [0.1, 0.2, 0.3, 0.4], "top_k": 10001,
            }))

    def test_top_k_bool_rejected(self):
        # bool is an int subclass; a boolean top_k must not slip through.
        with pytest.raises(ValueError, match="top_k must be an integer"):
            _run(_conn().execute({
                "op": "query", "index": "products",
                "vector": [0.1, 0.2, 0.3, 0.4], "top_k": True,
            }))

    def test_vector_with_bool_element_rejected(self):
        with pytest.raises(ValueError, match="list of numbers"):
            _run(_conn().execute({
                "op": "query", "index": "products",
                "vector": [0.1, True, 0.3, 0.4],
            }))

    def test_dimension_mismatch_raises_with_both_numbers(self):
        with pytest.raises(ValueError, match="2 dims.*expects 4"):
            _run(_conn().execute({
                "op": "query", "index": "products", "vector": [0.1, 0.2],
            }))

    def test_unknown_query_key_raises(self):
        with pytest.raises(ValueError, match="unknown keys for op 'query'"):
            _run(_conn().execute({
                "op": "query", "index": "products",
                "vector": [0.1, 0.2, 0.3, 0.4], "size": 5,
            }))


class TestUnsupportedExecuteArgs:
    def test_order_by_raises(self):
        with pytest.raises(ValueError, match="cannot sort server-side"):
            _run(_conn().execute(
                {"op": "describe_stats", "index": "products"}, order_by="id"
            ))

    def test_nonzero_offset_raises(self):
        with pytest.raises(ValueError, match="no offset paging"):
            _run(_conn().execute(
                {"op": "describe_stats", "index": "products"}, offset=10
            ))


class TestNamespaceAddressing:
    def test_slash_form_sets_namespace(self):
        pc = FakePinecone([SERVERLESS_MODEL], data={"products": FakeIndex()})
        conn = make_connector(pc)
        _run(conn.execute({
            "op": "query", "index": "products/articles",
            "vector": [0.1, 0.2, 0.3, 0.4],
        }))
        op, kwargs = pc.data["products"].calls[-1]
        assert op == "query"
        assert kwargs["namespace"] == "articles"

    def test_namespace_key_sets_namespace(self):
        pc = FakePinecone([SERVERLESS_MODEL], data={"products": FakeIndex()})
        conn = make_connector(pc)
        _run(conn.execute({
            "op": "query", "index": "products", "namespace": "articles",
            "vector": [0.1, 0.2, 0.3, 0.4],
        }))
        _, kwargs = pc.data["products"].calls[-1]
        assert kwargs["namespace"] == "articles"

    def test_conflicting_namespaces_raise(self):
        with pytest.raises(ValueError, match="conflicting namespaces"):
            _run(_conn().execute({
                "op": "query", "index": "products/articles", "namespace": "other",
                "vector": [0.1, 0.2, 0.3, 0.4],
            }))
