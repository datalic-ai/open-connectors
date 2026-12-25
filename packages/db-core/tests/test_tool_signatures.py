"""The shared tool-signature registry — one source for the wire arg contract.

A tool's signature is ``{tool_name, input_schema}``; both the engine Planner and
the SDK Executor read it so plan and execute cannot drift. These tests pin the
registry's shape, the schema-vs-router payload-key agreement, and the
routable↔signature bijection.
"""

from __future__ import annotations

import pytest

from datalic_db_core import (
    CATALOG_TOOLS,
    NATIVE_EXEC_TOOLS,
    ROUTABLE_TOOLS,
    SQL_EXEC_TOOLS,
    TOOL_SIGNATURES,
    ToolSignature,
    exec_vocabulary,
    signature_for,
    signatures,
)


def test_signature_for_round_trips():
    sig = signature_for("sample_data")
    assert isinstance(sig, ToolSignature)
    assert sig.name == "sample_data"
    assert sig.input_schema["required"] == ["connection_id", "table"]


def test_signatures_lists_every_entry_sorted():
    listed = signatures()
    assert [s.name for s in listed] == sorted(TOOL_SIGNATURES)
    assert len(listed) == len(TOOL_SIGNATURES)


def test_signature_for_unknown_is_none():
    assert signature_for("emit_result") is None  # an engine-only tool
    assert signature_for("fx_rate") is None       # a customer function tool


@pytest.mark.parametrize("dialect", [
    "postgresql", "mysql", "duckdb", "snowflake", "bigquery",  # SQL family
    "mongodb", "neo4j", "elasticsearch", "redis",              # native
])
def test_exec_schema_requires_the_routers_payload_key(dialect):
    """The exec tool's arg schema requires exactly the payload key
    ``exec_vocabulary`` routes on — so schema and router can't disagree."""
    tool, payload_key = exec_vocabulary(dialect)
    sig = signature_for(tool)
    assert sig is not None, f"no signature for exec tool {tool!r}"
    assert payload_key in sig.required
    assert "connection_id" in sig.required


def test_every_exec_and_catalog_tool_has_a_signature():
    for name in SQL_EXEC_TOOLS | NATIVE_EXEC_TOOLS | CATALOG_TOOLS:
        assert signature_for(name) is not None, f"{name} lacks a signature"


def test_routable_and_signed_sets_are_identical():
    """The cross-repo drift guard: nothing routable lacks a signature, and
    nothing has a signature without a route."""
    assert set(TOOL_SIGNATURES) == set(ROUTABLE_TOOLS)


def test_no_signature_carries_subject_or_scope():
    """subject/scope ride the frame from the verified token — never a tool
    argument the model could plan. They must be absent from every schema."""
    for sig in signatures():
        props = sig.input_schema.get("properties", {})
        assert "subject" not in props, sig.name
        assert "scope" not in props, sig.name


def test_analytics_signatures_shapes():
    assert signature_for("analyze_column").required == [
        "connection_id", "table", "column"]
    assert signature_for("describe_dataset").required == ["connection_id"]
    assert signature_for("cohort_first_seen").required == [
        "connection_id", "table", "id_column", "time_column"]
    assert signature_for("classify_result_columns").required == [
        "connection_id", "columns"]
    assert signature_for("describe_table").required == [
        "connection_id", "table"]
    assert signature_for("list_tables").required == ["connection_id"]
