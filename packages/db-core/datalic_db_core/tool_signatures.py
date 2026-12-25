"""The engine and SDK tool **signature** registry — defined once, here.

A tool's *signature* is its ``tool_name`` + the JSON schema of its **arguments**
(what the model fills in). This is unrelated to the **database schema**
(tables/columns), which is discovered at runtime — the signature is fixed and
tiny.

``exec_vocabulary.py`` already factors the tool-NAME + routing vocabulary that
both ends share (the exec/catalog tool tokens, the payload keys, the derived
routing sets). This module adds the other half of the signature — the **argument
schema** — beside it, so the two ends of the wire validate against ONE definition
per tool:

  * the **engine** (Planner) builds its LLM tool catalog; the wire-argument
    contract each tool's schema must satisfy comes from here.
  * the **SDK** (Executor) validates an incoming ``ExecInstruction.input``
    against the same record before it routes and runs the tool.

The failure mode this closes: a wire argument added or renamed on one side and
forgotten on the other, which silently breaks that tool. Adding a wire tool means
adding its :class:`ToolSignature` here — the SDK dispatch and the engine catalog
both pick it up from this one place.

Scope note. These schemas are the MINIMAL wire-argument contract — the args that
cross the wire and that dispatch depends on: ``connection_id``, the exec payload
key (``sql`` / ``query``), and the coarse tools' structured args. The engine's
LLM-facing ``ToolSpec.input_schema`` is a *superset*: it layers property
descriptions, defaults, and render-fusion fields (``expect`` / ``expect_predicate``)
that never reach the SDK. So the anti-drift check is that the engine schema is
CONSISTENT with the signature here (same wire args, same types), not byte-equal.

The exec tools' argument schema derives its payload key from
:func:`exec_vocabulary` so the schema and the router can never disagree on which
key the statement rides under.
"""

from __future__ import annotations

from dataclasses import dataclass
from typing import Any, Dict, List, Optional

from datalic_db_core.exec_vocabulary import (
    ALL_ROWS_KEY,
    CATALOG_TOOLS,
    DESCRIBE_TABLE_TOOL,
    LIST_TABLES_TOOL,
    NATIVE_EXEC_TOOLS,
    NATIVE_PAYLOAD_KEY,
    SQL_EXEC_TOOLS,
    SQL_PAYLOAD_KEY,
)


@dataclass(frozen=True)
class ToolSignature:
    """One tool's wire signature: its ``name`` + argument JSON schema.

    Dependency-light by design — a plain dataclass, no pydantic, no ``Gate``
    (gating stays engine policy). ``input_schema`` is the minimal
    wire-argument contract keyed by ``name``.
    """

    name: str
    input_schema: Dict[str, Any]
    description: str = ""

    @property
    def required(self) -> List[str]:
        """The schema's declared required arguments (empty if none)."""
        req = self.input_schema.get("required")
        return list(req) if isinstance(req, list) else []


def _string(desc: str = "") -> Dict[str, Any]:
    prop: Dict[str, Any] = {"type": "string"}
    if desc:
        prop["description"] = desc
    return prop


_MAX_ROWS = {"type": "integer", "minimum": 1}


def _exec_signature(name: str, payload_key: str) -> ToolSignature:
    """The exec tool signature: ``{connection_id, <payload_key>, max_rows?}``.

    ``payload_key`` comes from :mod:`exec_vocabulary` (``sql`` for the SQL
    family, ``query`` for native dialects), so the arg schema and the router's
    payload lookup reference the same key. The SQL payload is a statement
    string; a native payload may be a pipeline/document/command, so it is left
    untyped.
    """
    payload = (
        _string("The SQL statement to run (read-only).")
        if payload_key == SQL_PAYLOAD_KEY
        else {"description": "The dialect-native query payload "
                             "(pipeline, DSL document, command, …)."}
    )
    return ToolSignature(
        name=name,
        description="Run a governed query against a registered connection.",
        input_schema={
            "type": "object",
            "properties": {
                "connection_id": _string(),
                payload_key: payload,
                "max_rows": dict(_MAX_ROWS),
                # Set by the engine when it computes the answer from the rows
                # (see exec_vocabulary.ALL_ROWS_KEY); never model-written.
                ALL_ROWS_KEY: {"type": "boolean"},
            },
            "required": ["connection_id", payload_key],
        },
    )


def _build_registry() -> Dict[str, ToolSignature]:
    sigs: Dict[str, ToolSignature] = {}

    # Exec tools — one per known SQL/native tool name; payload key from the
    # shared router vocabulary so schema and routing can't drift.
    for name in sorted(SQL_EXEC_TOOLS):
        sigs[name] = _exec_signature(name, SQL_PAYLOAD_KEY)
    for name in sorted(NATIVE_EXEC_TOOLS):
        sigs[name] = _exec_signature(name, NATIVE_PAYLOAD_KEY)

    # Catalog tools.
    sigs[LIST_TABLES_TOOL] = ToolSignature(
        name=LIST_TABLES_TOOL,
        description="List the connection's objects (governed).",
        input_schema={
            "type": "object",
            "properties": {"connection_id": _string()},
            "required": ["connection_id"],
        },
    )
    sigs[DESCRIBE_TABLE_TOOL] = ToolSignature(
        name=DESCRIBE_TABLE_TOOL,
        description="Describe one object's columns (governed).",
        input_schema={
            "type": "object",
            "properties": {
                "connection_id": _string(),
                "table": _string("A name from list_tables."),
            },
            "required": ["connection_id", "table"],
        },
    )

    # Coarse read/analytics tools the SDK runs whole (Task 01).
    sigs["sample_data"] = ToolSignature(
        name="sample_data",
        description="First N rows of a table for inspection.",
        input_schema={
            "type": "object",
            "properties": {
                "connection_id": _string(),
                "table": _string(),
                "limit": {"type": "integer", "minimum": 1, "maximum": 100},
            },
            "required": ["connection_id", "table"],
        },
    )
    sigs["analyze_column"] = ToolSignature(
        name="analyze_column",
        description="Grounded per-column profile.",
        input_schema={
            "type": "object",
            "properties": {
                "connection_id": _string(),
                "table": _string(),
                "column": _string(),
                "where_clause": _string(),
                "top_n": {"type": "integer", "minimum": 1, "maximum": 100},
            },
            "required": ["connection_id", "table", "column"],
        },
    )
    sigs["describe_dataset"] = ToolSignature(
        name="describe_dataset",
        description="One-shot schema + value grounding for a connection.",
        input_schema={
            "type": "object",
            "properties": {
                "connection_id": _string(),
                "tables": {"type": "array", "items": {"type": "string"}},
                "low_cardinality_threshold": {
                    "type": "integer", "minimum": 1, "maximum": 200},
                "max_tables": {"type": "integer", "minimum": 1, "maximum": 100},
                "max_columns_per_table": {
                    "type": "integer", "minimum": 1, "maximum": 200},
                "include_relationships": {"type": "boolean"},
            },
            "required": ["connection_id"],
        },
    )
    for cohort_tool in ("cohort_first_seen", "repeat_purchase"):
        sigs[cohort_tool] = ToolSignature(
            name=cohort_tool,
            description="Dialect-native cohort aggregation.",
            input_schema={
                "type": "object",
                "properties": {
                    "connection_id": _string(),
                    "table": _string(),
                    "id_column": _string(),
                    "time_column": _string(),
                },
                "required": [
                    "connection_id", "table", "id_column", "time_column",
                ],
            },
        )
    sigs["classify_result_columns"] = ToolSignature(
        name="classify_result_columns",
        description="Label result columns axis/metric/identifier.",
        input_schema={
            "type": "object",
            "properties": {
                "connection_id": _string(),
                "columns": {"type": "array"},
                "rows": {"type": "array"},
            },
            "required": ["connection_id", "columns"],
        },
    )
    return sigs


# The registry. Keyed by ``tool_name``; the single source of truth for every
# wire tool's argument contract, read by both the SDK dispatch and the engine
# catalog's anti-drift check.
TOOL_SIGNATURES: Dict[str, ToolSignature] = _build_registry()

# The tools the SDK can route (name sets it already dispatches on) plus the
# coarse read/analytics tools. Nothing routable should lack a signature, and
# nothing should carry a signature without a route — pinned by the cross-repo
# drift test.
ROUTABLE_TOOLS = frozenset(
    SQL_EXEC_TOOLS | NATIVE_EXEC_TOOLS | CATALOG_TOOLS | {
        "sample_data", "analyze_column", "describe_dataset",
        "cohort_first_seen", "repeat_purchase", "classify_result_columns",
    }
)


def signature_for(tool_name: str) -> Optional[ToolSignature]:
    """The signature for ``tool_name``, or ``None`` if it carries none.

    A ``None`` is not an error: function tools and dialect tools this version
    does not know carry no shared signature and are validated/routed elsewhere.
    """
    return TOOL_SIGNATURES.get(tool_name)


def signatures() -> List[ToolSignature]:
    """Every registered signature (sorted by name, deterministic)."""
    return [TOOL_SIGNATURES[name] for name in sorted(TOOL_SIGNATURES)]


__all__ = [
    "ToolSignature",
    "TOOL_SIGNATURES",
    "ROUTABLE_TOOLS",
    "signature_for",
    "signatures",
]
