"""Tier 2 native-script surface for MongoDB.

MongoDB is non-SQL — its native script is a JSON-encoded aggregation
pipeline (a list of ``$``-stages)., the
``$``-stage allowlist walker lives in *this* repo (the dialect
owner), not in the SQL-only ``datalic-db-core`` walker.

v1 scope:

  - **Read-only aggregation pipelines** are fully supported on
    preview + apply paths.
  - DML (``updateMany`` / ``deleteMany``) and schema-validator
    installs (``collMod`` / ``$jsonSchema``) are **not** in v1.
    They have their own UX shape and will land as a follow-up
    once the read path is in production. The mixin raises
    ``NotImplementedError`` for those paths today and the agent
    falls back to ``exec_mongodb`` for hand-authored writes.

  - ``script_language``           — ``"mongo_pipeline"``
  - ``supports_native_script``    — True
  - ``preview_native_script(...)``— validates JSON pipeline shape,
                                    rejects unsafe stages
                                    (``$out``, ``$merge``,
                                    ``$function``, ``$where``,
                                    ``$accumulator``), runs the
                                    aggregation read-only and
                                    returns sample documents
  - ``apply_native_script(...)``  — same as preview today (read-only
                                    aggregations don't write); DML
                                    raises NotImplementedError
  - ``install_schema_validators(...)``
                                  — NotImplementedError today

Script shape — a JSON string parseable as a list of stage dicts:

    [
      {"$match": {"status": null}},
      {"$project": {"_id": 0, "id": 1, "status": 1}},
      {"$limit": 100}
    ]

Refs:
    Companion: datalic-ai/datalic-postgresql#5 (parallel SQL wiring)
              datalic-ai/datalic-db-core#42 (driver fan-out tracking)
"""

from __future__ import annotations

import json
import logging
from typing import Any, Dict, List, Optional

logger = logging.getLogger(__name__)


_SAMPLE_ROW_LIMIT = 10


# Stages we reject because they perform writes / arbitrary JS / can
# evade the read-only contract. Anything not in the allowlist below
# is also rejected.
_FORBIDDEN_STAGES = frozenset({
    "$out",         # writes pipeline result to a new collection
    "$merge",       # writes pipeline result back to source/another
    "$function",    # arbitrary server-side JS
    "$where",       # arbitrary server-side JS
    "$accumulator", # arbitrary server-side JS in $group
    "$jsonSchema",  # schema-level — wrong tool, use install_schema_validators
})

# Allowlist — read-only aggregation stages we're confident about.
# Extending this list is the standard "add a stage" path.
_ALLOWED_STAGES = frozenset({
    "$match",
    "$project",
    "$addFields",
    "$set",          # alias of $addFields in pipeline context (read-only)
    "$unset",        # removes fields from pipeline output (read-only)
    "$group",
    "$sort",
    "$limit",
    "$skip",
    "$count",
    "$unwind",
    "$lookup",
    "$facet",
    "$bucket",
    "$bucketAuto",
    "$sortByCount",
    "$replaceRoot",
    "$replaceWith",
    "$sample",
    "$densify",
    "$fill",
    "$setWindowFields",
    "$redact",
})


class NativeScriptError(ValueError):
    """Raised when a Mongo native script fails the allowlist walker."""


class ValidatedPipeline:
    """Result of validate_pipeline — exposes the parsed pipeline +
    metadata for the harness to surface to the agent."""

    def __init__(
        self,
        *,
        pipeline: List[Dict[str, Any]],
        target_tables: List[str],  # Mongo: the collection name from
                                   # the connector's bound collection
                                   # (we don't parse it from the
                                   # script since pipelines run on a
                                   # collection chosen by the caller)
        statement_type: str,
        has_filter: bool,
    ):
        self.pipeline = pipeline
        self.target_tables = target_tables
        self.statement_type = statement_type
        self.has_filter = has_filter
        # Symmetry with the SQL walker so the harness's surface looks
        # the same shape.
        self.has_where_clause = has_filter


def validate_pipeline(script: str, *, collection: str) -> ValidatedPipeline:
    """Parse + allowlist-validate a Mongo aggregation pipeline.

    Raises ``NativeScriptError`` on any of:
      - JSON parse failure
      - top-level value isn't a list
      - any stage isn't a single-key dict
      - any stage uses a forbidden ($out, $merge, ...) or unknown
        ``$``-key
      - empty pipeline
    """
    try:
        parsed = json.loads(script)
    except json.JSONDecodeError as e:
        raise NativeScriptError(
            f"script is not valid JSON: {e.msg} (line {e.lineno}, "
            f"col {e.colno})"
        ) from e

    if not isinstance(parsed, list):
        raise NativeScriptError(
            f"top-level pipeline must be a JSON array of stage objects; "
            f"got {type(parsed).__name__}"
        )

    if not parsed:
        raise NativeScriptError("pipeline is empty")

    has_match = False

    for i, stage in enumerate(parsed):
        if not isinstance(stage, dict):
            raise NativeScriptError(
                f"stage {i} is not a dict (got {type(stage).__name__})"
            )
        if len(stage) != 1:
            raise NativeScriptError(
                f"stage {i} must have exactly one $-operator key "
                f"(got {len(stage)} keys: {sorted(stage.keys())})"
            )
        key = next(iter(stage))
        if not key.startswith("$"):
            raise NativeScriptError(
                f"stage {i} key {key!r} must start with '$' "
                f"(aggregation stage operator)"
            )
        if key in _FORBIDDEN_STAGES:
            raise NativeScriptError(
                f"stage {i} uses forbidden operator {key!r}. "
                f"Forbidden because: writes data ($out, $merge), "
                f"executes arbitrary JS ($function, $where, "
                f"$accumulator), or is schema-level ($jsonSchema). "
                f"For writes, use exec_mongodb. For schema "
                f"validators, use install_schema_validators (when "
                f"available)."
            )
        if key not in _ALLOWED_STAGES:
            raise NativeScriptError(
                f"stage {i} uses operator {key!r} which is not on "
                f"the allowlist. Add it to _ALLOWED_STAGES if it's "
                f"read-only and safe."
            )
        if key == "$match":
            has_match = True

    return ValidatedPipeline(
        pipeline=parsed,
        target_tables=[collection],
        statement_type="AGGREGATE",
        has_filter=has_match,
    )


class MongoPrepNativeMixin:
    """MongoDB implementation of the PrepNativeMixin Protocol.

    Mixed into ``MongoDBConnector``. Expects ``self._client`` (an
    AsyncIOMotorClient) and ``self._db_name`` to be set.

    ``script`` is a JSON string of an aggregation pipeline. The
    target collection is supplied via ``language`` parameter
    (overloaded for now — Mongo's pipeline applies to a collection
    chosen by the caller, which we accept via the ``language``
    field shaped as ``"mongo_pipeline:<collection>"``).

    NOTE: the ``language`` overload above is a v1 shortcut; the
    cleaner v2 path is to thread a ``target`` field through the
    Protocol. Tracked in db-core#42 follow-up.
    """

    # Protocol fields
    script_language: str = "mongo_pipeline"
    supports_native_script: bool = True

    # ------------------------------------------------------------------
    # preview_native_script
    # ------------------------------------------------------------------

    async def preview_native_script(
        self,
        *,
        script: str,
        language: Optional[str] = None,
    ) -> Dict[str, Any]:
        """Dry-run an aggregation pipeline.

        ``language`` can carry the target collection as
        ``"mongo_pipeline:<collection>"``. Without it, raises an
        error (we don't auto-pick a collection).
        """
        collection = _extract_collection(language)
        validated = validate_pipeline(script, collection=collection)

        if getattr(self, "_client", None) is None:
            await self.connect()  # type: ignore[attr-defined]

        coll = self._coll(collection)  # type: ignore[attr-defined]
        cursor = coll.aggregate(validated.pipeline)
        sample_rows: List[Dict[str, Any]] = []
        notes: List[str] = []

        # Pull up to LIMIT+1 docs to detect truncation
        async for doc in cursor:
            sample_rows.append(_strip_object_id(doc))
            if len(sample_rows) >= _SAMPLE_ROW_LIMIT + 1:
                break

        truncated = len(sample_rows) > _SAMPLE_ROW_LIMIT
        if truncated:
            sample_rows = sample_rows[:_SAMPLE_ROW_LIMIT]
            notes.append(
                f"sample truncated to {_SAMPLE_ROW_LIMIT} docs; "
                f"the full result set may be larger"
            )

        return {
            "statement_type": validated.statement_type,
            "target_tables": validated.target_tables,
            "has_where_clause": validated.has_where_clause,
            "rows_affected_estimate": None,  # aggregation is read-only
            "sample_rows": sample_rows,
            "notes": notes,
            "language": "mongo_pipeline",
        }

    # ------------------------------------------------------------------
    # apply_native_script
    # ------------------------------------------------------------------

    async def apply_native_script(
        self,
        *,
        script: str,
        language: Optional[str] = None,
    ) -> Dict[str, Any]:
        """Run the aggregation for real. Since v1 only allows
        read-only stages, this is the same as preview from a
        durability perspective — it reads documents but doesn't
        modify them. We separate the methods to match the Protocol
        and to reserve room for v2 DML.
        """
        collection = _extract_collection(language)
        validated = validate_pipeline(script, collection=collection)

        if getattr(self, "_client", None) is None:
            await self.connect()  # type: ignore[attr-defined]

        coll = self._coll(collection)  # type: ignore[attr-defined]
        cursor = coll.aggregate(validated.pipeline)

        rows_returned = 0
        async for _ in cursor:
            rows_returned += 1

        return {
            "success": True,
            "statement_type": validated.statement_type,
            "target_tables": validated.target_tables,
            "rows_affected": 0,    # v1 is read-only
            "rows_returned": rows_returned,
            "language": "mongo_pipeline",
        }

    # ------------------------------------------------------------------
    # install_schema_validators
    # ------------------------------------------------------------------

    async def install_schema_validators(
        self,
        *,
        script: str,
        language: Optional[str] = None,
    ) -> Dict[str, Any]:
        """v1 doesn't support Mongo schema-validator installs
        (collMod / $jsonSchema). Raise NotImplementedError so the
        agent falls back to exec_mongodb."""
        raise NotImplementedError(
            "MongoDB schema-validator install is not implemented in "
            "this driver yet. Use exec_mongodb to issue a runCommand("
            "{collMod: ..., validator: {$jsonSchema: ...}}) directly. "
            "Tracked as a follow-up in datalic-db-core#42."
        )


# ---------------------------------------------------------------------
# Helpers
# ---------------------------------------------------------------------


def _extract_collection(language: Optional[str]) -> str:
    """Pull the target collection out of the ``language`` field.

    Shape: ``"mongo_pipeline:<collection>"``. v1 shortcut — the
    Protocol will grow a proper ``target`` field in v2 and this
    overload goes away.
    """
    if not language:
        raise NativeScriptError(
            "MongoDB native scripts require the target collection. "
            "Pass language='mongo_pipeline:<collection_name>' so the "
            "driver knows which collection to run the pipeline "
            "against."
        )
    if not language.startswith("mongo_pipeline:"):
        raise NativeScriptError(
            f"language={language!r} — expected "
            f"'mongo_pipeline:<collection>'"
        )
    collection = language.split(":", 1)[1].strip()
    if not collection:
        raise NativeScriptError(
            "language is 'mongo_pipeline:' but no collection name "
            "follows the colon"
        )
    return collection


def _strip_object_id(doc: Dict[str, Any]) -> Dict[str, Any]:
    """ObjectId isn't JSON-serializable; coerce to str so the
    sample_rows envelope is portable."""
    out: Dict[str, Any] = {}
    for k, v in doc.items():
        if hasattr(v, "binary"):  # ObjectId duck-test
            out[k] = str(v)
        else:
            out[k] = v
    return out


__all__ = [
    "MongoPrepNativeMixin",
    "NativeScriptError",
    "validate_pipeline",
]
