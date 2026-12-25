"""Searching by **meaning**, under the same policy as searching by words.

Lexical search misses paraphrase, and paraphrase is how people type. "Customers
unhappy about delivery times" should find rows that never contain the word
"unhappy". That needs an embedding, a vector column, and a nearest-neighbour
query — and every one of those is spelled differently on every engine.

So this module holds exactly three things, and none of them is a query:

* **what an engine can do** — the capability tokens, so a planner can decide
  before it plans rather than after a query fails;
* **what a governed vector search is allowed to touch** — resolved through the
  same access-policy path as every other read;
* **the refusal a driver inherits until it implements the port.**

The dialect-native part lives in the driver. ``<->`` on pgvector,
``vec_distance_cosine`` on sqlite-vec, ``knn`` on Elasticsearch, ``$vectorSearch``
on Atlas, ``VECTOR_COSINE_DISTANCE`` on Snowflake: not one of those strings
appears here.

TWO RULES THIS MODULE EXISTS TO HOLD
====================================

**An embedding is computed where the data is.** Row content never leaves the
customer's infrastructure to be embedded. Only the *query text* — what the person
typed — is ever handed to an embedding model, and even that happens in the
customer's own process. There is deliberately no function here that takes rows.

**A masked column is never searched, and never embedded.** The lexical port
already refuses to match a query against a value the caller may not see, because
that recovers the value one yes-or-no answer at a time. A vector search over an
embedding *of* a masked column is the same leak with more steps and worse
deniability, so the embedding column itself has to be readable and unmasked, or
the search is refused.

Pure: no I/O, no import-time side effects.
"""

from __future__ import annotations

import logging
from dataclasses import dataclass
from typing import Any, Iterable, Optional, Sequence

from datalic_db_core.access_policy import (
    AccessPolicy,
    Action,
    MaskStyle,
    ObjectRef,
    Permission,
)
from datalic_db_core.access_policy_port import AccessDenied, resolve_read_scope
from datalic_db_core.text_search import object_label

logger = logging.getLogger(__name__)

# --- what an engine can do ------------------------------------------------------------

#: The engine stores vectors and can run a nearest-neighbour query over them.
VECTOR_NATIVE = "native"

#: The engine has no vector type. A search by meaning against it is not refused
#: — it falls back to lexical, and the surfaces above say which one ran.
VECTOR_NONE = "none"

VECTOR_MODES = (VECTOR_NATIVE, VECTOR_NONE)

#: The engine has a single primitive that ranks lexical and vector matches
#: together in one pass. Used when it exists, because paying for two queries and
#: fusing them is strictly worse than one query the engine already does well.
HYBRID_NATIVE = "native"

#: No such primitive, but the engine can do both halves. The caller runs the two
#: and fuses the ranked lists itself.
HYBRID_FUSED = "fused"

#: One half or the other is missing, so there is nothing to combine.
HYBRID_NONE = "none"

HYBRID_MODES = (HYBRID_NATIVE, HYBRID_FUSED, HYBRID_NONE)


def check_vector_mode(mode: str) -> str:
    """Return the vector mode if it is known, else raise.

    Fail-closed dispatch guard: a mode nobody
    recognises must not travel, because a planner that cannot tell "this engine
    searches by meaning" from "this engine does not" will plan one and get the
    other.
    """
    if mode not in VECTOR_MODES:
        raise ValueError(
            f"unknown vector-search mode: {mode!r}; expected one of {VECTOR_MODES}"
        )
    return mode


def check_hybrid_mode(mode: str) -> str:
    """Return the hybrid mode if it is known, else raise."""
    if mode not in HYBRID_MODES:
        raise ValueError(
            f"unknown hybrid-search mode: {mode!r}; expected one of {HYBRID_MODES}"
        )
    return mode


class VectorSearchUnsupported(Exception):
    """This connection cannot search by meaning.

    Raised by a driver that declared it could and then could not — an extension
    that failed to load, an index that is not there. Distinct from
    :data:`VECTOR_NONE`, which is known in advance and planned around.
    """


# --- what a governed vector search may touch ---------------------------------------------


@dataclass(frozen=True)
class VectorScope:
    """The columns a vector search may compare against, and may return.

    ``vector_column`` is the one holding the embeddings. ``visible_columns`` are
    what the result may contain, masked as the policy says. They are separate
    for the same reason the lexical port keeps them separate, and the separation
    carries the same weight here.
    """

    decision: Any
    visible_columns: tuple[str, ...]
    vector_column: str
    row_filters: tuple[str, ...]


def resolve_vector_scope(
    policy: AccessPolicy,
    obj: ObjectRef,
    available_columns: Sequence[str],
    vector_column: str,
    *,
    supported_masks: Iterable[MaskStyle] = (),
    supported_aggregation: Iterable[Permission] = (),
    dialect: str | None = None,
) -> VectorScope:
    """Resolve what a vector search may do here, or refuse.

    Built on :func:`resolve_read_scope`, so denial, mask support, and the
    aggregate tier behave exactly as they do for any other read: a search cannot
    become a way around a policy just because it is a different verb.

    Two vector-specific refusals on top, and both are about the same leak:

    * **the embedding column must be readable.** If the policy denies it, the
      search is refused. Ranking rows by distance in a column the caller may not
      read still tells them what is in it — the ordering *is* the information.
    * **the embedding column must not be masked.** A masked embedding is not a
      privacy control; it is a broken one. Either the values are real, in which
      case the mask did nothing, or they are transformed, in which case the
      distances are meaningless and the ranking is noise presented as relevance.
    """
    decision, visible = resolve_read_scope(
        policy,
        obj,
        available_columns,
        Action.READ,
        supported_masks=supported_masks,
        supported_aggregation=supported_aggregation,
        dialect=dialect,
    )
    lowered = {c.lower(): c for c in visible}
    resolved = lowered.get(vector_column.lower())
    if resolved is None:
        raise AccessDenied(
            f"the embedding column {vector_column!r} on "
            f"{object_label(obj)!r} is not readable by this caller, so a search "
            f"by meaning is refused. Ranking rows by their distance in a column "
            f"the caller may not read still tells them what is in it — the "
            f"ordering is the information."
        )
    if decision.column_mask(resolved) is not None:
        raise AccessDenied(
            f"the embedding column {resolved!r} on {object_label(obj)!r} is "
            f"masked, and a masked embedding is not a privacy control but a "
            f"broken one: either the values are real and the mask did nothing, "
            f"or they are transformed and the distances are noise presented as "
            f"relevance."
        )
    return VectorScope(
        decision=decision,
        visible_columns=tuple(visible),
        vector_column=resolved,
        row_filters=tuple(decision.row_filters),
    )


# --- what a query vector has to be --------------------------------------------------------

#: The largest query vector this platform will carry. Well above any production
#: embedding model's width, and low enough that a malformed request cannot be
#: used to push a large payload through the search path.
MAX_VECTOR_DIMENSIONS = 8192


def check_query_vector(vector: Sequence[Any]) -> list[float]:
    """Return the query vector as plain floats, or raise.

    Checked at the seam rather than trusted, because what arrives here has come
    from an embedding model through at least one process boundary. A vector with
    a string in it is a bug somewhere upstream, and finding out at the driver —
    inside a composed query, in whatever the dialect does with a bad literal —
    is the expensive way to find out.
    """
    if not isinstance(vector, (list, tuple)) or not vector:
        raise ValueError("a query vector is a non-empty list of numbers")
    if len(vector) > MAX_VECTOR_DIMENSIONS:
        raise ValueError(
            f"a query vector of {len(vector)} dimensions is beyond the "
            f"{MAX_VECTOR_DIMENSIONS} this platform carries"
        )
    out: list[float] = []
    for value in vector:
        # bool first: isinstance(True, int) is True in Python, and a vector of
        # booleans is a mistake that would otherwise sail through.
        if isinstance(value, bool) or not isinstance(value, (int, float)):
            raise ValueError(
                f"a query vector holds numbers; found {type(value).__name__}"
            )
        out.append(float(value))
    return out


# --- the refusal a driver inherits ----------------------------------------------------------


async def search_vector_unsupported(db_type: str) -> Any:
    """The default every connector has until it implements the port.

    Raises rather than returning nothing, and points at the fallback that does
    work: a caller told "this engine cannot search by meaning" can run the
    lexical search and say which one it ran, while a caller handed an empty list
    concludes that nothing matched.
    """
    raise NotImplementedError(
        f"the {db_type!r} driver does not implement governed vector search. "
        f"Either the engine has no vector type — in which case the caller "
        f"should run the lexical search instead and say which mode ran — or the "
        f"implementation belongs in that driver's package, never here "
        f"(dialect-native code lives in the dialect's repo)."
    )


#: What each database type can do for vector search, for the processes carrying
#: db-core without the drivers — a control plane never installs a driver and
#: still has to plan honestly. A driver declaring its own ``VECTOR_SEARCH_MODE``
#: overrides this; the table is the fallback, not the authority.
#:
#: Deliberately conservative. Several engines here can do vector search only
#: when an extension is installed, an index exists, or a managed feature is
#: enabled on that particular cluster — none of which db-core can see. Declaring
#: ``native`` for those would make the control plane promise something the
#: connection may not have; the driver, which can check, corrects it upward.
_DECLARED_VECTOR_MODES: dict[str, str] = {
    # Vector stores: this is their entire purpose.
    "chroma": VECTOR_NATIVE,
    "qdrant": VECTOR_NATIVE,
    "weaviate": VECTOR_NATIVE,
    "milvus": VECTOR_NATIVE,
    "pinecone": VECTOR_NATIVE,
    "lancedb": VECTOR_NATIVE,
    "turbopuffer": VECTOR_NATIVE,
    # Search engines with first-class dense-vector fields.
    "elasticsearch": VECTOR_NATIVE,
    "opensearch": VECTOR_NATIVE,
    # Engines where it depends on an extension, an index, or a managed feature
    # this table cannot see. The driver detects and overrides.
    "postgresql": VECTOR_NONE,   # pgvector, per connection
    "timescaledb": VECTOR_NONE,
    "supabase": VECTOR_NONE,
    "neon": VECTOR_NONE,
    "sqlite": VECTOR_NONE,       # sqlite-vec, per build
    "duckdb": VECTOR_NONE,       # the vss extension, per build
    "mongodb": VECTOR_NONE,      # Atlas Vector Search, per deployment
    "redis": VECTOR_NONE,        # RediSearch, per module
    "valkey": VECTOR_NONE,
    "bigquery": VECTOR_NONE,
    "snowflake": VECTOR_NONE,
    "databricks": VECTOR_NONE,
    "oracle": VECTOR_NONE,       # 23ai, per version
    "neo4j": VECTOR_NONE,        # a vector index, per database
    # Added with the wider connector set — each depends on a per-index /
    # per-container / per-schema feature the driver detects.
    "vespa": VECTOR_NONE,        # a tensor field with an HNSW index
    "solr": VECTOR_NONE,         # a DenseVectorField in the schema
    "typesense": VECTOR_NONE,    # a float[] field with num_dim
    "meilisearch": VECTOR_NONE,  # an embedder configured on the index
    "cosmosdb": VECTOR_NONE,     # a container vector policy
    "cassandra": VECTOR_NONE,    # a SAI vector index (5.0+)
    "singlestore": VECTOR_NONE,
    "alloydb": VECTOR_NONE,      # pgvector / ScaNN
    "aurora-postgres": VECTOR_NONE,
    "memgraph": VECTOR_NONE,
}

#: What a database type nobody has declared can do. None rather than native:
#: promising a capability an engine may not have produces a plan it cannot
#: honour, while promising none costs a fallback to lexical that still answers.
DEFAULT_VECTOR_MODE = VECTOR_NONE

#: Engines with one primitive that ranks lexical and vector matches together.
#: Everything else fuses above the driver, or has nothing to fuse.
#:
#: Snowflake is deliberately absent. Cortex Search looks like the missing
#: primitive and is not one: it is a service object over a query fixed when
#: somebody created it, with its own indexed copy of the data, its own column
#: set, and its own embedding model — so it can neither be pointed at a
#: policy-scoped table nor handed the caller's query vector. That connection
#: fuses above the driver like any other engine without a primitive.
_DECLARED_HYBRID_MODES: dict[str, str] = {
    "elasticsearch": HYBRID_NATIVE,   # reciprocal rank fusion in the engine
    "opensearch": HYBRID_NATIVE,
    "weaviate": HYBRID_NATIVE,        # hybrid is a first-class query type
}


def vector_search_mode(db_type: str) -> str:
    """Return what ``db_type`` can do for search by meaning.

    Resolution order, most authoritative first: the driver's own
    ``VECTOR_SEARCH_MODE`` (only the driver knows whether an extension actually
    loaded or a managed feature is on), then the declared table, then
    :data:`DEFAULT_VECTOR_MODE`.
    """
    from datalic_db_core.registry import ConnectorRegistry

    connector_cls = ConnectorRegistry.get(db_type)
    declared = getattr(connector_cls, "VECTOR_SEARCH_MODE", None) if connector_cls else None
    return _class_declaration(declared, db_type, check_vector_mode) or (
        _DECLARED_VECTOR_MODES.get(db_type, DEFAULT_VECTOR_MODE)
    )


def _class_declaration(declared: Any, db_type: str, check: Any) -> Optional[str]:
    """A driver's class-level capability claim, or None if it has none to make.

    A **string** on the class is a claim about the engine: "every connection of
    this type can do this". A **property** is a claim about one connection —
    pgvector is installed or it is not, sqlite-vec loaded or it did not — and a
    caller asking ``what can this db_type do?`` has no connection to ask, so
    there is nothing here to read. Falling back to the declared table is right:
    the table under-promises, and the driver corrects it upward at the moment it
    has an actual connection in hand.

    This is not defensive coding around a mistake. Reading a property object off
    a class and stringifying it produced ``"<property object at 0x...>"``, which
    then failed the vocabulary check — a loud failure, but for the wrong reason,
    and one that made a driver's honesty about per-connection capability look
    like a bug in the driver.
    """
    if declared is None or isinstance(declared, (property, classmethod, staticmethod)):
        return None
    if not isinstance(declared, str):
        logger.warning(
            "[capability] the %r driver declares a capability that is neither a "
            "string nor a property (%s); ignoring it and using the declared "
            "table, which under-promises rather than guessing",
            db_type, type(declared).__name__,
        )
        return None
    return check(declared)


def hybrid_search_mode(db_type: str, *, lexical: str, vector: str) -> str:
    """Return how lexical and vector results should be combined for ``db_type``.

    Derived rather than declared on its own, because it is not an independent
    fact: an engine can only combine what it can produce. With one half missing
    there is nothing to combine, whatever a table might claim — so a native
    hybrid primitive is only reported when both halves are actually available on
    this connection.
    """
    from datalic_db_core.registry import ConnectorRegistry
    from datalic_db_core.text_search import SEARCH_NONE

    if lexical == SEARCH_NONE or vector == VECTOR_NONE:
        return HYBRID_NONE

    connector_cls = ConnectorRegistry.get(db_type)
    declared = getattr(connector_cls, "HYBRID_SEARCH_MODE", None) if connector_cls else None
    resolved = _class_declaration(declared, db_type, check_hybrid_mode)
    if resolved is not None:
        return resolved
    return _DECLARED_HYBRID_MODES.get(db_type, HYBRID_FUSED)


__all__ = [
    "DEFAULT_VECTOR_MODE",
    "HYBRID_FUSED",
    "HYBRID_MODES",
    "HYBRID_NATIVE",
    "HYBRID_NONE",
    "MAX_VECTOR_DIMENSIONS",
    "VECTOR_MODES",
    "VECTOR_NATIVE",
    "VECTOR_NONE",
    "VectorScope",
    "VectorSearchUnsupported",
    "check_hybrid_mode",
    "check_query_vector",
    "check_vector_mode",
    "hybrid_search_mode",
    "resolve_vector_scope",
    "search_vector_unsupported",
    "vector_search_mode",
]
