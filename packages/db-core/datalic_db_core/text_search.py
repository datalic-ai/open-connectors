"""The port a connector implements to run **governed full-text search**.

"Find things" is a different primitive from "compute a number", and it needs its
own seam — but it must not need its own governance. A search runs through the
same access policy as every other read: the row filters compose into the search
query, the masked columns come back masked, and an object the caller may not
read is refused before any search reaches the database. That is the whole point
of putting the port here rather than bolting search on above the policy layer.

Three rules shape this module, and they are the same three that shape every
other port in this repo.

DIALECT-NATIVE CODE LIVES IN THE DRIVER
=================================================================
Full-text search is spelled differently everywhere: ``to_tsquery`` on Postgres,
``MATCH`` on SQLite and MySQL, ``CONTAINS`` on SQL Server and Oracle,
``multi_match`` on Elasticsearch, ``$text`` on MongoDB, ``FT.SEARCH`` on Redis,
a Lucene index on Neo4j. Not one of those strings appears here. The port's
default implementation raises, pointing at the driver that owns the dialect.

THE VOCABULARY IS DEFINED ONCE
========================================================
The three modes, the result-shape keys, and the honesty rule that binds them
(:data:`RESULT_RANKED`) live here and are imported everywhere else — by the
drivers, by the SDK, and by the widgets through their own contract test.
Nobody re-spells them.

AN UNRANKED RESULT MUST SAY SO
==============================
An engine with no full-text index can still find rows containing a word — a
scan, no relevance, no ranking. That is a genuinely useful fallback and a
genuinely dishonest one if it is presented as search. So a fallback result
carries ``ranked = False``, and every surface above is required to say so in
words. A user who thinks they got relevance ranking when they got a substring
scan will trust the top result for reasons that do not exist.

This module is pure: no I/O, no import-time side effects.
"""

from __future__ import annotations

from dataclasses import dataclass
from typing import Any, Iterable, Protocol, Sequence, runtime_checkable

from datalic_db_core.access_policy import (
    AccessPolicy,
    Action,
    MaskStyle,
    ObjectRef,
    Permission,
)
from datalic_db_core.access_policy_port import AccessDenied, resolve_read_scope

# --- the modes ---------------------------------------------------------------------

#: The engine has a real full-text index and returns relevance-ranked results.
SEARCH_NATIVE = "native"
#: No index, but the engine can scan for a substring. Results are unranked, and
#: every surface above must say so.
SEARCH_FALLBACK = "fallback"
#: The engine cannot usefully search at all. A search against it is refused with
#: a typed error, never silently answered with nothing.
SEARCH_NONE = "none"

#: Ranked by meaning rather than by words: a nearest-neighbour query over
#: embeddings. Its capability lives in ``vector_search``; this is the token a
#: *result* carries, so every surface above reads one vocabulary rather than
#: two.
SEARCH_VECTOR = "vector"

#: Lexical and vector both ran, and the caller combined the two ranked lists.
SEARCH_HYBRID_FUSED = "hybrid_fused"

#: The engine ranked lexical and vector matches together in one pass. Reported
#: separately from the fused case on purpose: they cost different amounts, they
#: can rank differently, and somebody debugging a surprising order needs to know
#: which one produced it.
SEARCH_HYBRID_NATIVE = "hybrid_native"

#: Ranked, but not by the engine holding the data — by a separate index the
#: customer built and hosts, for an engine that cannot search at all.
#:
#: Its own token rather than reusing ``native`` for a reason that matters at the
#: moment somebody acts on a result: an index is a cache of what the source
#: looked like when it was built, so these results can be *less complete* than
#: the source in a way a native search never is. A surface that could not tell
#: the two apart could not say so.
SEARCH_SIDECAR = "sidecar"

SEARCH_MODES = (
    SEARCH_NATIVE,
    SEARCH_FALLBACK,
    SEARCH_NONE,
    SEARCH_VECTOR,
    SEARCH_HYBRID_FUSED,
    SEARCH_HYBRID_NATIVE,
    SEARCH_SIDECAR,
)

#: The modes that rank by meaning. Every one of them is ranked by construction —
#: a nearest-neighbour query with no ordering is not a search, it is a scan.
RANKED_BY_MEANING = (SEARCH_VECTOR, SEARCH_HYBRID_FUSED, SEARCH_HYBRID_NATIVE)


def check_search_mode(mode: str) -> str:
    """Return the mode token if it is known, else raise.

    Fail-closed dispatch guard. A mode nobody
    recognises must not travel: a consumer that cannot tell native from fallback
    cannot tell a ranked result from an unranked one.
    """
    if mode not in SEARCH_MODES:
        raise ValueError(
            f"unknown text-search mode: {mode!r}; expected one of {SEARCH_MODES}"
        )
    return mode


class TextSearchUnsupported(Exception):
    """The connection cannot search, and says so instead of returning nothing.

    Raised rather than answered, because an empty result list is a lie in this
    situation: it reads as "nothing matched" when the truth is "nothing was
    looked at".
    """


def object_label(obj: ObjectRef) -> str:
    """Render an object's identity for a message or a metadata field.

    The same dotted form the policy layer uses in its refusals, so a reader
    comparing a denied read with a denied search sees the same name twice.
    """
    return ".".join(part for part in (obj.database, obj.schema, obj.name) if part)


# --- the result shape ----------------------------------------------------------------

#: Keys a driver puts in its :class:`~datalic_db_core.QueryResponse` metadata so
#: a consumer can tell what it is holding. Defined once; drivers import them.
RESULT_RANKED = "search_ranked"
RESULT_MODE = "search_mode"
RESULT_SCORE_COLUMN = "search_score_column"
RESULT_MATCHED_COLUMNS = "search_matched_columns"
RESULT_OBJECT = "search_object"

#: The column a driver adds to carry each row's relevance score. Named once so a
#: consumer can find it without guessing, and so two drivers cannot disagree.
SCORE_COLUMN = "_datalic_score"


def search_metadata(
    *,
    mode: str,
    ranked: bool,
    matched_columns: Sequence[str],
    obj: ObjectRef | None = None,
) -> dict[str, Any]:
    """Build the metadata block a driver attaches to a search result.

    ``ranked`` and ``mode`` are checked against each other here rather than
    trusted: a fallback result claiming to be ranked is the exact confusion this
    port exists to prevent, and letting one driver ship it would undermine the
    honesty rule everywhere.
    """
    check_search_mode(mode)
    if mode == SEARCH_FALLBACK and ranked:
        raise ValueError(
            "a fallback search cannot be ranked: it scans for a substring and "
            "has no relevance signal to order by. Report ranked=False so the "
            "surfaces above can say so."
        )
    if mode == SEARCH_NONE:
        raise ValueError(
            "a connection whose search mode is 'none' must raise "
            "TextSearchUnsupported rather than return a result"
        )
    if mode in RANKED_BY_MEANING and not ranked:
        raise ValueError(
            f"a {mode!r} result is ranked by construction — a nearest-neighbour "
            f"query with no ordering is not a search, it is a scan. Reporting "
            f"ranked=False here would describe a result nobody produced."
        )
    return {
        RESULT_MODE: mode,
        RESULT_RANKED: bool(ranked),
        RESULT_SCORE_COLUMN: SCORE_COLUMN if ranked else None,
        RESULT_MATCHED_COLUMNS: list(matched_columns),
        RESULT_OBJECT: None if obj is None else object_label(obj),
    }


# --- how many rows a search may return ---------------------------------------------------

#: A search with no limit is a full table read wearing a search's clothes, and a
#: fallback scan has no relevance signal to make the first N meaningful. Every
#: implementation clamps.
DEFAULT_TOP_K = 20
MAX_TOP_K = 200


def clamp_top_k(top_k: int) -> int:
    """Return a row limit inside the safe range.

    A caller asking for more than :data:`MAX_TOP_K` gets the maximum rather than
    an error: the request is reasonable, the number is not, and refusing would
    send a developer hunting for a limit nobody documented. Zero or negative
    falls back to the default — an unbounded search is the failure this exists
    to prevent.
    """
    if top_k <= 0:
        return DEFAULT_TOP_K
    return min(top_k, MAX_TOP_K)


# --- the governed column resolution -----------------------------------------------------


@dataclass(frozen=True)
class SearchScope:
    """What a governed search is allowed to look at, and to return.

    ``search_columns`` are the columns the query text may be matched against;
    ``visible_columns`` are the columns the result may contain. They are not the
    same list, and the difference matters: a masked column is visible (masked)
    but must never be *searched*, because matching a query against a value the
    caller may not see leaks that value one yes-or-no answer at a time.
    """

    decision: Any
    visible_columns: tuple[str, ...]
    search_columns: tuple[str, ...]
    row_filters: tuple[str, ...]


def resolve_search_scope(
    policy: AccessPolicy,
    obj: ObjectRef,
    available_columns: Sequence[str],
    requested_columns: Sequence[str] | None = None,
    *,
    supported_masks: Iterable[MaskStyle] = (),
    supported_aggregation: Iterable[Permission] = (),
    dialect: str | None = None,
) -> SearchScope:
    """Resolve which columns a search may match on and return, or refuse.

    Built on :func:`resolve_read_scope`, so the deny logic, the mask support
    check, and the aggregate tier behave identically to every other read — a
    search cannot become a way around a policy just because it is a different
    verb.

    Two search-specific rules on top:

    * **A masked column is never searched.** It stays in the projection, masked,
      so the caller sees the row in the shape the policy allows; but the query
      text is never matched against its real value. Otherwise a caller could
      recover a masked field by asking whether it contains "a", then "b", and so
      on.
    * **A requested column outside the visible set is dropped, not refused.**
      The caller named a column it may not see; the honest response is to search
      what it may. When that leaves nothing to search, the whole call raises
      :class:`AccessDenied` — searching zero columns would return an empty
      result that reads as "nothing matched".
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
    searchable = [c for c in visible if decision.column_mask(c) is None]
    if requested_columns:
        wanted = {c.lower() for c in requested_columns}
        searchable = [c for c in searchable if c.lower() in wanted]
    if not searchable:
        raise AccessDenied(
            f"no searchable column remains on {object_label(obj)!r} for this "
            f"caller: every candidate column is denied, masked, or outside the "
            f"requested set. Refusing rather than returning an empty result, "
            f"which would read as 'nothing matched'."
        )
    return SearchScope(
        decision=decision,
        visible_columns=tuple(visible),
        search_columns=tuple(searchable),
        row_filters=tuple(decision.row_filters),
    )


# --- the port ---------------------------------------------------------------------------


@runtime_checkable
class SupportsTextSearch(Protocol):
    """Connector can run governed full-text search inside its own engine.

    A driver implements this when its engine has a real search primitive. The
    default below raises, and that is the correct behaviour for every engine
    that does not: the caller falls back to the shared scan helper, or refuses,
    depending on what the engine can honestly do.

    Consumers gate on ``isinstance`` plus the connector's declared
    :data:`TEXT_SEARCH_MODE`, so the planner knows what a connection can do
    *before* it plans — a plan built for ranked search against an engine that
    cannot rank is a plan that has to be thrown away.
    """

    async def search_text(
        self,
        obj: ObjectRef,
        query: str,
        policy: AccessPolicy,
        available_columns: Sequence[str],
        *,
        columns: Sequence[str] | None = None,
        subject: str | None = None,
        top_k: int = 20,
    ) -> Any:
        """Return the rows of ``obj`` matching ``query``, governed by ``policy``.

        Implementations compose the search **inside** the same scoped read they
        would compose for any other query, so the row filters and the column
        masks apply by construction rather than by a second pass that could be
        forgotten.
        """
        ...


async def search_text_unsupported(db_type: str) -> Any:
    """The default every connector inherits until it implements the port.

    Raises rather than returning nothing. Naming the database type keeps the
    refusal actionable: the reader learns which engine cannot do this, not just
    that something could not.
    """
    raise NotImplementedError(
        f"the {db_type!r} driver does not implement governed text search. "
        f"Either it has no full-text primitive — in which case the caller "
        f"should use the shared scan fallback and label the result unranked — "
        f"or the implementation belongs in that driver's package, never here "
        f"(dialect-native code lives in the dialect's repo)."
    )


#: What each database type can do, for the processes that carry db-core without
#: the driver packages installed — a control plane never installs a driver, and
#: it still has to plan honestly. A driver that declares its own
#: ``TEXT_SEARCH_MODE`` overrides this; the table is the fallback, not the
#: authority.
#:
#: `native`   the engine has a real full-text index and can rank.
#: `fallback` no index; a governed substring scan is possible, and unranked.
#: `none`     searching would be meaningless or impossible; refuse.
_DECLARED_SEARCH_MODES: dict[str, str] = {
    # Search-native engines.
    "elasticsearch": SEARCH_NATIVE,
    "opensearch": SEARCH_NATIVE,
    # SQL engines with a real full-text index.
    "postgresql": SEARCH_NATIVE,
    "timescaledb": SEARCH_NATIVE,
    "supabase": SEARCH_NATIVE,
    "neon": SEARCH_NATIVE,
    "cockroachdb": SEARCH_FALLBACK,  # no tsvector index support
    "sqlite": SEARCH_NATIVE,         # FTS5
    "duckdb": SEARCH_NATIVE,         # the fts extension, when it loads
    "mysql": SEARCH_NATIVE,
    "mariadb": SEARCH_NATIVE,
    "sqlserver": SEARCH_NATIVE,
    "oracle": SEARCH_NATIVE,
    # Document and graph stores with a text index.
    "mongodb": SEARCH_NATIVE,
    "documentdb": SEARCH_NATIVE,
    "neo4j": SEARCH_NATIVE,
    # Key-value with an optional search module — detected, never assumed.
    "redis": SEARCH_FALLBACK,
    "valkey": SEARCH_FALLBACK,
    # Warehouses and engines: a scan is possible, ranking is not.
    "snowflake": SEARCH_FALLBACK,
    "bigquery": SEARCH_NATIVE,       # SEARCH() with a search index
    "redshift": SEARCH_FALLBACK,
    "databricks": SEARCH_FALLBACK,
    "clickhouse": SEARCH_FALLBACK,
    "trino": SEARCH_FALLBACK,
    "presto": SEARCH_FALLBACK,
    "athena": SEARCH_FALLBACK,
    # Vector stores: search by meaning is their whole purpose, but that is the
    # vector port, not this one. Lexically they scan.
    "chroma": SEARCH_FALLBACK,
    "qdrant": SEARCH_FALLBACK,
    "weaviate": SEARCH_NATIVE,       # BM25 is first-class
    "milvus": SEARCH_FALLBACK,
    "pinecone": SEARCH_NONE,         # no lexical surface at all
    # Engines where text search is not a meaningful question.
    "dynamodb": SEARCH_FALLBACK,     # contains() is a scan, and an expensive one
    "influxdb": SEARCH_NONE,         # time series, not documents
    # Search engines added with the wider connector set: ranking is native.
    "solr": SEARCH_NATIVE,
    "meilisearch": SEARCH_NATIVE,
    "typesense": SEARCH_NATIVE,
    "algolia": SEARCH_NATIVE,
    "vespa": SEARCH_NATIVE,          # userQuery() / weakAnd with BM25
    "turbopuffer": SEARCH_NATIVE,    # BM25 on full_text_search attributes
    "lancedb": SEARCH_FALLBACK,      # FTS needs an index per table
    "ravendb": SEARCH_NATIVE,        # search() over auto-indexes
    # Wire-compatible keys follow their family's index support.
    "singlestore": SEARCH_NATIVE,    # FULLTEXT indexes
    "planetscale": SEARCH_NATIVE,
    "aurora-mysql": SEARCH_NATIVE,
    "tidb": SEARCH_FALLBACK,         # no FULLTEXT on most deployments
    "starrocks": SEARCH_FALLBACK,
    "doris": SEARCH_FALLBACK,
    "greenplum": SEARCH_NATIVE,      # tsvector
    "alloydb": SEARCH_NATIVE,
    "aurora-postgres": SEARCH_NATIVE,
    "yugabytedb": SEARCH_FALLBACK,
    "saphana": SEARCH_NATIVE,        # CONTAINS() over a full-text index
    "memgraph": SEARCH_FALLBACK,     # text indexes are an optional feature
    "dragonfly": SEARCH_FALLBACK,
    "keydb": SEARCH_FALLBACK,
    # Stores where a text scan is impossible or meaningless.
    "cassandra": SEARCH_NONE,        # no substring predicate without a SAI index
    "scylladb": SEARCH_NONE,
    "firestore": SEARCH_NONE,        # no substring query at all
    "bigtable": SEARCH_NONE,         # row-key reads only
    "aerospike": SEARCH_NONE,
    "azuretable": SEARCH_NONE,
    "prometheus": SEARCH_NONE,       # metrics, not documents
    "victoriametrics": SEARCH_NONE,
    "kdb": SEARCH_NONE,
    # Everything else added with the wider connector set (the enterprise SQL
    # engines, the lake / file connectors, questdb, tdengine, cosmosdb,
    # couchbase, couchdb, arangodb, neptune, hbase, …) takes the declared
    # default: a governed, unranked scan.
}

#: The mode used for a database type nobody has declared. Fallback rather than
#: native: claiming an index that may not exist would produce a plan the engine
#: cannot honour, and claiming none would hide a scan that would have worked.
DEFAULT_SEARCH_MODE = SEARCH_FALLBACK


def text_search_mode(db_type: str) -> str:
    """Return what ``db_type`` can do for text search.

    Resolution order, most authoritative first:

    1. ``TEXT_SEARCH_MODE`` on the installed connector — the dialect owns the
       answer, and only the driver knows things like whether an optional module
       or extension actually loaded;
    2. the declared table above, for a process carrying db-core without the
       drivers;
    3. :data:`DEFAULT_SEARCH_MODE`.
    """
    from datalic_db_core.registry import ConnectorRegistry

    connector_cls = ConnectorRegistry.get(db_type)
    if connector_cls is None:
        return _DECLARED_SEARCH_MODES.get(db_type, DEFAULT_SEARCH_MODE)
    declared = getattr(connector_cls, "TEXT_SEARCH_MODE", None)
    # A property here is a per-connection answer, and this function has no
    # connection to ask — see `_class_declaration` in vector_search for the
    # whole reasoning. Falling back to the table under-promises, which is the
    # safe direction.
    from datalic_db_core.vector_search import _class_declaration

    resolved = _class_declaration(declared, db_type, check_search_mode)
    if resolved is not None:
        return resolved
    return _DECLARED_SEARCH_MODES.get(db_type, DEFAULT_SEARCH_MODE)


__all__ = [
    "DEFAULT_SEARCH_MODE",
    "DEFAULT_TOP_K",
    "MAX_TOP_K",
    "clamp_top_k",
    "RESULT_MATCHED_COLUMNS",
    "RESULT_MODE",
    "RESULT_OBJECT",
    "RESULT_RANKED",
    "RESULT_SCORE_COLUMN",
    "SCORE_COLUMN",
    "RANKED_BY_MEANING",
    "SEARCH_FALLBACK",
    "SEARCH_HYBRID_FUSED",
    "SEARCH_HYBRID_NATIVE",
    "SEARCH_MODES",
    "SEARCH_NATIVE",
    "SEARCH_NONE",
    "SEARCH_SIDECAR",
    "SEARCH_VECTOR",
    "SearchScope",
    "SupportsTextSearch",
    "TextSearchUnsupported",
    "check_search_mode",
    "object_label",
    "resolve_search_scope",
    "search_metadata",
    "search_text_unsupported",
    "text_search_mode",
]
