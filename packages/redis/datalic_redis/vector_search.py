"""Governed search by meaning on Redis, through a RediSearch KNN query.

Everything below applies to Valkey too — this package owns that key, and the
search module it needs is the same one.

THE SEARCH MODULE IS OPTIONAL
=============================
Plain Redis is a key-value store with no query language and no index. Vector
search comes from the search module (RediSearch on Redis Stack / Redis
Enterprise, and its equivalent on managed offerings), and a Redis server without
it does not know what ``FT.SEARCH`` is. There is no version to check: the module
is either loaded or it is not. So this asks, by listing indexes, and remembers
the answer for the life of the connection.

HOW A KEY-PREFIX POLICY GOVERNS AN INDEX SEARCH
===============================================
This is the interesting part. Everywhere else in this package, governance is
per key: the policy pins a key prefix and every command's key arguments are
checked against it. ``FT.SEARCH`` has no key arguments — it reads an index, and
the index spans whatever keys it was defined over. That is exactly why the
governed command path refuses ``FT.SEARCH`` outright: it cannot tell which keys
the command will touch.

A vector search can be governed, and the reason is that a RediSearch index
declares its own key prefixes when it is created. So the check moves up one
level: **every prefix the index is defined over must sit inside the prefix the
policy pinned.** When that holds, no document the index can possibly return is
outside the caller's key space — governed by construction, and provably so
before a single command is sent. When it does not hold, the search is refused,
because an index spanning two tenants cannot be made to answer for one.

An index whose prefixes are confined is also the answer to "which index?", which
otherwise has to be guessed.

WHY THE PROJECTION EXISTS HERE AND NOWHERE ELSE IN THIS DRIVER
==============================================================
A plain Redis read returns a stored value; there is no projection stage, which
is why a column mask on a Redis object is refused on the command path. An
``FT.SEARCH`` has a ``RETURN`` clause, so here a denied field genuinely can be
kept out of the result: it is simply never named. That is a narrower promise
than the refusal, not a wider one.

The embedding field is left out of ``RETURN`` as well. The caller asked to rank
by it, not to read it, and the stored value is a packed block of float bytes that
means nothing to a reader and does not survive the connection's text decoding.

WHAT THIS DOES NOT DO
=====================
It never computes an embedding. The caller arrives with a query vector; this
composes one query with it. Stored values are never sent anywhere to be embedded,
and there is no code path here that could.

THE SCORE IS A DISTANCE, AND SAYS SO
====================================
RediSearch returns the KNN score as a **distance** whichever metric the index was
built with — nearest is smallest, so the sort is ascending. The Elasticsearch and
Mongo paths return a similarity, where bigger is better, into the same score
column. A consumer that guessed would order the results backwards with no way to
notice, so the result states which kind it is.
"""

from __future__ import annotations

import logging
import struct
import time
from typing import Any, Sequence

from datalic_db_core import (
    AccessDenied,
    AccessPolicy,
    ObjectRef,
    QueryResponse,
    SCORE_COLUMN,
    SEARCH_VECTOR,
    VECTOR_NATIVE,
    VECTOR_NONE,
    VectorSearchUnsupported,
    check_query_vector,
    clamp_top_k,
    resolve_vector_scope,
    search_metadata,
)

from datalic_redis.access_policy import bound_key_prefix

logger = logging.getLogger(__name__)

#: What kind of number the score column holds. The key db-core's vector protocol
#: documents, so a consumer reads one name rather than guessing per driver.
SCORE_KIND = "score_kind"

#: Nearest is smallest. The opposite of the similarity the search engines put in
#: the same column, which is exactly why it is named.
SCORE_KIND_DISTANCE = "distance"

#: The alias the KNN clause gives its score inside the query. It has to be named
#: to be sorted on and returned, and the reserved-looking prefix keeps it from
#: colliding with a real hash field.
_SCORE_ALIAS = "__datalic_vector_distance"

#: The query-parameter name the packed query vector is bound to. A vector is
#: binary and cannot go in the query string; ``PARAMS`` is how RediSearch takes
#: it, and dialect 2 is the first that understands the syntax.
_VECTOR_PARAM = "DATALIC_QUERY_VECTOR"
_QUERY_DIALECT = 2


def pack_vector(vector: Sequence[float]) -> bytes:
    """Pack a query vector into the little-endian FLOAT32 block RediSearch reads.

    Every element has already been checked to be a real number by
    :func:`~datalic_db_core.check_query_vector`, so this is encoding rather than
    validation. FLOAT32 is the width almost every index is built with; an index
    built for FLOAT64 rejects this block, and the refusal names the vector's
    dimension count so the mismatch is findable.
    """
    return struct.pack(f"<{len(vector)}f", *(float(v) for v in vector))


class RedisVectorSearchMixin:
    """Implements governed search by meaning for Redis and Valkey."""

    #: Whether the server answered the index listing. ``None`` means nobody has
    #: asked yet.
    _search_module: bool | None = None

    #: The server's indexes, keyed by name, as it described them. Cached because
    #: an index is not created or dropped mid-session and each description is a
    #: round trip.
    _search_index_cache: dict[str, dict[str, Any]] | None = None

    @property
    def VECTOR_SEARCH_MODE(self) -> str:  # noqa: N802 - a declared capability
        """What this particular server can do for search by meaning.

        Defaults to none, which is also what db-core's shared table says about
        Redis, and for the same reason: the search module is optional and plain
        Redis is the common case. A server that answers the listing corrects this
        **upward** — the only direction that is safe, and the reason the shared
        table is conservative.
        """
        return VECTOR_NATIVE if self._search_module else VECTOR_NONE

    async def detect_vector_search(self) -> dict[str, dict[str, Any]]:
        """Return the server's search indexes, asking it at most once.

        An empty mapping means either that the search module is not loaded or
        that no index has been created; :attr:`VECTOR_SEARCH_MODE` tells the two
        apart, because only the first fails to answer at all.
        """
        if self._search_index_cache is not None:
            return self._search_index_cache

        try:
            names = await self._client.execute_command("FT._LIST")
        except Exception as exc:  # noqa: BLE001 - a refusal, not a failure
            # A Redis without the search module does not know the command. That
            # is the answer, not an error.
            logger.info(
                "[redis.vector] this server did not answer the index listing, "
                "so the search module is not loaded: %s",
                exc,
            )
            self._search_module = False
            self._search_index_cache = {}
            return self._search_index_cache

        self._search_module = True
        described: dict[str, dict[str, Any]] = {}
        for raw in names or []:
            name = _text(raw)
            if not name:
                continue
            try:
                info = await self._client.execute_command("FT.INFO", name)
            except Exception as exc:  # noqa: BLE001 - one index, not the server
                logger.warning(
                    "[redis.vector] could not describe index %r, so it cannot "
                    "be used for a governed search: %s",
                    name,
                    exc,
                    exc_info=True,
                )
                continue
            described[name] = _parse_index_info(info)
        self._search_index_cache = described
        return described

    async def search_vector(
        self,
        obj: ObjectRef,
        vector: Sequence[float],
        policy: AccessPolicy,
        available_columns: Sequence[str],
        vector_column: str,
        *,
        columns: Sequence[str] | None = None,
        subject: str | None = None,
        top_k: int = 20,
    ) -> QueryResponse:
        """Return the documents of ``obj`` nearest to ``vector``, governed by ``policy``.

        The governance is settled before the command is composed: the index is
        chosen only if every key prefix it spans sits inside the prefix the
        policy pinned, so no document it can return is outside the caller's key
        space. The visible fields become the ``RETURN`` clause, so a denied field
        is never named. On top of that the embedding field must be readable and
        unmasked, or the search is refused outright.
        """
        from datalic_redis.access_policy import (
            _SUPPORTED_AGGREGATION,
            _SUPPORTED_MASKS,
        )

        query_vector = check_query_vector(vector)
        scope = resolve_vector_scope(
            policy,
            obj,
            available_columns,
            vector_column,
            supported_masks=_SUPPORTED_MASKS,
            supported_aggregation=_SUPPORTED_AGGREGATION,
            dialect="redis",
        )

        # The same parser, subject gate and conjunction rule the command path
        # uses. An unconstrained grant pins nothing, and there is then nothing
        # for the index to be confined to.
        key_prefix = (
            bound_key_prefix(scope.row_filters, subject)
            if scope.row_filters
            else None
        )

        indexes = await self.detect_vector_search()
        index_name = self._pick_vector_index(
            indexes, scope.vector_column, key_prefix, obj
        )

        k = clamp_top_k(top_k)
        # The embedding field is deliberately not returned: the caller asked to
        # rank by it, not to read it, and its stored value is a packed block of
        # float bytes that does not survive the connection's text decoding.
        returned = [
            field for field in scope.visible_columns if field != scope.vector_column
        ]
        query = (
            f"*=>[KNN {k} @{scope.vector_column} ${_VECTOR_PARAM} "
            f"AS {_SCORE_ALIAS}]"
        )
        args: list[Any] = [
            "FT.SEARCH",
            index_name,
            query,
            "PARAMS",
            2,
            _VECTOR_PARAM,
            pack_vector(query_vector),
            # Ascending: this is a distance, and nearest is smallest.
            "SORTBY",
            _SCORE_ALIAS,
            "ASC",
            "LIMIT",
            0,
            k,
            "RETURN",
            len(returned) + 1,
            *returned,
            _SCORE_ALIAS,
            "DIALECT",
            _QUERY_DIALECT,
        ]

        start = time.perf_counter()
        try:
            reply = await self._client.execute_command(*args)
        except Exception as exc:  # noqa: BLE001 - re-raised with what to fix
            raise VectorSearchUnsupported(
                f"searching {obj.name!r} by meaning failed. The commonest cause "
                f"is a width mismatch: the query vector has "
                f"{len(query_vector)} dimensions packed as FLOAT32, and the "
                f"{index_name!r} index must declare {scope.vector_column!r} with "
                f"exactly that many dimensions and the same element type, from "
                f"the same embedding model. Underlying error: {exc}"
            ) from exc
        elapsed = int((time.perf_counter() - start) * 1000)

        rows = _parse_search_reply(reply)
        response = QueryResponse(
            columns=list(rows[0].keys()) if rows else [],
            rows=rows,
            row_count=len(rows),
            execution_time_ms=elapsed,
            database_type=self.database_type,
            query=query,
            query_type="redis_command",
        )

        metadata = search_metadata(
            mode=SEARCH_VECTOR,
            ranked=True,
            matched_columns=[scope.vector_column],
            obj=obj,
        )
        # Smaller is better here, and the search engines put a similarity in the
        # same column where bigger is better. A consumer that guessed would order
        # the results backwards with no way to notice.
        metadata[SCORE_KIND] = SCORE_KIND_DISTANCE
        return attach_search_metadata(response, metadata)

    @staticmethod
    def _pick_vector_index(
        indexes: dict[str, dict[str, Any]],
        vector_column: str,
        key_prefix: str | None,
        obj: ObjectRef,
    ) -> str:
        """Return the index that can rank ``vector_column`` inside ``key_prefix``.

        The confinement check is the whole governance story for this path: an
        index spanning keys outside the policy's prefix could return another
        tenant's document, and no ``RETURN`` clause or row limit would undo that.
        So such an index is not narrowed, it is rejected.
        """
        if not indexes:
            raise VectorSearchUnsupported(
                "this Redis server has no search index to rank against. Either "
                "the search module is not loaded — plain Redis is a key-value "
                "store with no query language, and does not know FT.SEARCH — or "
                "no index has been created over the keys holding embeddings. "
                "Let this connection search by words instead."
            )

        candidates = [
            name
            for name, info in indexes.items()
            if vector_column in info.get("vector_fields", ())
        ]
        if not candidates:
            raise VectorSearchUnsupported(
                f"no search index on this Redis server declares "
                f"{vector_column!r} as a vector field, so there is nothing to "
                f"rank against. The embeddings being stored is not enough on "
                f"its own — FT.SEARCH reads an index, not the keys."
            )

        if key_prefix is not None:
            confined = []
            for name in candidates:
                prefixes = indexes[name].get("prefixes") or ()
                if prefixes and all(p.startswith(key_prefix) for p in prefixes):
                    confined.append(name)
            if not confined:
                raise AccessDenied(
                    f"the access policy pins {obj.name!r} to keys under "
                    f"{key_prefix!r}, but every search index over "
                    f"{vector_column!r} spans keys outside it. An index that "
                    f"reaches two tenants cannot be made to answer for one — a "
                    f"RETURN clause and a row limit do not undo which documents "
                    f"the ranking considered — so the search is refused (fail "
                    f"closed). Define an index whose key prefixes sit inside "
                    f"the tenant's key space."
                )
            candidates = confined

        if len(candidates) > 1:
            raise VectorSearchUnsupported(
                f"more than one search index ({sorted(candidates)}) can rank "
                f"{vector_column!r} within the keys this caller may read, and "
                f"picking one would silently decide which documents the answer "
                f"came from. Narrow the indexes, or the policy's key prefix, so "
                f"exactly one applies."
            )
        return candidates[0]


def _text(value: Any) -> str:
    """Render one element of a Redis reply as text, decoded or not.

    A connection may be configured to decode replies or to hand back raw bytes,
    and an index listing has to be readable either way.
    """
    if isinstance(value, bytes):
        return value.decode("utf-8", errors="replace")
    return "" if value is None else str(value)


def _pairs(flat: Any) -> dict[str, Any]:
    """Read a Redis flat ``[key, value, key, value, ...]`` reply as a mapping.

    A trailing odd element is dropped rather than raising: server versions have
    added fields to these replies over time, and a description that is one entry
    longer than expected is still worth reading.

    A reply redis-py has already parsed into a mapping (it does so for
    ``FT.INFO`` on connections opened from a URL) is read as-is. Treating
    it as "not a list" made every index look empty, so search by meaning
    was refused on URL-configured connections.
    """
    if isinstance(flat, dict):
        return {_text(k): v for k, v in flat.items()}
    if not isinstance(flat, (list, tuple)):
        return {}
    return {
        _text(flat[i]): flat[i + 1]
        for i in range(0, len(flat) - 1, 2)
    }


def _parse_index_info(info: Any) -> dict[str, Any]:
    """Read an ``FT.INFO`` reply down to the two facts governance needs.

    Those are the key prefixes the index spans — which decide whether it can be
    governed at all — and the names of its vector fields, which decide whether it
    can answer this search. Everything else in that reply is statistics.
    """
    top = _pairs(info)
    definition = _pairs(top.get("index_definition"))
    # RediSearch lists ``prefixes`` as an array; Dragonfly's built-in search
    # engine reports a single ``prefix`` string instead. Reading only the
    # first shape left a Dragonfly index with no known prefix, so every
    # search under a key-prefix policy was refused as unconfined.
    raw_prefixes = definition.get("prefixes")
    if raw_prefixes is None and "prefix" in definition:
        raw_prefixes = [definition["prefix"]]
    if isinstance(raw_prefixes, (str, bytes)):
        raw_prefixes = [raw_prefixes]
    prefixes = tuple(_text(p) for p in (raw_prefixes or []) if _text(p))

    vector_fields: list[str] = []
    for attribute in top.get("attributes") or []:
        described = _pairs(attribute)
        if _text(described.get("type")).upper() != "VECTOR":
            continue
        name = _text(described.get("attribute")) or _text(
            described.get("identifier")
        )
        if name:
            vector_fields.append(name)

    return {"prefixes": prefixes, "vector_fields": tuple(vector_fields)}


def _parse_search_reply(reply: Any) -> list[dict[str, Any]]:
    """Turn an ``FT.SEARCH`` reply into rows, with the score under its shared name.

    The reply is a flat list — a total, then alternating key and field-value
    block per document. The key comes back as a column too: it is the document's
    identity, and a caller that wants to fetch or update the row needs it.
    """
    if not isinstance(reply, (list, tuple)) or not reply:
        return []
    rows: list[dict[str, Any]] = []
    for index in range(1, len(reply) - 1, 2):
        fields = _pairs(reply[index + 1])
        row: dict[str, Any] = {"key": _text(reply[index])}
        for name, value in fields.items():
            if name == _SCORE_ALIAS:
                continue
            row[name] = _text(value)
        raw_score = fields.get(_SCORE_ALIAS)
        row[SCORE_COLUMN] = None if raw_score is None else float(_text(raw_score))
        rows.append(row)
    return rows


def attach_search_metadata(response: Any, metadata: dict) -> Any:
    """Attach the search metadata to a response without rebuilding it.

    ``native_metadata`` is the documented home for connector-specific detail, so
    the search block goes there rather than into a new field every consumer
    would have to learn about.
    """
    existing = getattr(response, "native_metadata", None)
    if isinstance(existing, dict):
        existing.update(metadata)
        return response
    try:
        response.native_metadata = dict(metadata)
    except Exception:  # noqa: BLE001 - a frozen response keeps its shape
        logger.warning(
            "[redis.vector] could not attach search metadata, so the caller "
            "cannot tell what kind of score it is holding",
            exc_info=True,
        )
    return response


__all__ = [
    "SCORE_KIND",
    "SCORE_KIND_DISTANCE",
    "RedisVectorSearchMixin",
    "attach_search_metadata",
    "pack_vector",
]
