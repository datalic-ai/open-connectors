"""Governed search by meaning on Qdrant.

Qdrant is a vector database and nothing else, so the capability needs no
detection: every collection is an index of embeddings and ``query_points`` is a
nearest-neighbour query. The work here is entirely governance.

Two things make Qdrant's governed path different from a SQL engine's:

**The payload projection is the column mask, and the engine applies it.**
``with_payload`` takes an inclusion list, so the fields the policy hides are
never serialised, never leave the server, and never sit in this process's
memory. That is the reason the projection is composed from the policy rather
than applied to the rows afterwards.

**The row filter has to be inside the search, not after it.** Qdrant ranks and
then truncates to ``limit``. A filter applied to the returned points would
quietly return fewer rows than asked for — sometimes none — while the rows the
caller was entitled to sat just outside the k. So the policy's conditions go
into the request's ``must`` list, which is AND semantics and cannot be widened
by anything the caller also asked for.

**A vector is not payload.** ``with_vectors`` is forced off: the payload
projection has no power over vectors, so returning them on a governed read would
hand back the one thing the projection cannot mask.

THE SCORE MEANS DIFFERENT THINGS ON DIFFERENT COLLECTIONS
=========================================================
Cosine and Dot collections return a similarity — bigger is nearer. Euclid and
Manhattan return a distance — smaller is nearer. The label is therefore read off
the collection's configured metric rather than assumed, because a consumer
sorting the wrong way puts the least relevant rows on top with no way to notice.
"""

from __future__ import annotations

import logging
from typing import Any, Sequence

from datalic_db_core import (
    AccessDenied,
    AccessPolicy,
    ObjectRef,
    QueryResponse,
    SCORE_COLUMN,
    SEARCH_VECTOR,
    VECTOR_NATIVE,
    VectorSearchUnsupported,
    check_query_vector,
    clamp_top_k,
    resolve_subject,
    resolve_vector_scope,
    search_metadata,
)

from datalic_qdrant.access_policy import (
    _SUPPORTED_AGGREGATION,
    _SUPPORTED_MASKS,
    _UNMASKABLE_POINT_METADATA,
)

logger = logging.getLogger(__name__)

#: The metadata KEY under which the governed result says what kind of number the
#: score column holds. Named the same on every driver, so a consumer reads one
#: name rather than guessing per engine.
SCORE_KIND = "score_kind"

#: The name a single unnamed vector is surfaced under by ``describe_table``, and
#: therefore the name a caller passes as the embedding column for a collection
#: that has only one. Qdrant itself calls it the empty string.
DEFAULT_VECTOR_NAME = "vector"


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
            "[qdrant.search] could not attach search metadata to the response, "
            "so the caller cannot tell whether the score column holds a "
            "similarity or a distance",
            exc_info=True,
        )
    return response


class QdrantVectorSearchMixin:
    """Implements governed search by meaning for Qdrant."""

    # Native without qualification: a Qdrant collection is an index of
    # embeddings, so there is no per-connection fact to detect.
    VECTOR_SEARCH_MODE = VECTOR_NATIVE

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
        """Return the points of ``obj`` nearest to ``vector``, governed by ``policy``.

        ``vector_column`` names which embedding to search — a Qdrant collection
        may carry several named vectors, and they can have different metrics.
        The policy's row filters become ``must`` conditions inside the query and
        the visible fields become the payload inclusion list, so both are the
        engine's own work rather than a second pass over the results.

        The embedding is refused outright when the policy denies or masks it:
        ranking points by their distance in a vector the caller may not read
        still tells them what is in it, and a masked embedding produces
        distances that are noise presented as relevance.
        """
        query_vector = check_query_vector(vector)
        scope = resolve_vector_scope(
            policy,
            obj,
            available_columns,
            vector_column,
            supported_masks=_SUPPORTED_MASKS,
            supported_aggregation=_SUPPORTED_AGGREGATION,
            dialect="qdrant",
        )

        # Point ids are returned outside the payload, where the projection has
        # no power over them. Refuse rather than half-enforce.
        hidden_metadata = [
            c
            for c in _UNMASKABLE_POINT_METADATA
            if c in available_columns and c not in scope.visible_columns
        ]
        if hidden_metadata:
            raise AccessDenied(
                f"policy hides {sorted(hidden_metadata)} on {obj.name}, but "
                f"Qdrant returns these as point metadata outside the payload — "
                f"the driver cannot suppress them, so the search is refused "
                f"rather than half-enforced (fail closed)"
            )

        bound_subject = resolve_subject(scope.row_filters, subject)
        # A condition this engine cannot express raises out of
        # _filter_conditions. Dropping it would run the search unfiltered,
        # which is the one outcome worse than refusing.
        conditions = self._filter_conditions(scope.row_filters, bound_subject)

        using, score_kind, vector_names = await self._resolve_named_vector(
            obj.name, scope.vector_column
        )

        includes = [
            c
            for c in scope.visible_columns
            if c not in vector_names and c not in _UNMASKABLE_POINT_METADATA
        ]
        if columns:
            wanted = {c.lower() for c in columns}
            includes = [c for c in includes if c.lower() in wanted]

        op: dict[str, Any] = {
            "op": "search",
            "collection": obj.name,
            "vector": query_vector,
            "limit": clamp_top_k(top_k),
            # An inclusion list, so a hidden field is never serialised by the
            # server at all.
            "with_payload": includes,
            # A vector is not payload; the projection cannot mask one, so a
            # governed read never asks for them.
            "with_vectors": False,
        }
        if using is not None:
            op["using"] = using
        if conditions:
            op["filter"] = {"must": conditions}

        try:
            response = await self.execute(op, max_rows=op["limit"])
        except Exception as exc:  # noqa: BLE001 - re-raised with what to fix
            raise VectorSearchUnsupported(
                f"searching {obj.name!r} by meaning failed. The commonest cause "
                f"is a width mismatch: the query vector has "
                f"{len(query_vector)} dimensions, and "
                f"{scope.vector_column!r} must hold vectors of exactly that "
                f"width from the same embedding model. Underlying error: {exc}"
            ) from exc

        response.rows = [_rename_score(row) for row in response.rows]
        response.columns = _ordered_keys(response.rows)
        response.row_count = len(response.rows)

        metadata = search_metadata(
            mode=SEARCH_VECTOR,
            ranked=True,
            matched_columns=[scope.vector_column],
            obj=obj,
        )
        # Read off the collection's metric, never assumed: cosine and dot are
        # similarities where bigger is nearer, euclid and manhattan are
        # distances where smaller is.
        metadata[SCORE_KIND] = score_kind
        return attach_search_metadata(response, metadata)

    # ------------------------------------------------------------------
    # Native resolution helpers (Qdrant dialect — named vectors, metrics)
    # ------------------------------------------------------------------

    async def _resolve_named_vector(
        self, collection: str, vector_column: str
    ) -> tuple[str | None, str, frozenset[str]]:
        """Map the embedding column onto Qdrant's ``using`` name and its metric.

        Returns the ``using`` value (``None`` for a collection's single unnamed
        vector), what its metric makes the score mean, and the names that
        address a vector rather than a payload field — the last so vector names
        stay out of the payload inclusion list, where they would return nothing
        and read as if the field were empty.

        A collection with one unnamed vector surfaces it as ``vector``; a
        multi-vector collection surfaces each under its own name, and those
        names are what ``using`` takes. Refusing an unknown name here — rather
        than letting the request go out without ``using`` — keeps the failure
        readable: a search that silently used the wrong vector would return
        confident, wrong rankings.
        """
        from datalic_qdrant.connector import (
            _score_kind_for_metric,
            _vector_params_items,
        )

        info = await self._client.get_collection(collection)
        items = dict(_vector_params_items(info.config.params.vectors))
        names = frozenset(name or DEFAULT_VECTOR_NAME for name in items)

        if vector_column in items:
            return (
                vector_column,
                _score_kind_for_metric(items[vector_column].distance),
                names,
            )
        if "" in items and vector_column == DEFAULT_VECTOR_NAME:
            return None, _score_kind_for_metric(items[""].distance), names
        raise VectorSearchUnsupported(
            f"collection {collection!r} has no embedding named "
            f"{vector_column!r} (available: {sorted(names)}). Searching a "
            f"different vector than the caller named would return confident, "
            f"wrong rankings."
        )


def _rename_score(row: dict[str, Any]) -> dict[str, Any]:
    """Give the score the one column name every driver's result uses.

    The per-row ``score_kind`` the raw path stamps is dropped here: the governed
    result states it once in its metadata, and repeating it on every row invites
    two answers to the same question.
    """
    out: dict[str, Any] = {}
    for key, value in row.items():
        if key == "score":
            out[SCORE_COLUMN] = value
        elif key == "score_kind":
            continue
        else:
            out[key] = value
    return out


def _ordered_keys(rows: Sequence[dict[str, Any]]) -> list[str]:
    """Stable union of row keys, in first-seen order (payloads are ragged)."""
    columns: list[str] = []
    seen: set[str] = set()
    for row in rows:
        for key in row:
            if key not in seen:
                seen.add(key)
                columns.append(key)
    return columns


__all__ = [
    "DEFAULT_VECTOR_NAME",
    "SCORE_KIND",
    "QdrantVectorSearchMixin",
    "attach_search_metadata",
]
