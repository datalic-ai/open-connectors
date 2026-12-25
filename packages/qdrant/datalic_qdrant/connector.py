"""Qdrant connector — wraps qdrant-client (async) with the datalic-db-core interface.

Qdrant is a vector database: data lives in *collections* of *points*. Each
point has an id, one or more embedding vectors (optionally named), and a JSON
*payload* (the metadata). The connector maps that onto the universal
DatabaseConnector contract:

- ``list_tables``      -> collection names
- ``describe_table``   -> vector size(s) + distance metric per (named) vector,
                          payload schema, and a small point sample for payload
                          fields that have no index declared
- ``execute``          -> op-dispatch dict: ``search`` / ``scroll`` / ``count``
                          / ``retrieve`` (unknown op raises)
- ``vector_search``    -> typed convenience wrapper over the ``search`` op
                          (datalic_db_core.SupportsVectorSearch)

Embedding rule (vector-family ADR): the driver NEVER calls an embedding
model. A query that arrives with an unresolved ``embed_text`` key is a
harness bug and raises ``ValueError`` — text-to-vector resolution happens
above the driver.

Score semantics: Qdrant returns a *similarity* (higher = closer) for Cosine
and Dot collections, and a *distance* (lower = closer) for Euclid and
Manhattan collections. Every search row is labeled with ``score_kind``
(``"similarity"`` or ``"distance"``) resolved from the collection's metric so
consumers never compare scores across metrics.
"""

from __future__ import annotations

import json
import logging
import time
import uuid
from typing import Any

from qdrant_client import AsyncQdrantClient, models

from datalic_db_core.read_only import READ_ONLY_ERROR_MSG, ReadOnlyViolationError
from datalic_db_core import (
    ColumnInfo,
    DatabaseStats,
    QueryResponse,
    SchemaResponse,
    TableStats,
    normalize_type,
)
from datalic_db_core.security import validate_identifier

from datalic_qdrant.authoring import AUTHORING_GUIDANCE
from datalic_qdrant.access_policy import QdrantAccessPolicyMixin
from datalic_qdrant.vector_search import QdrantVectorSearchMixin

logger = logging.getLogger(__name__)


# Read ops execute() dispatches on. Anything else is either a recognized
# write/DDL op (refused in read-only mode) or unknown (raises).
_READ_OPS = ("search", "scroll", "count", "retrieve")

# Qdrant write / DDL operations. Recognized so the refusal names the real
# reason (read-only mode) instead of a generic "unknown op".
_WRITE_OPS = frozenset({
    "upsert", "update", "delete",
    "set_payload", "overwrite_payload", "delete_payload", "clear_payload",
    "update_vectors", "delete_vectors",
    "batch_update",
    "create_collection", "update_collection", "delete_collection",
    "recreate_collection",
    "create_payload_index", "delete_payload_index",
    "create_snapshot", "delete_snapshot", "recover_snapshot",
    "create_shard_key", "delete_shard_key",
})

# Distance metric -> what the returned score means. Defined once; the
# search path and describe_table both read it. An unknown metric raises
# (never a silent default) — mislabeling similarity as distance would make
# consumers rank results backwards.
_SCORE_KIND_BY_METRIC = {
    models.Distance.COSINE: "similarity",
    models.Distance.DOT: "similarity",
    models.Distance.EUCLID: "distance",
    models.Distance.MANHATTAN: "distance",
}

# Row keys the connector synthesizes for search results. A payload field
# with one of these names is prefixed "payload_" instead of colliding.
_SYNTHETIC_ROW_KEYS = frozenset({"id", "score", "score_kind"})

_QDRANT_OP_REQUIRED_MSG = (
    "Qdrant queries must specify an op. Pass it as a top-level key in the "
    'query dict: {"op": "search" | "scroll" | "count" | "retrieve", '
    '"collection": "<name>", ...}.'
)

_QDRANT_COLLECTION_REQUIRED_MSG = (
    "Qdrant queries must specify a collection. Pass it as a top-level key "
    'in the query dict: {"op": "scroll", "collection": "articles", ...}.'
)

_EMBED_TEXT_MSG = (
    "query contains an unresolved 'embed_text' key. The driver never calls "
    "an embedding model — text-to-vector resolution happens above the "
    "driver, before execute() is called. Receiving embed_text here is a "
    "harness bug, not a user error."
)


class QdrantConnector(QdrantVectorSearchMixin, QdrantAccessPolicyMixin):
    """Read-oriented Qdrant connector: similarity search, metadata paging,
    counts, and point retrieval, normalized to QueryResponse."""

    database_type = "qdrant"
    # Query-writing note db-core hands the query author for this dialect
    # (datalic_db_core.authoring_guidance); the text is this connector's.
    authoring_guidance = AUTHORING_GUIDANCE

    def __init__(self, config: dict[str, Any]) -> None:
        self.config = config
        self._client: AsyncQdrantClient | None = None
        self._allow_writes = bool(config.get("allow_writes", False))

    # --- Connection ---

    async def connect(self) -> None:
        if self._client is not None:
            return

        params: dict[str, Any] = {}
        url = self.config.get("url")
        if url:
            # Full URL, e.g. "http://localhost:6333" or a Qdrant Cloud URL
            # "https://<cluster-id>.<region>.cloud.qdrant.io:6333".
            params["url"] = url
        else:
            params["host"] = self.config.get("host", "localhost")
            params["port"] = self.config.get("port", 6333)
            if "https" in self.config:
                params["https"] = bool(self.config["https"])

        api_key = self.config.get("api_key")
        if api_key:
            params["api_key"] = api_key
        if self.config.get("prefer_grpc"):
            params["prefer_grpc"] = True
        params["grpc_port"] = self.config.get("grpc_port", 6334)
        if self.config.get("prefix"):
            params["prefix"] = self.config["prefix"]
        params["timeout"] = self.config.get("timeout", 120)

        self._client = AsyncQdrantClient(**params)
        # Cheap round-trip proves the endpoint + credentials work.
        await self._client.get_collections()

    async def disconnect(self) -> None:
        if self._client:
            await self._client.close()
            self._client = None

    async def test_connection(self) -> bool:
        try:
            if not self._client:
                await self.connect()
            await self._client.get_collections()
            return True
        except Exception:
            logger.warning("[qdrant.test_connection] failed", exc_info=True)
            return False

    # --- Schema ---

    async def list_tables(self, schema: str | None = None) -> list[dict[str, Any]]:
        """List collections with the contract ``{name, schema, fully_qualified}``.

        Qdrant has no logical schema — collections are top-level identifiers,
        so ``schema`` is ``None`` and ``fully_qualified`` equals ``name``.
        """
        resp = await self._client.get_collections()
        names = sorted(c.name for c in resp.collections)
        return [{"name": n, "schema": None, "fully_qualified": n} for n in names]

    async def count_rows(self, table: str, schema: str | None = None) -> int:
        """Points in a collection (``datalic_db_core.SupportsRowCount``).

        The collection info's ``points_count`` answers without a scan; a server
        that leaves it unset falls back to an exact ``count``.
        """
        validate_identifier(table, "collection name")
        info = await self._client.get_collection(table)
        points = getattr(info, "points_count", None)
        if points is None:
            points = (await self._client.count(collection_name=table, exact=True)).count
        return int(points)

    async def describe_table(self, table: str, schema: str | None = None) -> SchemaResponse:
        """Describe a collection: vectors (size + metric), payload fields.

        Columns come from three sources, in order:

        1. ``id`` — every point's identifier (the primary key).
        2. One column per configured vector. A single unnamed vector surfaces
           as ``vector``; named vectors surface under their own name (the
           value the ``search`` op's ``using`` key takes). ``native_type``
           carries ``vector(<size>, <metric>)``.
        3. Payload fields — declared ones from the collection's
           ``payload_schema`` (fields with a payload index), then undeclared
           ones discovered by sampling a few points (payloads are schemaless;
           unindexed fields exist only on the points themselves).
        """
        validate_identifier(table, "collection name")
        info = await self._client.get_collection(table)

        columns: list[ColumnInfo] = [
            ColumnInfo(
                name="id", data_type="string", native_type="point_id",
                nullable=False, primary_key=True,
            )
        ]

        for name, vp in _vector_params_items(info.config.params.vectors):
            metric = str(vp.distance)
            columns.append(ColumnInfo(
                name=name or "vector",
                data_type="array",
                native_type=f"vector({vp.size}, {metric})",
                description=(
                    f"embedding vector — {vp.size} dims, {metric} metric, "
                    f"score_kind={_score_kind_for_metric(vp.distance)}"
                ),
            ))

        declared: set[str] = set()
        for field_name, index_info in (info.payload_schema or {}).items():
            declared.add(field_name)
            native = str(index_info.data_type)
            columns.append(ColumnInfo(
                name=field_name, data_type=normalize_type(native), native_type=native,
            ))

        # Sample a few points for payload fields that have no declared index.
        try:
            points, _ = await self._client.scroll(
                collection_name=table, limit=5, with_payload=True, with_vectors=False,
            )
        except Exception as e:
            logger.warning(
                "[qdrant.describe_table] point sample failed for %r: %s",
                table, e, exc_info=True,
            )
            points = []
        sampled: dict[str, Any] = {}
        for p in points:
            for key, value in (p.payload or {}).items():
                if key not in declared and key not in sampled:
                    sampled[key] = value
        for key in sorted(sampled):
            native = _python_type_name(sampled[key])
            columns.append(ColumnInfo(
                name=key, data_type=normalize_type(native),
                native_type=f"{native} (sampled)",
            ))

        return SchemaResponse(
            name=table, database_type="qdrant", columns=columns,
            row_count=info.points_count, table_type="COLLECTION",
        )

    # --- Query ---

    def enforce_read_only(self, query: Any) -> None:
        """Refuse ``query`` unless it is one Qdrant read operation.

        Allowlist on ``op`` (one of the read ops execute() dispatches on),
        independent of ``allow_writes``: this is the guard a governed
        connection relies on to prove a query object is a read before it
        runs. Raises ``ReadOnlyViolationError`` for a write / DDL op and
        ``ValueError`` for an unknown op or a malformed object.
        """
        if isinstance(query, str):
            query = json.loads(query)
        if not isinstance(query, dict):
            raise ValueError("Qdrant requires a query dict with an \"op\" key")
        op = query.get("op")
        if op in _WRITE_OPS:
            raise ReadOnlyViolationError(READ_ONLY_ERROR_MSG)
        if op not in _READ_OPS:
            raise ValueError(
                f"unknown op: {op!r} (expected one of "
                f"{', '.join(repr(o) for o in _READ_OPS)})"
            )

    async def execute_query(self, *args, **kwargs):
        """Legacy alias for :meth:`execute`, the db-core standard method name."""
        return await self.execute(*args, **kwargs)

    async def execute(
        self, query: str | dict | list, max_rows: int = 1000,
        timeout_seconds: int | None = None,
        order_by: str | None = None, order_dir: str = "asc", offset: int = 0,
        cursor: str | None = None,
    ) -> QueryResponse:
        """Execute a Qdrant operation described by a dict (or JSON string).

        The dict carries ``op`` (``search`` / ``scroll`` / ``count`` /
        ``retrieve``), ``collection`` (``collection_name`` also accepted),
        and per-op keys — see the exec tool description for the shapes.

        ``cursor`` pages a ``scroll`` result. Qdrant scroll is not
        offset-addressable — it hands back the next point id to start from —
        so callers thread the opaque :attr:`QueryResponse.next_cursor` token
        back here as ``cursor`` to fetch the next page. Other ops ignore it.

        Write and DDL ops (upsert, delete, collection management, ...) are
        refused unless the connection sets ``allow_writes`` (off by default).
        Unknown ops raise.
        """
        if isinstance(query, str):
            query = json.loads(query)
        if not isinstance(query, dict):
            raise ValueError(
                "Qdrant requires a query dict (or JSON string encoding one) "
                'with an "op" key'
            )

        q = dict(query)  # shallow copy — never mutate the caller's dict

        if "embed_text" in q:
            raise ValueError(_EMBED_TEXT_MSG)

        op = q.pop("op", None)
        if not op:
            raise ValueError(_QDRANT_OP_REQUIRED_MSG)

        if op in _WRITE_OPS:
            if not self._allow_writes:
                raise ReadOnlyViolationError(READ_ONLY_ERROR_MSG)
            raise NotImplementedError(
                f"Qdrant write op {op!r}: writes are not implemented in this "
                f"connector version — it is read-only even with "
                f"allow_writes set"
            )
        if op not in _READ_OPS:
            raise ValueError(
                f"unknown op: {op!r} (expected one of "
                f"{', '.join(repr(o) for o in _READ_OPS)})"
            )

        collection = q.pop("collection", None) or q.pop("collection_name", None)
        q.pop("collection_name", None)  # consume the alias if both were sent
        if not collection or not str(collection).strip():
            raise ValueError(_QDRANT_COLLECTION_REQUIRED_MSG)
        collection = str(collection)

        start = time.perf_counter()
        if op == "search":
            resp = await self._op_search(collection, q, max_rows)
        elif op == "scroll":
            resp = await self._op_scroll(collection, q, max_rows, cursor)
        elif op == "count":
            resp = await self._op_count(collection, q)
        elif op == "retrieve":
            resp = await self._op_retrieve(collection, q)
        else:  # pragma: no cover — op membership already checked above
            raise ValueError(f"unknown op: {op!r}")

        resp.execution_time_ms = int((time.perf_counter() - start) * 1000)
        resp.database_type = "qdrant"
        resp.query = json.dumps({"op": op, "collection": collection, **q}, default=str)
        resp.query_type = "vector_query"
        return resp

    # --- Op implementations ---

    async def _op_search(
        self, collection: str, q: dict[str, Any], max_rows: int
    ) -> QueryResponse:
        """``query_points`` with a caller-supplied vector.

        Keys: ``vector`` (required), ``using`` (named vector), ``limit``,
        ``filter``, ``with_payload`` (bool or projection list),
        ``with_vectors``, ``score_threshold``, ``offset``.
        """
        vector = q.get("vector")
        _validate_vector(vector)

        using = q.get("using")
        limit = int(q.get("limit") or max_rows)
        query_filter = _compile_filter(q.get("filter"))
        with_payload = q.get("with_payload", True)
        with_vectors = bool(q.get("with_vectors", False))

        score_kind = await self._score_kind(collection, using)

        kwargs: dict[str, Any] = {
            "collection_name": collection,
            "query": vector,
            "limit": limit,
            "query_filter": query_filter,
            "with_payload": with_payload,
            "with_vectors": with_vectors,
        }
        if using is not None:
            kwargs["using"] = using
        if q.get("score_threshold") is not None:
            kwargs["score_threshold"] = float(q["score_threshold"])
        if q.get("offset") is not None:
            kwargs["offset"] = int(q["offset"])

        result = await self._client.query_points(**kwargs)

        rows = []
        for point in result.points:
            row: dict[str, Any] = {
                "id": _plain_id(point.id),
                "score": point.score,
                "score_kind": score_kind,
            }
            _merge_payload(row, point.payload)
            if with_vectors and point.vector is not None:
                row["vector"] = point.vector
            rows.append(row)

        return QueryResponse(
            columns=_ordered_columns(rows), rows=rows, row_count=len(rows),
        )

    async def _op_scroll(
        self, collection: str, q: dict[str, Any], max_rows: int,
        cursor: str | None,
    ) -> QueryResponse:
        """Metadata paging over points — no vector involved.

        Keys: ``filter``, ``limit``, ``with_payload``, ``with_vectors``,
        ``cursor`` (same token the ``cursor`` argument carries).
        The returned ``next_cursor`` encodes Qdrant's next-page offset (a
        point id); thread it back to fetch the next page. ``None`` means the
        collection is exhausted.
        """
        scroll_filter = _compile_filter(q.get("filter"))
        limit = int(q.get("limit") or max_rows)
        with_payload = q.get("with_payload", True)
        with_vectors = bool(q.get("with_vectors", False))

        token = cursor if cursor is not None else q.get("cursor")
        offset = _decode_cursor(token)

        points, next_offset = await self._client.scroll(
            collection_name=collection,
            scroll_filter=scroll_filter,
            limit=limit,
            offset=offset,
            with_payload=with_payload,
            with_vectors=with_vectors,
        )

        rows = []
        for point in points:
            row: dict[str, Any] = {"id": _plain_id(point.id)}
            _merge_payload(row, point.payload)
            if with_vectors and point.vector is not None:
                row["vector"] = point.vector
            rows.append(row)

        next_cursor = _encode_cursor(next_offset)
        return QueryResponse(
            columns=_ordered_columns(rows), rows=rows, row_count=len(rows),
            truncated=next_cursor is not None, next_cursor=next_cursor,
        )

    async def _op_count(self, collection: str, q: dict[str, Any]) -> QueryResponse:
        """Exact (default) or approximate point count, with optional filter."""
        count_filter = _compile_filter(q.get("filter"))
        exact = bool(q.get("exact", True))
        result = await self._client.count(
            collection_name=collection, count_filter=count_filter, exact=exact,
        )
        rows = [{"count": result.count}]
        return QueryResponse(columns=["count"], rows=rows, row_count=1)

    async def _op_retrieve(self, collection: str, q: dict[str, Any]) -> QueryResponse:
        """Fetch points by explicit ids.

        Keys: ``ids`` (required list), ``with_payload``, ``with_vectors``.
        """
        ids = q.get("ids")
        if not isinstance(ids, list) or not ids:
            raise ValueError(
                'retrieve requires "ids": a non-empty list of point ids, '
                'e.g. {"op": "retrieve", "collection": "articles", "ids": [1, 2]}'
            )
        with_payload = q.get("with_payload", True)
        with_vectors = bool(q.get("with_vectors", False))

        points = await self._client.retrieve(
            collection_name=collection, ids=ids,
            with_payload=with_payload, with_vectors=with_vectors,
        )
        rows = []
        for point in points:
            row: dict[str, Any] = {"id": _plain_id(point.id)}
            _merge_payload(row, point.payload)
            if with_vectors and point.vector is not None:
                row["vector"] = point.vector
            rows.append(row)
        return QueryResponse(
            columns=_ordered_columns(rows), rows=rows, row_count=len(rows),
        )

    # --- SupportsVectorSearch (typed convenience path) ---

    async def vector_search(
        self,
        collection: str,
        vector: list[float],
        top_k: int = 10,
        filter: dict | None = None,
    ) -> QueryResponse:
        """Nearest-neighbor search — thin wrapper over the ``search`` op."""
        query: dict[str, Any] = {
            "op": "search", "collection": collection,
            "vector": vector, "limit": top_k,
        }
        if filter is not None:
            query["filter"] = filter
        return await self.execute(query, max_rows=top_k)

    # --- Score labeling ---

    async def _score_kind(self, collection: str, using: str | None) -> str:
        """Resolve what a search score means for this collection (+ vector).

        Cosine/Dot collections return a similarity (higher = closer);
        Euclid/Manhattan return a distance (lower = closer). For a
        multi-vector collection the metric is per named vector, so ``using``
        selects which one; searching a multi-vector collection without
        ``using`` is ambiguous and raises before the server round-trip.
        """
        info = await self._client.get_collection(collection)
        vectors = info.config.params.vectors
        items = dict(_vector_params_items(vectors))

        if using is not None:
            if using not in items:
                raise ValueError(
                    f"collection {collection!r} has no named vector {using!r} "
                    f"(available: {sorted(items) or ['<default unnamed>']})"
                )
            return _score_kind_for_metric(items[using].distance)

        if list(items) == [""]:
            return _score_kind_for_metric(items[""].distance)
        if len(items) == 1:
            return _score_kind_for_metric(next(iter(items.values())).distance)
        raise ValueError(
            f"collection {collection!r} has multiple named vectors "
            f"({sorted(items)}) — pass \"using\": \"<vector name>\" to pick one"
        )

    # --- Metadata ---

    async def get_version(self) -> str:
        info = await self._client.info()
        return f"Qdrant {info.version}"

    async def get_database_stats(self) -> DatabaseStats:
        info = await self._client.info()
        resp = await self._client.get_collections()
        total_points = 0
        for c in resp.collections:
            try:
                ci = await self._client.get_collection(c.name)
                total_points += ci.points_count or 0
            except Exception as e:
                logger.warning(
                    "[qdrant.get_database_stats] get_collection(%r) failed: %s",
                    c.name, e, exc_info=True,
                )
        return DatabaseStats(
            database_name=self.config.get("url") or self.config.get("host", "localhost"),
            database_type="qdrant",
            version=f"Qdrant {info.version}",
            table_count=len(resp.collections),
            extra={"total_points": total_points},
        )

    async def get_table_stats(self, table: str, schema: str | None = None) -> TableStats:
        validate_identifier(table, "collection name")
        info = await self._client.get_collection(table)
        return TableStats(
            name=table, row_count=info.points_count,
            extra={
                "segments_count": info.segments_count,
                "indexed_vectors_count": info.indexed_vectors_count,
                "status": str(info.status),
            },
        )

    # --- Sample ---

    async def sample(self, table: str, limit: int = 5) -> QueryResponse:
        """First few points (id + payload) via the scroll op — no vector needed."""
        validate_identifier(table, "collection name")
        return await self.execute(
            {"op": "scroll", "collection": table, "limit": limit},
            max_rows=limit,
        )


# --- Module-level helpers (pure, unit-testable without a client) ---


def _vector_params_items(vectors: Any) -> list[tuple[str, models.VectorParams]]:
    """Normalize the collection's vector config to ``[(name, params), ...]``.

    A collection configured with one unnamed vector stores a bare
    ``VectorParams`` — surfaced under the name ``""``. Named-vector
    collections store a ``{name: VectorParams}`` mapping.
    """
    if isinstance(vectors, models.VectorParams):
        return [("", vectors)]
    if isinstance(vectors, dict):
        return sorted(vectors.items())
    raise ValueError(f"unrecognized Qdrant vectors config: {type(vectors).__name__}")


def _score_kind_for_metric(metric: Any) -> str:
    """Map a Qdrant distance metric to the score_kind label.

    Raises on an unknown metric — silently defaulting would mislabel scores
    and make consumers rank results backwards.
    """
    try:
        normalized = models.Distance(metric)
    except ValueError:
        normalized = None
    if normalized is None or normalized not in _SCORE_KIND_BY_METRIC:
        raise ValueError(
            f"unknown Qdrant distance metric: {metric!r} (known: "
            f"{sorted(m.value for m in _SCORE_KIND_BY_METRIC)})"
        )
    return _SCORE_KIND_BY_METRIC[normalized]


def _compile_filter(filter_dict: Any) -> models.Filter | None:
    """Validate a structured filter dict into a Qdrant ``Filter`` model.

    The dict uses Qdrant's native shape — ``must`` / ``should`` /
    ``must_not`` lists of conditions. Anything that does not validate raises
    with the underlying reason (never passed through unchecked).
    """
    if filter_dict is None:
        return None
    if isinstance(filter_dict, models.Filter):
        return filter_dict
    if not isinstance(filter_dict, dict):
        raise ValueError(
            f"filter must be a dict with must/should/must_not lists, got "
            f"{type(filter_dict).__name__}"
        )
    try:
        return models.Filter.model_validate(filter_dict)
    except Exception as e:
        raise ValueError(f"invalid Qdrant filter: {e}") from e


def _validate_vector(vector: Any) -> None:
    """Require a non-empty list of numbers (bools rejected — bool is an int
    subclass, so an explicit check comes first)."""
    if not isinstance(vector, list) or not vector:
        raise ValueError(
            'search requires "vector": a non-empty list of numbers. To search '
            "by text, resolve the embedding above the driver first."
        )
    for v in vector:
        if isinstance(v, bool) or not isinstance(v, (int, float)):
            raise ValueError(
                f"vector elements must be numbers, got {type(v).__name__}"
            )


def _plain_id(point_id: Any) -> Any:
    """Point ids are ints or UUIDs; normalize UUIDs to strings for rows."""
    if isinstance(point_id, uuid.UUID):
        return str(point_id)
    return point_id


def _merge_payload(row: dict[str, Any], payload: dict[str, Any] | None) -> None:
    """Flatten payload fields into the row.

    A payload field whose name collides with a synthesized row key
    (``id`` / ``score`` / ``score_kind``) is prefixed ``payload_`` so the
    synthesized value is never shadowed.
    """
    for key, value in (payload or {}).items():
        if key in _SYNTHETIC_ROW_KEYS or key in row:
            row[f"payload_{key}"] = value
        else:
            row[key] = value


def _ordered_columns(rows: list[dict[str, Any]]) -> list[str]:
    """Stable union of row keys, in first-seen order (payloads may vary)."""
    columns: list[str] = []
    seen: set[str] = set()
    for row in rows:
        for key in row:
            if key not in seen:
                seen.add(key)
                columns.append(key)
    return columns


def _encode_cursor(offset: Any) -> str | None:
    """Serialize Qdrant's next-page offset (a point id) as an opaque token."""
    if offset is None:
        return None
    if isinstance(offset, uuid.UUID):
        offset = str(offset)
    return json.dumps(offset)


def _decode_cursor(token: Any) -> Any:
    """Inverse of :func:`_encode_cursor`; ``None``/empty means first page.

    Tolerates a raw point id (int or plain string) so a caller that stored
    the id directly still pages correctly.
    """
    if token is None or token == "":
        return None
    if isinstance(token, bool):
        raise ValueError(f"invalid scroll cursor: {token!r}")
    if isinstance(token, int):
        return token
    if isinstance(token, str):
        try:
            return json.loads(token)
        except json.JSONDecodeError:
            return token  # a raw point id string (e.g. a UUID)
    raise ValueError(f"invalid scroll cursor: {token!r}")


def _python_type_name(value: Any) -> str:
    """Native-type label for a sampled payload value (bool before int —
    ``isinstance(True, int)`` is ``True``)."""
    if isinstance(value, bool):
        return "bool"
    if isinstance(value, int):
        return "integer"
    if isinstance(value, float):
        return "float"
    if isinstance(value, str):
        return "text"
    if isinstance(value, list):
        return "array"
    if isinstance(value, dict):
        return "json"
    return type(value).__name__
