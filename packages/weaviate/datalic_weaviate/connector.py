"""Weaviate connector — wraps weaviate-client v4 (async) with the datalic-db-core interface.

Weaviate is a vector database with a declared schema: data lives in
*collections* of *objects*. Each object has a uuid, one or more embedding
vectors, and typed *properties* declared in the collection config. The
connector maps that onto the universal DatabaseConnector contract:

- ``list_tables``      -> collection names; multi-tenant collections carry
                          their tenant list in the TableRef mapping form
- ``describe_table``   -> declared properties with types (Weaviate HAS a
                          schema — reported fully), vectorizer config, vector
                          dimensions + distance metric, object count
- ``execute``          -> op-dispatch dict: ``near_vector`` / ``bm25`` /
                          ``hybrid`` / ``fetch`` / ``aggregate``
                          (unknown op raises)
- ``vector_search``    -> typed convenience wrapper over the ``near_vector``
                          op (datalic_db_core.SupportsVectorSearch)

Embedding rule (vector-family ADR): the driver NEVER calls an embedding
model. A query that arrives with an unresolved ``embed_text`` key raises
``ValueError`` — text-to-vector resolution happens above the driver. Weaviate
collections often carry a server-side vectorizer (``near_text`` would work);
it is deliberately NOT used: ``describe_table`` reports the vectorizer so a
later phase can opt in, but every vector this driver sends comes from the
caller.

Score semantics, labeled per op via ``score_kind`` on every row:

- ``near_vector`` -> ``"distance"``  (raw vector distance; lower = closer)
- ``bm25``        -> ``"similarity"`` (BM25 relevance; higher = better)
- ``hybrid``      -> ``"hybrid"``    (fused BM25+vector score; higher =
  better; never comparable to either input scale)

Multi-tenancy: a query against a tenancy-enabled collection must name a
``tenant``. A missing tenant is a loud error listing the available tenants —
never a silent pick.
"""

from __future__ import annotations

import json
import logging
import time
from typing import Any

import weaviate
from weaviate.classes.aggregate import GroupByAggregate, Metrics
from weaviate.classes.init import Auth
from weaviate.classes.query import MetadataQuery, Sort

from datalic_db_core.read_only import READ_ONLY_ERROR_MSG, ReadOnlyViolationError
from datalic_db_core import (
    ColumnInfo,
    DatabaseStats,
    QueryResponse,
    SchemaResponse,
    TableStats,
)
from datalic_db_core.security import validate_identifier

from datalic_weaviate.access_policy import WeaviateAccessPolicyMixin
from datalic_weaviate.vector_search import WeaviateVectorSearchMixin
from datalic_weaviate.hybrid_search import WeaviateHybridSearchMixin
from datalic_weaviate.filters import compile_filter

logger = logging.getLogger(__name__)


# Read ops execute() dispatches on. Anything else is either a recognized
# write/DDL op (refused in read-only mode) or unknown (raises).
_READ_OPS = ("near_vector", "bm25", "hybrid", "fetch", "aggregate")

# Weaviate write / DDL operations. Recognized so the refusal names the real
# reason (read-only mode) instead of a generic "unknown op".
_WRITE_OPS = frozenset({
    "insert", "insert_many", "update", "replace",
    "delete", "delete_by_id", "delete_many", "delete_by_filter", "batch",
    "create_collection", "delete_collection", "update_collection",
    "add_property",
    "create_tenant", "create_tenants", "delete_tenant", "delete_tenants",
    "update_tenant", "update_tenants",
    "create_backup", "restore_backup", "update_shards",
})

# Row keys the connector synthesizes for search results. A property with
# one of these names is prefixed "property_" instead of colliding.
_SYNTHETIC_ROW_KEYS = frozenset({"id", "score", "score_kind"})

# Weaviate declared data type -> normalized datalic type token. Dialect
# vocabulary, defined once, in this repo.
_DATA_TYPE_MAP = {
    "text": "string",
    "text[]": "array",
    "int": "integer",
    "int[]": "array",
    "number": "float",
    "number[]": "array",
    "boolean": "boolean",
    "boolean[]": "array",
    "date": "datetime",
    "date[]": "array",
    "uuid": "string",
    "uuid[]": "array",
    "geoCoordinates": "json",
    "phoneNumber": "json",
    "blob": "binary",
    "object": "json",
    "object[]": "array",
}

# Aggregate metric name (our contract) -> attribute on the client's
# AggregateNumber/AggregateInteger result. Defined once; the request
# compiler and the result reader both use it.
_NUMERIC_METRIC_ATTR = {
    "count": "count",
    "mean": "mean",
    "sum": "sum_",
    "min": "minimum",
    "max": "maximum",
    "median": "median",
    "mode": "mode",
}
# Kwarg names for Metrics(...).number(...) / .integer(...).
_NUMERIC_METRIC_KWARG = {
    "count": "count",
    "mean": "mean",
    "sum": "sum_",
    "min": "minimum",
    "max": "maximum",
    "median": "median",
    "mode": "mode",
}

_OP_REQUIRED_MSG = (
    "Weaviate queries must specify an op. Pass it as a top-level key in the "
    'query dict: {"op": "near_vector" | "bm25" | "hybrid" | "fetch" | '
    '"aggregate", "collection": "<name>", ...}.'
)

_COLLECTION_REQUIRED_MSG = (
    "Weaviate queries must specify a collection. Pass it as a top-level key "
    'in the query dict: {"op": "fetch", "collection": "Articles", ...}.'
)

_EMBED_TEXT_MSG = (
    "query contains an unresolved 'embed_text' key. The driver never calls "
    "an embedding model — text-to-vector resolution happens above the "
    "driver, before execute() is called. Receiving embed_text here is a "
    "harness bug, not a user error."
)

_HYBRID_NEEDS_VECTOR_MSG = (
    'hybrid with alpha > 0 needs a caller-supplied "vector" — the driver '
    "never embeds text and server-side vectorizers are deliberately not "
    'used. Pass "vector": [...], set "alpha": 0 for pure keyword scoring, '
    "or use the bm25 op."
)


def _decompose_url_into_config(config: dict[str, Any]) -> None:
    """Translate a plain ``url`` config key into host/port vocabulary.

    Connection wizards send Weaviate credentials as "url + api key";
    the client factories below speak host/port/secure. Explicit
    ``host`` / ``http_host`` / ``cluster_url`` keys win — the url is
    only a convenience spelling. An https url routes through the
    split-endpoint branch (the one that honours http_secure /
    grpc_secure); an http url uses the plain local branch.
    """
    url = config.get("url")
    if not url or config.get("cluster_url") or config.get("host") \
            or config.get("http_host"):
        return
    from urllib.parse import urlparse

    parsed = urlparse(url)
    if not parsed.hostname:
        raise ValueError(
            f"could not parse a hostname out of Weaviate url {url!r} "
            f"— expected e.g. http://localhost:8080"
        )
    if parsed.scheme == "https":
        config.setdefault("http_host", parsed.hostname)
        config.setdefault("http_secure", True)
        config.setdefault("grpc_secure", True)
    else:
        config.setdefault("host", parsed.hostname)
    if parsed.port:
        config.setdefault("port", parsed.port)


def _read_only_guard(query: Any) -> None:
    """Refuse ``query`` unless it is one read op."""
    doc = json.loads(query) if isinstance(query, str) else query
    if not isinstance(doc, dict) or doc.get("op") not in _READ_OPS:
        raise ValueError(f"Read-only mode: only the {', '.join(_READ_OPS)} ops read a Weaviate collection")

class WeaviateConnector(
    WeaviateVectorSearchMixin,
    WeaviateHybridSearchMixin,
    WeaviateAccessPolicyMixin,
):
    """Read-oriented Weaviate connector: vector, keyword (BM25), and hybrid
    search, metadata paging, and real aggregations, normalized to
    QueryResponse."""

    database_type = "weaviate"
    #: This dialect's read guard, for db-core's ``enforce_read_only_native``.
    read_only_guard = staticmethod(_read_only_guard)

    def __init__(self, config: dict[str, Any]) -> None:
        self.config = config
        self._client: weaviate.WeaviateAsyncClient | None = None
        self._allow_writes = bool(config.get("allow_writes", False))
        # Multi-tenancy flags, cached per collection name for the lifetime
        # of the connector (one config round-trip per collection).
        self._mt_cache: dict[str, bool] = {}

    # --- Connection ---

    async def connect(self) -> None:
        if self._client is not None:
            return

        _decompose_url_into_config(self.config)

        auth = None
        api_key = self.config.get("api_key")
        if api_key:
            auth = Auth.api_key(api_key)
        headers = self.config.get("headers")

        cluster_url = self.config.get("cluster_url")
        if cluster_url:
            # Weaviate Cloud (WCD).
            client = weaviate.use_async_with_weaviate_cloud(
                cluster_url=cluster_url,
                auth_credentials=auth,
                headers=headers,
                skip_init_checks=bool(self.config.get("skip_init_checks", False)),
            )
        elif self.config.get("http_host") or self.config.get("grpc_host"):
            # Split HTTP/gRPC endpoints (proxies, k8s services).
            http_host = self.config.get("http_host") or self.config.get("host", "localhost")
            client = weaviate.use_async_with_custom(
                http_host=http_host,
                http_port=int(self.config.get("http_port", self.config.get("port", 8080))),
                http_secure=bool(self.config.get("http_secure", False)),
                grpc_host=self.config.get("grpc_host") or http_host,
                grpc_port=int(self.config.get("grpc_port", 50051)),
                grpc_secure=bool(self.config.get("grpc_secure", False)),
                auth_credentials=auth,
                headers=headers,
                skip_init_checks=bool(self.config.get("skip_init_checks", False)),
            )
        else:
            # Local / docker: REST + gRPC on one host.
            client = weaviate.use_async_with_local(
                host=self.config.get("host", "localhost"),
                port=int(self.config.get("port", 8080)),
                grpc_port=int(self.config.get("grpc_port", 50051)),
                auth_credentials=auth,
                headers=headers,
                skip_init_checks=bool(self.config.get("skip_init_checks", False)),
            )

        await client.connect()
        if not await client.is_ready():
            await client.close()
            raise ConnectionError("Weaviate endpoint reachable but not ready")
        self._client = client

    async def disconnect(self) -> None:
        if self._client:
            await self._client.close()
            self._client = None

    async def test_connection(self) -> bool:
        try:
            if not self._client:
                await self.connect()
            return bool(await self._client.is_ready())
        except Exception:
            logger.warning("[weaviate.test_connection] failed", exc_info=True)
            return False

    # --- Schema ---

    async def list_tables(self, schema: str | None = None) -> list[dict[str, Any]]:
        """List collections with the contract ``{name, schema, fully_qualified}``.

        Weaviate has no logical schema — collections are top-level
        identifiers, so ``schema`` is ``None`` and ``fully_qualified``
        equals ``name``. A collection with multi-tenancy enabled carries two
        extra mapping keys: ``multi_tenancy: True`` and ``tenants`` (the
        sorted tenant names) — queries against it must pick one.
        """
        configs = await self._client.collections.list_all(simple=False)
        result: list[dict[str, Any]] = []
        for name in sorted(configs):
            entry: dict[str, Any] = {
                "name": name, "schema": None, "fully_qualified": name,
            }
            mt = getattr(configs[name], "multi_tenancy_config", None)
            if mt is not None and mt.enabled:
                entry["multi_tenancy"] = True
                entry["tenants"] = await self._tenant_names(name)
            result.append(entry)
        return result

    async def describe_table(self, table: str, schema: str | None = None) -> SchemaResponse:
        """Describe a collection: declared typed properties, vectors, count.

        ``schema`` carries the TENANT name for multi-tenant collections
        (Weaviate has no schema concept, so the slot is reused; the tenant
        is only needed for the object count — the declared schema is shared
        across tenants).

        Columns come from three sources, in order:

        1. ``id`` — every object's uuid (the primary key).
        2. One column per configured vector (named vectors under their own
           name; a legacy single unnamed vector as ``vector``).
           ``native_type`` carries ``vector(<dims>, <metric>)``; the
           description reports the vectorizer. Dimensions are measured from
           a one-object sample (Weaviate does not declare them in config).
        3. Declared properties with their declared types — Weaviate has a
           real schema, so no sampling is needed. Nested ``object``
           properties surface one level of sub-properties as dotted names.

        The object count uses ``aggregate.over_all(total_count=True)``. For
        a multi-tenant collection with no tenant given, the count is
        ``None`` (counts are per tenant).
        """
        validate_identifier(table, "collection name")
        base = self._client.collections.get(table)
        config = await base.config.get()

        mt_enabled = bool(
            getattr(config, "multi_tenancy_config", None)
            and config.multi_tenancy_config.enabled
        )
        scoped = base.with_tenant(schema) if schema else base

        columns: list[ColumnInfo] = [
            ColumnInfo(
                name="id", data_type="string", native_type="uuid",
                nullable=False, primary_key=True,
                description="object uuid (Weaviate object id)",
            )
        ]

        # --- Vector columns ---
        dims_by_name: dict[str, int] = {}
        if not mt_enabled or schema:
            try:
                sample = await scoped.query.fetch_objects(limit=1, include_vector=True)
                if sample.objects:
                    for vec_name, vec in (sample.objects[0].vector or {}).items():
                        dims_by_name[vec_name] = len(vec)
            except Exception as e:
                logger.warning(
                    "[weaviate.describe_table] vector-dimension sample failed "
                    "for %r: %s", table, e, exc_info=True,
                )

        for vec_name, vectorizer, metric in _vector_entries(config):
            dims = dims_by_name.get(vec_name or "default")
            if dims is None and len(dims_by_name) == 1:
                dims = next(iter(dims_by_name.values()))
            metric_label = _enum_value(metric) or "unknown-metric"
            vectorizer_label = _enum_value(vectorizer) or "none"
            description = (
                f"embedding vector — vectorizer={vectorizer_label}; "
                f"near_vector score_kind=distance"
            )
            if vectorizer_label != "none":
                description += (
                    "; server-side vectorizer configured (reported only — "
                    "the driver never embeds; queries need caller vectors)"
                )
            columns.append(ColumnInfo(
                name=vec_name or "vector",
                data_type="array",
                native_type=f"vector({dims if dims is not None else '?'}, {metric_label})",
                description=description,
            ))

        # --- Declared properties (Weaviate HAS a schema) ---
        for prop in config.properties or []:
            native = _enum_value(prop.data_type) or str(prop.data_type)
            columns.append(ColumnInfo(
                name=prop.name,
                data_type=_DATA_TYPE_MAP.get(native, "unknown"),
                native_type=native,
                description=prop.description,
            ))
            if native in ("object", "object[]"):
                for nested in prop.nested_properties or []:
                    nested_native = _enum_value(nested.data_type) or str(nested.data_type)
                    columns.append(ColumnInfo(
                        name=f"{prop.name}.{nested.name}",
                        data_type=_DATA_TYPE_MAP.get(nested_native, "unknown"),
                        native_type=nested_native,
                    ))

        # --- Object count ---
        row_count: int | None = None
        if not mt_enabled or schema:
            try:
                agg = await scoped.aggregate.over_all(total_count=True)
                row_count = agg.total_count
            except Exception as e:
                logger.warning(
                    "[weaviate.describe_table] object count failed for %r: %s",
                    table, e, exc_info=True,
                )

        return SchemaResponse(
            name=table, database_type="weaviate", columns=columns,
            row_count=row_count, table_type="COLLECTION",
        )

    # --- Query ---

    def enforce_read_only(self, query: Any) -> None:
        """Refuse ``query`` unless it is one Weaviate read operation.

        Allowlist on ``op`` (one of the read ops execute() dispatches on),
        independent of ``allow_writes``: this is the guard a governed
        connection relies on to prove a query object is a read before it
        runs. Raises ``ReadOnlyViolationError`` for a write / DDL op and
        ``ValueError`` for an unknown op or a malformed object.
        """
        if isinstance(query, str):
            query = json.loads(query)
        if not isinstance(query, dict):
            raise ValueError("Weaviate requires a query dict with an \"op\" key")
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
    ) -> QueryResponse:
        """Execute a Weaviate operation described by a dict (or JSON string).

        The dict carries ``op`` (``near_vector`` / ``bm25`` / ``hybrid`` /
        ``fetch`` / ``aggregate``), ``collection``, optionally ``tenant``
        (REQUIRED when the collection has multi-tenancy enabled), and per-op
        keys — see the exec tool description for the shapes.

        ``order_by`` / ``order_dir`` / ``offset`` (the grid contract) apply
        to the ``fetch`` op — Weaviate pages by offset. Other ops take their
        own ``offset`` key.

        Write and DDL ops (insert, delete, collection/tenant management, ...)
        are refused unless the connection sets ``allow_writes`` (off by
        default). Unknown ops raise.
        """
        if isinstance(query, str):
            query = json.loads(query)
        if not isinstance(query, dict):
            raise ValueError(
                "Weaviate requires a query dict (or JSON string encoding "
                'one) with an "op" key'
            )

        q = dict(query)  # shallow copy — never mutate the caller's dict

        if "embed_text" in q:
            raise ValueError(_EMBED_TEXT_MSG)

        op = q.pop("op", None)
        if not op:
            raise ValueError(_OP_REQUIRED_MSG)

        if op in _WRITE_OPS:
            if not self._allow_writes:
                raise ReadOnlyViolationError(READ_ONLY_ERROR_MSG)
            raise NotImplementedError(
                f"Weaviate write op {op!r}: writes are not implemented in "
                f"this connector version — it is read-only even with "
                f"allow_writes set"
            )
        if op not in _READ_OPS:
            raise ValueError(
                f"unknown op: {op!r} (expected one of "
                f"{', '.join(repr(o) for o in _READ_OPS)})"
            )

        collection = q.pop("collection", None)
        if not collection or not str(collection).strip():
            raise ValueError(_COLLECTION_REQUIRED_MSG)
        collection = str(collection)

        tenant = q.pop("tenant", None)
        col = await self._scoped_collection(collection, tenant)

        direction = (order_dir or "asc").lower()
        if direction not in ("asc", "desc"):
            raise ValueError(
                f"unknown sort direction: {order_dir!r} (expected 'asc' or 'desc')"
            )

        start = time.perf_counter()
        if op == "near_vector":
            resp = await self._op_near_vector(col, q, max_rows)
        elif op == "bm25":
            resp = await self._op_bm25(col, q, max_rows)
        elif op == "hybrid":
            resp = await self._op_hybrid(col, q, max_rows)
        elif op == "fetch":
            resp = await self._op_fetch(col, q, max_rows, order_by, direction, offset)
        elif op == "aggregate":
            resp = await self._op_aggregate(col, q)
        else:  # pragma: no cover — op membership already checked above
            raise ValueError(f"unknown op: {op!r}")

        resp.execution_time_ms = int((time.perf_counter() - start) * 1000)
        resp.database_type = "weaviate"
        recorded = {"op": op, "collection": collection, **q}
        if tenant is not None:
            recorded["tenant"] = tenant
        resp.query = json.dumps(recorded, default=str)
        resp.query_type = "vector_query"
        return resp

    # --- Op implementations ---

    async def _op_near_vector(
        self, col: Any, q: dict[str, Any], max_rows: int
    ) -> QueryResponse:
        """Vector similarity search with a caller-supplied vector.

        Keys: ``vector`` (required), ``limit``, ``offset``, ``filters``,
        ``target_vector`` (named vectors), ``distance`` / ``certainty``
        (thresholds), ``return_properties``, ``include_vector``.
        Rows carry ``score`` = raw vector distance, ``score_kind`` =
        ``"distance"`` (lower = closer).
        """
        vector = q.get("vector")
        _validate_vector(vector, op="near_vector")
        include_vector = bool(q.get("include_vector", False))

        kwargs: dict[str, Any] = {
            "near_vector": vector,
            "limit": int(q.get("limit") or max_rows),
            "filters": compile_filter(q.get("filters")),
            "include_vector": include_vector,
            "return_metadata": MetadataQuery(distance=True, certainty=True),
        }
        if q.get("offset") is not None:
            kwargs["offset"] = int(q["offset"])
        if q.get("target_vector") is not None:
            kwargs["target_vector"] = q["target_vector"]
        if q.get("distance") is not None:
            kwargs["distance"] = float(q["distance"])
        if q.get("certainty") is not None:
            kwargs["certainty"] = float(q["certainty"])
        if q.get("return_properties") is not None:
            kwargs["return_properties"] = list(q["return_properties"])

        result = await col.query.near_vector(**kwargs)
        rows = [
            _row_from_object(
                obj, score=obj.metadata.distance, score_kind="distance",
                include_vector=include_vector,
            )
            for obj in result.objects
        ]
        return QueryResponse(
            columns=_ordered_columns(rows), rows=rows, row_count=len(rows),
        )

    async def _op_bm25(
        self, col: Any, q: dict[str, Any], max_rows: int
    ) -> QueryResponse:
        """Keyword (BM25) search over the collection's text properties.

        Keys: ``query`` (required text), ``query_properties`` (restrict /
        boost, e.g. ``["title^2", "body"]``), ``limit``, ``offset``,
        ``filters``, ``return_properties``, ``include_vector``.
        Rows carry ``score`` = BM25 relevance, ``score_kind`` =
        ``"similarity"`` (higher = better).
        """
        text = q.get("query")
        if not isinstance(text, str) or not text.strip():
            raise ValueError(
                'bm25 requires "query": a non-empty search string, e.g. '
                '{"op": "bm25", "collection": "Articles", "query": "vector db"}'
            )
        include_vector = bool(q.get("include_vector", False))

        kwargs: dict[str, Any] = {
            "query": text,
            "limit": int(q.get("limit") or max_rows),
            "filters": compile_filter(q.get("filters")),
            "include_vector": include_vector,
            "return_metadata": MetadataQuery(score=True),
        }
        if q.get("offset") is not None:
            kwargs["offset"] = int(q["offset"])
        if q.get("query_properties") is not None:
            kwargs["query_properties"] = list(q["query_properties"])
        if q.get("return_properties") is not None:
            kwargs["return_properties"] = list(q["return_properties"])

        result = await col.query.bm25(**kwargs)
        rows = [
            _row_from_object(
                obj, score=obj.metadata.score, score_kind="similarity",
                include_vector=include_vector,
            )
            for obj in result.objects
        ]
        return QueryResponse(
            columns=_ordered_columns(rows), rows=rows, row_count=len(rows),
        )

    async def _op_hybrid(
        self, col: Any, q: dict[str, Any], max_rows: int
    ) -> QueryResponse:
        """Hybrid search — BM25 and vector similarity fused in one query.

        Keys: ``query`` (required text, the BM25 side), ``vector`` (the
        vector side — required when ``alpha`` > 0, because the driver never
        embeds), ``alpha`` (0 = pure keyword, 1 = pure vector; default 0.5),
        ``limit``, ``offset``, ``filters``, ``target_vector``,
        ``query_properties``, ``return_properties``, ``include_vector``.
        Rows carry ``score`` = the fused score, ``score_kind`` =
        ``"hybrid"`` (higher = better; not comparable to either input scale).
        """
        text = q.get("query")
        if not isinstance(text, str) or not text.strip():
            raise ValueError(
                'hybrid requires "query": a non-empty search string (the '
                "keyword side of the fusion)"
            )
        alpha = q.get("alpha", 0.5)
        if isinstance(alpha, bool) or not isinstance(alpha, (int, float)):
            raise ValueError(f"alpha must be a number in [0, 1], got {alpha!r}")
        alpha = float(alpha)
        if not 0.0 <= alpha <= 1.0:
            raise ValueError(f"alpha must be in [0, 1], got {alpha}")

        vector = q.get("vector")
        if vector is not None:
            _validate_vector(vector, op="hybrid")
        elif alpha > 0:
            raise ValueError(_HYBRID_NEEDS_VECTOR_MSG)
        include_vector = bool(q.get("include_vector", False))

        kwargs: dict[str, Any] = {
            "query": text,
            "alpha": alpha,
            "vector": vector,
            "limit": int(q.get("limit") or max_rows),
            "filters": compile_filter(q.get("filters")),
            "include_vector": include_vector,
            "return_metadata": MetadataQuery(score=True, explain_score=True),
        }
        if q.get("offset") is not None:
            kwargs["offset"] = int(q["offset"])
        if q.get("target_vector") is not None:
            kwargs["target_vector"] = q["target_vector"]
        if q.get("query_properties") is not None:
            kwargs["query_properties"] = list(q["query_properties"])
        if q.get("return_properties") is not None:
            kwargs["return_properties"] = list(q["return_properties"])

        result = await col.query.hybrid(**kwargs)
        rows = [
            _row_from_object(
                obj, score=obj.metadata.score, score_kind="hybrid",
                include_vector=include_vector,
            )
            for obj in result.objects
        ]
        return QueryResponse(
            columns=_ordered_columns(rows), rows=rows, row_count=len(rows),
        )

    async def _op_fetch(
        self, col: Any, q: dict[str, Any], max_rows: int,
        order_by: str | None, direction: str, arg_offset: int,
    ) -> QueryResponse:
        """Metadata read — no search involved. Pages by offset.

        Keys: ``filters``, ``limit``, ``offset``, ``sort`` (``{"path":
        "<property>", "ascending": bool}``), ``return_properties``,
        ``include_vector``. The grid contract's ``order_by`` / ``order_dir``
        / ``offset`` arguments map onto the same knobs (an explicit query
        key wins over the argument).
        """
        include_vector = bool(q.get("include_vector", False))
        offset = q.get("offset")
        if offset is None and arg_offset:
            offset = arg_offset

        sort = None
        sort_spec = q.get("sort")
        if sort_spec is not None:
            if (
                not isinstance(sort_spec, dict)
                or not isinstance(sort_spec.get("path"), str)
            ):
                raise ValueError(
                    'sort must be {"path": "<property>", "ascending": true|false}, '
                    f"got {sort_spec!r}"
                )
            sort = Sort.by_property(
                sort_spec["path"], ascending=bool(sort_spec.get("ascending", True)),
            )
        elif order_by:
            sort = Sort.by_property(order_by, ascending=(direction == "asc"))

        kwargs: dict[str, Any] = {
            "limit": int(q.get("limit") or max_rows),
            "filters": compile_filter(q.get("filters")),
            "include_vector": include_vector,
        }
        if offset is not None:
            kwargs["offset"] = int(offset)
        if sort is not None:
            kwargs["sort"] = sort
        if q.get("return_properties") is not None:
            kwargs["return_properties"] = list(q["return_properties"])

        result = await col.query.fetch_objects(**kwargs)
        rows = [
            _row_from_object(obj, include_vector=include_vector)
            for obj in result.objects
        ]
        return QueryResponse(
            columns=_ordered_columns(rows), rows=rows, row_count=len(rows),
        )

    async def _op_aggregate(self, col: Any, q: dict[str, Any]) -> QueryResponse:
        """Server-side aggregation, normalized to flat rows.

        Keys: ``metrics`` — a list of ``{"property": "<name>", "type":
        "number" | "integer" | "text", "metrics": ["count", "mean", "sum",
        "min", "max", "median", "mode"]}`` (text supports ``count`` only;
        ``type`` defaults to ``number``); ``group_by`` — a property name or
        ``{"prop": "<name>", "limit": N}``; ``total_count`` (default true);
        ``filters``.

        Ungrouped: one row (``total_count`` + one ``<property>_<metric>``
        column per requested metric). Grouped: one row per group, keyed by
        the group property's value.
        """
        total_count = bool(q.get("total_count", True))
        specs = _parse_metric_specs(q.get("metrics"))
        if not total_count and not specs:
            raise ValueError(
                "aggregate needs total_count and/or metrics — an aggregation "
                "that returns nothing is refused"
            )

        kwargs: dict[str, Any] = {
            "total_count": total_count,
            "filters": compile_filter(q.get("filters")),
        }
        if specs:
            kwargs["return_metrics"] = [_compile_metric(s) for s in specs]

        group_prop: str | None = None
        group_by = q.get("group_by")
        if group_by is not None:
            if isinstance(group_by, str) and group_by:
                group_prop = group_by
                kwargs["group_by"] = GroupByAggregate(prop=group_by)
            elif isinstance(group_by, dict) and isinstance(group_by.get("prop"), str):
                group_prop = group_by["prop"]
                limit = group_by.get("limit")
                kwargs["group_by"] = GroupByAggregate(
                    prop=group_prop, limit=int(limit) if limit is not None else None,
                )
            else:
                raise ValueError(
                    'group_by must be a property name or {"prop": "<name>", '
                    f'"limit": N}}, got {group_by!r}'
                )

        result = await col.aggregate.over_all(**kwargs)

        rows: list[dict[str, Any]] = []
        if group_prop is not None:
            for group in result.groups:
                row: dict[str, Any] = {group.grouped_by.prop: group.grouped_by.value}
                if total_count:
                    row["total_count"] = group.total_count
                _merge_metric_values(row, group.properties, specs)
                rows.append(row)
        else:
            row = {}
            if total_count:
                row["total_count"] = result.total_count
            _merge_metric_values(row, result.properties, specs)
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
        """Nearest-neighbor search — thin wrapper over the ``near_vector`` op."""
        query: dict[str, Any] = {
            "op": "near_vector", "collection": collection,
            "vector": vector, "limit": top_k,
        }
        if filter is not None:
            query["filters"] = filter
        return await self.execute(query, max_rows=top_k)

    # --- Multi-tenancy ---

    async def _scoped_collection(self, name: str, tenant: Any) -> Any:
        """Resolve the collection handle, honoring multi-tenancy.

        A tenancy-enabled collection with no ``tenant`` in the query is a
        loud error listing the available tenants — Weaviate would reject the
        query anyway, and silently picking a tenant would return
        wrong-but-plausible results.
        """
        base = self._client.collections.get(name)
        if tenant is not None:
            if not isinstance(tenant, str) or not tenant.strip():
                raise ValueError(f"tenant must be a non-empty string, got {tenant!r}")
            return base.with_tenant(tenant)
        if await self._is_multi_tenant(name):
            tenants = await self._tenant_names(name)
            raise ValueError(
                f"collection {name!r} has multi-tenancy enabled — every query "
                f'must name a tenant. Pass "tenant": one of {tenants} as a '
                f"top-level key in the query dict."
            )
        return base

    async def _is_multi_tenant(self, name: str) -> bool:
        if name not in self._mt_cache:
            config = await self._client.collections.get(name).config.get()
            mt = getattr(config, "multi_tenancy_config", None)
            self._mt_cache[name] = bool(mt is not None and mt.enabled)
        return self._mt_cache[name]

    async def _tenant_names(self, name: str) -> list[str]:
        tenants = await self._client.collections.get(name).tenants.get()
        return sorted(tenants)

    # --- Metadata ---

    async def get_version(self) -> str:
        meta = await self._client.get_meta()
        return f"Weaviate {meta.get('version', 'unknown')}"

    async def get_database_stats(self) -> DatabaseStats:
        meta = await self._client.get_meta()
        configs = await self._client.collections.list_all(simple=False)
        total_objects = 0
        multi_tenant: list[str] = []
        for name in configs:
            mt = getattr(configs[name], "multi_tenancy_config", None)
            if mt is not None and mt.enabled:
                # Counts are per tenant; enumerating every tenant of every
                # collection is unbounded — report the names instead.
                multi_tenant.append(name)
                continue
            try:
                agg = await self._client.collections.get(name).aggregate.over_all(
                    total_count=True
                )
                total_objects += agg.total_count or 0
            except Exception as e:
                logger.warning(
                    "[weaviate.get_database_stats] count failed for %r: %s",
                    name, e, exc_info=True,
                )
        return DatabaseStats(
            database_name=self.config.get("cluster_url")
            or self.config.get("host", "localhost"),
            database_type="weaviate",
            version=f"Weaviate {meta.get('version', 'unknown')}",
            table_count=len(configs),
            extra={
                "total_objects": total_objects,
                "multi_tenant_collections": sorted(multi_tenant),
            },
        )

    async def get_table_stats(self, table: str, schema: str | None = None) -> TableStats:
        """Object count + tenancy info. ``schema`` carries the tenant name
        (required for a count on a multi-tenant collection)."""
        validate_identifier(table, "collection name")
        base = self._client.collections.get(table)
        config = await base.config.get()
        mt = getattr(config, "multi_tenancy_config", None)
        mt_enabled = bool(mt is not None and mt.enabled)

        row_count: int | None = None
        extra: dict[str, Any] = {"multi_tenancy": mt_enabled}
        if mt_enabled:
            tenants = await self._tenant_names(table)
            extra["tenant_count"] = len(tenants)
        if not mt_enabled or schema:
            scoped = base.with_tenant(schema) if schema else base
            agg = await scoped.aggregate.over_all(total_count=True)
            row_count = agg.total_count
        return TableStats(name=table, row_count=row_count, extra=extra)

    # --- Sample ---

    async def sample(self, table: str, limit: int = 5) -> QueryResponse:
        """First few objects (id + properties) via the fetch op — no vector
        needed. On a multi-tenant collection this raises the loud
        tenant-required error; sample a tenant through ``execute`` with
        ``tenant`` instead."""
        validate_identifier(table, "collection name")
        return await self.execute(
            {"op": "fetch", "collection": table, "limit": limit},
            max_rows=limit,
        )


# --- Module-level helpers (pure, unit-testable without a client) ---


def _enum_value(value: Any) -> str | None:
    """The ``.value`` of an enum-ish object, or the string itself, or None."""
    if value is None:
        return None
    return str(getattr(value, "value", value))


def _vector_entries(config: Any) -> list[tuple[str, Any, Any]]:
    """Normalize the collection's vector config to ``[(name, vectorizer,
    metric), ...]``.

    Newer servers report named vectors in ``config.vector_config`` (a
    ``{name: cfg}`` mapping, single-vector collections included under the
    name ``"default"``). Legacy configs carry a top-level ``vectorizer`` +
    ``vector_index_config`` instead — surfaced as one unnamed entry.
    """
    vc = getattr(config, "vector_config", None)
    if isinstance(vc, dict) and vc:
        entries = []
        for name in sorted(vc):
            cfg = vc[name]
            vectorizer = getattr(getattr(cfg, "vectorizer", None), "vectorizer", None)
            index_cfg = getattr(cfg, "vector_index_config", None)
            metric = getattr(index_cfg, "distance_metric", None)
            entries.append((name, vectorizer, metric))
        return entries
    index_cfg = getattr(config, "vector_index_config", None)
    if index_cfg is not None:
        return [(
            "", getattr(config, "vectorizer", None),
            getattr(index_cfg, "distance_metric", None),
        )]
    return []


def _validate_vector(vector: Any, *, op: str) -> None:
    """Require a non-empty list of numbers (bools rejected — bool is an int
    subclass, so an explicit check comes first)."""
    if not isinstance(vector, list) or not vector:
        raise ValueError(
            f'{op} requires "vector": a non-empty list of numbers. To search '
            f"by text, resolve the embedding above the driver first."
        )
    for v in vector:
        if isinstance(v, bool) or not isinstance(v, (int, float)):
            raise ValueError(
                f"vector elements must be numbers, got {type(v).__name__}"
            )


def _row_from_object(
    obj: Any, score: Any = None, score_kind: str | None = None,
    include_vector: bool = False,
) -> dict[str, Any]:
    """Normalize one Weaviate object to a flat row.

    ``id`` is the object uuid (as a string); search ops add ``score`` +
    ``score_kind``; declared properties follow. A property whose name
    collides with a synthesized key is prefixed ``property_`` so the
    synthesized value is never shadowed. Vectors are excluded unless
    explicitly requested.
    """
    row: dict[str, Any] = {"id": str(obj.uuid)}
    if score_kind is not None:
        row["score"] = score
        row["score_kind"] = score_kind
    for key, value in (obj.properties or {}).items():
        if key in _SYNTHETIC_ROW_KEYS or key in row:
            row[f"property_{key}"] = value
        else:
            row[key] = value
    if include_vector and obj.vector:
        row["vector"] = obj.vector
    return row


def _ordered_columns(rows: list[dict[str, Any]]) -> list[str]:
    """Stable union of row keys, in first-seen order."""
    columns: list[str] = []
    seen: set[str] = set()
    for row in rows:
        for key in row:
            if key not in seen:
                seen.add(key)
                columns.append(key)
    return columns


def _parse_metric_specs(raw: Any) -> list[dict[str, Any]]:
    """Validate the aggregate op's ``metrics`` list.

    Each entry: ``{"property": str, "type": "number" | "integer" | "text",
    "metrics": [name, ...]}``. Unknown types and metric names raise —
    never silently dropped.
    """
    if raw is None:
        return []
    if not isinstance(raw, list):
        raise ValueError(f"metrics must be a list of specs, got {type(raw).__name__}")
    specs: list[dict[str, Any]] = []
    for entry in raw:
        if not isinstance(entry, dict) or not isinstance(entry.get("property"), str):
            raise ValueError(
                'each metrics entry must be {"property": "<name>", "type": '
                f'"number" | "integer" | "text", "metrics": [...]}}, got {entry!r}'
            )
        kind = entry.get("type", "number")
        names = entry.get("metrics")
        if not isinstance(names, list) or not names:
            raise ValueError(
                f"metrics entry for {entry['property']!r} needs a non-empty "
                f'"metrics" list, got {names!r}'
            )
        if kind in ("number", "integer"):
            unknown = [n for n in names if n not in _NUMERIC_METRIC_ATTR]
            if unknown:
                raise ValueError(
                    f"unknown numeric metric(s) {unknown} for "
                    f"{entry['property']!r} (known: "
                    f"{sorted(_NUMERIC_METRIC_ATTR)})"
                )
        elif kind == "text":
            unknown = [n for n in names if n != "count"]
            if unknown:
                raise ValueError(
                    f"text properties support the 'count' metric only, got "
                    f"{unknown} for {entry['property']!r}"
                )
        else:
            raise ValueError(
                f"unknown metrics type: {kind!r} (expected 'number', "
                f"'integer', or 'text')"
            )
        specs.append({"property": entry["property"], "type": kind, "metrics": names})
    return specs


def _compile_metric(spec: dict[str, Any]) -> Any:
    """One validated spec -> the client's ``Metrics`` request object."""
    metrics = Metrics(spec["property"])
    if spec["type"] == "text":
        return metrics.text(count=True)
    flags = {_NUMERIC_METRIC_KWARG[name]: True for name in spec["metrics"]}
    if spec["type"] == "integer":
        return metrics.integer(**flags)
    return metrics.number(**flags)


def _merge_metric_values(
    row: dict[str, Any], properties: dict[str, Any], specs: list[dict[str, Any]]
) -> None:
    """Read each requested metric off the aggregate result into the row as
    ``<property>_<metric>`` columns."""
    for spec in specs:
        prop = spec["property"]
        agg = properties.get(prop)
        for name in spec["metrics"]:
            attr = "count" if spec["type"] == "text" else _NUMERIC_METRIC_ATTR[name]
            row[f"{prop}_{name}"] = getattr(agg, attr, None) if agg is not None else None
