"""Chroma connector — wraps the ``chromadb`` client with the datalic-db-core
unified interface.

Chroma is a vector store: a database holds COLLECTIONS, each collection holds
records of ``(id, embedding, metadata, document)``. The connector maps the
``DatabaseConnector`` protocol onto that model:

* ``list_tables``      → ``list_collections()``
* ``describe_table``   → collection count + distance metric (``hnsw:space``)
                         + embedding dimension + metadata-field schema
                         sampled from ``peek()``
* ``execute``          → an op-dict dispatch (``query`` / ``get`` / ``count``
                         / ``peek`` / writes), never a query string
* ``vector_search``    → thin wrapper over the ``query`` op
                         (``SupportsVectorSearch``)

Embedding rule: this driver NEVER calls an embedding model. It receives
``query_embeddings`` already resolved by the layer above; a query dict that
still carries an ``embed_text`` key is a harness bug and raises ``ValueError``.

Score semantics: Chroma's ``query`` returns a DISTANCE (lower = closer, per
the collection's ``hnsw:space`` metric). Every response produced by the
``query`` op / ``vector_search`` labels this by setting a ``score_kind``
attribute on the returned :class:`~datalic_db_core.QueryResponse` (the model
has no metadata dict field, so the label rides as a documented response
attribute — read it with ``getattr(resp, "score_kind", None)``). Consumers
must not compare scores across connections or metrics.

Raw embedding vectors are never placed in result rows unless the op's
``include`` parameter explicitly asks for ``"embeddings"`` — a handful of
1536-float arrays would flood the prompt.

The ``chromadb`` client API is synchronous in both HTTP and embedded modes;
every client call is pushed through ``asyncio.to_thread`` so the async
protocol methods never block the event loop.
"""

from __future__ import annotations

import asyncio
import json
import logging
import time
from typing import Any, Callable, Mapping

import chromadb

from datalic_db_core import (
    ColumnInfo,
    DatabaseStats,
    QueryResponse,
    SchemaResponse,
    TableStats,
)
from datalic_db_core.security import validate_identifier

from datalic_db_core.read_only import READ_ONLY_ERROR_MSG, ReadOnlyViolationError

from datalic_chroma.access_policy import ChromaAccessPolicyMixin, merge_where_and
from datalic_chroma.objects import ChromaObjectListMixin
from datalic_chroma.vector_search import ChromaVectorSearchMixin


logger = logging.getLogger(__name__)


#: What a Chroma similarity score IS: a distance (lower = closer), computed
#: with the collection's ``hnsw:space`` metric (l2 / cosine / ip). Stamped on
#: every ``query``-op response as the ``score_kind`` attribute.
SCORE_KIND = "distance"

#: The ops execute() dispatches on. The read set is what the agent uses;
#: the write set exists so a deliberately non-read-only connection can seed
#: or fix data, and is refused under read-only mode.
READ_OPS = ("query", "get", "count", "peek")
WRITE_OPS = ("add", "update", "upsert", "delete")
VALID_OPS = READ_OPS + WRITE_OPS

#: Row keys the normalizer owns. A metadata field with one of these names is
#: surfaced as ``metadata.<name>`` instead, so the record id / score /
#: document can never be shadowed by user metadata.
_RESERVED_ROW_KEYS = frozenset({"id", "score", "document", "embedding", "query_index"})

_COLLECTION_REQUIRED_MSG = (
    "Chroma queries must name a collection. Pass it as a top-level key in "
    'the op dict: {"collection": "articles", "op": "query", ...}.'
)

_EMBED_TEXT_MSG = (
    "unresolved 'embed_text' reached the Chroma driver. Drivers never call "
    "embedding models — the text must be resolved to a vector by the layer "
    "above (agent tool layer / SDK) before execute() is called. This is a "
    "harness bug, not a user error."
)


def _decompose_url_into_config(config: dict[str, Any]) -> None:
    """Translate a plain ``url`` config key into host/port/ssl vocabulary.

    Connection wizards send Chroma HTTP credentials as "url"; the
    chromadb.HttpClient factory speaks host/port/ssl. An explicit
    ``host`` key wins — the url is only a convenience spelling.
    Persistent mode (``path``) is unaffected.
    """
    url = config.get("url")
    if not url or config.get("host"):
        return
    from urllib.parse import urlparse

    parsed = urlparse(url)
    if not parsed.hostname:
        raise ValueError(
            f"could not parse a hostname out of Chroma url {url!r} "
            f"— expected e.g. http://localhost:8000"
        )
    config.setdefault("host", parsed.hostname)
    if parsed.port:
        config.setdefault("port", parsed.port)
    if parsed.scheme == "https":
        config.setdefault("ssl", True)


def _read_only_guard(query: Any) -> None:
    """Refuse ``query`` unless it is one read op."""
    doc = json.loads(query) if isinstance(query, str) else query
    if not isinstance(doc, dict) or doc.get("op") not in READ_OPS:
        raise ValueError(f"Read-only mode: only the {', '.join(READ_OPS)} ops read a Chroma collection")

class ChromaConnector(
    ChromaObjectListMixin, ChromaVectorSearchMixin, ChromaAccessPolicyMixin
):
    """Chroma vector-store connector (HTTP server or embedded/persistent)."""

    database_type = "chroma"
    #: This dialect's read guard, for db-core's ``enforce_read_only_native``.
    read_only_guard = staticmethod(_read_only_guard)

    def __init__(self, config: dict[str, Any]) -> None:
        self.config = config
        self._client: Any = None

    # --- Connection ---

    @property
    def read_only(self) -> bool:
        """Write ops are refused unless the connection opts out explicitly."""
        return bool(self.config.get("read_only", True))

    async def connect(self) -> None:
        if self._client is not None:
            return

        _decompose_url_into_config(self.config)

        mode = self.config.get("mode")
        if mode is None:
            # Infer: a filesystem path means the embedded store.
            mode = "persistent" if self.config.get("path") else "http"

        tenant = self.config.get("tenant") or "default_tenant"
        database = self.config.get("database") or "default_database"

        if mode == "persistent":
            path = self.config.get("path")
            if not path:
                raise ValueError(
                    "Chroma persistent mode needs a 'path' config key "
                    "(directory of the embedded store)"
                )
            client = await asyncio.to_thread(
                chromadb.PersistentClient,
                path=path, tenant=tenant, database=database,
            )
        elif mode == "http":
            headers = dict(self.config.get("headers") or {})
            api_key = self.config.get("api_key")
            if api_key and "Authorization" not in headers:
                headers["Authorization"] = f"Bearer {api_key}"
            client = await asyncio.to_thread(
                chromadb.HttpClient,
                host=self.config.get("host", "localhost"),
                port=int(self.config.get("port", 8000)),
                ssl=bool(self.config.get("ssl", False)),
                headers=headers or None,
                tenant=tenant, database=database,
            )
        else:
            raise ValueError(
                f"unknown Chroma mode: {mode!r} (expected 'http' or 'persistent')"
            )

        await asyncio.to_thread(client.heartbeat)
        self._client = client

    async def disconnect(self) -> None:
        # The chromadb client has no close(); drop the reference.
        self._client = None

    async def test_connection(self) -> bool:
        try:
            if self._client is None:
                await self.connect()
            await asyncio.to_thread(self._client.heartbeat)
            return True
        except Exception as e:
            logger.warning("[chroma.test_connection] heartbeat failed: %s", e, exc_info=True)
            return False

    async def _collection(self, name: str) -> Any:
        validate_identifier(name, "collection name")
        return await asyncio.to_thread(self._client.get_collection, name)

    # --- Schema ---

    async def list_tables(self, schema: str | None = None) -> list[dict[str, Any]]:
        """List collections with the contract ``{name, schema, fully_qualified}``.

        Chroma collections are top-level within the connection's database —
        there is no further logical scope — so ``schema`` is ``None`` and
        ``fully_qualified`` equals ``name``.

        Depending on the chromadb version, ``list_collections()`` returns
        collection objects or bare name strings; both are handled.
        """
        items = await asyncio.to_thread(self._client.list_collections)
        names = sorted(
            item if isinstance(item, str) else item.name for item in items
        )
        return [{"name": n, "schema": None, "fully_qualified": n} for n in names]

    async def describe_table(self, table: str, schema: str | None = None) -> SchemaResponse:
        """Describe a collection: count, distance metric, embedding dimension,
        and a metadata-field schema sampled from ``peek()``.

        Chroma has no declared metadata schema — fields are whatever the
        writers stored — so the field list is a SAMPLE (from up to 10 peeked
        records), not a guarantee. The embedding dimension is read from the
        first peeked record's vector; the distance metric from the
        collection's ``hnsw:space`` setting (Chroma's default is ``l2``).
        Both are carried on the ``embedding`` column's ``native_type`` /
        ``description`` since :class:`SchemaResponse` has no extras field.
        """
        col = await self._collection(table)
        count = await asyncio.to_thread(col.count)
        col_metadata = dict(col.metadata or {})
        space = col_metadata.get("hnsw:space", "l2")

        peeked = await asyncio.to_thread(col.peek, 10)

        dimension: int | None = None
        embeddings = _as_list(peeked.get("embeddings"))
        if embeddings and embeddings[0] is not None:
            dimension = len(embeddings[0])

        columns: list[ColumnInfo] = [
            ColumnInfo(
                name="id", data_type="string", native_type="id",
                nullable=False, primary_key=True,
            ),
            ColumnInfo(
                name="embedding",
                data_type="array",
                native_type=f"vector({dimension if dimension is not None else '?'})",
                description=(
                    f"embedding vector — dimension "
                    f"{dimension if dimension is not None else 'unknown (empty collection)'}, "
                    f"distance metric '{space}'. Excluded from result rows "
                    f"unless the op's include parameter asks for it."
                ),
            ),
        ]

        # Metadata-field schema, sampled from the peeked records.
        field_types: dict[str, str] = {}
        for md in _as_list(peeked.get("metadatas")) or []:
            for key, value in (md or {}).items():
                inferred = _infer_metadata_type(value)
                prior = field_types.get(key)
                if prior is None:
                    field_types[key] = inferred
                elif prior != inferred:
                    field_types[key] = "string"  # mixed types across records
        for key in sorted(field_types):
            columns.append(ColumnInfo(
                name=key, data_type=field_types[key],
                native_type=f"metadata.{key}",
            ))

        documents = _as_list(peeked.get("documents"))
        if documents and any(d is not None for d in documents):
            columns.append(ColumnInfo(
                name="document", data_type="string", native_type="document",
            ))

        return SchemaResponse(
            name=table, database_type="chroma", columns=columns,
            row_count=count, table_type="COLLECTION",
        )

    # --- Query ---

    async def execute_query(self, *args, **kwargs):
        """Legacy alias for :meth:`execute`, the db-core standard method name."""
        return await self.execute(*args, **kwargs)

    async def execute(
        self, query: str | dict | list, max_rows: int = 1000, timeout_seconds: int | None = None,
        order_by: str | None = None, order_dir: str = "asc", offset: int = 0,
    ) -> QueryResponse:
        """Run one Chroma op described by a dict.

        The dict names the target collection and the op:
        ``{"collection": "<name>", "op": "query" | "get" | "count" | "peek", ...}``.
        Write ops (``add`` / ``update`` / ``upsert`` / ``delete``) exist for
        deliberately writable connections and are refused under read-only
        mode. An unknown ``op`` raises ``ValueError`` listing the valid ops.
        """
        if isinstance(query, str):
            query = json.loads(query)
        if not isinstance(query, dict):
            raise ValueError(
                "Chroma requires an op dict: "
                '{"collection": "...", "op": "query" | "get" | "count" | "peek", ...}'
            )

        q = dict(query)  # shallow copy — never mutate the caller's dict

        if "embed_text" in q:
            raise ValueError(_EMBED_TEXT_MSG)

        collection = q.pop("collection", None)
        if not collection or (isinstance(collection, str) and not collection.strip()):
            raise ValueError(_COLLECTION_REQUIRED_MSG)
        validate_identifier(collection, "collection name")

        op = q.pop("op", None)
        if op is None:
            raise ValueError(
                f"Chroma op dict needs a top-level 'op' key — valid ops: "
                f"{', '.join(VALID_OPS)}"
            )
        if op not in VALID_OPS:
            raise ValueError(
                f"unknown op: {op!r} — valid ops: {', '.join(VALID_OPS)}"
            )

        if op in WRITE_OPS and self.read_only:
            raise ReadOnlyViolationError(READ_ONLY_ERROR_MSG)

        col = await self._collection(collection)

        start = time.perf_counter()
        if op == "query":
            rows, score_kind = await self._op_query(col, q, max_rows)
        elif op == "get":
            rows, score_kind = await self._op_get(col, q, max_rows, offset), None
        elif op == "count":
            n = await asyncio.to_thread(col.count)
            rows, score_kind = [{"count": n}], None
        elif op == "peek":
            rows, score_kind = await self._op_peek(col, q), None
        elif op in WRITE_OPS:
            rows, score_kind = await self._op_write(col, op, q), None
        else:  # pragma: no cover — op membership fully checked above
            raise ValueError(f"unknown op: {op!r} — valid ops: {', '.join(VALID_OPS)}")
        elapsed = int((time.perf_counter() - start) * 1000)

        resp = QueryResponse(
            columns=_columns_from_rows(rows),
            rows=rows,
            row_count=len(rows),
            execution_time_ms=elapsed,
            database_type="chroma",
            query=json.dumps({"collection": collection, "op": op, **q}, default=str),
            query_type="vector_query",
        )
        if score_kind is not None:
            # Chroma reports distances, not similarities. QueryResponse has
            # no metadata dict, so the label rides as a response attribute
            # (see module docstring); consumers read it with getattr.
            resp.score_kind = score_kind
        return resp

    # --- op implementations ---

    async def _op_query(
        self, col: Any, q: dict[str, Any], max_rows: int
    ) -> tuple[list[dict[str, Any]], str]:
        """Vector similarity search → ``collection.query(...)``."""
        embeddings = q.get("query_embeddings")
        if embeddings is None and q.get("vector") is not None:
            embeddings = [q["vector"]]
        if not embeddings:
            raise ValueError(
                "the 'query' op needs 'query_embeddings' (list of vectors) or "
                "'vector' (one vector) — an already-resolved embedding; this "
                "driver never embeds text"
            )
        # A single flat vector is accepted and wrapped.
        if _is_flat_vector(embeddings):
            embeddings = [embeddings]

        include = list(q.get("include") or ["metadatas", "documents", "distances"])
        want_embeddings = "embeddings" in include
        if "distances" not in include:
            include.append("distances")  # score column is part of the row contract

        n_results = min(int(q.get("n_results", 10)), max_rows)

        result = await asyncio.to_thread(
            col.query,
            query_embeddings=embeddings,
            n_results=n_results,
            where=q.get("where") or None,
            where_document=q.get("where_document") or None,
            include=include,
        )

        multi = len(embeddings) > 1
        rows: list[dict[str, Any]] = []
        ids_nested = _as_list(result.get("ids")) or []
        for qi, ids in enumerate(ids_nested):
            rows.extend(_normalize_hits(
                ids=ids,
                distances=_nested(result, "distances", qi),
                metadatas=_nested(result, "metadatas", qi),
                documents=_nested(result, "documents", qi),
                embeddings=_nested(result, "embeddings", qi) if want_embeddings else None,
                query_index=qi if multi else None,
            ))
        return rows, SCORE_KIND

    async def _op_get(
        self, col: Any, q: dict[str, Any], max_rows: int, offset: int
    ) -> list[dict[str, Any]]:
        """Metadata read (no vector) → ``collection.get(...)``."""
        include = list(q.get("include") or ["metadatas", "documents"])
        want_embeddings = "embeddings" in include

        limit = min(int(q.get("limit", max_rows)), max_rows)
        result = await asyncio.to_thread(
            col.get,
            ids=q.get("ids") or None,
            where=q.get("where") or None,
            where_document=q.get("where_document") or None,
            limit=limit,
            offset=int(q.get("offset", offset)) or None,
            include=include,
        )
        return _normalize_hits(
            ids=_as_list(result.get("ids")) or [],
            distances=None,
            metadatas=_as_list(result.get("metadatas")),
            documents=_as_list(result.get("documents")),
            embeddings=_as_list(result.get("embeddings")) if want_embeddings else None,
        )

    async def _op_peek(self, col: Any, q: dict[str, Any]) -> list[dict[str, Any]]:
        """First-N sample → ``collection.peek(limit)``.

        Chroma's peek always returns embeddings; they are stripped from the
        rows unless the caller's ``include`` explicitly asks for them.
        """
        limit = int(q.get("limit", 10))
        result = await asyncio.to_thread(col.peek, limit)
        want_embeddings = "embeddings" in (q.get("include") or [])
        return _normalize_hits(
            ids=_as_list(result.get("ids")) or [],
            distances=None,
            metadatas=_as_list(result.get("metadatas")),
            documents=_as_list(result.get("documents")),
            embeddings=_as_list(result.get("embeddings")) if want_embeddings else None,
        )

    async def _op_write(self, col: Any, op: str, q: dict[str, Any]) -> list[dict[str, Any]]:
        """add / update / upsert / delete — only reachable when read_only is off."""
        if op == "delete":
            ids = q.get("ids")
            where = q.get("where")
            if not ids and not where:
                raise ValueError(
                    "the 'delete' op needs 'ids' or 'where' — deleting an "
                    "entire collection unfiltered is refused"
                )
            await asyncio.to_thread(
                col.delete, ids=ids or None, where=where or None,
                where_document=q.get("where_document") or None,
            )
            return [{"op": "delete", "acknowledged": True}]

        ids = q.get("ids")
        if not ids:
            raise ValueError(f"the '{op}' op needs 'ids'")
        fn: Callable[..., Any] = getattr(col, op)
        await asyncio.to_thread(
            fn,
            ids=ids,
            embeddings=q.get("embeddings"),
            metadatas=q.get("metadatas"),
            documents=q.get("documents"),
        )
        return [{"op": op, "count": len(ids)}]

    # --- SupportsVectorSearch ---

    async def vector_search(
        self,
        collection: str,
        vector: list[float],
        top_k: int = 10,
        filter: dict | None = None,
    ) -> QueryResponse:
        """Typed convenience path — a thin wrapper over the ``query`` op.

        ``vector`` must already be an embedding (the caller resolves text
        above the driver). ``filter`` is a Chroma ``where`` document, applied
        as a metadata pre-filter.
        """
        if not isinstance(vector, list) or not vector:
            raise ValueError("vector_search needs a non-empty list[float] vector")
        return await self.execute({
            "collection": collection,
            "op": "query",
            "query_embeddings": [vector],
            "n_results": top_k,
            "where": filter,
        }, max_rows=max(top_k, 1))

    # --- Policy-scoped execution (SupportsScopedExecute seam) ---

    async def execute_scoped(
        self,
        query: str | dict | list,
        scopes: Mapping[str, dict[str, Any]],
        *,
        max_rows: int = 1000,
    ) -> QueryResponse:
        """Execute an op dict with every read of a scoped collection resolved
        through its access-policy scope — wrap, don't parse.

        ``scopes`` maps a collection's listed name (as returned by
        :meth:`list_tables`) to the scope composed by
        :meth:`apply_access_policy` (``{"where": <clause or None>,
        "fields": [names...]}``). For a scoped collection:

        - the policy's ``where`` clause is AND-merged into the caller's
          ``where`` (``{"$and": [caller, policy]}``) for ``query`` / ``get``;
        - ``peek`` is rewritten to a ``get`` carrying the policy filter,
          because Chroma's peek cannot filter;
        - ``count`` under a row-filtered scope is REFUSED — Chroma's count
          takes no filter, so running it would ignore the row filter (fail
          closed). With a mask-only scope (no row filter) count passes through;
        - result rows are masked to the scope's visible fields (Chroma cannot
          project metadata server-side, so the driver drops masked fields
          before rows leave it). ``id`` and ``score`` always survive — a
          policy masking ``id`` is already refused by ``apply_access_policy``;
        - requesting raw embeddings (``include: ["embeddings", ...]``) on a
          scoped collection is refused;
        - write ops on a scoped collection are refused.

        An op targeting an unscoped collection delegates to the plain
        :meth:`execute` path unchanged.
        """
        if isinstance(query, str):
            try:
                parsed = json.loads(query)
            except json.JSONDecodeError as e:
                raise ValueError(
                    "Chroma `query` must be an op dict (a real dict) or JSON "
                    "encoding one. The string you sent could not be parsed: "
                    + str(e)
                ) from e
            return await self.execute_scoped(parsed, scopes, max_rows=max_rows)
        if not isinstance(query, dict):
            raise ValueError(
                "Chroma requires an op dict: "
                '{"collection": "...", "op": "query" | "get" | "count" | "peek", ...}'
            )

        q = dict(query)  # shallow copy — never mutate the caller's dict
        collection = q.get("collection")
        if not collection or (isinstance(collection, str) and not collection.strip()):
            raise ValueError(_COLLECTION_REQUIRED_MSG)

        if collection not in scopes:
            return await self.execute(query, max_rows=max_rows)

        scope = scopes[collection]
        if not isinstance(scope, dict) or "where" not in scope or not isinstance(
            scope.get("fields"), list
        ):
            raise ValueError(
                f"malformed scope for collection {collection!r}: expected "
                '{"where": <clause or None>, "fields": [...]} as composed by '
                "apply_access_policy"
            )
        policy_where = scope["where"]
        fields = list(scope["fields"])

        op = q.get("op")
        if op is None:
            raise ValueError(
                f"Chroma op dict needs a top-level 'op' key — valid ops: "
                f"{', '.join(VALID_OPS)}"
            )
        if op not in VALID_OPS:
            raise ValueError(
                f"unknown op: {op!r} — valid ops: {', '.join(VALID_OPS)}"
            )
        if op in WRITE_OPS:
            raise ValueError(
                f"write op {op!r} is refused on access-policy-scoped "
                f"collection {collection!r} (fail closed)"
            )

        if op == "count":
            if policy_where is not None:
                raise ValueError(
                    f"'count' is refused on collection {collection!r}: the "
                    f"access policy carries a row filter and Chroma's count "
                    f"cannot apply one, so the result would count rows the "
                    f"policy hides (fail closed). Use a 'get' with the same "
                    f"filter and count the rows instead."
                )
            return await self.execute(query, max_rows=max_rows)

        if "embeddings" in (q.get("include") or []):
            raise ValueError(
                f"raw embeddings are refused on access-policy-scoped "
                f"collection {collection!r} (fail closed)"
            )

        if op == "peek":
            # Chroma's peek cannot filter; a filtered get is the same read.
            q = {
                "collection": collection,
                "op": "get",
                "limit": int(q.get("limit", 10)),
            }
            op = "get"

        merged = merge_where_and(q.get("where"), policy_where)
        if merged is not None:
            q["where"] = merged

        resp = await self.execute(q, max_rows=max_rows)

        # Column mask: Chroma cannot project metadata fields server-side, so
        # the mask is enforced here, before rows leave the driver. id/score/
        # query_index are row mechanics, not stored fields; 'document' is
        # maskable and only survives when the policy lists it.
        allowed = set(fields) | {"id", "score", "query_index"}
        masked_rows = [
            {k: v for k, v in row.items() if k in allowed} for row in resp.rows
        ]
        resp.rows = masked_rows
        resp.columns = _columns_from_rows(masked_rows)
        return resp

    # --- Metadata ---

    async def get_version(self) -> str:
        version: str | None = None
        getter = getattr(self._client, "get_version", None)
        if callable(getter):
            try:
                version = await asyncio.to_thread(getter)
            except Exception as e:
                logger.warning("[chroma.get_version] server version call failed: %s",
                               e, exc_info=True)
        if not version:
            version = f"{chromadb.__version__} (client library)"
        return f"Chroma {version}"

    async def get_database_stats(self) -> DatabaseStats:
        items = await asyncio.to_thread(self._client.list_collections)
        names = [item if isinstance(item, str) else item.name for item in items]
        total_records = 0
        for name in names:
            col = await asyncio.to_thread(self._client.get_collection, name)
            total_records += await asyncio.to_thread(col.count)
        return DatabaseStats(
            database_name=self.config.get("database", "default_database"),
            database_type="chroma",
            version=await self.get_version(),
            table_count=len(names),
            extra={"total_records": total_records},
        )

    async def get_table_stats(self, table: str, schema: str | None = None) -> TableStats:
        col = await self._collection(table)
        count = await asyncio.to_thread(col.count)
        metadata = dict(col.metadata or {})
        return TableStats(
            name=table, row_count=count,
            extra={"hnsw:space": metadata.get("hnsw:space", "l2")},
        )

    # --- Sample ---

    async def sample(self, table: str, limit: int = 5) -> QueryResponse:
        return await self.execute(
            {"collection": table, "op": "peek", "limit": limit},
            max_rows=limit,
        )


# ---------------------------------------------------------------------------
# Result normalization helpers
# ---------------------------------------------------------------------------


def _as_list(value: Any) -> list | None:
    """Chroma may return numpy arrays for embeddings; coerce to plain lists.

    ``None`` stays ``None`` (the field was not included in the result).
    """
    if value is None:
        return None
    if isinstance(value, list):
        return value
    tolist = getattr(value, "tolist", None)
    if callable(tolist):
        return tolist()
    return list(value)


def _nested(result: Mapping[str, Any], key: str, qi: int) -> list | None:
    """Pick the ``qi``-th per-query-vector list from a nested query result."""
    outer = _as_list(result.get(key))
    if outer is None or qi >= len(outer):
        return None
    return _as_list(outer[qi])


def _normalize_hits(
    ids: list,
    distances: list | None,
    metadatas: list | None,
    documents: list | None,
    embeddings: list | None,
    query_index: int | None = None,
) -> list[dict[str, Any]]:
    """One row per hit: ``id``, ``score`` (distance), flattened metadata
    fields, optional ``document`` / ``embedding``.

    A metadata field whose name collides with a reserved row key is surfaced
    as ``metadata.<name>`` so it cannot shadow the record id or score.
    """
    rows: list[dict[str, Any]] = []
    for i, id_ in enumerate(_as_list(ids) or []):
        row: dict[str, Any] = {"id": id_}
        if query_index is not None:
            row["query_index"] = query_index
        if distances is not None and i < len(distances):
            row["score"] = distances[i]
        md = metadatas[i] if metadatas is not None and i < len(metadatas) else None
        for key, value in (md or {}).items():
            row[f"metadata.{key}" if key in _RESERVED_ROW_KEYS else key] = value
        if documents is not None and i < len(documents) and documents[i] is not None:
            row["document"] = documents[i]
        if embeddings is not None and i < len(embeddings) and embeddings[i] is not None:
            row["embedding"] = _as_list(embeddings[i])
        rows.append(row)
    return rows


def _columns_from_rows(rows: list[dict[str, Any]]) -> list[str]:
    """Stable union of row keys, in first-seen order (rows can be ragged —
    Chroma metadata is per-record)."""
    columns: list[str] = []
    seen: set[str] = set()
    for row in rows:
        for key in row:
            if key not in seen:
                seen.add(key)
                columns.append(key)
    return columns


def _infer_metadata_type(value: Any) -> str:
    """Normalized type token for a sampled metadata value.

    bool is checked before int — ``isinstance(True, int)`` is True and would
    otherwise classify booleans as integers.
    """
    if isinstance(value, bool):
        return "boolean"
    if isinstance(value, int):
        return "integer"
    if isinstance(value, float):
        return "float"
    if isinstance(value, str):
        return "string"
    return "json"


def _is_flat_vector(value: Any) -> bool:
    """True when ``value`` is one vector (list of numbers), not a list of
    vectors. bool is excluded from the numeric check."""
    return (
        isinstance(value, list)
        and len(value) > 0
        and all(
            isinstance(x, (int, float)) and not isinstance(x, bool) for x in value
        )
    )
