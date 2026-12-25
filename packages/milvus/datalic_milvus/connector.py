"""Milvus connector — wraps ``pymilvus.MilvusClient`` with the datalic-db-core
unified interface.

Milvus is the heavyweight OSS vector database (and the engine behind Zilliz
Cloud). A database holds COLLECTIONS with a DECLARED schema: typed scalar
fields, one or more vector fields (each with a dimension and, via its index,
a distance metric), and optional PARTITIONS. The connector maps the
``DatabaseConnector`` protocol onto that model:

* ``list_tables``      → ``list_collections()``; each item is the TableRef
                         mapping form carrying the collection's partitions
* ``describe_table``   → ``describe_collection()`` (declared fields with
                         types), ``describe_index()`` (vector dim + metric),
                         ``get_collection_stats()`` (row count), and
                         ``get_load_state()`` — reported because an unloaded
                         collection cannot be queried
* ``execute``          → an op-dict dispatch (``search`` / ``query`` /
                         ``get`` / ``count`` + writes), never a query string
* ``vector_search``    → thin wrapper over the ``search`` op
                         (``SupportsVectorSearch``)

Load-state rule: Milvus only serves reads from a collection that is LOADED
into memory. This connector reports ``load_state`` and turns a read on an
unloaded collection into a clear "collection not loaded" error. It does NOT
auto-load: loading pins the collection into cluster memory, a cost the
customer may not expect from a read.

Embedding rule: this driver NEVER calls an embedding model. It receives
query vectors already resolved by the layer above; a query dict that still
carries an ``embed_text`` key is a harness bug and raises ``ValueError``.

Score semantics: Milvus returns a per-hit ``distance`` whose meaning depends
on the metric of the vector index — L2 (and the binary metrics) are true
distances (lower = closer); IP and COSINE are similarities (higher =
closer). Every ``search`` response labels this by setting a ``score_kind``
attribute (``"distance"`` or ``"similarity"``) on the returned
:class:`~datalic_db_core.QueryResponse` (the model has no metadata dict
field, so the label rides as a documented response attribute — read it with
``getattr(resp, "score_kind", None)``). Consumers must not compare scores
across connections or metrics.

Raw vector fields are never placed in result rows unless ``output_fields``
explicitly names them — the default ``output_fields`` is every scalar
(non-vector) field of the declared schema.

Filters: the ``filter`` key of ``search`` / ``query`` / ``count`` accepts
either a native Milvus boolean expression STRING (passed through verbatim —
the agent's native-dialect path) or a structured filter DICT, compiled to an
expression by :mod:`datalic_milvus.expr` with full value escaping so a
filter value can never change the expression's shape.

``pymilvus.MilvusClient`` is synchronous; every client call is pushed
through ``asyncio.to_thread`` so the async protocol methods never block the
event loop. The same client covers self-hosted Milvus (``uri`` =
``http://host:port``) and Zilliz Cloud (``uri`` = the cluster endpoint,
``token`` = the API key).
"""

from __future__ import annotations

import asyncio
import json
import logging
import time
from typing import Any, Mapping

from pymilvus import MilvusClient

from datalic_db_core import (
    ColumnInfo,
    DatabaseStats,
    QueryResponse,
    SchemaResponse,
)
from datalic_db_core.security import validate_identifier

from datalic_db_core.read_only import READ_ONLY_ERROR_MSG, ReadOnlyViolationError

from datalic_milvus.access_policy import MilvusAccessPolicyMixin
from datalic_milvus.expr import compile_filter, merge_expr_and
from datalic_milvus.objects import MilvusObjectListMixin
from datalic_milvus.vector_search import MilvusVectorSearchMixin


logger = logging.getLogger(__name__)


#: score_kind per index metric. L2 and the binary metrics are distances
#: (lower = closer); IP and COSINE are similarities (higher = closer).
#: BM25 is Milvus's full-text relevance score — also higher = better.
METRIC_SCORE_KIND = {
    "L2": "distance",
    "HAMMING": "distance",
    "JACCARD": "distance",
    "TANIMOTO": "distance",
    "IP": "similarity",
    "COSINE": "similarity",
    "BM25": "similarity",
}

#: The ops execute() dispatches on. The read set is what the agent uses; the
#: write set exists so a deliberately non-read-only connection can seed or
#: fix data, and is refused under read-only mode. DDL (create/drop
#: collection, index management, load/release) is not offered at all —
#: those ops are unknown to the dispatch and raise.
READ_OPS = ("search", "query", "get", "count")
WRITE_OPS = ("insert", "upsert", "delete")
VALID_OPS = READ_OPS + WRITE_OPS

_COLLECTION_REQUIRED_MSG = (
    "Milvus queries must name a collection. Pass it as a top-level key in "
    'the op dict: {"collection": "articles", "op": "search", ...}.'
)

_EMBED_TEXT_MSG = (
    "unresolved 'embed_text' reached the Milvus driver. Drivers never call "
    "embedding models — the text must be resolved to a vector by the layer "
    "above (agent tool layer / SDK) before execute() is called. This is a "
    "harness bug, not a user error."
)


def _not_loaded_msg(collection: str, state: str) -> str:
    return (
        f"collection not loaded: {collection!r} (load state: {state}). "
        f"Milvus only serves search/query from a collection loaded into "
        f"memory. This connector does not auto-load — loading pins the "
        f"collection into cluster memory, a cost that should be a "
        f"deliberate choice. Load it with the Milvus client or console "
        f"(load_collection), then retry."
    )


def _read_only_guard(query: Any) -> None:
    """Refuse ``query`` unless it is one read op."""
    doc = json.loads(query) if isinstance(query, str) else query
    if not isinstance(doc, dict) or doc.get("op") not in READ_OPS:
        raise ValueError(f"Read-only mode: only the {', '.join(READ_OPS)} ops read a Milvus collection")

class MilvusConnector(
    MilvusObjectListMixin, MilvusVectorSearchMixin, MilvusAccessPolicyMixin
):
    """Milvus / Zilliz Cloud vector-store connector."""

    database_type = "milvus"
    #: This dialect's read guard, for db-core's ``enforce_read_only_native``.
    read_only_guard = staticmethod(_read_only_guard)

    def __init__(self, config: dict[str, Any]) -> None:
        self.config = config
        self._client: MilvusClient | None = None

    # --- Connection ---

    @property
    def read_only(self) -> bool:
        """Write ops are refused unless the connection opts out explicitly."""
        return bool(self.config.get("read_only", True))

    async def connect(self) -> None:
        if self._client is not None:
            return

        uri = self.config.get("uri")
        if not uri:
            host = self.config.get("host", "localhost")
            port = int(self.config.get("port", 19530))
            scheme = self.config.get("scheme", "http")
            uri = f"{scheme}://{host}:{port}"

        token = self.config.get("token")
        if not token:
            user = self.config.get("username") or self.config.get("user")
            password = self.config.get("password")
            if user and password:
                token = f"{user}:{password}"

        params: dict[str, Any] = {
            "uri": uri,
            "db_name": self.config.get("db_name", "default"),
        }
        if token:
            params["token"] = token
        timeout = self.config.get("timeout")
        if timeout is not None:
            params["timeout"] = float(timeout)

        client = await asyncio.to_thread(MilvusClient, **params)
        # Round-trip: prove the server answers before declaring connected.
        await asyncio.to_thread(client.list_collections)
        self._client = client

    async def disconnect(self) -> None:
        if self._client is not None:
            try:
                await asyncio.to_thread(self._client.close)
            except Exception as e:
                logger.warning("[milvus.disconnect] close failed: %s", e, exc_info=True)
            self._client = None

    async def test_connection(self) -> bool:
        try:
            if self._client is None:
                await self.connect()
            await asyncio.to_thread(self._client.list_collections)
            return True
        except Exception as e:
            logger.warning("[milvus.test_connection] failed: %s", e, exc_info=True)
            return False

    # --- Collection metadata helpers ---

    async def _describe_collection(self, name: str) -> dict[str, Any]:
        validate_identifier(name, "collection name")
        return await asyncio.to_thread(self._client.describe_collection, name)

    async def _load_state(self, name: str) -> str:
        """Return the collection's load state name: ``Loaded`` / ``NotLoad``
        / ``Loading`` / ``NotExist``."""
        res = await asyncio.to_thread(self._client.get_load_state, name)
        state = (res or {}).get("state")
        return getattr(state, "name", str(state))

    async def _ensure_loaded(self, name: str) -> None:
        state = await self._load_state(name)
        if state != "Loaded":
            raise ValueError(_not_loaded_msg(name, state))

    async def _vector_index_info(
        self, collection: str, field_names: list[str]
    ) -> dict[str, dict[str, Any]]:
        """Map vector field name → its index description (metric, type).

        A collection without an index on a vector field simply has no entry
        for it (Milvus cannot load — let alone search — such a collection,
        so describe still works and reports what exists).
        """
        info: dict[str, dict[str, Any]] = {}
        try:
            index_names = await asyncio.to_thread(
                self._client.list_indexes, collection
            )
        except Exception as e:
            logger.warning(
                "[milvus.describe] list_indexes failed for %s: %s",
                collection, e, exc_info=True,
            )
            return info
        for index_name in index_names:
            try:
                desc = await asyncio.to_thread(
                    self._client.describe_index, collection, index_name
                )
            except Exception as e:
                logger.warning(
                    "[milvus.describe] describe_index(%s, %s) failed: %s",
                    collection, index_name, e, exc_info=True,
                )
                continue
            field = desc.get("field_name")
            if field in field_names:
                info[field] = dict(desc)
        return info

    # --- Schema ---

    async def list_tables(self, schema: str | None = None) -> list[dict[str, Any]]:
        """List collections in the TableRef mapping form.

        Milvus collections are top-level within the connection's database —
        no logical schema scope — so ``schema`` is ``None`` and
        ``fully_qualified`` equals ``name``. Each item additionally carries
        the collection's ``partitions`` (every collection has at least the
        default partition ``_default``); the ``search`` / ``query`` ops
        accept an optional partition list to narrow a read.
        """
        names = sorted(await asyncio.to_thread(self._client.list_collections))
        items: list[dict[str, Any]] = []
        for name in names:
            try:
                partitions = await asyncio.to_thread(
                    self._client.list_partitions, name
                )
            except Exception as e:
                logger.warning(
                    "[milvus.list_tables] list_partitions failed for %s: %s",
                    name, e, exc_info=True,
                )
                partitions = []
            items.append({
                "name": name,
                "schema": None,
                "fully_qualified": name,
                "partitions": list(partitions),
            })
        return items

    async def describe_table(self, table: str, schema: str | None = None) -> SchemaResponse:
        """Describe a collection: declared fields with types, vector dim +
        metric, row count, and load state.

        Milvus HAS a declared schema (unlike most vector stores), so the
        column list is a contract, not a sample. The load state and the
        partition list ride as documented attributes on the returned
        :class:`SchemaResponse` (``load_state``, ``partitions`` — the model
        has no extras dict); the vector column's description also states
        the dimension, metric, and load state so a reader of the plain
        schema sees them.
        """
        desc = await self._describe_collection(table)
        fields: list[dict[str, Any]] = list(desc.get("fields") or [])
        vector_fields = [f for f in fields if _is_vector_field(f)]

        index_info = await self._vector_index_info(
            table, [f.get("name", "") for f in vector_fields]
        )

        columns: list[ColumnInfo] = []
        for f in fields:
            name = f.get("name", "")
            type_name = _data_type_name(f.get("type"))
            params = dict(f.get("params") or {})
            if _is_vector_field(f):
                dim = params.get("dim")
                idx = index_info.get(name, {})
                metric = idx.get("metric_type")
                score_kind = METRIC_SCORE_KIND.get(str(metric), "distance")
                columns.append(ColumnInfo(
                    name=name,
                    data_type="array",
                    native_type=f"{type_name}({dim if dim is not None else '?'})",
                    nullable=False,
                    description=(
                        f"vector field — dimension {dim}, metric "
                        f"{metric or 'no index'}"
                        + (f" (score_kind: {score_kind})" if metric else "")
                        + ", excluded from result rows unless output_fields "
                        "names it explicitly"
                    ),
                ))
            else:
                columns.append(ColumnInfo(
                    name=name,
                    data_type=_normalize_milvus_type(type_name),
                    native_type=type_name
                    + (f"({params['max_length']})" if "max_length" in params else ""),
                    nullable=bool(f.get("nullable", False)),
                    primary_key=bool(f.get("is_primary", False)),
                ))

        stats = await asyncio.to_thread(self._client.get_collection_stats, table)
        row_count = int((stats or {}).get("row_count") or 0)

        load_state = await self._load_state(table)
        try:
            partitions = list(
                await asyncio.to_thread(self._client.list_partitions, table)
            )
        except Exception as e:
            logger.warning(
                "[milvus.describe_table] list_partitions failed for %s: %s",
                table, e, exc_info=True,
            )
            partitions = []

        resp = SchemaResponse(
            name=table, database_type="milvus", columns=columns,
            row_count=row_count, table_type="COLLECTION",
        )
        # Documented response attributes (SchemaResponse has no extras dict):
        # load_state — a read on a NotLoad collection errors; surface the
        # state so callers can explain instead of retrying blindly.
        resp.load_state = load_state
        resp.partitions = partitions
        resp.enable_dynamic_field = bool(desc.get("enable_dynamic_field", False))
        return resp

    # --- Query ---

    async def execute_query(self, *args, **kwargs):
        """Legacy alias for :meth:`execute`, the db-core standard method name."""
        return await self.execute(*args, **kwargs)

    async def execute(
        self, query: str | dict | list, max_rows: int = 1000, timeout_seconds: int | None = None,
        order_by: str | None = None, order_dir: str = "asc", offset: int = 0,
    ) -> QueryResponse:
        """Run one Milvus op described by a dict.

        The dict names the target collection and the op:
        ``{"collection": "<name>", "op": "search" | "query" | "get" |
        "count", ...}``. Write ops (``insert`` / ``upsert`` / ``delete``)
        exist for deliberately writable connections and are refused under
        read-only mode. An unknown ``op`` raises ``ValueError`` listing the
        valid ops. Reads on an unloaded collection raise a clear
        "collection not loaded" error (never auto-load).
        """
        if isinstance(query, str):
            query = json.loads(query)
        if not isinstance(query, dict):
            raise ValueError(
                "Milvus requires an op dict: "
                '{"collection": "...", "op": "search" | "query" | "get" | "count", ...}'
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
                f"Milvus op dict needs a top-level 'op' key — valid ops: "
                f"{', '.join(VALID_OPS)}"
            )
        if op not in VALID_OPS:
            raise ValueError(
                f"unknown op: {op!r} — valid ops: {', '.join(VALID_OPS)}"
            )

        if op in WRITE_OPS and self.read_only:
            raise ReadOnlyViolationError(READ_ONLY_ERROR_MSG)

        if op in READ_OPS:
            # A read on an unloaded collection fails inside Milvus with a
            # server error; check first and raise the documented message.
            await self._ensure_loaded(collection)

        start = time.perf_counter()
        score_kind: str | None = None
        if op == "search":
            rows, score_kind = await self._op_search(collection, q, max_rows)
        elif op == "query":
            rows = await self._op_query(collection, q, max_rows, offset)
        elif op == "get":
            rows = await self._op_get(collection, q)
        elif op == "count":
            rows = await self._op_count(collection, q)
        elif op in WRITE_OPS:
            rows = await self._op_write(collection, op, q)
        else:  # pragma: no cover — op membership fully checked above
            raise ValueError(f"unknown op: {op!r} — valid ops: {', '.join(VALID_OPS)}")
        elapsed = int((time.perf_counter() - start) * 1000)

        resp = QueryResponse(
            columns=_columns_from_rows(rows),
            rows=rows,
            row_count=len(rows),
            execution_time_ms=elapsed,
            database_type="milvus",
            query=json.dumps({"collection": collection, "op": op, **q}, default=str),
            query_type="vector_query",
        )
        if score_kind is not None:
            # What the score column MEANS for this search (distance vs
            # similarity, per the vector index's metric). QueryResponse has
            # no metadata dict, so the label rides as a response attribute;
            # consumers read it with getattr (see module docstring).
            resp.score_kind = score_kind
        return resp

    # --- op implementations ---

    async def _default_output_fields(
        self, collection: str
    ) -> tuple[list[str], str | None]:
        """Return (all scalar field names, primary-key field name).

        The scalar list is the default ``output_fields`` — vector fields
        are never returned unless explicitly requested.
        """
        desc = await self._describe_collection(collection)
        scalars: list[str] = []
        pk: str | None = None
        for f in desc.get("fields") or []:
            name = f.get("name", "")
            if f.get("is_primary"):
                pk = name
            if not _is_vector_field(f):
                scalars.append(name)
        return scalars, pk

    def _compile_filter_arg(self, raw: Any) -> str:
        """Normalize the op dict's ``filter`` key to an expression string.

        A string passes through verbatim (the native-dialect path — the
        agent writes Milvus expressions directly). A dict goes through the
        injection-safe compiler. Anything else raises.
        """
        if raw is None:
            return ""
        if isinstance(raw, str):
            return raw
        if isinstance(raw, dict):
            return compile_filter(raw)
        raise ValueError(
            f"filter must be a Milvus expression string or a structured "
            f"filter dict, got {type(raw).__name__}: {raw!r}"
        )

    @staticmethod
    def _partitions_arg(q: dict[str, Any]) -> list[str] | None:
        """Optional partition list — accepted as ``partitions`` (preferred)
        or ``partition_names`` (the pymilvus spelling)."""
        partitions = q.get("partitions", q.get("partition_names"))
        if partitions is None:
            return None
        if not isinstance(partitions, list) or not all(
            isinstance(p, str) and p for p in partitions
        ):
            raise ValueError(
                f"partitions must be a list of partition names, got "
                f"{partitions!r}"
            )
        return partitions

    async def _score_kind_for(
        self, collection: str, anns_field: str | None
    ) -> str:
        """Label what the search score means, from the vector index's metric."""
        desc = await self._describe_collection(collection)
        vector_fields = [
            f.get("name", "")
            for f in desc.get("fields") or []
            if _is_vector_field(f)
        ]
        target = anns_field or (vector_fields[0] if vector_fields else None)
        if target is None:
            return "distance"
        info = await self._vector_index_info(collection, [target])
        metric = str((info.get(target) or {}).get("metric_type", ""))
        # Unknown/missing metric: Milvus's own result key is literally
        # "distance", so that is the honest default label.
        return METRIC_SCORE_KIND.get(metric, "distance")

    async def _op_search(
        self, collection: str, q: dict[str, Any], max_rows: int
    ) -> tuple[list[dict[str, Any]], str]:
        """Vector similarity search → ``client.search(...)``."""
        data = q.get("data")
        if data is None and q.get("vector") is not None:
            data = [q["vector"]]
        if not data:
            raise ValueError(
                "the 'search' op needs 'data' (list of vectors) or 'vector' "
                "(one vector) — an already-resolved embedding; this driver "
                "never embeds text"
            )
        if _is_flat_vector(data):
            data = [data]

        scalars, pk = await self._default_output_fields(collection)
        output_fields = q.get("output_fields")
        if output_fields is None:
            output_fields = scalars

        limit = min(int(q.get("limit", 10)), max_rows)
        anns_field = q.get("anns_field")

        kwargs: dict[str, Any] = {
            "collection_name": collection,
            "data": data,
            "limit": limit,
            "filter": self._compile_filter_arg(q.get("filter")),
            "output_fields": list(output_fields),
        }
        if anns_field:
            kwargs["anns_field"] = anns_field
        partitions = self._partitions_arg(q)
        if partitions is not None:
            kwargs["partition_names"] = partitions
        if q.get("search_params"):
            kwargs["search_params"] = q["search_params"]

        result = await asyncio.to_thread(self._client.search, **kwargs)

        multi = len(data) > 1
        rows: list[dict[str, Any]] = []
        for qi, hits in enumerate(result or []):
            for hit in hits:
                rows.append(_normalize_hit(
                    hit, pk, query_index=qi if multi else None
                ))
        score_kind = await self._score_kind_for(collection, anns_field)
        return rows, score_kind

    async def _op_query(
        self, collection: str, q: dict[str, Any], max_rows: int, offset: int
    ) -> list[dict[str, Any]]:
        """Scalar/metadata read with offset paging → ``client.query(...)``."""
        scalars, _pk = await self._default_output_fields(collection)
        output_fields = q.get("output_fields")
        if output_fields is None:
            output_fields = scalars

        limit = min(int(q.get("limit", max_rows)), max_rows)
        effective_offset = int(q.get("offset", offset) or 0)

        kwargs: dict[str, Any] = {
            "collection_name": collection,
            "filter": self._compile_filter_arg(q.get("filter")),
            "output_fields": list(output_fields),
            "limit": limit,
        }
        if effective_offset:
            kwargs["offset"] = effective_offset
        partitions = self._partitions_arg(q)
        if partitions is not None:
            kwargs["partition_names"] = partitions

        result = await asyncio.to_thread(self._client.query, **kwargs)
        return [dict(r) for r in result or []]

    async def _op_get(self, collection: str, q: dict[str, Any]) -> list[dict[str, Any]]:
        """Fetch records by primary key → ``client.get(...)``."""
        ids = q.get("ids")
        if not ids:
            raise ValueError("the 'get' op needs 'ids' (list of primary keys)")
        if not isinstance(ids, list):
            ids = [ids]

        scalars, _pk = await self._default_output_fields(collection)
        output_fields = q.get("output_fields")
        if output_fields is None:
            output_fields = scalars

        kwargs: dict[str, Any] = {
            "collection_name": collection,
            "ids": ids,
            "output_fields": list(output_fields),
        }
        partitions = self._partitions_arg(q)
        if partitions is not None:
            kwargs["partition_names"] = partitions

        result = await asyncio.to_thread(self._client.get, **kwargs)
        return [dict(r) for r in result or []]

    async def _op_count(self, collection: str, q: dict[str, Any]) -> list[dict[str, Any]]:
        """Entity count, optionally filtered → ``query(count(*))``."""
        kwargs: dict[str, Any] = {
            "collection_name": collection,
            "filter": self._compile_filter_arg(q.get("filter")),
            "output_fields": ["count(*)"],
        }
        partitions = self._partitions_arg(q)
        if partitions is not None:
            kwargs["partition_names"] = partitions
        result = await asyncio.to_thread(self._client.query, **kwargs)
        count = 0
        if result:
            first = dict(result[0])
            count = int(first.get("count(*)") or 0)
        return [{"count": count}]

    async def _op_write(
        self, collection: str, op: str, q: dict[str, Any]
    ) -> list[dict[str, Any]]:
        """insert / upsert / delete — only reachable when read_only is off."""
        partitions = self._partitions_arg(q)
        partition_name = partitions[0] if partitions else q.get("partition")

        if op == "delete":
            ids = q.get("ids")
            expr = self._compile_filter_arg(q.get("filter"))
            if not ids and not expr:
                raise ValueError(
                    "the 'delete' op needs 'ids' or 'filter' — deleting an "
                    "entire collection unfiltered is refused"
                )
            kwargs: dict[str, Any] = {"collection_name": collection}
            if ids:
                kwargs["ids"] = ids
            if expr:
                kwargs["filter"] = expr
            if partition_name:
                kwargs["partition_name"] = partition_name
            result = await asyncio.to_thread(self._client.delete, **kwargs)
            deleted = (result or {}).get("delete_count")
            return [{"op": "delete", "delete_count": deleted}]

        data = q.get("data")
        if not data:
            raise ValueError(f"the '{op}' op needs 'data' (list of entity dicts)")
        fn = self._client.insert if op == "insert" else self._client.upsert
        kwargs = {"collection_name": collection, "data": data}
        if partition_name:
            kwargs["partition_name"] = partition_name
        result = await asyncio.to_thread(fn, **kwargs)
        count = (result or {}).get(f"{op}_count", len(data))
        return [{"op": op, "count": count}]

    # --- SupportsVectorSearch ---

    async def vector_search(
        self,
        collection: str,
        vector: list[float],
        top_k: int = 10,
        filter: dict | None = None,
    ) -> QueryResponse:
        """Typed convenience path — a thin wrapper over the ``search`` op.

        ``vector`` must already be an embedding (the caller resolves text
        above the driver). ``filter`` is the structured filter dict from
        the shared contract; it is compiled to a Milvus expression by this
        repo's injection-safe compiler — a shape the grammar cannot express
        raises rather than running unfiltered.
        """
        if not isinstance(vector, list) or not vector:
            raise ValueError("vector_search needs a non-empty list[float] vector")
        return await self.execute({
            "collection": collection,
            "op": "search",
            "data": [vector],
            "limit": top_k,
            "filter": filter,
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
        :meth:`apply_access_policy` (``{"expr": <expression or None>,
        "fields": [names...], "partitions": [names...] or None}``). For a
        scoped collection:

        - the policy expression is AND-merged into the op's ``filter``
          (``search`` / ``query`` / ``count``) — both sides parenthesized,
          so an ``or`` in either can never widen past the other;
        - ``get`` (by ids) takes no filter in Milvus, so it is REWRITTEN to
          a ``query`` with ``pk in [ids...]`` compiled by the injection-safe
          compiler and the policy expression AND-merged in;
        - ``output_fields`` is FORCED to the scope's visible scalar fields —
          overriding, never merging, any caller-provided list — so a masked
          field never leaves the server. Requesting a vector field (or
          ``"*"``) on a scoped collection is refused;
        - when the scope carries a partition allow-list, a caller-supplied
          partition list must be a subset (refused otherwise), and an
          absent one is forced to the allow-list;
        - write ops on a scoped collection are refused;
        - result rows are additionally masked before they leave the driver
          (defense in depth behind the server-side projection): only visible
          fields plus the row mechanics ``score`` / ``query_index`` survive,
          and the pk column survives only if the policy left it visible.

        An op targeting an unscoped collection delegates to the plain
        :meth:`execute` path unchanged.
        """
        if isinstance(query, str):
            try:
                parsed = json.loads(query)
            except json.JSONDecodeError as e:
                raise ValueError(
                    "Milvus `query` must be an op dict (a real dict) or JSON "
                    "encoding one. The string you sent could not be parsed: "
                    + str(e)
                ) from e
            return await self.execute_scoped(parsed, scopes, max_rows=max_rows)
        if not isinstance(query, dict):
            raise ValueError(
                "Milvus requires an op dict: "
                '{"collection": "...", "op": "search" | "query" | "get" | "count", ...}'
            )

        q = dict(query)  # shallow copy — never mutate the caller's dict
        collection = q.get("collection")
        if not collection or (isinstance(collection, str) and not collection.strip()):
            raise ValueError(_COLLECTION_REQUIRED_MSG)

        if collection not in scopes:
            return await self.execute(query, max_rows=max_rows)

        scope = scopes[collection]
        if (
            not isinstance(scope, dict)
            or "expr" not in scope
            or not isinstance(scope.get("fields"), list)
        ):
            raise ValueError(
                f"malformed scope for collection {collection!r}: expected "
                '{"expr": <expression or None>, "fields": [...], '
                '"partitions": <list or None>} as composed by '
                "apply_access_policy"
            )
        policy_expr: str | None = scope["expr"]
        visible = list(scope["fields"])
        allowed_partitions = scope.get("partitions")

        op = q.get("op")
        if op is None:
            raise ValueError(
                f"Milvus op dict needs a top-level 'op' key — valid ops: "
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

        await self.connect()
        desc = await self._describe_collection(collection)
        fields = list(desc.get("fields") or [])
        vector_names = {f.get("name", "") for f in fields if _is_vector_field(f)}
        pk = next(
            (f.get("name", "") for f in fields if f.get("is_primary")), None
        )
        scalar_names = [
            f.get("name", "") for f in fields if not _is_vector_field(f)
        ]

        # Vector fields are refused on a scoped collection: raw embeddings
        # are not maskable content, and the policy scope has no way to say
        # "this tenant may read the vectors".
        requested = q.get("output_fields")
        if requested is not None:
            bad = [
                f for f in requested
                if f == "*" or f in vector_names
            ]
            if bad:
                raise ValueError(
                    f"output_fields {bad!r} are refused on access-policy-"
                    f"scoped collection {collection!r}: vector fields and "
                    f"'*' cannot be policy-masked (fail closed)"
                )
        # Force the mask server-side: only visible scalar fields, never a
        # merge with the caller's list.
        q["output_fields"] = [f for f in scalar_names if f in visible]

        # Partition allow-list.
        caller_partitions = self._partitions_arg(q)
        if allowed_partitions is not None:
            if caller_partitions is not None:
                outside = [
                    p for p in caller_partitions if p not in allowed_partitions
                ]
                if outside:
                    raise ValueError(
                        f"partitions {outside!r} are outside the access "
                        f"policy's allow-list for collection {collection!r} "
                        f"(fail closed)"
                    )
            else:
                q["partitions"] = list(allowed_partitions)
            q.pop("partition_names", None)

        # Fold the policy expression into the op's filter.
        if op == "get":
            ids = q.get("ids")
            if not ids:
                raise ValueError("the 'get' op needs 'ids' (list of primary keys)")
            if not isinstance(ids, list):
                ids = [ids]
            if pk is None:
                raise ValueError(
                    f"cannot scope 'get' on collection {collection!r}: the "
                    f"primary-key field could not be determined (fail closed)"
                )
            # get() takes no filter — rewrite as a query with `pk in [...]`
            # through the injection-safe compiler.
            id_expr = compile_filter({pk: {"$in": ids}})
            q = {
                "collection": collection,
                "op": "query",
                "filter": merge_expr_and(id_expr, policy_expr),
                "output_fields": q["output_fields"],
                **({"partitions": q["partitions"]} if "partitions" in q else {}),
                "limit": len(ids),
            }
        else:
            user_expr = self._compile_filter_arg(q.get("filter"))
            merged = merge_expr_and(user_expr, policy_expr)
            if merged:
                q["filter"] = merged

        resp = await self.execute(q, max_rows=max_rows)

        # Defense in depth: mask rows again in the driver. `score` and
        # `query_index` are row mechanics, not stored fields; the pk column
        # survives only when the policy lists it as visible.
        allowed_keys = set(visible) | {"score", "query_index"}
        masked = [
            {k: v for k, v in row.items() if k in allowed_keys}
            for row in resp.rows
        ]
        resp.rows = masked
        resp.columns = _columns_from_rows(masked)
        return resp

    # --- Metadata ---

    async def get_version(self) -> str:
        version = await asyncio.to_thread(self._client.get_server_version)
        return f"Milvus {version}"

    async def get_database_stats(self) -> DatabaseStats:
        names = list(await asyncio.to_thread(self._client.list_collections))
        total_entities = 0
        for name in names:
            try:
                stats = await asyncio.to_thread(
                    self._client.get_collection_stats, name
                )
                total_entities += int((stats or {}).get("row_count") or 0)
            except Exception as e:
                logger.warning(
                    "[milvus.get_database_stats] stats failed for %s: %s",
                    name, e, exc_info=True,
                )
        return DatabaseStats(
            database_name=self.config.get("db_name", "default"),
            database_type="milvus",
            version=await self.get_version(),
            table_count=len(names),
            extra={"total_entities": total_entities},
        )

    # --- Sample ---

    async def sample(self, table: str, limit: int = 5) -> QueryResponse:
        """First-N scalar rows via the ``query`` op (requires the collection
        to be loaded, like every Milvus read)."""
        validate_identifier(table, "collection name")
        return await self.execute(
            {"collection": table, "op": "query", "limit": limit},
            max_rows=limit,
        )


# ---------------------------------------------------------------------------
# Normalization helpers
# ---------------------------------------------------------------------------


def _data_type_name(dtype: Any) -> str:
    """Name of a pymilvus ``DataType`` enum member (or a best-effort str)."""
    return getattr(dtype, "name", str(dtype))


def _is_vector_field(field: Mapping[str, Any]) -> bool:
    """True for FLOAT_VECTOR / BINARY_VECTOR / FLOAT16_VECTOR /
    BFLOAT16_VECTOR / SPARSE_FLOAT_VECTOR / INT8_VECTOR fields."""
    return _data_type_name(field.get("type")).endswith("VECTOR")


#: pymilvus DataType name → normalized Datalic type token.
_TYPE_MAP = {
    "BOOL": "boolean",
    "INT8": "integer",
    "INT16": "integer",
    "INT32": "integer",
    "INT64": "integer",
    "FLOAT": "float",
    "DOUBLE": "float",
    "VARCHAR": "string",
    "STRING": "string",
    "JSON": "json",
    "ARRAY": "array",
}


def _normalize_milvus_type(type_name: str) -> str:
    return _TYPE_MAP.get(type_name, "unknown")


def _normalize_hit(
    hit: Mapping[str, Any], pk: str | None, query_index: int | None = None
) -> dict[str, Any]:
    """One row per search hit: ``id`` (the pk value), ``score`` (Milvus's
    per-hit distance/similarity), then the requested ``output_fields`` as
    columns.

    pymilvus changed the hit-dict key for the primary key across versions:
    2.4/2.5 return it as ``"id"``, 2.6 returns it under the pk's ACTUAL
    field name (``{"article_id": 1, "distance": ..., "entity": {...}}``).
    Both shapes are read; ``"id"`` wins when present.

    The pk also appears inside ``entity`` when it is in ``output_fields``;
    that duplicate is skipped (it is already the ``id``). An entity field
    whose name collides with a reserved row key is surfaced as
    ``entity.<name>`` so it can never shadow the id or score.
    """
    if "id" in hit:
        hit_id = hit["id"]
    elif pk is not None:
        hit_id = hit.get(pk)
    else:
        hit_id = None
    row: dict[str, Any] = {"id": hit_id}
    if query_index is not None:
        row["query_index"] = query_index
    row["score"] = hit.get("distance")
    entity = hit.get("entity") or {}
    for key, value in entity.items():
        if pk is not None and key == pk:
            continue  # already surfaced as `id`
        target = f"entity.{key}" if key in ("id", "score", "query_index") else key
        row[target] = value
    return row


def _columns_from_rows(rows: list[dict[str, Any]]) -> list[str]:
    """Stable union of row keys, in first-seen order (rows can be ragged —
    dynamic fields are per-record)."""
    columns: list[str] = []
    seen: set[str] = set()
    for row in rows:
        for key in row:
            if key not in seen:
                seen.add(key)
                columns.append(key)
    return columns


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
