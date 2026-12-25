"""
Pinecone connector — wraps the ``pinecone`` SDK (v3+ object API) with the
datalic-db-core unified interface.

The Pinecone SDK is synchronous; every driver call runs in a thread pool
executor (same pattern as datalic-snowflake / datalic-bigquery for sync
drivers).

Vocabulary mapping:

- table            → index (or ``index/namespace`` for a namespace entry)
- ``list_tables``  → ``list_indexes()`` + per-index namespaces from
                     ``describe_index_stats()``
- ``describe_table`` → ``describe_index()`` (dimension, metric, spec) +
                     ``describe_index_stats()`` (namespaces, vector counts) +
                     a SAMPLED metadata field list (Pinecone has no declared
                     metadata schema)
- ``execute``      → op-dispatch dict: ``query`` / ``fetch`` / ``list`` /
                     ``describe_stats``

Embedding rule (vector-family ADR): this driver NEVER calls an embedding
model. The text→vector resolution happens above the driver; a query dict
that still carries ``embed_text`` when it reaches ``execute()`` is a harness
bug and raises ``ValueError``. Pinecone's own hosted-embedding ("integrated
inference") is deliberately not used — it would fork the embedding path per
dialect.
"""

from __future__ import annotations

import asyncio
import json
import logging
import time
from concurrent.futures import ThreadPoolExecutor
from importlib import metadata as _importlib_metadata
from typing import Any, Mapping

from datalic_db_core import (
    ColumnInfo,
    DatabaseStats,
    QueryResponse,
    SchemaResponse,
)
from datalic_db_core.security import scrub_config

from datalic_db_core.read_only import (
    READ_ONLY_ERROR_MSG,
    ReadOnlyViolationError,
)

from datalic_pinecone.access_policy import PineconeAccessPolicyMixin
from datalic_pinecone.vector_search import PineconeVectorSearchMixin

logger = logging.getLogger(__name__)

_executor = ThreadPoolExecutor(max_workers=4)


def _run_sync(fn, *args, **kwargs):
    """Run a sync SDK call in the shared thread pool executor."""
    loop = asyncio.get_running_loop()
    return loop.run_in_executor(_executor, lambda: fn(*args, **kwargs))


# The op vocabulary execute() dispatches on. Defined once; the error messages
# and the exec-tool description both cite it.
READ_OPS = ("query", "fetch", "list", "describe_stats")
_WRITE_OPS = frozenset({"upsert", "delete", "update"})
_AGGREGATION_OPS = frozenset({"group", "aggregate", "aggregation"})

# Pinecone's hard server-side cap on query top_k.
TOP_K_MAX = 10_000

# read_rows (the data grid) pages ids with op "list" — bound how far it walks.
READ_ROWS_MAX = 10_000

# Row keys the driver itself emits. A metadata field with the same name is
# re-keyed to ``metadata.<name>`` so driver output never silently shadows
# (or is shadowed by) user data.
_RESERVED_ROW_KEYS = frozenset({"id", "score", "score_kind", "values"})

# Namespace names that mean "the default namespace". The REST API reports the
# default namespace as "" in index stats; newer SDK/API versions spell it
# "__default__". Both collapse onto the index-level entry in list_tables.
_DEFAULT_NAMESPACE_NAMES = frozenset({"", "__default__"})

_EMBED_TEXT_ERROR = (
    "query contains an unresolved 'embed_text' key. The Pinecone driver never "
    "calls an embedding model — text must be resolved to a vector ABOVE the "
    "driver (agent tool layer / SDK) before execute() is called. Reaching the "
    "driver unresolved is a harness bug, not a user error."
)

_NO_AGGREGATIONS_ERROR = (
    "Pinecone has no aggregations — use fetch/query plus client-side summary. "
    "There is no server-side group-by, count-by, sum, or histogram of any "
    "kind: read the rows you need (op 'query' with a vector, or op 'list' + "
    "'fetch' on a serverless index) and aggregate them client-side."
)

_QUERY_NEEDS_VECTOR_ERROR = (
    "Pinecone op 'query' requires a 'vector' (list of floats matching the "
    "index dimension). Metadata-only reads cannot use 'query': on a "
    "SERVERLESS index use op 'list' (id paging) + op 'fetch' (by ids) "
    "instead; a POD-BASED index cannot enumerate ids at all, so supply a "
    "query vector or fetch known ids."
)


def _as_dict(obj: Any) -> dict[str, Any]:
    """Best-effort conversion of an SDK response object to a plain dict.

    The pinecone SDK returns model objects that expose ``to_dict()``; unit
    tests use plain dicts. Handle both so the normalization code has one
    shape to work with.
    """
    if isinstance(obj, dict):
        return obj
    to_dict = getattr(obj, "to_dict", None)
    if callable(to_dict):
        return to_dict()
    # Last resort: pull the public attribute view.
    return {k: v for k, v in vars(obj).items() if not k.startswith("_")}


def _is_number(value: Any) -> bool:
    """True for int/float but NOT bool (``isinstance(True, int)`` is True)."""
    return not isinstance(value, bool) and isinstance(value, (int, float))


def _score_kind_for_metric(metric: str) -> str:
    """Map a Pinecone index metric to the shared ``score_kind`` label.

    Pinecone returns higher-is-closer scores for cosine and dotproduct
    ("similarity"); for euclidean the score is a squared distance, lower is
    closer ("distance"). Unknown metrics raise rather than guessing — a
    mislabeled score kind silently inverts result ranking for consumers.
    """
    m = (metric or "").lower()
    if m in ("cosine", "dotproduct"):
        return "similarity"
    if m == "euclidean":
        return "distance"
    raise ValueError(f"unknown Pinecone metric: {metric!r}")


def _flatten_metadata(metadata: Mapping[str, Any] | None) -> dict[str, Any]:
    """Flatten record metadata into row columns.

    Pinecone metadata is flat by contract (string / number / bool / list of
    strings), but flatten one level of dicts defensively with dot notation.
    Keys colliding with driver-emitted row keys (``id``, ``score``,
    ``score_kind``, ``values``) are re-keyed to ``metadata.<key>`` — never
    silently dropped, never allowed to shadow the driver's columns.
    """
    flat: dict[str, Any] = {}
    for key, value in (metadata or {}).items():
        out_key = f"metadata.{key}" if key in _RESERVED_ROW_KEYS else key
        if isinstance(value, Mapping):
            for sub_key, sub_value in value.items():
                flat[f"{out_key}.{sub_key}"] = sub_value
        else:
            flat[out_key] = value
    return flat


def _metadata_column_type(value: Any) -> str:
    """Normalized column type for a sampled metadata value (bool before int)."""
    if isinstance(value, bool):
        return "boolean"
    if isinstance(value, int):
        return "integer"
    if isinstance(value, float):
        return "float"
    if isinstance(value, list):
        return "array"
    return "string"


class PineconeConnector(PineconeVectorSearchMixin, PineconeAccessPolicyMixin):
    """Read-only Pinecone connector: vector search, fetch, id listing, stats."""

    database_type = "pinecone"

    def __init__(self, config: dict[str, Any]) -> None:
        self.config = config
        self._pc: Any | None = None  # pinecone.Pinecone control-plane client
        self._data_clients: dict[str, Any] = {}  # index name -> data-plane client
        self._index_meta: dict[str, dict[str, Any]] = {}  # describe_index cache

    # --- Connection ---

    async def connect(self) -> None:
        """Create the client and prove the API key works via ``list_indexes``."""
        if self._pc is not None:
            return
        api_key = self.config.get("api_key")
        if not api_key:
            raise ValueError(
                "Pinecone connection config requires 'api_key' "
                f"(config: {scrub_config(self.config)})"
            )
        from pinecone import Pinecone  # imported here: no import-time side effects

        kwargs: dict[str, Any] = {"api_key": api_key}
        source_tag = self.config.get("source_tag")
        if source_tag:
            kwargs["source_tag"] = source_tag
        self._pc = Pinecone(**kwargs)
        await _run_sync(self._pc.list_indexes)

    async def disconnect(self) -> None:
        # The sync SDK holds no long-lived sockets that need explicit close.
        self._pc = None
        self._data_clients.clear()
        self._index_meta.clear()

    async def test_connection(self) -> bool:
        try:
            if self._pc is None:
                await self.connect()
            else:
                await _run_sync(self._pc.list_indexes)
            return True
        except Exception:
            logger.warning("[pinecone.test_connection] failed", exc_info=True)
            return False

    # --- Internal helpers ---

    def _data_client(self, index: str) -> Any:
        client = self._data_clients.get(index)
        if client is None:
            client = self._pc.Index(index)
            self._data_clients[index] = client
        return client

    async def _describe_index(self, index: str) -> dict[str, Any]:
        """``describe_index`` with a per-connection cache (dimension, metric, spec)."""
        meta = self._index_meta.get(index)
        if meta is None:
            raw = _as_dict(await _run_sync(self._pc.describe_index, index))
            spec = raw.get("spec") or {}
            spec = _as_dict(spec) if not isinstance(spec, dict) else spec
            if "serverless" in spec and spec.get("serverless"):
                spec_kind = "serverless"
            elif "pod" in spec and spec.get("pod"):
                spec_kind = "pod"
            else:
                spec_kind = "unknown"
            meta = {
                "name": raw.get("name", index),
                "dimension": raw.get("dimension"),
                "metric": raw.get("metric"),
                "spec": spec,
                "spec_kind": spec_kind,
                "host": raw.get("host"),
            }
            self._index_meta[index] = meta
        return meta

    async def _index_stats(
        self, index: str, filter: dict[str, Any] | None = None
    ) -> dict[str, Any]:
        client = self._data_client(index)
        if filter is not None:
            raw = await _run_sync(client.describe_index_stats, filter=filter)
        else:
            raw = await _run_sync(client.describe_index_stats)
        stats = _as_dict(raw)
        namespaces = {
            ns: _as_dict(info) for ns, info in (stats.get("namespaces") or {}).items()
        }
        stats["namespaces"] = namespaces
        return stats

    @staticmethod
    def _split_target(
        table: str, schema: str | None = None, namespace: str | None = None
    ) -> tuple[str, str | None]:
        """Resolve (index, namespace) from the addressing forms callers use.

        Accepted forms:

        - ``table="products"``                      → ("products", None)
        - ``table="products/articles"``             → ("products", "articles")
        - ``table="articles", schema="products"``   → ("products", "articles")
          (the SQL-shaped form ``list_tables`` namespace entries produce)

        An explicit ``namespace`` argument must agree with a namespace embedded
        in the name — a silent mismatch would query the wrong data.
        """
        if not isinstance(table, str) or not table.strip():
            raise ValueError(f"invalid Pinecone index name: {table!r}")
        table = table.strip()

        if schema:
            index, ns = schema.strip(), table
        elif "/" in table:
            index, _, ns = table.partition("/")
            index = index.strip()
            ns = ns.strip()
            if not index or not ns:
                raise ValueError(
                    f"invalid index/namespace target: {table!r} "
                    "(expected 'index' or 'index/namespace')"
                )
        else:
            index, ns = table, None

        if namespace is not None and ns is not None and namespace != ns:
            raise ValueError(
                f"conflicting namespaces: target names {ns!r} but "
                f"'namespace' says {namespace!r} — pick one"
            )
        return index, (ns if ns is not None else namespace)

    # --- Schema ---

    async def list_tables(self, schema: str | None = None) -> list[dict[str, Any]]:
        """List indexes, plus one entry per non-default namespace.

        Contract shape (db-core ``TableRef`` mapping form):

        - index entry:      ``{"name": idx, "schema": None, "fully_qualified": idx}``
        - namespace entry:  ``{"name": ns, "schema": idx, "fully_qualified": "idx/ns"}``

        The default namespace ("" / "__default__") is represented by the
        index-level entry itself, not listed separately. When ``schema`` is
        given, only that index's namespace entries are returned.

        A per-index stats failure degrades to the index entry alone (logged) —
        one unreachable index must not blank the whole catalog.
        """
        raw = await _run_sync(self._pc.list_indexes)
        names = list(raw.names()) if hasattr(raw, "names") else [
            _as_dict(ix).get("name") for ix in _as_dict(raw).get("indexes", [])
        ]
        names = sorted(n for n in names if n)
        if schema is not None:
            names = [n for n in names if n == schema]

        entries: list[dict[str, Any]] = []
        for index in names:
            entries.append({"name": index, "schema": None, "fully_qualified": index})
            try:
                stats = await self._index_stats(index)
            except Exception as e:
                logger.warning(
                    "[pinecone.list_tables] describe_index_stats failed for "
                    "%r — listing the index without namespace entries: %s",
                    index, e, exc_info=True,
                )
                continue
            for ns in sorted(stats["namespaces"]):
                if ns in _DEFAULT_NAMESPACE_NAMES:
                    continue
                entries.append({
                    "name": ns,
                    "schema": index,
                    "fully_qualified": f"{index}/{ns}",
                })
        return entries

    async def describe_table(self, table: str, schema: str | None = None) -> SchemaResponse:
        """Describe an index (or one namespace of it).

        Combines ``describe_index`` (dimension, metric, spec) with
        ``describe_index_stats`` (namespaces, vector counts) and a SAMPLED
        metadata field list.

        Pinecone has no declared metadata schema: the metadata columns
        returned here come from sampling up to ``describe_sample_size``
        (config, default 20) records via list+fetch (serverless) or a probe
        query (pod-based). The field list is SAMPLED, NOT AUTHORITATIVE —
        fields absent from the sampled records will not appear, and nothing
        prevents other records from carrying different fields. Each sampled
        column's description says so.
        """
        index, ns = self._split_target(table, schema)
        meta = await self._describe_index(index)
        stats = await self._index_stats(index)

        if ns is not None:
            ns_info = stats["namespaces"].get(ns)
            if ns_info is None:
                raise ValueError(
                    f"namespace {ns!r} not found in index {index!r} "
                    f"(known: {sorted(stats['namespaces']) or '(none)'})"
                )
            row_count = int(ns_info.get("vector_count") or 0)
        else:
            row_count = int(stats.get("total_vector_count") or 0)

        dimension = meta["dimension"]
        metric = meta["metric"]
        columns: list[ColumnInfo] = [
            ColumnInfo(
                name="id", data_type="string", native_type="id",
                nullable=False, primary_key=True,
            ),
            ColumnInfo(
                name="values", data_type="array",
                native_type=f"vector({dimension})",
                description=(
                    f"embedding vector; dimension={dimension}, metric={metric}, "
                    f"spec={meta['spec_kind']}. Excluded from result rows "
                    "unless include_values=true."
                ),
            ),
        ]

        sample_size = int(self.config.get("describe_sample_size", 20))
        sampled = await self._sample_metadata_fields(index, ns, meta, sample_size)
        for field_name in sorted(sampled):
            columns.append(ColumnInfo(
                name=field_name,
                data_type=sampled[field_name],
                native_type="metadata",
                description=(
                    "SAMPLED metadata field — Pinecone has no declared "
                    f"metadata schema; discovered by sampling up to "
                    f"{sample_size} records. Sampled, not authoritative: "
                    "other records may carry different fields."
                ),
            ))

        return SchemaResponse(
            name=f"{index}/{ns}" if ns else index,
            database_type="pinecone",
            columns=columns,
            row_count=row_count,
            table_type="INDEX",
        )

    async def _sample_metadata_fields(
        self,
        index: str,
        namespace: str | None,
        meta: dict[str, Any],
        sample_size: int,
    ) -> dict[str, str]:
        """Sample records to discover metadata fields → {field: normalized type}.

        Serverless path: ``list_paginated`` for ids, then ``fetch``. Pod-based
        (or when listing fails): a probe ``query`` with a basis vector
        ``[1, 0, 0, ...]`` — non-zero for every metric — and
        ``include_metadata=True``. Sampling is best-effort: a failure logs and
        returns no fields rather than failing the whole describe.
        """
        client = self._data_client(index)
        ns_kwargs = {"namespace": namespace} if namespace else {}
        records_meta: list[Mapping[str, Any]] = []

        if meta["spec_kind"] != "pod":
            try:
                page = _as_dict(await _run_sync(
                    client.list_paginated, limit=min(sample_size, 99), **ns_kwargs
                ))
                ids = [
                    _as_dict(v).get("id")
                    for v in (page.get("vectors") or [])
                ]
                ids = [i for i in ids if i]
                if ids:
                    fetched = _as_dict(await _run_sync(client.fetch, ids=ids, **ns_kwargs))
                    for record in (fetched.get("vectors") or {}).values():
                        records_meta.append(_as_dict(record).get("metadata") or {})
            except Exception as e:
                logger.warning(
                    "[pinecone.describe_table] list+fetch metadata sampling "
                    "failed for %r — falling back to probe query: %s",
                    index, e, exc_info=True,
                )

        if not records_meta and meta.get("dimension"):
            try:
                probe = [1.0] + [0.0] * (int(meta["dimension"]) - 1)
                result = _as_dict(await _run_sync(
                    client.query,
                    vector=probe,
                    top_k=min(sample_size, 100),
                    include_metadata=True,
                    include_values=False,
                    **ns_kwargs,
                ))
                for match in result.get("matches") or []:
                    records_meta.append(_as_dict(match).get("metadata") or {})
            except Exception as e:
                logger.warning(
                    "[pinecone.describe_table] probe-query metadata sampling "
                    "failed for %r — describing without metadata fields: %s",
                    index, e, exc_info=True,
                )

        fields: dict[str, str] = {}
        for record_metadata in records_meta:
            for key, value in _flatten_metadata(record_metadata).items():
                fields.setdefault(key, _metadata_column_type(value))
        return fields

    # --- Query ---

    async def execute(
        self,
        query: str | dict | list,
        max_rows: int = 1000,
        timeout_seconds: int | None = None,
        order_by: str | None = None,
        order_dir: str = "asc",
        offset: int = 0,
        cursor: str | None = None,
    ) -> QueryResponse:
        """Dispatch a Pinecone op dict. See the class docstring for the shape.

        Ops: ``query`` (vector search), ``fetch`` (by ids), ``list`` (id
        paging, SERVERLESS ONLY, cursor-paged via ``next_cursor``),
        ``describe_stats``. Unknown ops raise. Write ops (upsert / delete /
        update) are refused — this connector is read-only. Aggregation ops
        are refused with an actionable message: Pinecone has no aggregations.
        """
        if isinstance(query, str):
            query = json.loads(query)
        if not isinstance(query, dict):
            raise ValueError(
                "Pinecone queries are op dicts: "
                '{"op": "query", "index": "...", "vector": [...], ...}'
            )
        q = dict(query)  # never mutate the caller's dict

        if "embed_text" in q:
            raise ValueError(_EMBED_TEXT_ERROR)
        if order_by:
            raise ValueError(
                "Pinecone cannot sort server-side: 'query' results are ranked "
                "by similarity, 'list' pages ids in index order. Sort "
                "client-side."
            )
        if offset:
            raise ValueError(
                "Pinecone has no offset paging. Op 'list' pages by cursor "
                "(echo QueryResponse.next_cursor back via the cursor "
                "argument); 'query' returns a single ranked top-k."
            )

        op = q.pop("op", None)
        if op is None:
            raise ValueError(
                f"Pinecone query dict requires 'op' (one of {list(READ_OPS)})"
            )
        self.enforce_read_only({"op": op})
        if op in _AGGREGATION_OPS:
            raise ValueError(_NO_AGGREGATIONS_ERROR)
        if op not in READ_OPS:
            raise ValueError(f"unknown op: {op!r} (expected one of {list(READ_OPS)})")

        index_raw = q.pop("index", None)
        if not index_raw or not str(index_raw).strip():
            raise ValueError(
                "Pinecone queries must name the target index: "
                '{"op": ..., "index": "products", ...}. Namespaces address as '
                '"products/articles" or via a separate "namespace" key.'
            )
        index, namespace = self._split_target(
            str(index_raw), namespace=q.pop("namespace", None)
        )

        # Snapshot for the response's query echo BEFORE op handlers consume q.
        echo = {"op": op, "index": index_raw}
        if namespace is not None:
            echo["namespace"] = namespace
        echo.update(q)

        start = time.perf_counter()
        if op == "query":
            response = await self._op_query(index, namespace, q, max_rows)
        elif op == "fetch":
            response = await self._op_fetch(index, namespace, q)
        elif op == "list":
            response = await self._op_list(index, namespace, q, max_rows, cursor)
        elif op == "describe_stats":
            response = await self._op_describe_stats(index, q)
        else:  # pragma: no cover — op vocabulary is validated above
            raise ValueError(f"unknown op: {op!r} (expected one of {list(READ_OPS)})")

        response.execution_time_ms = int((time.perf_counter() - start) * 1000)
        response.database_type = "pinecone"
        response.query_type = "vector_query"
        response.query = json.dumps(echo, default=str)
        return response

    async def execute_query(self, *args, **kwargs):
        """Legacy alias for :meth:`execute` (db-core standard method name)."""
        return await self.execute(*args, **kwargs)

    def enforce_read_only(self, query: Any) -> None:
        """Refuse write ops — this connector is read-only by design."""
        if isinstance(query, dict) and query.get("op") in _WRITE_OPS:
            raise ReadOnlyViolationError(READ_ONLY_ERROR_MSG)

    # --- Policy-scoped execution (SupportsScopedExecute seam) ---

    async def execute_scoped(
        self,
        query: str | dict | list,
        scopes: Mapping[str, dict[str, Any]],
        *,
        max_rows: int = 1000,
    ) -> QueryResponse:
        """Execute ``query`` with every read of a scoped target resolved
        through its policy scope — wrap, don't parse.

        ``scopes`` maps a ``list_tables`` entry's ``fully_qualified`` name
        (``"idx"`` for an index entry, ``"idx/ns"`` for a namespace entry) to
        the scope composed by :meth:`apply_access_policy`
        (``{"filter": [clauses...], "visible_fields": [fields...]}``).

        Scope resolution for a read of (index, namespace):

        - ``scopes["idx"]`` applies to every namespace of the index.
        - ``scopes["idx/ns"]`` applies only when the read targets that
          namespace.
        - When both match, BOTH apply: filters AND-merge, visible fields
          intersect — narrowing only.

        A scoped read is only expressible for op ``query``: the scope's
        metadata-filter clauses ``$and``-merge into the query's ``filter``
        (so the row filter applies server-side), ``include_values`` is forced
        off, and after execution every row is stripped to the driver keys
        (``id``, ``score``, ``score_kind``) plus the scope's visible metadata
        fields — a masked field never leaves the driver.

        Fail-closed refusals (``ValueError``):

        - op ``fetch`` / ``list`` / ``describe_stats`` on a scoped target:
          Pinecone applies metadata filters only on ``query``, so these reads
          cannot carry the policy's row filter — inexpressible, refused. Use
          op ``query`` with a vector on a scoped target.
        - a malformed scope (missing ``filter`` / ``visible_fields`` lists).

        A read whose target matches no scope key runs through the plain
        :meth:`execute` path unchanged.
        """
        if isinstance(query, str):
            try:
                parsed = json.loads(query)
            except json.JSONDecodeError as e:
                raise ValueError(
                    "Pinecone `query` must be an op dict (a real dict) or "
                    "JSON encoding one. The string you sent could not be "
                    "parsed: " + str(e)
                ) from e
            return await self.execute_scoped(parsed, scopes, max_rows=max_rows)
        if not isinstance(query, dict):
            raise ValueError(
                "Pinecone queries are op dicts: "
                '{"op": "query", "index": "...", "vector": [...], ...}'
            )

        body = dict(query)  # never mutate the caller's dict
        op = body.get("op")
        index_raw = body.get("index")
        if not index_raw or not str(index_raw).strip():
            raise ValueError(
                "Pinecone queries must name the target index: "
                '{"op": ..., "index": "products", ...}'
            )
        index, namespace = self._split_target(
            str(index_raw), namespace=body.get("namespace")
        )

        applicable: list[dict[str, Any]] = []
        applied_keys: list[str] = []
        if index in scopes:
            applicable.append(scopes[index])
            applied_keys.append(index)
        if namespace:
            ns_key = f"{index}/{namespace}"
            if ns_key in scopes:
                applicable.append(scopes[ns_key])
                applied_keys.append(ns_key)

        if not applicable:
            # Target touches no scoped entry — the scoped read would equal
            # a plain read.
            return await self.execute(query, max_rows=max_rows)

        if op != "query":
            raise ValueError(
                f"op {op!r} is refused on access-policy-scoped target "
                f"{applied_keys} — Pinecone applies metadata filters only on "
                f"'query', so this read cannot carry the policy's row filter "
                f"(fail closed). Use op 'query' with a vector."
            )

        clauses: list[dict[str, Any]] = []
        visible: set[str] | None = None
        for key, scope in zip(applied_keys, applicable):
            scope_filter = scope.get("filter")
            scope_visible = scope.get("visible_fields")
            if not isinstance(scope_filter, list) or not isinstance(scope_visible, list):
                raise ValueError(
                    f"malformed scope for {key!r}: expected "
                    '{"filter": [...], "visible_fields": [...]} as composed '
                    "by apply_access_policy"
                )
            clauses.extend(scope_filter)
            visible = set(scope_visible) if visible is None else visible & set(scope_visible)

        user_filter = body.get("filter")
        if user_filter is not None and not isinstance(user_filter, dict):
            raise ValueError(
                f"'filter' must be a metadata-filter dict, got {user_filter!r}"
            )
        all_clauses = ([user_filter] if user_filter else []) + clauses
        if len(all_clauses) == 1:
            body["filter"] = all_clauses[0]
        elif all_clauses:
            body["filter"] = {"$and": all_clauses}

        # Force the mask-adjacent knobs: raw vectors never leave a scoped
        # read, and metadata must come back so the visible-field strip below
        # is what the caller sees (not an unmasked superset).
        body["include_values"] = False
        body["include_metadata"] = True

        response = await self.execute(body, max_rows=max_rows)

        # Client-side field mask: Pinecone has no server-side metadata
        # projection, so strip every row to driver keys + visible fields
        # before the response leaves the driver.
        keep = (visible or set()) | {"id", "score", "score_kind"}
        masked_rows = [
            {k: v for k, v in row.items() if k in keep} for row in response.rows
        ]
        response.rows = masked_rows
        response.columns = [c for c in response.columns if c in keep]
        return response

    # --- Op implementations ---

    @staticmethod
    def _validate_vector(vector: Any) -> list[float]:
        if not isinstance(vector, list) or not vector:
            raise ValueError(_QUERY_NEEDS_VECTOR_ERROR)
        for v in vector:
            if not _is_number(v):
                raise ValueError(
                    "Pinecone 'vector' must be a non-empty list of numbers; "
                    f"found element {v!r}"
                )
        return [float(v) for v in vector]

    @staticmethod
    def _validate_top_k(top_k: Any, max_rows: int) -> int:
        if top_k is None:
            return max(1, min(max_rows, TOP_K_MAX))
        if isinstance(top_k, bool) or not isinstance(top_k, int):
            raise ValueError(f"top_k must be an integer, got {top_k!r}")
        if top_k < 1:
            raise ValueError(f"top_k must be >= 1, got {top_k}")
        if top_k > TOP_K_MAX:
            raise ValueError(
                f"top_k {top_k} exceeds Pinecone's hard cap of {TOP_K_MAX}. "
                "Ask for fewer results, or page ids with op 'list' + 'fetch' "
                "on a serverless index."
            )
        return top_k

    async def _op_query(
        self, index: str, namespace: str | None, q: dict[str, Any], max_rows: int
    ) -> QueryResponse:
        if "vector" not in q:
            raise ValueError(_QUERY_NEEDS_VECTOR_ERROR)
        vector = self._validate_vector(q.pop("vector"))
        top_k = self._validate_top_k(q.pop("top_k", None), max_rows)
        filter_ = q.pop("filter", None)
        if filter_ is not None and not isinstance(filter_, dict):
            raise ValueError(f"'filter' must be a metadata-filter dict, got {filter_!r}")
        include_metadata = bool(q.pop("include_metadata", True))
        include_values = bool(q.pop("include_values", False))
        if q:
            raise ValueError(
                f"unknown keys for op 'query': {sorted(q)} (accepted: vector, "
                "top_k, filter, namespace, include_metadata, include_values)"
            )

        meta = await self._describe_index(index)
        dimension = meta.get("dimension")
        if dimension and len(vector) != int(dimension):
            raise ValueError(
                f"query vector has {len(vector)} dims but index {index!r} "
                f"expects {dimension}"
            )
        score_kind = _score_kind_for_metric(meta["metric"])

        kwargs: dict[str, Any] = {
            "vector": vector,
            "top_k": top_k,
            "include_metadata": include_metadata,
            "include_values": include_values,
        }
        if filter_ is not None:
            kwargs["filter"] = filter_
        if namespace:
            kwargs["namespace"] = namespace

        result = _as_dict(await _run_sync(self._data_client(index).query, **kwargs))

        rows: list[dict[str, Any]] = []
        for match_raw in result.get("matches") or []:
            match = _as_dict(match_raw)
            row: dict[str, Any] = {
                "id": match.get("id"),
                "score": match.get("score"),
                "score_kind": score_kind,
            }
            row.update(_flatten_metadata(match.get("metadata")))
            if include_values:
                row["values"] = match.get("values")
            rows.append(row)

        return QueryResponse(columns=_columns_of(rows), rows=rows, row_count=len(rows))

    async def _op_fetch(
        self, index: str, namespace: str | None, q: dict[str, Any]
    ) -> QueryResponse:
        ids = q.pop("ids", None)
        if not isinstance(ids, list) or not ids or not all(
            isinstance(i, str) and i for i in ids
        ):
            raise ValueError(
                "op 'fetch' requires 'ids': a non-empty list of record id strings"
            )
        include_values = bool(q.pop("include_values", False))
        if q:
            raise ValueError(
                f"unknown keys for op 'fetch': {sorted(q)} "
                "(accepted: ids, namespace, include_values)"
            )

        kwargs: dict[str, Any] = {"ids": ids}
        if namespace:
            kwargs["namespace"] = namespace
        result = _as_dict(await _run_sync(self._data_client(index).fetch, **kwargs))

        rows: list[dict[str, Any]] = []
        for record_id, record_raw in (result.get("vectors") or {}).items():
            record = _as_dict(record_raw)
            row: dict[str, Any] = {"id": record.get("id", record_id)}
            row.update(_flatten_metadata(record.get("metadata")))
            if include_values:
                row["values"] = record.get("values")
            rows.append(row)
        rows.sort(key=lambda r: ids.index(r["id"]) if r["id"] in ids else len(ids))

        return QueryResponse(columns=_columns_of(rows), rows=rows, row_count=len(rows))

    async def _op_list(
        self,
        index: str,
        namespace: str | None,
        q: dict[str, Any],
        max_rows: int,
        cursor: str | None,
    ) -> QueryResponse:
        meta = await self._describe_index(index)
        if meta["spec_kind"] == "pod":
            raise ValueError(
                f"op 'list' (id paging) is serverless-only; index {index!r} "
                "is pod-based. Pod-based indexes cannot enumerate ids — "
                "query with a vector, or fetch known ids."
            )
        prefix = q.pop("prefix", None)
        limit = q.pop("limit", None)
        token = q.pop("pagination_token", None) or cursor
        if q:
            raise ValueError(
                f"unknown keys for op 'list': {sorted(q)} (accepted: prefix, "
                "limit, namespace, pagination_token)"
            )
        if limit is None:
            limit = min(max_rows, 100)  # Pinecone caps list pages at 100 ids
        if isinstance(limit, bool) or not isinstance(limit, int) or limit < 1:
            raise ValueError(f"'limit' must be a positive integer, got {limit!r}")

        kwargs: dict[str, Any] = {"limit": min(limit, 100)}
        if prefix is not None:
            kwargs["prefix"] = prefix
        if token is not None:
            kwargs["pagination_token"] = token
        if namespace:
            kwargs["namespace"] = namespace

        result = _as_dict(
            await _run_sync(self._data_client(index).list_paginated, **kwargs)
        )
        rows = [
            {"id": _as_dict(v).get("id")} for v in (result.get("vectors") or [])
        ]
        pagination = _as_dict(result.get("pagination") or {})
        next_token = pagination.get("next")

        return QueryResponse(
            columns=["id"],
            rows=rows,
            row_count=len(rows),
            truncated=bool(next_token),
            next_cursor=next_token,
        )

    async def _op_describe_stats(self, index: str, q: dict[str, Any]) -> QueryResponse:
        filter_ = q.pop("filter", None)
        if filter_ is not None and not isinstance(filter_, dict):
            raise ValueError(f"'filter' must be a metadata-filter dict, got {filter_!r}")
        if q:
            raise ValueError(
                f"unknown keys for op 'describe_stats': {sorted(q)} (accepted: filter)"
            )
        stats = await self._index_stats(index, filter=filter_)
        rows = [
            {
                "namespace": ns or "(default)",
                "vector_count": int(_as_dict(info).get("vector_count") or 0),
            }
            for ns, info in sorted(stats["namespaces"].items())
        ]
        return QueryResponse(
            columns=["namespace", "vector_count"],
            rows=rows,
            row_count=len(rows),
            total_row_count=int(stats.get("total_vector_count") or 0),
        )

    # --- SupportsVectorSearch (typed convenience path) ---

    async def vector_search(
        self,
        collection: str,
        vector: list[float],
        top_k: int = 10,
        filter: dict | None = None,
    ) -> QueryResponse:
        """Similarity search — thin wrapper over ``execute`` op 'query'.

        ``collection`` accepts ``"index"`` or ``"index/namespace"``.
        """
        query: dict[str, Any] = {
            "op": "query",
            "index": collection,
            "vector": vector,
            "top_k": top_k,
        }
        if filter is not None:
            query["filter"] = filter
        return await self.execute(query, max_rows=top_k)

    # --- Grid paging (SupportsRowRead / SupportsRowCount) ---

    async def count_rows(self, table: str, schema: str | None = None) -> int:
        """Vector count of an index (all namespaces) or of one namespace."""
        index, namespace = self._split_target(table, schema)
        stats = await self._index_stats(index)
        if namespace is None:
            return int(stats.get("total_vector_count") or 0)
        info = stats["namespaces"].get(namespace) or {}
        return int(info.get("vector_count") or 0)

    async def read_rows(
        self, table: str, limit: int, offset: int = 0,
        order_by: str | None = None, order_dir: str = "asc",
        schema: str | None = None,
    ) -> QueryResponse:
        """One page of records (id + flattened metadata) for the data grid.

        Pinecone has no offset read, so this pages ids with op ``list``
        (serverless only — a pod index raises) until ``offset + limit`` ids
        are known, then fetches that slice with op ``fetch``. Rows keep the
        id order ``list`` returns. Bounded to the first
        :data:`READ_ROWS_MAX` ids; sorting is refused (Pinecone cannot sort).
        """
        if order_by:
            raise ValueError(
                "Pinecone cannot sort records; read_rows pages ids in index order"
            )
        if isinstance(limit, bool) or not isinstance(limit, int) or limit < 1:
            raise ValueError(f"'limit' must be a positive integer, got {limit!r}")
        if isinstance(offset, bool) or not isinstance(offset, int) or offset < 0:
            raise ValueError(f"'offset' must be a non-negative integer, got {offset!r}")
        need = offset + limit
        if need > READ_ROWS_MAX:
            raise ValueError(
                f"read_rows pages at most the first {READ_ROWS_MAX} ids "
                f"(asked for rows {offset}..{need}); use op 'list' with a cursor"
            )
        index, namespace = self._split_target(table, schema)
        target = f"{index}/{namespace}" if namespace else index

        start = time.perf_counter()
        ids: list[str] = []
        token: str | None = None
        while len(ids) < need:
            page = await self.execute(
                {"op": "list", "index": target, "limit": min(100, need - len(ids))},
                cursor=token,
            )
            ids.extend(str(r["id"]) for r in page.rows if r.get("id"))
            token = page.next_cursor
            if not token or not page.rows:
                break
        window = ids[offset:need]
        rows: list[dict[str, Any]] = []
        for i in range(0, len(window), 100):  # fetch takes ids in the URL — keep batches small
            fetched = await self.execute(
                {"op": "fetch", "index": target, "ids": window[i:i + 100]}
            )
            rows.extend(fetched.rows)
        return QueryResponse(
            columns=_columns_of(rows), rows=rows, row_count=len(rows),
            execution_time_ms=int((time.perf_counter() - start) * 1000),
            database_type="pinecone", query_type="vector_query",
            query=json.dumps({"op": "read_rows", "index": target,
                              "limit": limit, "offset": offset}),
            truncated=bool(token) or len(ids) > need,
        )

    # --- Metadata ---

    async def get_version(self) -> str:
        """Best-available version string.

        Pinecone is a managed service and does not expose a server version;
        this reports the installed SDK version, which pins the API surface
        the connector talks to.
        """
        try:
            sdk_version = _importlib_metadata.version("pinecone")
        except _importlib_metadata.PackageNotFoundError:
            try:
                sdk_version = _importlib_metadata.version("pinecone-client")
            except _importlib_metadata.PackageNotFoundError:
                sdk_version = "unknown"
        return f"Pinecone SDK {sdk_version}"

    async def get_database_stats(self) -> DatabaseStats:
        """Project-level overview: index count + per-index vector totals.

        A per-index stats failure degrades to spec-only info for that index
        (logged) rather than failing the whole overview.
        """
        raw = await _run_sync(self._pc.list_indexes)
        if hasattr(raw, "indexes"):
            index_models = [_as_dict(ix) for ix in raw.indexes]
        else:
            index_models = [_as_dict(ix) for ix in _as_dict(raw).get("indexes", [])]

        per_index: dict[str, Any] = {}
        total_vectors = 0
        for model in index_models:
            name = model.get("name")
            if not name:
                continue
            meta = await self._describe_index(name)
            info: dict[str, Any] = {
                "dimension": meta["dimension"],
                "metric": meta["metric"],
                "spec": meta["spec_kind"],
            }
            try:
                stats = await self._index_stats(name)
                count = int(stats.get("total_vector_count") or 0)
                info["vector_count"] = count
                total_vectors += count
            except Exception as e:
                logger.warning(
                    "[pinecone.get_database_stats] describe_index_stats "
                    "failed for %r: %s", name, e, exc_info=True,
                )
                info["vector_count"] = None
            per_index[name] = info

        return DatabaseStats(
            database_name="pinecone",
            database_type="pinecone",
            version=await self.get_version(),
            table_count=len(per_index),
            extra={"total_vectors": total_vectors, "indexes": per_index},
        )


def _columns_of(rows: list[dict[str, Any]]) -> list[str]:
    """Ordered union of row keys (first-seen order) — rows can be ragged
    because metadata fields vary per record."""
    columns: list[str] = []
    seen: set[str] = set()
    for row in rows:
        for key in row:
            if key not in seen:
                seen.add(key)
                columns.append(key)
    return columns
