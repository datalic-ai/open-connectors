"""Apache Solr connector — read-only HTTP client with the datalic-db-core interface.

Solr stores documents in *collections* (SolrCloud) or *cores* (standalone),
each with a schema. Mapping onto the universal ``DatabaseConnector`` contract:

- ``list_tables``    -> collections (Collections API ``LIST``) or, on a
                        standalone node, cores (Cores API ``STATUS``)
- ``describe_table`` -> schema fields typed by their field-type class;
                        ``DenseVectorField`` fields show as ``vector(<dims>, <sim>)``
- ``execute``        -> one JSON Request API object, POSTed to ``/select``
                        after :mod:`read_guard` validation; JSON facets, classic
                        facets, stats and groups become rows
- ``vector_search``  -> ``{!knn f=<field> topK=<k>}[...]`` with ``fq`` filters
- ``analyze_column`` -> one JSON Facet request (unique, missing, stats, top terms)

Every HTTP call passes :func:`read_guard.check_endpoint` first.
"""

from __future__ import annotations

import json
import logging
import re
import time
from typing import Any

import httpx

from datalic_solr.read_guard import validate_query as _read_only_guard
from datalic_db_core import (
    ColumnInfo,
    DatabaseStats,
    QueryResponse,
    SchemaResponse,
    TableStats,
    normalize_type,
)

from datalic_solr.aggregations import (
    classic_facet_rows,
    columns_of,
    group_rows,
    json_facet_rows,
    stats_rows,
)
from datalic_solr.authoring import AUTHORING_GUIDANCE
from datalic_solr.filters import compile_filter
from datalic_solr.read_guard import check_collection_name, check_endpoint, validate_query

logger = logging.getLogger(__name__)

_EMBED_TEXT_MSG = (
    "query contains an unresolved 'embed_text' key. The driver never calls "
    "an embedding model — text-to-vector resolution happens above the driver."
)

# Solr field-type classes -> a spelling db-core's normalizer understands.
# Solr-only vocabulary, so it lives here.
_CLASS_TYPES = {
    "IntPointField": "int", "LongPointField": "long", "FloatPointField": "float",
    "DoublePointField": "double", "DatePointField": "datetime", "StrField": "string",
    "TextField": "string", "SortableTextField": "string", "BoolField": "boolean",
    "UUIDField": "uuid", "BinaryField": "binary", "DenseVectorField": "array",
    "TrieIntField": "int", "TrieLongField": "long", "TrieFloatField": "float",
    "TrieDoubleField": "double", "TrieDateField": "datetime",
    "LatLonPointSpatialField": "string", "EnumFieldType": "string",
}
_NUMERIC_CLASSES = {"IntPointField", "LongPointField", "FloatPointField", "DoublePointField",
                    "TrieIntField", "TrieLongField", "TrieFloatField", "TrieDoubleField"}
_DATE_CLASSES = {"DatePointField", "TrieDateField"}


_FIELD_RE = re.compile(r"^[A-Za-z_][A-Za-z0-9_.]*$")


class SolrError(RuntimeError):
    """The server answered with an error status."""

    def __init__(self, status: int, message: str) -> None:
        super().__init__(f"Solr {status}: {message}")
        self.status = status


class SolrConnector:
    """Read-only Solr connector: search, JSON facets, stats, dense-vector kNN."""

    database_type = "solr"
    #: This dialect's read guard, for db-core's ``enforce_read_only_native`` (the app and the SDK
    #: governance check query text with it before it reaches the connection).
    read_only_guard = staticmethod(_read_only_guard)
    authoring_guidance = AUTHORING_GUIDANCE
    # An object is a bare collection / core name — no database, no schema.
    OBJECT_REF_LEVELS = 1

    def __init__(
        self, config: dict[str, Any], *, transport: httpx.AsyncBaseTransport | None = None,
    ) -> None:
        self.config = config
        self._transport = transport
        self._client: httpx.AsyncClient | None = None

    # --- Connection ---

    def _base_url(self) -> str:
        url = self.config.get("url")
        if url:
            return str(url).rstrip("/").removesuffix("/solr")
        scheme = self.config.get("scheme", "http")
        host = self.config.get("host", "localhost")
        port = self.config.get("port", 8983)
        return f"{scheme}://{host}:{port}"

    async def connect(self) -> None:
        """Open the HTTP client and prove the node answers."""
        if self._client is not None:
            return
        auth = None
        headers = {"Content-Type": "application/json"}
        if self.config.get("username"):
            auth = httpx.BasicAuth(str(self.config["username"]), str(self.config.get("password", "")))
        elif self.config.get("token"):
            headers["Authorization"] = f"Bearer {self.config['token']}"
        self._client = httpx.AsyncClient(
            base_url=self._base_url(), headers=headers, auth=auth,
            timeout=float(self.config.get("timeout", 60)),
            verify=self.config.get("verify_tls", True), transport=self._transport,
        )
        await self._request("GET", "/solr/admin/info/system", params={"wt": "json"})

    async def disconnect(self) -> None:
        """Close the HTTP client."""
        if self._client is not None:
            await self._client.aclose()
            self._client = None

    async def test_connection(self) -> bool:
        """True when the node's system-info endpoint answers."""
        try:
            await self.connect()
            return True
        except Exception as e:
            logger.warning("[solr.test_connection] failed: %s", e, exc_info=True)
            return False

    async def _request(self, method: str, path: str, body: dict | None = None,
                       params: dict[str, Any] | None = None) -> Any:
        """Send one allowlisted request; return the decoded JSON body."""
        check_endpoint(method, path, params)
        if self._client is None:
            await self.connect()
        resp = await self._client.request(method, path, json=body, params=params)
        if resp.status_code >= 400:
            try:
                err = resp.json().get("error") or {}
                message = err.get("msg") or resp.text
            except ValueError:
                message = resp.text
            raise SolrError(resp.status_code, message)
        return resp.json() if resp.content else {}

    async def _select(self, collection: str, body: dict[str, Any]) -> dict[str, Any]:
        return await self._request("POST", f"/solr/{check_collection_name(collection)}/select",
                                   body)

    # --- Schema ---

    async def list_tables(self, schema: str | None = None) -> list[dict[str, Any]]:
        """Collections (SolrCloud) or cores (standalone); configured list as a last resort."""
        names: list[str]
        try:
            out = await self._request("GET", "/solr/admin/collections", params={"action": "LIST"})
            names = list(out.get("collections") or [])
        except SolrError as e:
            logger.warning("[solr.list_tables] collections LIST failed (%s); trying cores", e)
            try:
                out = await self._request("GET", "/solr/admin/cores", params={"action": "STATUS"})
                names = list((out.get("status") or {}).keys())
            except SolrError:
                configured = self.config.get("collections")
                if not configured:
                    raise
                names = [check_collection_name(c) for c in configured]
        return [{"name": n, "schema": None, "fully_qualified": n} for n in sorted(names)]

    async def _schema(self, collection: str) -> tuple[list[dict], dict[str, dict]]:
        c = check_collection_name(collection)
        fields = (await self._request("GET", f"/solr/{c}/schema/fields",
                                      params={"showDefaults": "true"})).get("fields") or []
        types = (await self._request("GET", f"/solr/{c}/schema/fieldtypes")).get("fieldTypes") or []
        return fields, {t["name"]: t for t in types}

    async def describe_table(self, table: str, schema: str | None = None) -> SchemaResponse:
        """Schema fields, typed by field-type class; internal fields hidden."""
        fields, types = await self._schema(table)
        unique_key = self.config.get("unique_key", "id")
        columns: list[ColumnInfo] = []
        for f in fields:
            name = f.get("name", "")
            if name.startswith("_") and name.endswith("_"):
                continue  # _version_, _root_, _nest_path_ ...
            ftype = types.get(f.get("type"), {})
            cls = str(ftype.get("class", "")).rsplit(".", 1)[-1]
            native = f.get("type", "")
            flags = [flag for flag in ("indexed", "stored", "docValues", "multiValued")
                     if f.get(flag)]
            if cls == "DenseVectorField":
                native = (f"vector({ftype.get('vectorDimension')}, "
                          f"{ftype.get('similarityFunction', 'euclidean')})")
                data_type = "array"
                flags.append("vector: search with vector_search")
            elif f.get("multiValued"):
                data_type = "array"
            else:
                data_type = normalize_type(_CLASS_TYPES.get(cls, native))
            if cls == "TextField":
                flags.append("tokenized text: search it, facet on a string copy")
            columns.append(ColumnInfo(
                name=name, data_type=data_type, native_type=native,
                nullable=not f.get("required", False), primary_key=name == unique_key,
                description=", ".join(flags) or None,
            ))
        columns.sort(key=lambda c: not c.primary_key)
        count = await self.count_rows(table)
        return SchemaResponse(name=table, database_type="solr", columns=columns,
                              row_count=count, table_type="COLLECTION")

    # --- Query ---

    async def execute_query(self, *args: Any, **kwargs: Any) -> QueryResponse:
        """Legacy alias for :meth:`execute`."""
        return await self.execute(*args, **kwargs)

    async def execute(
        self, query: str | dict | list, max_rows: int = 1000,
        timeout_seconds: int | None = None, order_by: str | None = None,
        order_dir: str = "asc", offset: int = 0, cursor: str | None = None,
    ) -> QueryResponse:
        """Run one read request (see :mod:`read_guard` for the accepted shape)."""
        if isinstance(query, dict) and "embed_text" in query:
            raise ValueError(_EMBED_TEXT_MSG)
        request = validate_query(query)
        body = dict(request.body)
        direction = (order_dir or "asc").lower()
        if direction not in ("asc", "desc"):
            raise ValueError(f"unknown sort direction: {order_dir!r} (expected 'asc' or 'desc')")
        params = dict(body.get("params") or {})
        if "query" not in body and "q" not in params:
            body["query"] = "*:*"
        if "limit" not in body and "rows" not in params:
            body["limit"] = int(max_rows)
        if order_by:
            if not _FIELD_RE.match(order_by):
                raise ValueError(f"invalid sort field: {order_by!r}")
            body["sort"] = f"{order_by} {direction}"
        if offset:
            body["offset"] = int(offset)

        start = time.perf_counter()
        resp = await self._select(request.collection, body)
        elapsed = int((time.perf_counter() - start) * 1000)

        docs = (resp.get("response") or {}).get("docs") or []
        hits = [_doc_row(d) for d in docs]
        agg = (json_facet_rows(resp.get("facets")) + classic_facet_rows(resp.get("facet_counts"))
               + stats_rows(resp.get("stats")))
        grouped = group_rows(resp.get("grouped"))
        rows = agg + grouped + hits
        total = (resp.get("response") or {}).get("numFound")
        limit = body.get("limit", params.get("rows"))
        first = int(body.get("offset", params.get("start", 0)) or 0)
        truncated = bool(limit) and total is not None and first + len(hits) < int(total)
        return QueryResponse(
            columns=columns_of(rows), rows=rows, row_count=len(rows),
            execution_time_ms=elapsed, database_type="solr",
            query=json.dumps({"collection": request.collection, **body}, default=str),
            query_type="search", truncated=truncated, total_row_count=total,
        )

    # --- Vector search ---

    async def vector_search(
        self, collection: str, vector: list[float], top_k: int = 10,
        filter: dict | None = None,
    ) -> QueryResponse:
        """``top_k`` nearest documents by ``{!knn}``; ``filter`` becomes ``fq`` pre-filters.

        Scores are Solr's normalized similarity (higher is closer), labeled
        ``score_kind = "similarity"``.
        """
        _validate_vector(vector)
        field = self.config.get("vector_field") or await self._single_vector_field(collection)
        values = ",".join(repr(float(v)) for v in vector)
        request: dict[str, Any] = {
            "collection": collection,
            "query": f"{{!knn f={field} topK={int(top_k)}}}[{values}]",
            "limit": int(top_k),
            "fields": "*,score",
        }
        fq = compile_filter(filter)
        if fq:
            request["filter"] = fq
        resp = await self.execute(request, max_rows=top_k)
        for row in resp.rows:
            row.pop(field, None)
            if "score" in row:
                row["_score"] = row.pop("score")
                row["score_kind"] = "similarity"
        resp.columns = columns_of(resp.rows)
        return resp

    async def _single_vector_field(self, collection: str) -> str:
        fields, types = await self._schema(collection)
        vec = [f["name"] for f in fields
               if str(types.get(f.get("type"), {}).get("class", "")).endswith("DenseVectorField")]
        if len(vec) == 1:
            return vec[0]
        if not vec:
            raise ValueError(f"collection {collection!r} has no DenseVectorField")
        raise ValueError(f"collection {collection!r} has several vector fields {sorted(vec)} — "
                         'set "vector_field" in the connection config')

    # --- Column profile ---

    async def analyze_column(
        self, table: str, column: str, where_clause: str | None = None,
        top_n: int = 10, schema: str | None = None,
    ) -> dict[str, Any]:
        """Profile one field with a single JSON Facet request.

        ``where_clause`` is a Lucene filter query (checked by the read guard
        like any other); ``schema`` is accepted for the shared protocol and
        ignored. Tokenized text fields get counts but no top values (their
        terms are tokens, not values).
        """
        if top_n < 1 or top_n > 100:
            raise ValueError(f"top_n must be in [1, 100]; got {top_n}")
        fields, types = await self._schema(table)
        field = next((f for f in fields if f.get("name") == column), None)
        if field is None:
            raise ValueError(f"collection {table!r} has no field {column!r}")
        cls = str(types.get(field.get("type"), {}).get("class", "")).rsplit(".", 1)[-1]
        if cls == "DenseVectorField":
            raise ValueError(f"field {column!r} is a vector field; it has no value profile")
        is_numeric = cls in _NUMERIC_CLASSES
        is_date = cls in _DATE_CLASSES
        facet: dict[str, Any] = {
            "distinct": f"unique({column})",
            "missing": {"type": "query", "q": f"(*:* -{column}:[* TO *])"},
        }
        if is_numeric or is_date:
            facet.update({"min": f"min({column})", "max": f"max({column})"})
        if is_numeric:
            facet.update({"mean": f"avg({column})", "stddev": f"stddev({column})"})
        if cls != "TextField":
            facet["top"] = {"type": "terms", "field": column, "limit": int(top_n)}
        request: dict[str, Any] = {"collection": table, "query": "*:*", "limit": 0,
                                   "facet": facet}
        if where_clause:
            request["filter"] = [where_clause]
        validated = validate_query(request)
        resp = await self._select(validated.collection, validated.body)
        facets = resp.get("facets") or {}
        row_count = int(facets.get("count") or (resp.get("response") or {}).get("numFound") or 0)
        null_count = int((facets.get("missing") or {}).get("count") or 0)
        distinct = int(facets.get("distinct") or 0)
        buckets = (facets.get("top") or {}).get("buckets") or []
        top = [{"value": b.get("val"), "count": int(b.get("count") or 0)} for b in buckets]
        return {
            "row_count": row_count,
            "non_null_count": max(row_count - null_count, 0),
            "null_count": null_count,
            "null_rate": (null_count / row_count) if row_count else 0.0,
            "distinct_count": distinct,
            "cardinality_ratio": (distinct / row_count) if row_count else 0.0,
            "min": facets.get("min"),
            "max": facets.get("max"),
            "mean": facets.get("mean"),
            "stddev": facets.get("stddev"),
            "top_values": top or None,
            "top_values_skipped_reason": (
                "tokenized text field: facet a string copy of it" if cls == "TextField"
                else (None if top else "field has zero distinct values")
            ),
            "inferred_type": ("numeric" if is_numeric else "datetime" if is_date
                              else "boolean" if cls == "BoolField" else "string"),
            "schema_type": field.get("type"),
        }

    # --- Metadata ---

    async def get_version(self) -> str:
        """``"Solr <version>"`` from system info."""
        info = await self._request("GET", "/solr/admin/info/system", params={"wt": "json"})
        lucene = info.get("lucene") or {}
        return f"Solr {lucene.get('solr-spec-version', 'unknown')}"

    async def get_database_stats(self) -> DatabaseStats:
        """Collection count and document total."""
        tables = await self.list_tables()
        total = 0
        for t in tables:
            total += await self.count_rows(t["name"])
        return DatabaseStats(database_name=self._base_url(), database_type="solr",
                             version=await self.get_version(), table_count=len(tables),
                             extra={"documents": total})

    async def get_table_stats(self, table: str, schema: str | None = None) -> TableStats:
        """Document count of one collection."""
        return TableStats(name=table, row_count=await self.count_rows(table))

    async def count_rows(self, table: str, schema: str | None = None) -> int:
        """Exact document count (``*:*`` with ``limit: 0``)."""
        resp = await self._select(table, {"query": "*:*", "limit": 0})
        return int((resp.get("response") or {}).get("numFound") or 0)

    async def sample(self, table: str, limit: int = 5) -> QueryResponse:
        """First ``limit`` documents of ``*:*``."""
        return await self.execute({"collection": check_collection_name(table), "query": "*:*",
                                   "limit": int(limit)}, max_rows=limit)


# --- Pure helpers ---------------------------------------------------------------


def _doc_row(doc: dict[str, Any]) -> dict[str, Any]:
    """A document as a row, without Solr's internal ``_version_`` / ``_root_`` fields."""
    return {k: v for k, v in doc.items() if not (k.startswith("_") and k.endswith("_"))}


def _validate_vector(vector: Any) -> None:
    """Require a non-empty list of numbers (bool is refused before int)."""
    if not isinstance(vector, list) or not vector:
        raise ValueError("vector must be a non-empty list of numbers")
    for v in vector:
        if isinstance(v, bool) or not isinstance(v, (int, float)):
            raise ValueError(f"vector elements must be numbers, got {type(v).__name__}")
