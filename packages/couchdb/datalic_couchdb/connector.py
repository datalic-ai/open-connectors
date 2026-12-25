"""CouchDB connector — HTTP JSON API via httpx, Mango and view reads only.

CouchDB has no collections: a *database* is the unit a user queries, so a
database is this connector's "table" (one-level object identity, like an
Elasticsearch index). Every request goes through
:func:`datalic_couchdb.read_guard.enforce_read_only_mango` before it is sent.
"""

from __future__ import annotations

import copy
import json
import logging
import math
import re
import time
from collections import Counter
from typing import Any
from urllib.parse import quote, urlsplit

import httpx

from datalic_couchdb.read_guard import enforce_read_only_mango as _read_only_guard
from datalic_db_core.read_only import READ_ONLY_ERROR_MSG, ReadOnlyViolationError
from datalic_db_core import (
    ColumnInfo,
    ColumnRole,
    DatabaseStats,
    ExplainResult,
    IndexInfo,
    QueryResponse,
    SchemaResponse,
    TableStats,
    classify_result_columns_sql,
    normalize_type,
)
from datalic_db_core.read_guard import ReadOnlyQueryError

from datalic_couchdb.authoring import AUTHORING_GUIDANCE
from datalic_couchdb.read_guard import (
    enforce_read_only_mango,
    enforce_read_only_selector,
    split_view_ref,
    validate_database_name,
)

logger = logging.getLogger(__name__)

#: Token reported as ``QueryResponse.query_type`` for every CouchDB read.
QUERY_LANGUAGE = "mango"

# A Mango selector that matches every user document. ``_find`` never returns
# design documents, so this is "all data documents" in ``_id`` order.
_ALL_DOCS_SELECTOR: dict[str, Any] = {"_id": {"$gt": None}}

# Field paths the connector interpolates into a request: dot-separated,
# no whitespace, not an operator.
_FIELD_PATH_RE = re.compile(r"^[^$.\s][^\s]*$")

_ANALYZE_PAGE = 1000


class CouchDBError(RuntimeError):
    """A CouchDB HTTP call failed; carries the server's error and reason."""


class CouchDBConnector:
    """Read-only CouchDB connector: Mango finds, view reads, stats, profiling."""

    database_type = "couchdb"
    #: This dialect's read guard, for db-core's ``enforce_read_only_native`` (the app and the SDK
    #: governance check query text with it before it reaches the connection).
    read_only_guard = staticmethod(_read_only_guard)
    # Query-writing note db-core hands the query author for this dialect.
    authoring_guidance = AUTHORING_GUIDANCE
    # A CouchDB object is a database — one name, no schema or parent level.
    OBJECT_REF_LEVELS = 1

    def __init__(
        self,
        config: dict[str, Any],
        *,
        transport: httpx.AsyncBaseTransport | None = None,
    ) -> None:
        self.config = config
        self._transport = transport
        self._client: httpx.AsyncClient | None = None
        self._default_db: str | None = config.get("database") or None
        self._sample_size = int(config.get("sample_size", 100))
        self._analyze_max_docs = int(config.get("analyze_max_docs", 10000))

    # --- Connection ---

    def _base_url(self) -> str:
        url = self.config.get("url")
        if url:
            return str(url).rstrip("/")
        scheme = "https" if self.config.get("ssl") else "http"
        host = self.config.get("host", "localhost")
        port = self.config.get("port", 5984)
        return f"{scheme}://{host}:{port}"

    async def connect(self) -> None:
        """Open the HTTP client and verify the server answers as CouchDB."""
        if self._client is not None:
            return
        user = self.config.get("username") or self.config.get("user")
        password = self.config.get("password") or ""
        kwargs: dict[str, Any] = {
            "base_url": self._base_url(),
            "timeout": float(self.config.get("timeout", 30)),
            "verify": self.config.get("verify_ssl", True),
            "headers": {"Accept": "application/json"},
        }
        if user:
            kwargs["auth"] = (user, password)
        if self._transport is not None:
            kwargs["transport"] = self._transport
        self._client = httpx.AsyncClient(**kwargs)
        try:
            info = await self._get("/")
        except Exception:
            await self.disconnect()
            raise
        if "couchdb" not in info:
            await self.disconnect()
            raise CouchDBError("server at the configured URL is not CouchDB")

    async def disconnect(self) -> None:
        """Close the HTTP client."""
        if self._client is not None:
            await self._client.aclose()
            self._client = None

    async def test_connection(self) -> bool:
        """Return True when the server answers ``GET /`` as CouchDB."""
        try:
            await self.connect()
            await self._get("/")
            return True
        except Exception as e:
            logger.warning("[couchdb] test_connection failed: %s", e, exc_info=True)
            return False

    # --- HTTP helpers ---

    async def _request(
        self, method: str, path: str, *, json_body: Any = None,
        params: dict[str, Any] | None = None, timeout: float | None = None,
    ) -> Any:
        if self._client is None:
            await self.connect()
        assert self._client is not None
        kwargs: dict[str, Any] = {}
        if json_body is not None:
            kwargs["json"] = json_body
        if params:
            kwargs["params"] = params
        if timeout is not None:
            kwargs["timeout"] = timeout
        resp = await self._client.request(method, path, **kwargs)
        if resp.status_code >= 400:
            try:
                body = resp.json()
                detail = f"{body.get('error')}: {body.get('reason')}"
            except ValueError:
                detail = resp.text[:300]
            raise CouchDBError(f"CouchDB {method} {path} failed ({resp.status_code}): {detail}")
        return resp.json()

    async def _get(self, path: str, **kw: Any) -> Any:
        return await self._request("GET", path, **kw)

    async def _post(self, path: str, body: Any, **kw: Any) -> Any:
        return await self._request("POST", path, json_body=body, **kw)

    @staticmethod
    def _db_path(db: str) -> str:
        return "/" + quote(validate_database_name(db), safe="")

    async def _find(self, db: str, body: dict[str, Any], timeout: float | None = None) -> dict:
        return await self._post(f"{self._db_path(db)}/_find", body, timeout=timeout)

    # --- Schema ---

    async def list_tables(self, schema: str | None = None) -> list[dict[str, Any]]:
        """List user databases as ``{name, schema, fully_qualified}``.

        System databases (``_users``, ``_replicator``, …) are excluded. When
        the config names ``databases`` (a list), exactly those are listed and
        ``/_all_dbs`` is not called — CouchDB 3 restricts ``/_all_dbs`` to
        server admins by default, so a least-privilege reader cannot list.
        """
        allowed = self.config.get("databases")
        if allowed:
            names = [validate_database_name(n) for n in allowed]
        else:
            names = await self._get("/_all_dbs")
        return [
            {"name": n, "schema": None, "fully_qualified": n}
            for n in sorted(n for n in names if isinstance(n, str) and not n.startswith("_"))
        ]

    async def describe_table(self, table: str, schema: str | None = None) -> SchemaResponse:
        """Infer a database's fields by sampling ``sample_size`` documents."""
        validate_database_name(table)
        data = await self._find(table, {
            "selector": _ALL_DOCS_SELECTOR, "limit": self._sample_size,
        })
        docs = data.get("docs", [])
        fields: dict[str, dict[str, Any]] = {}
        for doc in docs:
            _extract_fields(doc, fields)
        columns = [ColumnInfo(
            name="_id", data_type=normalize_type("string"), native_type="string",
            nullable=False, primary_key=True,
        )]
        for name, info in sorted(fields.items()):
            if name in ("_id", "_rev"):
                continue
            types = info["types"]
            native = types.pop() if len(types) == 1 else ("mixed" if types else "null")
            columns.append(ColumnInfo(
                name=name, data_type=normalize_type(native), native_type=native,
                nullable=info["count"] < len(docs) or info["nulls"] > 0,
            ))
        return SchemaResponse(
            name=table, database_type=self.database_type, columns=columns,
            row_count=await self.count_rows(table), table_type="DATABASE",
        )

    # --- Query ---

    async def execute_query(self, *args: Any, **kwargs: Any) -> QueryResponse:
        """Legacy alias for :meth:`execute`."""
        return await self.execute(*args, **kwargs)

    def _prepare(self, query: Any) -> dict[str, Any]:
        """Parse, default the database, and run the read guard."""
        if isinstance(query, str):
            try:
                query = json.loads(query)
            except json.JSONDecodeError as e:
                raise ValueError(
                    "CouchDB query must be a JSON object: a Mango find "
                    '{"database": ..., "selector": {...}} or a view read '
                    '{"database": ..., "view": "<ddoc>/<view>"}. '
                    f"Could not parse: {e.msg}"
                ) from e
        if isinstance(query, dict) and "database" not in query and self._default_db:
            query = {"database": self._default_db, **query}
        return copy.deepcopy(enforce_read_only_mango(query))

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
        """Run a Mango find or a view read; return normalized rows.

        Mango paging uses ``skip`` for ``offset`` and the server's bookmark
        for ``cursor`` (returned as ``next_cursor``). Views page by ``skip``
        and are always ordered by their key, so ``order_by`` is refused there.
        """
        direction = _direction(order_dir)
        start = time.perf_counter()
        request = self._prepare(query)
        db = request.pop("database")
        timeout = float(timeout_seconds) if timeout_seconds else None
        next_cursor: str | None = None
        total: int | None = None

        if "view" in request:
            if order_by:
                raise ValueError(
                    "a CouchDB view result is ordered by its key; use "
                    '"params": {"descending": true} instead of a column sort'
                )
            if cursor:
                raise ValueError("view reads page by offset, not by cursor")
            ddoc, view = split_view_ref(request["view"])
            params = dict(request.get("params", {}))
            limit = min(int(params.get("limit", max_rows)), max_rows)
            params["limit"] = limit
            params["skip"] = int(params.get("skip", 0)) + int(offset)
            path = (
                f"{self._db_path(db)}/_design/{quote(ddoc, safe='')}"
                f"/_view/{quote(view, safe='')}"
            )
            data = await self._post(path, params, timeout=timeout)
            rows = [_view_row(r) for r in data.get("rows", [])]
            total = data.get("total_rows")
        else:
            limit = min(int(request.get("limit", max_rows)), max_rows)
            request["limit"] = limit
            skip = int(request.get("skip", 0)) + int(offset)
            if skip:
                request["skip"] = skip
            if order_by:
                _check_field_path(order_by)
                request["sort"] = [{order_by: direction}]
            if cursor:
                request["bookmark"] = cursor
            data = await self._find(db, request, timeout=timeout)
            rows = [_serialize_doc(d) for d in data.get("docs", [])]
            if len(rows) >= limit and data.get("bookmark"):
                next_cursor = data["bookmark"]
            if data.get("warning"):
                logger.info("[couchdb] Mango warning on %s: %s", db, data["warning"])

        columns, rows = _tabulate(rows)
        return QueryResponse(
            columns=columns, rows=rows, row_count=len(rows),
            execution_time_ms=int((time.perf_counter() - start) * 1000),
            database_type=self.database_type, query=json.dumps(query, default=str)
            if not isinstance(query, str) else query,
            query_type=QUERY_LANGUAGE, truncated=limit > 0 and len(rows) >= limit,
            total_row_count=total, next_cursor=next_cursor,
        )

    async def sample(self, table: str, limit: int = 5) -> QueryResponse:
        """First ``limit`` documents in ``_id`` order (CouchDB has no random sample)."""
        return await self.read_rows(table, limit)

    async def read_rows(
        self, table: str, limit: int, offset: int = 0,
        order_by: str | None = None, order_dir: str = "asc",
    ) -> QueryResponse:
        """Deterministic page of documents, ordered by ``_id`` or ``order_by``.

        Sorting on a field other than ``_id`` needs a Mango index on it;
        CouchDB's error is surfaced unchanged when none exists.
        """
        direction = _direction(order_dir)
        validate_database_name(table)
        field = order_by or "_id"
        _check_field_path(field)
        body: dict[str, Any] = {
            "selector": _ALL_DOCS_SELECTOR, "sort": [{field: direction}],
            "limit": int(limit),
        }
        if offset:
            body["skip"] = int(offset)
        data = await self._find(table, body)
        columns, rows = _tabulate([_serialize_doc(d) for d in data.get("docs", [])])
        return QueryResponse(
            columns=columns, rows=rows, row_count=len(rows),
            database_type=self.database_type, query_type=QUERY_LANGUAGE,
        )

    async def count_rows(self, table: str, schema: str | None = None) -> int:
        """Exact count of data documents (``doc_count`` minus design documents)."""
        info = await self._get(self._db_path(table))
        design = await self._get(f"{self._db_path(table)}/_design_docs")
        return max(int(info.get("doc_count", 0)) - len(design.get("rows", [])), 0)

    # --- Profiling ---

    async def analyze_column(
        self,
        table: str,
        column: str,
        where_clause: str | None = None,
        top_n: int = 10,
        schema: str | None = None,
    ) -> dict[str, Any]:
        """Single-field profile for a CouchDB database.

        CouchDB's only server-side aggregation is a view, and a view must be
        saved in a design document first — a write this connector never
        makes. So the profile reads just the field (Mango ``fields``) over
        at most ``analyze_max_docs`` documents, paging by bookmark, and
        computes the envelope from those values. ``where_clause`` is a JSON
        Mango selector and goes through the read guard. ``schema`` is accepted
        for the shared protocol and ignored.
        """
        validate_database_name(table)
        if not isinstance(column, str) or not column:
            raise ValueError(f"invalid field path: {column!r}")
        _check_field_path(column)
        if isinstance(top_n, bool) or top_n < 1 or top_n > 100:
            raise ValueError(f"top_n must be in [1, 100]; got {top_n}")
        selector: dict[str, Any] = dict(_ALL_DOCS_SELECTOR)
        if where_clause:
            try:
                parsed = json.loads(where_clause)
            except json.JSONDecodeError as e:
                raise ValueError(
                    f"where_clause must be a JSON Mango selector (got {e.msg}). "
                    'Example: \'{"<field>": {"$gt": 0}}\''
                ) from e
            selector = {"$and": [_ALL_DOCS_SELECTOR, enforce_read_only_selector(parsed)]}

        values: list[Any] = []
        bookmark: str | None = None
        while len(values) < self._analyze_max_docs:
            page = min(_ANALYZE_PAGE, self._analyze_max_docs - len(values))
            body: dict[str, Any] = {"selector": selector, "fields": ["_id", column], "limit": page}
            if bookmark:
                body["bookmark"] = bookmark
            data = await self._find(table, body)
            docs = data.get("docs", [])
            values.extend(_nested_get(d, column) for d in docs)
            bookmark = data.get("bookmark")
            if len(docs) < page or not bookmark:
                break
        if len(values) >= self._analyze_max_docs:
            logger.warning(
                "[analyze_column:couchdb] %s.%s profile capped at %d documents",
                table, column, self._analyze_max_docs,
            )
        return envelope_from_values(values, top_n)

    # --- Metadata ---

    async def get_version(self) -> str:
        """``CouchDB <version>`` from ``GET /``."""
        info = await self._get("/")
        return f"CouchDB {info.get('version', 'unknown')}"

    async def get_database_stats(self) -> DatabaseStats:
        """Server-level totals across user databases (first 200 databases)."""
        info = await self._get("/")
        tables = await self.list_tables()
        total_bytes = 0
        docs = 0
        for t in tables[:200]:
            d = await self._get(self._db_path(t["name"]))
            total_bytes += int((d.get("sizes") or {}).get("file") or 0)
            docs += int(d.get("doc_count") or 0)
        return DatabaseStats(
            database_name=self._server_label(), database_type=self.database_type,
            version=f"CouchDB {info.get('version', '')}",
            total_size=_format_bytes(total_bytes), total_size_bytes=total_bytes,
            table_count=len(tables),
            extra={"documents": docs, "vendor": (info.get("vendor") or {}).get("name"),
                   "features": info.get("features")},
        )

    async def get_table_stats(self, table: str, schema: str | None = None) -> TableStats:
        """Per-database stats from ``GET /{db}``."""
        d = await self._get(self._db_path(table))
        sizes = d.get("sizes") or {}
        file_bytes = int(sizes.get("file") or 0)
        return TableStats(
            name=table, row_count=int(d.get("doc_count") or 0),
            total_size=_format_bytes(file_bytes), total_size_bytes=file_bytes,
            extra={"doc_del_count": d.get("doc_del_count"),
                   "active_bytes": sizes.get("active"),
                   "external_bytes": sizes.get("external")},
        )

    async def get_indexes(self, table: str, schema: str | None = None) -> list[IndexInfo]:
        """Mango indexes from ``GET /{db}/_index``."""
        data = await self._get(f"{self._db_path(table)}/_index")
        result = []
        for idx in data.get("indexes", []):
            fields = (idx.get("def") or {}).get("fields") or []
            cols = [next(iter(f)) if isinstance(f, dict) else str(f) for f in fields]
            result.append(IndexInfo(
                name=idx.get("name", ""), table=table, columns=cols,
                index_type=idx.get("type", "json"), primary=idx.get("type") == "special",
                unique=idx.get("type") == "special",
            ))
        return result

    async def explain(self, query: str | dict | list, analyze: bool = False) -> ExplainResult:
        """Index-selection plan for a Mango request (``POST /{db}/_explain``)."""
        request = self._prepare(query)
        if "view" in request:
            raise ValueError("explain is only available for Mango find requests")
        db = request.pop("database")
        plan = await self._post(f"{self._db_path(db)}/_explain", request)
        return ExplainResult(plan_text=json.dumps(plan, indent=2, default=str), plan_json=plan)

    # --- Chart roles / access control ---

    def classify_result_columns(self, columns: list[Any], rows: list[list[Any]]) -> list[ColumnRole]:
        """SQL-family default chart-role classification."""
        return list(classify_result_columns_sql(columns, rows))

    def enforce_read_only(self, query: Any) -> None:
        """Raise ``ReadOnlyViolationError`` unless ``query`` is a guarded read."""
        if isinstance(query, dict) and "database" not in query and self._default_db:
            query = {"database": self._default_db, **query}
        try:
            enforce_read_only_mango(query)
        except ReadOnlyQueryError as e:
            raise ReadOnlyViolationError(READ_ONLY_ERROR_MSG) from e

    async def introspect_scope(self) -> dict:
        """The server's user databases as leaf objects for the access wizard."""
        tables = await self.list_tables()
        label = self._server_label()
        return {
            "databases": [{"name": label, "schema_count": 0, "table_count": len(tables)}],
            "objects": [
                {"database": label, "schema": None, "name": t["name"],
                 "object_type": "database", "is_writable_target": False,
                 "is_federation_route": False}
                for t in tables
            ],
        }

    def _server_label(self) -> str:
        return self.config.get("server_name") or urlsplit(self._base_url()).netloc


# --- Helpers ---

def _direction(order_dir: str | None) -> str:
    direction = (order_dir or "asc").lower()
    if direction not in ("asc", "desc"):
        raise ValueError(f"unknown sort direction: {order_dir!r} (expected 'asc' or 'desc')")
    return direction


def _check_field_path(path: str) -> None:
    if not isinstance(path, str) or not _FIELD_PATH_RE.match(path):
        raise ValueError(f"invalid field path: {path!r}")


def json_type_name(value: Any) -> str:
    """JSON type name of a decoded value (``integer``/``double`` split numbers)."""
    if value is None:
        return "null"
    if isinstance(value, bool):
        return "boolean"
    if isinstance(value, int):
        return "integer"
    if isinstance(value, float):
        return "double"
    if isinstance(value, str):
        return "string"
    if isinstance(value, list):
        return "array"
    if isinstance(value, dict):
        return "object"
    raise ValueError(f"unknown JSON value type: {type(value).__name__}")


def _extract_fields(doc: dict, fields: dict[str, dict[str, Any]], prefix: str = "") -> None:
    for key, value in doc.items():
        name = f"{prefix}.{key}" if prefix else key
        info = fields.setdefault(name, {"types": set(), "count": 0, "nulls": 0})
        info["count"] += 1
        if value is None:
            info["nulls"] += 1
        else:
            info["types"].add(json_type_name(value))
        if isinstance(value, dict) and not prefix:
            _extract_fields(value, fields, name)


def _nested_get(doc: dict[str, Any], path: str) -> Any:
    current: Any = doc
    for part in path.split("."):
        if not isinstance(current, dict) or part not in current:
            return None
        current = current[part]
    return current


def _serialize_doc(doc: dict[str, Any]) -> dict[str, Any]:
    """Drop the revision token; decoded JSON is already JSON-safe."""
    return {k: v for k, v in doc.items() if k != "_rev"}


def _view_row(row: dict[str, Any]) -> dict[str, Any]:
    out: dict[str, Any] = {}
    if "id" in row:
        out["id"] = row["id"]
    out["key"] = row.get("key")
    out["value"] = row.get("value")
    if "doc" in row:
        out["doc"] = row["doc"]
    return out


def _tabulate(rows: list[dict[str, Any]]) -> tuple[list[str], list[dict[str, Any]]]:
    """Union the keys of heterogeneous documents; fill gaps with None."""
    columns: list[str] = []
    seen: set[str] = set()
    for r in rows:
        for k in r:
            if k not in seen:
                seen.add(k)
                columns.append(k)
    return columns, [{c: r.get(c) for c in columns} for r in rows]


def envelope_from_values(values: list[Any], top_n: int) -> dict[str, Any]:
    """Build the analyze_column envelope from a list of field values (None = missing)."""
    row_count = len(values)
    present = [v for v in values if v is not None]
    non_null = len(present)
    keyed = Counter(json.dumps(v, sort_keys=True) for v in present)
    distinct = len(keyed)

    first = present[0] if present else None
    schema_type = json_type_name(first) if present else None
    if not present:
        inferred = "unknown"
    elif isinstance(first, bool):
        inferred = "boolean"
    elif isinstance(first, (int, float)):
        inferred = "numeric"
    elif isinstance(first, str):
        inferred = "string"
    else:
        inferred = "other"

    min_v = max_v = mean = stddev = None
    if inferred == "numeric":
        nums = [float(v) for v in present if isinstance(v, (int, float)) and not isinstance(v, bool)]
        if nums:
            min_v, max_v = min(nums), max(nums)
            mean = sum(nums) / len(nums)
            if len(nums) > 1:
                stddev = math.sqrt(sum((x - mean) ** 2 for x in nums) / (len(nums) - 1))
            if all(isinstance(v, int) for v in present if not isinstance(v, bool)):
                min_v, max_v = int(min_v), int(max_v)
    elif inferred in ("string", "boolean"):
        same = [v for v in present if type(v) is type(first)]
        min_v, max_v = min(same), max(same)

    top_values: list[dict[str, Any]] | None = [
        {"value": json.loads(k), "count": c} for k, c in keyed.most_common(top_n)
    ]
    envelope: dict[str, Any] = {
        "row_count": row_count,
        "non_null_count": non_null,
        "null_count": row_count - non_null,
        "null_rate": ((row_count - non_null) / row_count) if row_count else 0.0,
        "distinct_count": distinct,
        "cardinality_ratio": (distinct / row_count) if row_count else 0.0,
        "min": min_v,
        "max": max_v,
        "mean": mean,
        "stddev": stddev,
        "top_values": top_values,
        "top_values_skipped_reason": None,
        "inferred_type": inferred,
        "schema_type": schema_type,
    }
    if distinct > top_n * 10:
        envelope["top_values_skipped_reason"] = (
            f"high cardinality ({distinct:,} distinct > threshold {top_n * 10:,}); "
            "top-N sample is not representative — filter with where_clause and re-run"
        )
    elif distinct == 0:
        envelope["top_values"] = None
        envelope["top_values_skipped_reason"] = "field has zero distinct values"
    return envelope


def _format_bytes(n: float) -> str:
    for unit in ("B", "KB", "MB", "GB", "TB"):
        if n < 1024:
            return f"{n:.1f} {unit}" if n != int(n) else f"{int(n)} {unit}"
        n /= 1024
    return f"{n:.1f} PB"
