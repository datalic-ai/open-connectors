"""ArangoDB connector — read-only AQL over the ArangoDB HTTP API.

Talks to the server with ``httpx`` (``/_db/<db>/_api/cursor`` for AQL,
``/_api/collection`` / ``/_api/gharial`` / ``/_api/index`` for the
catalog). Every user query passes the AQL read guard
(:mod:`datalic_arangodb.read_guard`) before it is sent. Native AQL
composed here (paging wrappers, profiling) binds collection names and
attribute paths as bind parameters (``@@coll`` / ``d.@attr``) instead of
interpolating them.
"""

from __future__ import annotations

import base64
import json
import logging
import time
from datetime import date, datetime
from decimal import Decimal
from typing import Any
from urllib.parse import quote

import httpx

from datalic_arangodb.read_guard import enforce_read_only_aql as _read_only_guard
from datalic_arangodb.authoring import AUTHORING_GUIDANCE
from datalic_arangodb.read_guard import (
    enforce_filter_expression,
    enforce_read_only_aql,
    split_with_prefix,
)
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

logger = logging.getLogger(__name__)

QUERY_TYPE = "aql"
_COLLECTION_TYPES = {2: "document", 3: "edge"}
_SORT_DIRS = {"asc": "ASC", "desc": "DESC"}


class ArangoQueryError(RuntimeError):
    """The server rejected an AQL request (syntax, missing collection, ...)."""


class ArangoDBConnector:
    """Read-only ArangoDB connector (collections are tables, AQL is the language)."""

    database_type = "arangodb"
    #: This dialect's read guard, for db-core's ``enforce_read_only_native`` (the app and the SDK
    #: governance check query text with it before it reaches the connection).
    read_only_guard = staticmethod(_read_only_guard)
    authoring_guidance = AUTHORING_GUIDANCE
    # An ArangoDB object is database.collection — there is no schema level.
    OBJECT_REF_LEVELS = 2

    def __init__(
        self, config: dict[str, Any], *, transport: httpx.AsyncBaseTransport | None = None,
    ) -> None:
        self.config = config
        self._transport = transport
        self._client: httpx.AsyncClient | None = None
        self._db_name: str = config.get("database") or "_system"
        self._sample_size = int(config.get("sample_size", 100))
        self._timeout = float(config.get("timeout_seconds", 30))

    # --- Connection ---

    def _base_url(self) -> str:
        url = self.config.get("url") or self.config.get("endpoint")
        if url:
            return str(url).rstrip("/")
        scheme = "https" if self.config.get("ssl") or self.config.get("tls") else "http"
        host = self.config.get("host", "localhost")
        port = int(self.config.get("port", 8529))
        return f"{scheme}://{host}:{port}"

    def _auth_headers(self) -> dict[str, str]:
        token = self.config.get("token") or self.config.get("jwt")
        if token:
            return {"Authorization": f"bearer {token}"}
        user = self.config.get("username") or self.config.get("user")
        if user:
            password = self.config.get("password") or ""
            raw = f"{user}:{password}".encode()
            return {"Authorization": "Basic " + base64.b64encode(raw).decode()}
        return {}

    async def connect(self) -> None:
        """Open the HTTP client and verify the database answers."""
        if self._client is not None:
            return
        kwargs: dict[str, Any] = {
            "base_url": self._base_url(),
            "headers": self._auth_headers(),
            "timeout": self._timeout,
            "verify": bool(self.config.get("verify_ssl", True)),
        }
        if self._transport is not None:
            kwargs["transport"] = self._transport
        self._client = httpx.AsyncClient(**kwargs)
        try:
            await self._get(self._db_path("/_api/version"))
        except Exception:
            await self.disconnect()
            raise

    async def disconnect(self) -> None:
        """Close the HTTP client."""
        if self._client is not None:
            await self._client.aclose()
            self._client = None

    async def test_connection(self) -> bool:
        """Return True when the database answers a version request."""
        try:
            await self.connect()
            await self._get(self._db_path("/_api/version"))
            return True
        except Exception as e:
            logger.warning("[arangodb.test_connection] failed: %s", e, exc_info=True)
            return False

    # --- HTTP helpers ---

    def _db_path(self, path: str) -> str:
        return f"/_db/{quote(self._db_name, safe='')}{path}"

    async def _ensure(self) -> httpx.AsyncClient:
        if self._client is None:
            await self.connect()
        assert self._client is not None
        return self._client

    @staticmethod
    def _decode(resp: httpx.Response) -> dict[str, Any]:
        try:
            body = resp.json()
        except ValueError as e:
            raise ArangoQueryError(
                f"ArangoDB returned non-JSON (HTTP {resp.status_code}): {resp.text[:200]}"
            ) from e
        if resp.status_code >= 400 or (isinstance(body, dict) and body.get("error") is True):
            msg = body.get("errorMessage") if isinstance(body, dict) else None
            raise ArangoQueryError(f"ArangoDB error (HTTP {resp.status_code}): {msg or body}")
        return body

    async def _get(self, path: str, params: dict[str, Any] | None = None) -> dict[str, Any]:
        client = await self._ensure()
        return self._decode(await client.get(path, params=params))

    async def _post(self, path: str, body: dict[str, Any]) -> dict[str, Any]:
        client = await self._ensure()
        return self._decode(await client.post(path, json=body))

    async def _cursor(
        self, aql: str, bind_vars: dict[str, Any] | None = None, *,
        batch_size: int = 1000, timeout_seconds: int | None = None,
    ) -> tuple[list[Any], bool]:
        """Run one AQL query; return (first batch, has_more). Frees the cursor."""
        body: dict[str, Any] = {"query": aql, "batchSize": max(1, int(batch_size))}
        if bind_vars:
            body["bindVars"] = bind_vars
        if timeout_seconds:
            body["options"] = {"maxRuntime": float(timeout_seconds)}
        data = await self._post(self._db_path("/_api/cursor"), body)
        result = list(data.get("result") or [])
        has_more = bool(data.get("hasMore"))
        cursor_id = data.get("id")
        if has_more and cursor_id:
            client = await self._ensure()
            try:
                await client.delete(self._db_path(f"/_api/cursor/{quote(str(cursor_id), safe='')}"))
            except httpx.HTTPError as e:
                logger.warning("[arangodb.cursor] could not free cursor %s: %s", cursor_id, e,
                               exc_info=True)
        return result, has_more

    async def _all(self, aql: str, bind_vars: dict[str, Any] | None = None) -> list[Any]:
        rows, _ = await self._cursor(aql, bind_vars, batch_size=10_000)
        return rows

    # --- Schema ---

    async def _collections(self) -> list[dict[str, Any]]:
        data = await self._get(self._db_path("/_api/collection"), {"excludeSystem": "true"})
        return [c for c in data.get("result") or [] if not c.get("isSystem")]

    async def list_tables(self, schema: str | None = None) -> list[dict[str, Any]]:
        """Return document and edge collections, database-qualified."""
        out = []
        for c in sorted(await self._collections(), key=lambda c: c.get("name", "")):
            name = c.get("name", "")
            out.append({
                "name": name,
                "schema": self._db_name,
                "fully_qualified": f"{self._db_name}.{name}",
                "type": _COLLECTION_TYPES.get(int(c.get("type", 2)), "document"),
            })
        return out

    async def list_graphs(self) -> list[dict[str, Any]]:
        """Return named graphs with their edge definitions."""
        data = await self._get(self._db_path("/_api/gharial"))
        graphs = []
        for g in data.get("graphs") or []:
            graphs.append({
                "name": g.get("name") or g.get("_key"),
                "edge_definitions": g.get("edgeDefinitions") or [],
                "orphan_collections": g.get("orphanCollections") or [],
            })
        return graphs

    def _collection_name(self, table: str) -> str:
        """Strip one leading ``<database>.`` qualifier (the list_tables form)."""
        if not isinstance(table, str) or not table.strip():
            raise ValueError(f"invalid collection name: {table!r}")
        prefix = f"{self._db_name}."
        name = table[len(prefix):] if table.startswith(prefix) else table
        if name.startswith("_"):
            raise ValueError(f"system collections are not readable here: {name!r}")
        return name

    async def describe_table(self, table: str, schema: str | None = None) -> SchemaResponse:
        """Infer attributes by sampling documents (union of keys, 1 level nested)."""
        coll = self._collection_name(table)
        docs = await self._all(
            "FOR d IN @@c LIMIT @n RETURN d", {"@c": coll, "n": self._sample_size},
        )
        fields: dict[str, dict[str, Any]] = {}
        for doc in docs:
            if isinstance(doc, dict):
                _extract_fields(doc, fields)
        columns = [ColumnInfo(name="_key", data_type="string", native_type="string",
                              nullable=False, primary_key=True)]
        for name in sorted(fields):
            if name == "_key":
                continue
            info = fields[name]
            native = _native_type_label(info["types"])
            columns.append(ColumnInfo(
                name=name, data_type=normalize_type(native), native_type=native,
                nullable=info["nulls"] > 0 or info["count"] < len(docs),
            ))
        return SchemaResponse(
            name=coll, database_type=self.database_type, columns=columns,
            row_count=await self.count_rows(coll), table_type="COLLECTION",
        )

    # --- Query ---

    @staticmethod
    def _split_payload(query: Any) -> tuple[str, dict[str, Any]]:
        """Accept an AQL string or {"query": ..., "bindVars": {...}}."""
        if isinstance(query, str):
            stripped = query.strip()
            if stripped.startswith("{"):
                try:
                    parsed = json.loads(stripped)
                except json.JSONDecodeError as e:
                    raise ValueError(f"AQL payload looks like JSON but does not parse: {e}") from e
                return ArangoDBConnector._split_payload(parsed)
            return query, {}
        if isinstance(query, dict):
            aql = query.get("query")
            bind = query.get("bindVars", query.get("bind_vars")) or {}
            if not isinstance(aql, str):
                raise ValueError('AQL payload must carry the query text under "query"')
            if not isinstance(bind, dict):
                raise ValueError('"bindVars" must be a JSON object')
            return aql, bind
        raise ValueError(
            f"ArangoDB expects an AQL string or {{query, bindVars}}; got {type(query).__name__}"
        )

    async def execute_query(self, *args: Any, **kwargs: Any) -> QueryResponse:
        """Legacy alias for :meth:`execute`."""
        return await self.execute(*args, **kwargs)

    async def execute(
        self, query: str | dict | list, max_rows: int = 1000, timeout_seconds: int | None = None,
        order_by: str | None = None, order_dir: str = "asc", offset: int = 0,
        cursor: str | None = None,
    ) -> QueryResponse:
        """Run a read-only AQL query and return tabular rows."""
        aql, bind = self._split_payload(query)
        aql = enforce_read_only_aql(aql)
        direction = _sort_dir(order_dir)
        to_run, run_bind = aql, dict(bind)
        if order_by or offset:
            prefix, body = split_with_prefix(aql)
            run_bind["dlOff"] = int(offset)
            run_bind["dlN"] = int(max_rows) + 1
            sort = ""
            if order_by:
                attr_binds = _attr_bind_path(order_by, "dlOb")
                run_bind.update(attr_binds[1])
                sort = f"SORT dl_row{attr_binds[0]} {direction} "
            to_run = (
                f"{prefix} FOR dl_row IN ({body}) {sort}"
                f"LIMIT @dlOff, @dlN RETURN dl_row"
            ).strip()
        start = time.perf_counter()
        raw, has_more = await self._cursor(
            to_run, run_bind, batch_size=int(max_rows) + 1, timeout_seconds=timeout_seconds,
        )
        elapsed = int((time.perf_counter() - start) * 1000)
        truncated = has_more or len(raw) > max_rows
        rows = [_to_row(r) for r in raw[:max_rows]]
        return QueryResponse(
            columns=_columns_of(rows), rows=rows, row_count=len(rows),
            execution_time_ms=elapsed, database_type=self.database_type,
            query=aql, query_type=QUERY_TYPE, truncated=truncated,
        )

    async def count_query(self, query: str | dict | list) -> int:
        """Exact row count of a read query (wrapped in ``LENGTH((<q>))``)."""
        aql, bind = self._split_payload(query)
        aql = enforce_read_only_aql(aql)
        prefix, body = split_with_prefix(aql)
        rows = await self._all(f"{prefix} RETURN LENGTH(({body}))".strip(), bind)
        return int(rows[0]) if rows else 0

    async def sample(self, table: str, limit: int = 5) -> QueryResponse:
        """Random sample of documents (``SORT RAND()``)."""
        coll = self._collection_name(table)
        rows = await self._all(
            "FOR d IN @@c SORT RAND() LIMIT @n RETURN d", {"@c": coll, "n": int(limit)},
        )
        data = [_to_row(r) for r in rows]
        return QueryResponse(columns=_columns_of(data), rows=data, row_count=len(data),
                             database_type=self.database_type, query_type=QUERY_TYPE)

    async def read_rows(
        self, table: str, limit: int, offset: int = 0,
        order_by: str | None = None, order_dir: str = "asc",
    ) -> QueryResponse:
        """Deterministic page of documents ordered by ``_key`` or ``order_by``."""
        coll = self._collection_name(table)
        direction = _sort_dir(order_dir)
        path, binds = _attr_bind_path(order_by or "_key", "ob")
        binds.update({"@c": coll, "off": int(offset), "n": int(limit)})
        rows = await self._all(
            f"FOR d IN @@c SORT d{path} {direction} LIMIT @off, @n RETURN d", binds,
        )
        data = [_to_row(r) for r in rows]
        return QueryResponse(columns=_columns_of(data), rows=data, row_count=len(data),
                             database_type=self.database_type, query_type=QUERY_TYPE)

    async def count_rows(self, table: str, schema: str | None = None) -> int:
        """Exact document count from the collection count endpoint."""
        coll = self._collection_name(table)
        data = await self._get(self._db_path(f"/_api/collection/{quote(coll, safe='')}/count"))
        return int(data.get("count") or 0)

    # --- analyze_column ---

    async def analyze_column(
        self,
        table: str,
        column: str,
        where_clause: str | None = None,
        top_n: int = 10,
        schema: str | None = None,
    ) -> dict[str, Any]:
        """Single-attribute profile computed in AQL (COLLECT AGGREGATE).

        ``column`` is an attribute path (``a.b`` for nested). ``where_clause``
        is an AQL boolean expression over the document variable ``d``
        (``d.status == "active"``) and must not contain clauses. ``schema``
        is accepted for the shared protocol and ignored.
        """
        coll = self._collection_name(table)
        if not isinstance(column, str) or not column.strip():
            raise ValueError(f"invalid attribute path: {column!r}")
        if isinstance(top_n, bool) or not isinstance(top_n, int) or not 1 <= top_n <= 100:
            raise ValueError(f"top_n must be in [1, 100]; got {top_n!r}")
        filt = ""
        if where_clause:
            filt = f"FILTER ({enforce_filter_expression(where_clause)})"
        path, binds = _attr_bind_path(column, "col")
        binds.update({"@c": coll, "top": int(top_n)})
        base = f"FOR d IN @@c {filt} LET v = d{path}"
        probe = f"FIRST((FOR d IN @@c {filt} LET v = d{path} FILTER v != null LIMIT 1 RETURN v))"
        aql = (
            f"LET core = FIRST(({base} COLLECT AGGREGATE row_count = COUNT(1), "
            f"non_null = SUM(v == null ? 0 : 1), mn = MIN(v), mx = MAX(v), "
            f"avg = AVERAGE(IS_NUMBER(v) ? v : null), "
            f"sd = STDDEV_SAMPLE(IS_NUMBER(v) ? v : null) "
            f"RETURN {{row_count, non_null, mn, mx, avg, sd}})) "
            f"LET dc = FIRST(({base} FILTER v != null COLLECT val = v "
            f"COLLECT AGGREGATE k = COUNT(1) RETURN k)) "
            f"LET top = ({base} FILTER v != null COLLECT val = v WITH COUNT INTO n "
            f"SORT n DESC LIMIT @top RETURN {{value: val, count: n}}) "
            f"LET probe = {probe} "
            f"RETURN {{core, dc, top, probe, ptype: TYPENAME(probe)}}"
        )
        # The composed text embeds the caller's filter: guard it as a whole.
        enforce_read_only_aql(aql)
        result = await self._all(aql, binds)
        out = result[0] if result else {}
        core = out.get("core") or {}
        row_count = int(core.get("row_count") or 0)
        non_null = int(core.get("non_null") or 0)
        distinct = int(out.get("dc") or 0)
        probe_val = out.get("probe")
        inferred = _inferred_type(probe_val)
        top_values: list[dict[str, Any]] | None = [
            {"value": _json_safe(t.get("value")), "count": int(t.get("count") or 0)}
            for t in out.get("top") or []
        ]
        null_count = max(row_count - non_null, 0)
        envelope: dict[str, Any] = {
            "row_count": row_count,
            "non_null_count": non_null,
            "null_count": null_count,
            "null_rate": (null_count / row_count) if row_count else 0.0,
            "distinct_count": distinct,
            "cardinality_ratio": (distinct / row_count) if row_count else 0.0,
            "min": _json_safe(core.get("mn")),
            "max": _json_safe(core.get("mx")),
            "mean": _numeric_or_none(core.get("avg")) if inferred == "numeric" else None,
            "stddev": _numeric_or_none(core.get("sd")) if inferred == "numeric" else None,
            "top_values": top_values,
            "top_values_skipped_reason": None,
            "inferred_type": inferred,
            "schema_type": out.get("ptype") if probe_val is not None else None,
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

    # --- Metadata ---

    async def get_version(self) -> str:
        """Server version string."""
        data = await self._get(self._db_path("/_api/version"))
        return f"ArangoDB {data.get('version', 'unknown')}"

    async def get_database_stats(self) -> DatabaseStats:
        """Database name, version, collection and graph counts."""
        version = await self.get_version()
        collections = await self._collections()
        graphs = await self.list_graphs()
        edges = sum(1 for c in collections if int(c.get("type", 2)) == 3)
        return DatabaseStats(
            database_name=self._db_name, database_type=self.database_type,
            version=version, table_count=len(collections),
            extra={"edge_collections": edges, "graphs": len(graphs)},
        )

    async def get_table_stats(self, table: str, schema: str | None = None) -> TableStats:
        """Document count and storage figures for a collection."""
        coll = self._collection_name(table)
        data = await self._get(self._db_path(f"/_api/collection/{quote(coll, safe='')}/figures"))
        figures = data.get("figures") or {}
        idx = figures.get("indexes") or {}
        size = figures.get("documentsSize")
        return TableStats(
            name=coll, row_count=data.get("count"),
            total_size_bytes=_int_or_none(size),
            index_size_bytes=idx.get("size"),
            extra={"index_count": idx.get("count"), "cache_in_use": figures.get("cacheInUse")},
        )

    async def get_indexes(self, table: str, schema: str | None = None) -> list[IndexInfo]:
        """Indexes on a collection."""
        coll = self._collection_name(table)
        data = await self._get(self._db_path("/_api/index"), {"collection": coll})
        return [
            IndexInfo(
                name=i.get("name") or str(i.get("id")), table=coll,
                columns=list(i.get("fields") or []), index_type=i.get("type", "unknown"),
                unique=bool(i.get("unique")), primary=i.get("type") == "primary",
            )
            for i in data.get("indexes") or []
        ]

    async def explain(self, query: str | dict | list, analyze: bool = False) -> ExplainResult:
        """Execution plan from ``/_api/explain`` (never executes the query)."""
        aql, bind = self._split_payload(query)
        aql = enforce_read_only_aql(aql)
        body: dict[str, Any] = {"query": aql}
        if bind:
            body["bindVars"] = bind
        data = await self._post(self._db_path("/_api/explain"), body)
        plan = data.get("plan") or {}
        return ExplainResult(
            plan_text=json.dumps(plan, indent=2, default=str), plan_json=plan,
            estimated_cost=plan.get("estimatedCost"),
            estimated_rows=plan.get("estimatedNrItems"),
            warnings=[w.get("message", str(w)) for w in data.get("warnings") or []] or None,
        )

    # --- Access control / chart helpers ---

    def classify_result_columns(
        self, columns: list[Any], rows: list[list[Any]],
    ) -> list[ColumnRole]:
        """Delegate to the shared default classification."""
        return classify_result_columns_sql(columns, rows)

    def enforce_read_only(self, query: Any) -> None:
        """Raise ReadOnlyViolationError when ``query`` is not a provable read."""
        try:
            aql, _ = self._split_payload(query)
            enforce_read_only_aql(aql)
        except (ReadOnlyQueryError, ValueError) as e:
            raise ReadOnlyViolationError(READ_ONLY_ERROR_MSG) from e

    async def introspect_scope(self) -> dict:
        """Databases the user can reach; collections and graphs of the configured one."""
        data = await self._get("/_api/database/user")
        db_names = [d for d in data.get("result") or [] if d != "_system"] or [self._db_name]
        tables = await self.list_tables()
        graphs = await self.list_graphs()
        objects: list[dict[str, Any]] = [
            {"database": self._db_name, "schema": None, "name": t["name"],
             "object_type": "edge_collection" if t["type"] == "edge" else "collection",
             "is_writable_target": False, "is_federation_route": False}
            for t in tables
        ] + [
            {"database": self._db_name, "schema": None, "name": g["name"],
             "object_type": "graph", "is_writable_target": False,
             "is_federation_route": False}
            for g in graphs
        ]
        databases = [
            {"name": name, "schema_count": 1,
             "table_count": len(tables) if name == self._db_name else 0}
            for name in db_names
        ]
        return {"databases": databases, "objects": objects}


# --- Helpers ---


def _sort_dir(order_dir: str | None) -> str:
    direction = (order_dir or "asc").lower()
    if direction not in _SORT_DIRS:
        raise ValueError(f"unknown sort direction: {order_dir!r} (expected 'asc' or 'desc')")
    return _SORT_DIRS[direction]


def _attr_bind_path(path: str, prefix: str) -> tuple[str, dict[str, str]]:
    """Turn ``a.b`` into ``.@p0.@p1`` + bind vars, so names are never interpolated."""
    if not isinstance(path, str) or not path.strip():
        raise ValueError(f"invalid attribute path: {path!r}")
    parts = path.split(".")
    if any(not p for p in parts):
        raise ValueError(f"invalid attribute path: {path!r}")
    binds = {f"{prefix}{i}": p for i, p in enumerate(parts)}
    return "".join(f".@{prefix}{i}" for i in range(len(parts))), binds


def _json_safe(value: Any) -> Any:
    if isinstance(value, (datetime, date)):
        return value.isoformat()
    if isinstance(value, Decimal):
        return float(value)
    if isinstance(value, bytes):
        return base64.b64encode(value).decode()
    if isinstance(value, dict):
        return {str(k): _json_safe(v) for k, v in value.items()}
    if isinstance(value, (list, tuple)):
        return [_json_safe(v) for v in value]
    return value


def _to_row(item: Any) -> dict[str, Any]:
    """A document becomes a row; a scalar/array result becomes ``{"value": x}``."""
    if isinstance(item, dict):
        return {str(k): _json_safe(v) for k, v in item.items()}
    return {"value": _json_safe(item)}


def _columns_of(rows: list[dict[str, Any]]) -> list[str]:
    cols: dict[str, None] = {}
    for r in rows:
        for k in r:
            cols.setdefault(k, None)
    return list(cols)


def _value_type(value: Any) -> str:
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
    return "unknown"


def _extract_fields(
    doc: dict[str, Any], fields: dict[str, dict[str, Any]], prefix: str = "",
) -> None:
    for key, value in doc.items():
        name = f"{prefix}.{key}" if prefix else str(key)
        info = fields.setdefault(name, {"types": set(), "nulls": 0, "count": 0})
        info["count"] += 1
        if value is None:
            info["nulls"] += 1
        else:
            info["types"].add(_value_type(value))
        if isinstance(value, dict) and not prefix:
            _extract_fields(value, fields, name)


def _native_type_label(types: set[str]) -> str:
    if not types:
        return "null"
    if types == {"integer", "double"}:
        return "double"
    if len(types) > 1:
        return "mixed"
    return next(iter(types))


def _numeric_or_none(value: Any) -> float | None:
    if value is None or isinstance(value, bool):
        return None
    return float(value)


def _int_or_none(value: Any) -> int | None:
    if isinstance(value, bool) or not isinstance(value, (int, float)):
        return None
    return int(value)


def _inferred_type(value: Any) -> str:
    if value is None:
        return "unknown"
    if isinstance(value, bool):
        return "boolean"
    if isinstance(value, (int, float)):
        return "numeric"
    if isinstance(value, str):
        return "string"
    return "other"
