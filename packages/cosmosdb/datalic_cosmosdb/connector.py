"""
Azure Cosmos DB for NoSQL connector — wraps ``azure-cosmos``'s async client
with the datalic-db-core unified interface.

Read-only by design: the only data-plane call is ``query_items`` with a query
the Cosmos SQL guard (:mod:`datalic_cosmosdb.read_guard`) approved; the item,
stored-procedure, trigger and UDF APIs are never called.
"""

from __future__ import annotations

import json
import logging
import math
import re
import time
from typing import Any

from datalic_db_core.read_only import READ_ONLY_ERROR_MSG, ReadOnlyViolationError
from datalic_db_core import (
    ColumnInfo,
    ColumnRole,
    DatabaseStats,
    QueryResponse,
    SchemaResponse,
    TableStats,
    classify_result_columns_sql,
    normalize_type,
)
from datalic_db_core.read_guard import ReadOnlyQueryError

from datalic_cosmosdb.authoring import AUTHORING_GUIDANCE
from datalic_cosmosdb.read_guard import CosmosStatement, enforce_read_only_cosmos

logger = logging.getLogger(__name__)

#: Language token reported on every QueryResponse.
QUERY_TYPE = "cosmos_sql"
#: Server-managed item properties dropped from result rows (``_ts`` is kept:
#: it is the item's last-modified epoch and useful to analysis).
SYSTEM_PROPERTIES: frozenset[str] = frozenset({"_rid", "_self", "_etag", "_attachments", "_lsn"})

_CONTAINER_RE = re.compile(r"^[^/\\#?\x00-\x1f]{1,255}$")
_PARAM_RE = re.compile(r"^@[A-Za-z_][A-Za-z0-9_]*$")
_FIELD_RE = re.compile(r"^[^\x00-\x1f]{1,1024}$")
_DIRECTIONS = {"asc": "ASC", "desc": "DESC"}

#: Top-level clauses that make a server-side OFFSET/LIMIT or appended
#: ORDER BY unsafe to compose onto a free-form query.
_NO_SERVER_PAGING = ("OFFSET", "TOP", "GROUP", "DISTINCT")
_NO_APPENDED_SORT = ("ORDER", "GROUP", "DISTINCT", "VALUE", "TOP", "OFFSET")


class CosmosDBConnector:
    """Read-only Azure Cosmos DB for NoSQL connector."""

    database_type = "cosmosdb"
    # Query-writing note db-core hands the query author for this dialect.
    authoring_guidance = AUTHORING_GUIDANCE
    # An object is database.container — no schema level.
    OBJECT_REF_LEVELS = 2

    def __init__(self, config: dict[str, Any], *, client: Any = None) -> None:
        self.config = config
        self._client: Any = client
        self._database_name: str = config.get("database") or ""
        self._default_container: str | None = config.get("container")
        self._sample_size = int(config.get("sample_size", 100))
        # analyze_column falls back to reading at most this many values when
        # the server cannot run a cross-partition GROUP BY / DISTINCT count.
        self._analyze_scan_limit = int(config.get("analyze_scan_limit", 10000))

    # --- Connection ---

    def _build_client(self) -> Any:
        from azure.cosmos.aio import CosmosClient

        options: dict[str, Any] = {"connection_verify": self.config.get("verify_tls", True)}
        if self.config.get("endpoint_discovery") is False:
            # Emulators and private endpoints advertise an address the client
            # cannot reach; pin every request to the configured endpoint.
            options["enable_endpoint_discovery"] = False
        conn_str = self.config.get("connection_string")
        if conn_str:
            return CosmosClient.from_connection_string(conn_str, **options)
        endpoint = self.config.get("endpoint")
        key = self.config.get("key")
        if not endpoint or not key:
            raise ValueError("Cosmos DB needs 'endpoint' + 'key' or a 'connection_string'")
        return CosmosClient(endpoint, credential=key, **options)

    def _db(self) -> Any:
        if not self._database_name:
            raise ValueError("Cosmos DB config needs 'database'")
        return self._client.get_database_client(self._database_name)

    async def _ensure(self) -> Any:
        if self._client is None:
            self._client = self._build_client()
        return self._client

    async def connect(self) -> None:
        """Create the client and verify the database is readable."""
        await self._ensure()
        await self._db().read()

    async def disconnect(self) -> None:
        """Close the client's HTTP session."""
        if self._client is not None:
            await self._client.close()
            self._client = None

    async def test_connection(self) -> bool:
        """Return True when the configured database answers a read."""
        try:
            await self.connect()
            return True
        except Exception as e:
            logger.warning("[cosmosdb.test_connection] connection failed: %s", e, exc_info=True)
            return False

    # --- Helpers ---

    def _container_name(self, name: str | None) -> str:
        name = name or self._default_container
        if not name:
            raise ValueError(
                "Cosmos DB query needs a container: pass {\"container\": \"<name>\", "
                "\"query\": \"SELECT ...\"} or set 'container' in the connection config"
            )
        prefix = f"{self._database_name}."
        if name.startswith(prefix):
            name = name[len(prefix):]
        if not _CONTAINER_RE.match(name) or name != name.strip():
            raise ValueError(f"invalid container name: {name!r}")
        return name

    async def _container(self, name: str | None) -> Any:
        await self._ensure()
        return self._db().get_container_client(self._container_name(name))

    async def _query(
        self,
        container: Any,
        text: str,
        parameters: list[dict[str, Any]] | None = None,
        *,
        partition_key: Any = None,
        limit: int | None = None,
        timeout: float | None = None,
    ) -> list[Any]:
        """Run an already-guarded query; stop after ``limit`` items."""
        kwargs: dict[str, Any] = {"query": text}
        if parameters:
            kwargs["parameters"] = parameters
        if partition_key is not None:
            kwargs["partition_key"] = partition_key
        if limit is not None:
            kwargs["max_item_count"] = max(1, min(limit, 1000))
        if timeout:
            kwargs["timeout"] = timeout
        items: list[Any] = []
        async for item in container.query_items(**kwargs):
            items.append(item)
            if limit is not None and len(items) >= limit:
                break
        return items

    async def _scalar(self, container: Any, text: str, timeout: float | None = None) -> Any:
        enforce_read_only_cosmos(text)
        items = await self._query(container, text, timeout=timeout)
        return items[0] if items else None

    @staticmethod
    def _field_expr(field: str, alias: str = "c") -> str:
        """``a.b`` → ``c["a"]["b"]`` with JSON-escaped property names."""
        if not isinstance(field, str) or not _FIELD_RE.match(field):
            raise ValueError(f"invalid field path: {field!r}")
        parts = field.split(".")
        if any(not p for p in parts):
            raise ValueError(f"invalid field path: {field!r}")
        return alias + "".join(f"[{json.dumps(p)}]" for p in parts)

    @staticmethod
    def _check_parameters(parameters: Any) -> list[dict[str, Any]]:
        if parameters is None:
            return []
        if not isinstance(parameters, list):
            raise ValueError("'parameters' must be a list of {\"name\": \"@p\", \"value\": ...}")
        for p in parameters:
            if not isinstance(p, dict) or set(p) != {"name", "value"}:
                raise ValueError(f"each parameter is {{\"name\", \"value\"}}; got {p!r}")
            if not isinstance(p["name"], str) or not _PARAM_RE.match(p["name"]):
                raise ValueError(f"invalid parameter name {p['name']!r} (expected @name)")
        return parameters

    def _parse_payload(self, query: Any) -> tuple[str | None, CosmosStatement, list, Any]:
        """Split a payload into (container, approved statement, parameters, pk)."""
        if isinstance(query, dict):
            unknown = set(query) - {"container", "query", "parameters", "partition_key"}
            if unknown:
                raise ReadOnlyQueryError(
                    f"Cosmos DB read-only guard: unknown key(s) {sorted(unknown)}; allowed: "
                    "container, query, parameters, partition_key"
                )
            stmt = enforce_read_only_cosmos(query.get("query"))
            return (
                query.get("container"), stmt,
                self._check_parameters(query.get("parameters")), query.get("partition_key"),
            )
        if isinstance(query, str):
            stripped = query.strip()
            if stripped.startswith("{"):
                try:
                    parsed = json.loads(stripped)
                except json.JSONDecodeError as e:
                    raise ReadOnlyQueryError(
                        f"Cosmos DB read-only guard: payload is not valid JSON ({e.msg})"
                    ) from e
                return self._parse_payload(parsed)
            return None, enforce_read_only_cosmos(query), [], None
        raise ReadOnlyQueryError(
            f"Cosmos DB read-only guard: query must be a string or object; got {type(query).__name__}"
        )

    # --- Schema ---

    async def list_tables(self, schema: str | None = None) -> list[dict[str, str]]:
        """Containers of the configured database."""
        await self._ensure()
        names = [c["id"] async for c in self._db().list_containers()]
        return [
            {"name": n, "schema": self._database_name,
             "fully_qualified": f"{self._database_name}.{n}"}
            for n in sorted(names)
        ]

    async def _partition_key_fields(self, container: Any) -> list[str]:
        props = await container.read()
        paths = (props.get("partitionKey") or {}).get("paths") or []
        return [p.strip("/").replace("/", ".") for p in paths if p.strip("/")]

    async def describe_table(self, table: str, schema: str | None = None) -> SchemaResponse:
        """Infer fields from a sample; ``id`` and the partition key are the key."""
        container = await self._container(table)
        pk_fields = await self._partition_key_fields(container)
        text = f"SELECT TOP {int(self._sample_size)} * FROM c"
        enforce_read_only_cosmos(text)
        docs = await self._query(container, text, limit=self._sample_size)
        fields: dict[str, dict[str, Any]] = {}
        for doc in docs:
            if isinstance(doc, dict):
                _extract_fields(_strip_system(doc), fields)
        key_names = ["id"] + [f for f in pk_fields if f != "id"]
        columns: list[ColumnInfo] = []
        for name in key_names:
            native = _field_native_type(fields.get(name, {}).get("types", {"string"}))
            columns.append(ColumnInfo(
                name=name, data_type=_normalize(native), native_type=native,
                nullable=False, primary_key=True,
            ))
        for name, info in sorted(fields.items()):
            if name in key_names:
                continue
            native = _field_native_type(info["types"])
            columns.append(ColumnInfo(
                name=name, data_type=_normalize(native), native_type=native,
                nullable=info["null"] > 0 or info["count"] < len(docs),
            ))
        return SchemaResponse(
            name=self._container_name(table), database_type=self.database_type,
            columns=columns, row_count=await self.count_rows(table), table_type="CONTAINER",
        )

    # --- Query ---

    async def execute_query(self, *args: Any, **kwargs: Any) -> QueryResponse:
        """Legacy alias for :meth:`execute`."""
        return await self.execute(*args, **kwargs)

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
        """Run one guard-approved Cosmos SQL ``SELECT``."""
        start = time.perf_counter()
        container_name, stmt, parameters, partition_key = self._parse_payload(query)
        direction = (order_dir or "asc").lower()
        if direction not in _DIRECTIONS:
            raise ValueError(f"unknown sort direction: {order_dir!r} (expected 'asc' or 'desc')")
        text = stmt.text
        if order_by:
            if any(stmt.has_top_level(k) for k in _NO_APPENDED_SORT):
                raise ValueError(
                    "a grid sort cannot be added to a Cosmos query that already has "
                    "ORDER BY / GROUP BY / DISTINCT / VALUE / TOP / OFFSET — put the "
                    "ORDER BY in the query"
                )
            alias = stmt.from_alias() or "c"
            text = f"{text} ORDER BY {self._field_expr(order_by, alias)} {_DIRECTIONS[direction]}"
        skip_client_side = 0
        if offset:
            if any(stmt.has_top_level(k) for k in _NO_SERVER_PAGING):
                skip_client_side = int(offset)
            else:
                text = f"{text} OFFSET {int(offset)} LIMIT {int(max_rows) + 1}"
        # The composed text is re-checked: what is sent is what was approved.
        enforce_read_only_cosmos(text)

        container = await self._container(container_name)
        items = await self._query(
            container, text, parameters, partition_key=partition_key,
            limit=skip_client_side + max_rows + 1,
            timeout=float(timeout_seconds) if timeout_seconds else None,
        )
        items = items[skip_client_side:]
        truncated = len(items) > max_rows
        rows = [_row_of(item) for item in items[:max_rows]]
        elapsed = int((time.perf_counter() - start) * 1000)
        return QueryResponse(
            columns=_columns_of(rows), rows=rows, row_count=len(rows),
            execution_time_ms=elapsed, database_type=self.database_type,
            query=text, query_type=QUERY_TYPE, truncated=truncated,
        )

    # --- Browse / sample / count ---

    async def sample(self, table: str, limit: int = 5) -> QueryResponse:
        """First ``limit`` items (Cosmos has no random sampling clause)."""
        return await self.read_rows(table, limit=limit)

    async def read_rows(
        self,
        table: str,
        limit: int,
        offset: int = 0,
        order_by: str | None = None,
        order_dir: str = "asc",
    ) -> QueryResponse:
        """Deterministic page ordered by ``id`` (or ``order_by``)."""
        direction = (order_dir or "asc").lower()
        if direction not in _DIRECTIONS:
            raise ValueError(f"unknown sort direction: {order_dir!r} (expected 'asc' or 'desc')")
        sort = self._field_expr(order_by or "id")
        text = (
            f"SELECT * FROM c ORDER BY {sort} {_DIRECTIONS[direction]} "
            f"OFFSET {int(offset)} LIMIT {int(limit)}"
        )
        enforce_read_only_cosmos(text)
        container = await self._container(table)
        rows = [_row_of(i) for i in await self._query(container, text, limit=int(limit))]
        return QueryResponse(
            columns=_columns_of(rows), rows=rows, row_count=len(rows),
            database_type=self.database_type, query=text, query_type=QUERY_TYPE,
        )

    async def count_rows(self, table: str, schema: str | None = None) -> int:
        """Exact item count (``SELECT VALUE COUNT(1)``)."""
        container = await self._container(table)
        return int(await self._scalar(container, "SELECT VALUE COUNT(1) FROM c") or 0)

    # --- analyze_column ---

    async def analyze_column(
        self,
        table: str,
        column: str,
        where_clause: str | None = None,
        top_n: int = 10,
        schema: str | None = None,
    ) -> dict[str, Any]:
        """Single-field profile computed with Cosmos SQL aggregates.

        ``where_clause`` is a Cosmos SQL boolean expression over the alias
        ``c`` (e.g. ``c.status = 'x'``); the composed query passes the read
        guard. Counts, min, max, mean and stddev (from ``AVG(x*x)``) are
        server-side ``SELECT VALUE`` aggregates. Top values use ``GROUP BY``;
        when the account rejects a cross-partition ``GROUP BY`` (or the
        DISTINCT count subquery), those two figures fall back to reading at
        most ``analyze_scan_limit`` values. ``schema`` is ignored.
        """
        if isinstance(top_n, bool) or not isinstance(top_n, int) or not 1 <= top_n <= 100:
            raise ValueError(f"top_n must be in [1, 100]; got {top_n!r}")
        f = self._field_expr(column)
        container = await self._container(table)
        base = [f"({where_clause})"] if where_clause else []
        if where_clause:
            enforce_read_only_cosmos(f"SELECT VALUE COUNT(1) FROM c WHERE ({where_clause})")

        def where(*extra: str) -> str:
            conds = base + list(extra)
            return f" WHERE {' AND '.join(conds)}" if conds else ""

        present = (f"IS_DEFINED({f})", f"NOT IS_NULL({f})")
        row_count = int(await self._scalar(container, f"SELECT VALUE COUNT(1) FROM c{where()}") or 0)
        non_null = int(await self._scalar(
            container, f"SELECT VALUE COUNT(1) FROM c{where(*present)}") or 0)
        first = await self._scalar(container, f"SELECT TOP 1 VALUE {f} FROM c{where(*present)}")
        inferred = _inferred_type(first)
        schema_type = _native_type(first) if first is not None else None

        min_v = await self._scalar(container, f"SELECT VALUE MIN({f}) FROM c{where(*present)}")
        max_v = await self._scalar(container, f"SELECT VALUE MAX({f}) FROM c{where(*present)}")
        mean = stddev = None
        if inferred == "numeric":
            numeric = (f"IS_NUMBER({f})",)
            n_num = int(await self._scalar(
                container, f"SELECT VALUE COUNT(1) FROM c{where(*numeric)}") or 0)
            avg = await self._scalar(container, f"SELECT VALUE AVG({f}) FROM c{where(*numeric)}")
            avg_sq = await self._scalar(
                container, f"SELECT VALUE AVG({f} * {f}) FROM c{where(*numeric)}")
            mean = float(avg) if avg is not None else None
            if mean is not None and avg_sq is not None and n_num > 1:
                pop_var = max(float(avg_sq) - mean * mean, 0.0)
                stddev = math.sqrt(pop_var * n_num / (n_num - 1))

        top_values, distinct = await self._top_values(container, f, where(*present), top_n)

        null_count = max(row_count - non_null, 0)
        envelope: dict[str, Any] = {
            "row_count": row_count,
            "non_null_count": non_null,
            "null_count": null_count,
            "null_rate": (null_count / row_count) if row_count else 0.0,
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

    async def _top_values(
        self, container: Any, f: str, where_sql: str, top_n: int,
    ) -> tuple[list[dict[str, Any]], int]:
        """(top values, distinct count) — server-side first, bounded scan fallback."""
        try:
            distinct_q = f"SELECT VALUE COUNT(1) FROM (SELECT DISTINCT VALUE {f} FROM c{where_sql})"
            distinct = int(await self._scalar(container, distinct_q) or 0)
            group_q = f"SELECT {f} AS v, COUNT(1) AS n FROM c{where_sql} GROUP BY {f}"
            enforce_read_only_cosmos(group_q)
            groups = await self._query(container, group_q, limit=self._analyze_scan_limit)
            groups.sort(key=lambda g: -int(g.get("n") or 0))
            return [{"value": g.get("v"), "count": int(g.get("n") or 0)} for g in groups[:top_n]], distinct
        except ReadOnlyQueryError:
            raise
        except Exception as e:
            logger.warning(
                "[cosmosdb.analyze_column] server-side GROUP BY / DISTINCT failed; "
                "counting at most %d scanned values instead: %s",
                self._analyze_scan_limit, e, exc_info=True,
            )
        scan_q = f"SELECT VALUE {f} FROM c{where_sql}"
        enforce_read_only_cosmos(scan_q)
        values = await self._query(container, scan_q, limit=self._analyze_scan_limit)
        counts: dict[str, list[Any]] = {}
        for v in values:
            key = json.dumps(v, sort_keys=True, default=str)
            if key in counts:
                counts[key][1] += 1
            else:
                counts[key] = [v, 1]
        ranked = sorted(counts.values(), key=lambda kv: -kv[1])[:top_n]
        return [{"value": v, "count": n} for v, n in ranked], len(counts)

    # --- Metadata ---

    async def get_version(self) -> str:
        """Service name plus the gateway version the account reports."""
        await self._ensure()
        headers: dict[str, str] = {}
        await self._db().read(response_hook=lambda h, _r: headers.update(dict(h)))
        gateway = headers.get("x-ms-gatewayversion") or headers.get("x-ms-serviceversion")
        return f"Azure Cosmos DB for NoSQL{f' (gateway {gateway})' if gateway else ''}"

    async def get_database_stats(self) -> DatabaseStats:
        """Container count for the configured database."""
        tables = await self.list_tables()
        return DatabaseStats(
            database_name=self._database_name, database_type=self.database_type,
            version=await self.get_version(), table_count=len(tables),
        )

    async def get_table_stats(self, table: str, schema: str | None = None) -> TableStats:
        """Item count plus storage usage from the container quota headers."""
        container = await self._container(table)
        headers: dict[str, str] = {}
        await container.read(
            populate_quota_info=True, response_hook=lambda h, _r: headers.update(dict(h)),
        )
        usage = _parse_usage(headers.get("x-ms-resource-usage", ""))
        size_kb = usage.get("documentsSize")
        return TableStats(
            name=self._container_name(table),
            row_count=await self.count_rows(table),
            total_size=f"{size_kb} KB" if size_kb is not None else None,
            total_size_bytes=size_kb * 1024 if size_kb is not None else None,
            extra={k: v for k, v in usage.items() if k != "documentsSize"} or None,
        )

    # --- Result classification / access control ---

    def classify_result_columns(self, columns: list[Any], rows: list[list[Any]]) -> list[ColumnRole]:
        """Delegate to the SQL-family default (id / *_id → identifier)."""
        return classify_result_columns_sql(columns, rows)

    def enforce_read_only(self, query: Any) -> None:
        """Raise ReadOnlyViolationError for anything the read guard refuses."""
        try:
            self._parse_payload(query)
        except ReadOnlyQueryError as e:
            raise ReadOnlyViolationError(READ_ONLY_ERROR_MSG) from e

    async def introspect_scope(self) -> dict:
        """The configured database and its containers."""
        tables = await self.list_tables()
        return {
            "databases": [{
                "name": self._database_name, "schema_count": 1, "table_count": len(tables),
            }],
            "objects": [
                {
                    "database": self._database_name, "schema": None, "name": t["name"],
                    "object_type": "container", "is_writable_target": False,
                    "is_federation_route": False,
                }
                for t in tables
            ],
        }


# --- Helpers ---

def _strip_system(doc: dict[str, Any]) -> dict[str, Any]:
    return {k: v for k, v in doc.items() if k not in SYSTEM_PROPERTIES}


def _row_of(item: Any) -> dict[str, Any]:
    """One result item as a row; ``SELECT VALUE`` scalars land in ``value``."""
    if isinstance(item, dict):
        return _strip_system(item)
    return {"value": item}


def _columns_of(rows: list[dict[str, Any]]) -> list[str]:
    seen: dict[str, None] = {}
    for row in rows:
        for key in row:
            seen.setdefault(key, None)
    return list(seen)


def _native_type(value: Any) -> str:
    """JSON type name of a value as Cosmos stores it."""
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
    if isinstance(value, dict):
        return "object"
    if isinstance(value, list):
        return "array"
    return type(value).__name__


_NORMALIZED_OVERRIDES = {"double": "float", "null": "unknown", "mixed": "unknown"}


def _normalize(native: str) -> str:
    return _NORMALIZED_OVERRIDES.get(native) or normalize_type(native)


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


def _field_native_type(types: set[str]) -> str:
    real = set(types) - {"null"}
    if not real:
        return "null"
    if len(real) == 1:
        return next(iter(real))
    return "mixed"


def _extract_fields(doc: dict[str, Any], fields: dict[str, dict[str, Any]], prefix: str = "") -> None:
    for key, value in doc.items():
        name = f"{prefix}.{key}" if prefix else key
        info = fields.setdefault(name, {"types": set(), "null": 0, "count": 0})
        info["count"] += 1
        info["types"].add(_native_type(value))
        if value is None:
            info["null"] += 1
        if isinstance(value, dict) and not prefix:
            _extract_fields(value, fields, name)


def _parse_usage(header: str) -> dict[str, int]:
    """``documentsSize=12;documentsCount=40;…`` → dict of ints."""
    out: dict[str, int] = {}
    for part in header.split(";"):
        if "=" in part:
            k, _, v = part.partition("=")
            try:
                out[k.strip()] = int(v)
            except ValueError:
                logger.debug("[cosmosdb] non-integer usage entry %r", part)
    return out
