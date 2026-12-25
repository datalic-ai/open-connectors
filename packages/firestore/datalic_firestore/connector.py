"""
Firestore connector — wraps ``google-cloud-firestore``'s AsyncClient with the
datalic-db-core unified interface.

Read-only by design. Every query the model writes is a JSON structured-query
object (see :mod:`datalic_firestore.authoring`) and passes the allowlist guard
in :mod:`datalic_firestore.read_guard` before the client library sees it. The
connector never calls a write API.
"""

from __future__ import annotations

import base64
import json
import logging
import math
import time
from datetime import date, datetime, timezone
from decimal import Decimal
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

from datalic_firestore.authoring import AUTHORING_GUIDANCE
from datalic_firestore.read_guard import (
    check_collection_path,
    check_field_path,
    check_where,
    enforce_read_only_firestore,
)

logger = logging.getLogger(__name__)

#: Result column carrying the document id (Firestore keeps it outside the data).
ID_COLUMN = "_id"
#: Result column carrying the full document path on collection-group reads,
#: where the id alone is ambiguous across parents.
PATH_COLUMN = "_path"
#: Language token reported on every QueryResponse.
QUERY_TYPE = "firestore_query"
#: Firestore's reserved sort key for the document id.
DOCUMENT_ID_FIELD = "__name__"

_DIRECTIONS = {"asc": "ASCENDING", "desc": "DESCENDING"}

# The query JSON uses Firestore's documented operator spelling (REST / console /
# every non-Python SDK); google-cloud-firestore only accepts the underscore form
# for the two array operators and raises ValueError on the dashed one.
_SDK_OPERATORS = {"array-contains": "array_contains", "array-contains-any": "array_contains_any"}

#: Tagged filter value naming a Firestore timestamp: {"$timestamp": "<ISO-8601>"}.
#: JSON has no timestamp type and a plain string never equals / orders against a
#: stored Timestamp, so without the tag a date-range filter silently matches nothing.
TIMESTAMP_TAG = "$timestamp"

# Firestore value kinds → db-core normalized vocabulary. Kinds normalize_type
# already understands (string, integer, boolean, timestamp, array) are left to it.
_NORMALIZED_OVERRIDES: dict[str, str] = {
    "double": "float",
    "map": "json",
    "geopoint": "json",
    "reference": "string",
    "bytes": "binary",
    "vector": "array",
    "null": "unknown",
    "mixed": "unknown",
}


class FirestoreConnector:
    """Read-only Google Cloud Firestore connector (Native mode)."""

    database_type = "firestore"
    # Query-writing note db-core hands the query author for this dialect.
    authoring_guidance = AUTHORING_GUIDANCE
    # A Firestore object is identified by database + collection path — no
    # schema level.
    OBJECT_REF_LEVELS = 2

    def __init__(self, config: dict[str, Any], *, client: Any = None) -> None:
        self.config = config
        self._client: Any = client
        self._project: str | None = config.get("project_id") or config.get("project")
        self._database: str = config.get("database") or "(default)"
        self._sample_size = int(config.get("sample_size", 100))
        # analyze_column reads at most this many values of the column for
        # distinct / top-N / stddev (count, avg, min and max are exact).
        self._analyze_scan_limit = int(config.get("analyze_scan_limit", 5000))

    # --- Connection ---

    def _build_client(self) -> Any:
        """Construct the AsyncClient from config (credentials / emulator)."""
        from google.cloud.firestore_v1.async_client import AsyncClient

        emulator_host = self.config.get("emulator_host")
        if emulator_host:
            from google.auth.credentials import AnonymousCredentials

            client = AsyncClient(
                project=self._project or "datalic-emulator",
                credentials=AnonymousCredentials(),
                database=self._database,
            )
            # The library reads FIRESTORE_EMULATOR_HOST once in __init__ and
            # keeps it on the instance; setting the attribute routes only this
            # client to the emulator instead of mutating the process env for
            # every other Firestore client in the process.
            client._emulator_host = emulator_host
            return client

        credentials = None
        raw = self.config.get("credentials_json")
        path = self.config.get("credentials_path")
        if raw or path:
            from google.oauth2 import service_account

            if raw:
                info = json.loads(raw) if isinstance(raw, str) else dict(raw)
                credentials = service_account.Credentials.from_service_account_info(info)
            else:
                credentials = service_account.Credentials.from_service_account_file(path)
            if not self._project:
                self._project = credentials.project_id
        elif self.config.get("access_token"):
            # "Sign in with Google": a user OAuth access token (scope datastore or
            # cloud-platform). The host refreshes it; the connector only uses it.
            from google.oauth2.credentials import Credentials as OAuthCredentials

            credentials = OAuthCredentials(token=str(self.config["access_token"]).strip())
            if not self._project:
                raise ValueError("firestore 'access_token' auth needs 'project_id'")
        # No explicit credentials → Application Default Credentials.
        return AsyncClient(
            project=self._project, credentials=credentials, database=self._database,
        )

    async def connect(self) -> None:
        """Create the client and verify it can list collections."""
        if self._client is None:
            self._client = self._build_client()
        async for _ in self._client.collections():
            break

    async def disconnect(self) -> None:
        """Close the client's channel."""
        if self._client is not None:
            close = getattr(self._client, "close", None)
            if close is not None:
                result = close()
                if hasattr(result, "__await__"):
                    await result
            self._client = None

    async def test_connection(self) -> bool:
        """Return True when the project/database answers a collection listing."""
        try:
            await self.connect()
            return True
        except Exception as e:
            logger.warning("[firestore.test_connection] connection failed: %s", e, exc_info=True)
            return False

    async def _ensure(self) -> Any:
        if self._client is None:
            self._client = self._build_client()
        return self._client

    # --- Reference helpers ---

    def _strip_database(self, name: str) -> str:
        """Accept the ``<database>.<collection>`` form list_tables advertises."""
        prefix = f"{self._database}."
        return name[len(prefix):] if name.startswith(prefix) else name

    async def _collection(self, path: str, *, group: bool = False) -> Any:
        client = await self._ensure()
        path = check_collection_path(self._strip_database(path), group=group)
        if group:
            return client.collection_group(path)
        return client.collection(*path.split("/"))

    @staticmethod
    def _compile_where(where: Any) -> Any:
        """Turn a guard-validated ``where`` into a Firestore filter object."""
        from google.cloud.firestore_v1.base_query import And, FieldFilter, Or

        def node(item: Any) -> Any:
            if isinstance(item, list):
                field, op, value = item
                return FieldFilter(field, _SDK_OPERATORS.get(op, op), _filter_value(value))
            if isinstance(item, dict):
                (key, children), = item.items()
                compiled = [node(c) for c in children]
                if key == "and":
                    return And(filters=compiled)
                if key == "or":
                    return Or(filters=compiled)
                raise ValueError(f"unknown composite filter key: {key!r}")
            raise ValueError(f"unknown where node: {item!r}")

        if isinstance(where, list):
            compiled = [node(c) for c in where]
            return compiled[0] if len(compiled) == 1 else And(filters=compiled)
        return node(where)

    async def _build_query(
        self,
        spec: dict[str, Any],
        *,
        order_by: str | None = None,
        order_dir: str = "asc",
        extra_offset: int = 0,
        limit: int | None = None,
    ) -> Any:
        """Compose a Firestore query from a guard-validated spec."""
        query = await self._collection(
            spec["collection"], group=bool(spec.get("collection_group", False)),
        )
        if spec.get("where"):
            query = query.where(filter=self._compile_where(spec["where"]))
        if order_by:
            # An explicit grid sort wins over the query's own order_by.
            query = query.order_by(order_by, direction=_DIRECTIONS[order_dir])
        else:
            for entry in spec.get("order_by") or []:
                if isinstance(entry, str):
                    query = query.order_by(entry)
                else:
                    query = query.order_by(entry[0], direction=_DIRECTIONS[entry[1].lower()])
        if spec.get("select"):
            query = query.select(list(spec["select"]))
        offset = int(spec.get("offset") or 0) + int(extra_offset or 0)
        if offset:
            query = query.offset(offset)
        if limit is not None:
            query = query.limit(limit)
        return query

    # --- Schema ---

    async def list_tables(self, schema: str | None = None) -> list[dict[str, str]]:
        """Return root collections with their database-qualified form."""
        client = await self._ensure()
        names: list[str] = []
        async for coll in client.collections():
            names.append(coll.id)
        return [
            {"name": n, "schema": self._database, "fully_qualified": f"{self._database}.{n}"}
            for n in sorted(names)
        ]

    async def describe_table(self, table: str, schema: str | None = None) -> SchemaResponse:
        """Infer a collection's fields from a sample of documents."""
        coll = await self._collection(table)
        fields: dict[str, dict[str, Any]] = {}
        sampled = 0
        async for snap in coll.limit(self._sample_size).stream():
            sampled += 1
            _extract_fields(snap.to_dict() or {}, fields)
        columns = [ColumnInfo(
            name=ID_COLUMN, data_type="string", native_type="string",
            nullable=False, primary_key=True,
        )]
        for name, info in sorted(fields.items()):
            native = _field_native_type(info["types"])
            columns.append(ColumnInfo(
                name=name,
                data_type=_normalize(native),
                native_type=native,
                # Missing in some sampled documents counts as nullable.
                nullable=info["null"] > 0 or info["count"] < sampled,
            ))
        row_count = await self._count(coll)
        return SchemaResponse(
            name=self._strip_database(table), database_type=self.database_type,
            columns=columns, row_count=row_count, table_type="COLLECTION",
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
        """Run a guard-validated structured query (rows or one aggregate row)."""
        start = time.perf_counter()
        spec = enforce_read_only_firestore(query)
        direction = (order_dir or "asc").lower()
        if direction not in _DIRECTIONS:
            raise ValueError(f"unknown sort direction: {order_dir!r} (expected 'asc' or 'desc')")
        if order_by:
            check_field_path(order_by)
        timeout = float(timeout_seconds) if timeout_seconds else None

        if "aggregate" in spec:
            # The aggregate runs over the whole (filtered) query — capping it at
            # max_rows would silently change the answer.
            base = await self._build_query(spec, limit=spec.get("limit"))
            row = await self._run_aggregate(base, spec["aggregate"], timeout)
            rows = [row]
            truncated = False
        else:
            spec_limit = spec.get("limit")
            effective = min(spec_limit, max_rows) if spec_limit else max_rows
            # Fetch one extra row to know whether the result was capped.
            fetch = effective + 1 if (spec_limit is None or spec_limit > max_rows) else effective
            built = await self._build_query(
                spec, order_by=order_by, order_dir=direction, extra_offset=offset, limit=fetch,
            )
            rows = await self._stream_rows(
                built, with_path=bool(spec.get("collection_group")), timeout=timeout,
            )
            truncated = len(rows) > effective
            rows = rows[:effective]

        elapsed = int((time.perf_counter() - start) * 1000)
        return QueryResponse(
            columns=_columns_of(rows), rows=rows, row_count=len(rows),
            execution_time_ms=elapsed, database_type=self.database_type,
            query=json.dumps(spec, default=str), query_type=QUERY_TYPE, truncated=truncated,
        )

    async def _run_aggregate(
        self, base: Any, aggregate: dict[str, dict[str, Any]], timeout: float | None,
    ) -> dict[str, Any]:
        agg: Any = None
        for alias, spec in aggregate.items():
            (fn, field), = spec.items()
            target = agg if agg is not None else base
            if fn == "count":
                agg = target.count(alias=alias)
            elif fn == "sum":
                agg = target.sum(field, alias=alias)
            elif fn == "avg":
                agg = target.avg(field, alias=alias)
            else:
                raise ValueError(f"unknown aggregation function: {fn!r}")
        results = await agg.get(timeout=timeout)
        row: dict[str, Any] = {}
        for result in (results[0] if results else []):
            row[result.alias] = _serialize_value(result.value)
        return row

    async def _stream_rows(
        self, query: Any, *, with_path: bool = False, timeout: float | None = None,
    ) -> list[dict[str, Any]]:
        rows: list[dict[str, Any]] = []
        async for snap in query.stream(timeout=timeout):
            rows.append(_snapshot_row(snap, with_path=with_path))
        return rows

    async def _count(self, query: Any, timeout: float | None = None) -> int:
        results = await query.count(alias="n").get(timeout=timeout)
        for result in (results[0] if results else []):
            return int(result.value)
        return 0

    # --- Browse / sample / count ---

    async def sample(self, table: str, limit: int = 5) -> QueryResponse:
        """First ``limit`` documents in document-id order.

        Firestore has no random sampling primitive; reading the first page is
        the cheapest honest preview (no full scan, no client-side shuffle).
        """
        return await self.read_rows(table, limit=limit)

    async def read_rows(
        self,
        table: str,
        limit: int,
        offset: int = 0,
        order_by: str | None = None,
        order_dir: str = "asc",
    ) -> QueryResponse:
        """Deterministic page of a collection, document-id order by default.

        Sorting by a field excludes documents that lack the field — that is
        Firestore's index semantics, not a connector filter.
        """
        direction = (order_dir or "asc").lower()
        if direction not in _DIRECTIONS:
            raise ValueError(f"unknown sort direction: {order_dir!r} (expected 'asc' or 'desc')")
        coll = await self._collection(table)
        if order_by and order_by != ID_COLUMN:
            check_field_path(order_by)
            coll = coll.order_by(order_by, direction=_DIRECTIONS[direction])
        else:
            coll = coll.order_by(DOCUMENT_ID_FIELD, direction=_DIRECTIONS[direction])
        if offset:
            coll = coll.offset(int(offset))
        rows = await self._stream_rows(coll.limit(int(limit)))
        return QueryResponse(
            columns=_columns_of(rows), rows=rows, row_count=len(rows),
            database_type=self.database_type, query_type=QUERY_TYPE,
        )

    async def count_rows(self, table: str, schema: str | None = None) -> int:
        """Exact document count via a server-side count aggregation."""
        return await self._count(await self._collection(table))

    async def count_query(self, query: str | dict | list) -> int:
        """Exact number of rows ``query`` returns (count aggregation over it)."""
        spec = enforce_read_only_firestore(query)
        if "aggregate" in spec:
            return 1
        built = await self._build_query(
            {k: v for k, v in spec.items() if k != "select"}, limit=spec.get("limit"),
        )
        return await self._count(built)

    # --- analyze_column ---

    async def analyze_column(
        self,
        table: str,
        column: str,
        where_clause: str | None = None,
        top_n: int = 10,
        schema: str | None = None,
    ) -> dict[str, Any]:
        """Single-field profile.

        ``row_count``, ``non_null_count``, ``mean`` (avg aggregation), ``min``
        and ``max`` (ordered limit-1 reads) are computed by Firestore over the
        whole filtered collection. ``distinct_count``, ``top_values`` and
        ``stddev`` come from reading the field's values for at most
        ``analyze_scan_limit`` documents (config, default 5000) — exact when the
        filtered collection is that small, a lower bound / sample otherwise.
        ``where_clause`` is a JSON ``where`` (list of conditions or and/or
        composite) and passes the read guard. ``schema`` is accepted for the
        shared protocol and ignored.
        """
        if isinstance(top_n, bool) or not isinstance(top_n, int) or not 1 <= top_n <= 100:
            raise ValueError(f"top_n must be in [1, 100]; got {top_n!r}")
        check_field_path(column)
        base = await self._collection(table)
        if where_clause:
            try:
                parsed = json.loads(where_clause) if isinstance(where_clause, str) else where_clause
            except json.JSONDecodeError as e:
                raise ValueError(
                    "where_clause must be a JSON Firestore where: "
                    '[["<field>", "<op>", <value>], ...] or {"or": [...]}'
                ) from e
            check_where(parsed)
            base = base.where(filter=self._compile_where(parsed))

        from google.cloud.firestore_v1.base_query import FieldFilter

        row_count = await self._count(base)
        present = base.where(filter=FieldFilter(column, "!=", None))

        values: list[Any] = []
        async for snap in base.select([column]).limit(self._analyze_scan_limit).stream():
            value = _nested_get(snap.to_dict() or {}, column)
            if value is not None:
                values.append(value)
        scan_complete = row_count <= self._analyze_scan_limit

        try:
            non_null = await self._count(present)
        except Exception as e:
            # A where_clause with its own inequality can make the extra
            # ``!= null`` filter need a composite index the database lacks.
            logger.warning(
                "[firestore.analyze_column] server-side non-null count failed for %s.%s, "
                "using the scanned count: %s", table, column, e, exc_info=True,
            )
            non_null = len(values)

        first = values[0] if values else None
        inferred = _inferred_type(first)
        schema_type = _native_type(first) if first is not None else None

        min_v = max_v = None
        try:
            for direction in ("ASCENDING", "DESCENDING"):
                async for snap in present.order_by(column, direction=direction).limit(1).stream():
                    found = _nested_get(snap.to_dict() or {}, column)
                    if direction == "ASCENDING":
                        min_v = found
                    else:
                        max_v = found
        except Exception as e:
            logger.warning(
                "[firestore.analyze_column] server-side min/max failed for %s.%s, "
                "using scanned values: %s", table, column, e, exc_info=True,
            )
            comparable = [v for v in values if _is_number(v)] or [
                v for v in values if isinstance(v, str)
            ]
            if comparable:
                min_v, max_v = min(comparable), max(comparable)

        numbers = [float(v) for v in values if _is_number(v)]
        mean = None
        if inferred == "numeric":
            try:
                results = await base.avg(column, alias="mean").get()
                for result in (results[0] if results else []):
                    mean = float(result.value) if result.value is not None else None
            except Exception as e:
                logger.warning(
                    "[firestore.analyze_column] avg aggregation failed for %s.%s, "
                    "using scanned mean: %s", table, column, e, exc_info=True,
                )
                mean = sum(numbers) / len(numbers) if numbers else None
        stddev = None
        if inferred == "numeric" and len(numbers) > 1:
            mu = sum(numbers) / len(numbers)
            stddev = math.sqrt(sum((x - mu) ** 2 for x in numbers) / (len(numbers) - 1))

        counts: dict[str, list[Any]] = {}
        for v in values:
            key = json.dumps(_serialize_value(v), sort_keys=True, default=str)
            if key in counts:
                counts[key][1] += 1
            else:
                counts[key] = [v, 1]
        distinct = len(counts)
        ranked = sorted(counts.values(), key=lambda kv: -kv[1])[:top_n]
        top_values: list[dict[str, Any]] | None = [
            {"value": _serialize_value(v), "count": n} for v, n in ranked
        ]

        null_count = max(row_count - non_null, 0)
        envelope: dict[str, Any] = {
            "row_count": row_count,
            "non_null_count": non_null,
            "null_count": null_count,
            "null_rate": (null_count / row_count) if row_count else 0.0,
            "distinct_count": distinct,
            "cardinality_ratio": (distinct / row_count) if row_count else 0.0,
            "min": _serialize_value(min_v),
            "max": _serialize_value(max_v),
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
        logger.debug(
            "[analyze_column:firestore] %s.%s rows=%d scanned=%d complete=%s",
            table, column, row_count, len(values), scan_complete,
        )
        return envelope

    # --- Metadata ---

    async def get_version(self) -> str:
        """Firestore exposes no server version; report the service and mode."""
        from google.cloud import firestore

        target = "emulator" if self.config.get("emulator_host") else "Native mode"
        return f"Cloud Firestore ({target}; google-cloud-firestore {firestore.__version__})"

    async def get_database_stats(self) -> DatabaseStats:
        """Collection count for the database (Firestore reports no storage size)."""
        tables = await self.list_tables()
        return DatabaseStats(
            database_name=self._database, database_type=self.database_type,
            version=await self.get_version(), table_count=len(tables),
            extra={"project": self._project, "emulator": bool(self.config.get("emulator_host"))},
        )

    async def get_table_stats(self, table: str, schema: str | None = None) -> TableStats:
        """Exact document count; size is not exposed by the Firestore API."""
        return TableStats(name=self._strip_database(table), row_count=await self.count_rows(table))

    # --- Result classification / access control ---

    def classify_result_columns(self, columns: list[Any], rows: list[list[Any]]) -> list[ColumnRole]:
        """Delegate to the SQL-family default (id / *_id → identifier)."""
        return classify_result_columns_sql(columns, rows)

    def enforce_read_only(self, query: Any) -> None:
        """Raise ReadOnlyViolationError for anything the read guard refuses."""
        try:
            enforce_read_only_firestore(query)
        except ReadOnlyQueryError as e:
            raise ReadOnlyViolationError(READ_ONLY_ERROR_MSG) from e

    async def introspect_scope(self) -> dict:
        """One database; its root collections are the leaf objects."""
        tables = await self.list_tables()
        return {
            "databases": [{
                "name": self._database, "schema_count": 1, "table_count": len(tables),
            }],
            "objects": [
                {
                    "database": self._database, "schema": None, "name": t["name"],
                    "object_type": "collection", "is_writable_target": False,
                    "is_federation_route": False,
                }
                for t in tables
            ],
        }


# --- Helpers ---

def _filter_value(value: Any) -> Any:
    """A where value as the SDK needs it: ``{"$timestamp": iso}`` → aware datetime."""
    if isinstance(value, list):
        return [_filter_value(v) for v in value]
    if isinstance(value, dict) and len(value) == 1 and TIMESTAMP_TAG in value:
        raw = value[TIMESTAMP_TAG]
        if not isinstance(raw, str):
            raise ValueError(f"{TIMESTAMP_TAG} needs an ISO-8601 string; got {raw!r}")
        try:
            parsed = datetime.fromisoformat(raw.strip().replace("Z", "+00:00"))
        except ValueError as e:
            raise ValueError(f"{TIMESTAMP_TAG} value is not ISO-8601: {raw!r}") from e
        # A date without a zone is read as UTC (Firestore stores UTC instants).
        return parsed if parsed.tzinfo else parsed.replace(tzinfo=timezone.utc)
    return value


def _is_number(value: Any) -> bool:
    return isinstance(value, (int, float, Decimal)) and not isinstance(value, bool)


def _native_type(value: Any) -> str:
    """Firestore value kind of a Python value returned by the client."""
    if value is None:
        return "null"
    if isinstance(value, bool):
        return "boolean"
    if isinstance(value, int):
        return "integer"
    if isinstance(value, (float, Decimal)):
        return "double"
    if isinstance(value, str):
        return "string"
    if isinstance(value, (datetime, date)):
        return "timestamp"
    if isinstance(value, (bytes, bytearray)):
        return "bytes"
    if isinstance(value, dict):
        return "map"
    if isinstance(value, list):
        return "array"
    if hasattr(value, "latitude") and hasattr(value, "longitude"):
        return "geopoint"
    if hasattr(value, "path") and hasattr(value, "id"):
        return "reference"
    if hasattr(value, "to_map_value"):
        return "vector"
    return type(value).__name__


def _normalize(native: str) -> str:
    return _NORMALIZED_OVERRIDES.get(native) or normalize_type(native)


def _inferred_type(value: Any) -> str:
    if value is None:
        return "unknown"
    if isinstance(value, bool):
        return "boolean"
    if _is_number(value):
        return "numeric"
    if isinstance(value, (datetime, date)):
        return "datetime"
    if isinstance(value, str):
        return "string"
    return "other"


def _field_native_type(types: set[str]) -> str:
    real = types - {"null"}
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
        # One level of nesting, like the MongoDB connector.
        if isinstance(value, dict) and not prefix:
            _extract_fields(value, fields, name)


def _nested_get(doc: dict[str, Any], path: str) -> Any:
    current: Any = doc
    for part in path.split("."):
        if not isinstance(current, dict) or part not in current:
            return None
        current = current[part]
    return current


def _serialize_value(value: Any) -> Any:
    """JSON-safe form of a Firestore value."""
    if value is None or isinstance(value, (bool, int, str)):
        return value
    if isinstance(value, float):
        return value
    if isinstance(value, Decimal):
        return float(value)
    if isinstance(value, (datetime, date)):
        return value.isoformat()
    if isinstance(value, (bytes, bytearray)):
        return base64.b64encode(bytes(value)).decode("ascii")
    if isinstance(value, dict):
        return {str(k): _serialize_value(v) for k, v in value.items()}
    if isinstance(value, (list, tuple)):
        return [_serialize_value(v) for v in value]
    kind = _native_type(value)
    if kind == "geopoint":
        return {"latitude": value.latitude, "longitude": value.longitude}
    if kind == "reference":
        return value.path
    if kind == "vector":
        return [float(v) for v in value]
    return str(value)


def _snapshot_row(snap: Any, *, with_path: bool = False) -> dict[str, Any]:
    row: dict[str, Any] = {ID_COLUMN: snap.id}
    if with_path:
        row[PATH_COLUMN] = snap.reference.path
    for key, value in (snap.to_dict() or {}).items():
        row[key] = _serialize_value(value)
    return row


def _columns_of(rows: list[dict[str, Any]]) -> list[str]:
    """Union of row keys in first-seen order (documents vary in shape)."""
    seen: dict[str, None] = {}
    for row in rows:
        for key in row:
            seen.setdefault(key, None)
    return list(seen)
