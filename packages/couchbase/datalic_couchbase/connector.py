"""
Couchbase connector — read-only SQL++ (N1QL) over the Couchbase REST APIs.

Two HTTP services are used, no native SDK:

* the Query Service (``/query/service``, port 8093 / 18093 TLS) runs
  SQL++; every request carries ``readonly: true`` so the service itself
  refuses mutations, on top of :mod:`datalic_couchbase.read_guard`.
* the cluster management API (``/pools``, port 8091 / 18091 TLS) lists
  buckets, scopes and collections and reports version / item counts.

Objects are addressed ``bucket.scope.collection`` (three levels). The
canonical drop-in form is the backticked path
```bucket`.`scope`.`collection```.
"""

from __future__ import annotations

import base64
import logging
import time
from datetime import date, datetime
from decimal import Decimal
from typing import Any
from urllib.parse import quote

import httpx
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

from datalic_couchbase.authoring import AUTHORING_GUIDANCE
from datalic_couchbase.read_guard import enforce_read_only_sqlpp, statement_kind

logger = logging.getLogger(__name__)

#: Column name the connector uses for the document key (``META().id``).
DOC_KEY_COLUMN = "_id"

#: Alias the connector gives the keyspace in composed statements; a
#: ``where_clause`` refers to document fields through it (``d.<field>``).
DOC_ALIAS = "d"

#: Scopes Couchbase manages for itself.
_SYSTEM_SCOPES = frozenset({"_system"})

#: SQL++ ``TYPE()`` results → analyze_column ``inferred_type``.
_INFERRED_BY_TYPE = {
    "number": "numeric",
    "string": "string",
    "boolean": "boolean",
    "object": "other",
    "array": "other",
    "binary": "other",
}


class CouchbaseError(RuntimeError):
    """Raised when the query service or management API reports an error."""


def quote_name(name: str) -> str:
    """Backtick-quote one keyspace / field segment; refuse names that cannot be quoted."""
    if not isinstance(name, str) or not name:
        raise ValueError(f"invalid Couchbase name: {name!r}")
    if "`" in name or any(ord(ch) < 32 for ch in name):
        raise ValueError(f"invalid Couchbase name: {name!r}")
    return f"`{name}`"


def split_path(text: str) -> list[str]:
    """Split ``a.b.c`` / ```a`.`b`.`c``` into segments (backticks protect dots)."""
    if not isinstance(text, str) or not text.strip():
        raise ValueError(f"invalid Couchbase path: {text!r}")
    parts: list[str] = []
    buf: list[str] = []
    i, n = 0, len(text)
    while i < n:
        ch = text[i]
        if ch == "`":
            j = text.find("`", i + 1)
            if j < 0:
                raise ValueError(f"unterminated backtick in {text!r}")
            buf.append(text[i + 1:j])
            i = j + 1
            continue
        if ch == ".":
            parts.append("".join(buf))
            buf = []
            i += 1
            continue
        buf.append(ch)
        i += 1
    parts.append("".join(buf))
    if any(not p for p in parts):
        raise ValueError(f"empty segment in Couchbase path {text!r}")
    return parts


def field_expr(column: str, alias: str = DOC_ALIAS) -> str:
    """``a.b`` → ``d.`a`.`b``` — a quoted field path under the document alias."""
    return alias + "".join("." + quote_name(p) for p in split_path(column))


def _json_safe(value: Any) -> Any:
    if isinstance(value, (datetime, date)):
        return value.isoformat()
    if isinstance(value, Decimal):
        return float(value)
    if isinstance(value, (bytes, bytearray)):
        return base64.b64encode(bytes(value)).decode("ascii")
    return value


def _native_type(value: Any) -> str:
    """JSON type name for schema inference (bool checked before number)."""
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


class CouchbaseConnector:
    """Read-only Couchbase Server / Capella connector (SQL++)."""

    database_type = "couchbase"
    authoring_guidance = AUTHORING_GUIDANCE
    # bucket.scope.collection
    OBJECT_REF_LEVELS = 3

    def __init__(
        self,
        config: dict[str, Any],
        *,
        transport: httpx.AsyncBaseTransport | None = None,
    ) -> None:
        self.config = config
        self._transport = transport
        self._query: httpx.AsyncClient | None = None
        self._mgmt: httpx.AsyncClient | None = None
        self._bucket = config.get("bucket") or None
        self._scope = config.get("scope") or "_default"
        self._sample_size = int(config.get("sample_size") or 100)
        self._timeout = float(config.get("timeout_seconds") or 30)

    # --- Connection ---

    def _urls(self) -> tuple[str, str]:
        tls = bool(self.config.get("tls"))
        scheme = "https" if tls else "http"
        host = self.config.get("host") or "localhost"
        qport = int(self.config.get("query_port") or (18093 if tls else 8093))
        mport = int(self.config.get("mgmt_port") or (18091 if tls else 8091))
        query_url = self.config.get("query_url") or f"{scheme}://{host}:{qport}"
        mgmt_url = self.config.get("mgmt_url") or f"{scheme}://{host}:{mport}"
        return str(query_url).rstrip("/"), str(mgmt_url).rstrip("/")

    async def connect(self) -> None:
        """Open both HTTP clients and verify the query service answers."""
        if self._query is not None:
            return
        user = self.config.get("username") or self.config.get("user") or ""
        auth = httpx.BasicAuth(user, self.config.get("password") or "") if user else None
        query_url, mgmt_url = self._urls()
        common: dict[str, Any] = {
            "auth": auth,
            "timeout": self._timeout + 5,
            "transport": self._transport,
            "verify": self.config.get("verify_tls", True),
        }
        self._query = httpx.AsyncClient(base_url=query_url, **common)
        self._mgmt = httpx.AsyncClient(base_url=mgmt_url, **common)
        try:
            await self._run("SELECT RAW 1")
        except Exception:
            await self.disconnect()
            raise

    async def disconnect(self) -> None:
        """Close the HTTP clients."""
        for client in (self._query, self._mgmt):
            if client is not None:
                await client.aclose()
        self._query = self._mgmt = None

    async def test_connection(self) -> bool:
        """Return True when ``SELECT RAW 1`` succeeds."""
        try:
            if self._query is None:
                await self.connect()
            await self._run("SELECT RAW 1")
            return True
        except Exception as e:
            logger.warning("[couchbase.test_connection] connection check failed: %s", e, exc_info=True)
            return False

    async def _clients(self) -> tuple[httpx.AsyncClient, httpx.AsyncClient]:
        if self._query is None or self._mgmt is None:
            await self.connect()
        assert self._query is not None and self._mgmt is not None
        return self._query, self._mgmt

    async def _run(
        self,
        statement: str,
        named_args: dict[str, Any] | None = None,
        timeout_seconds: int | None = None,
    ) -> list[Any]:
        """Guard then run one SQL++ statement read-only; return ``results``."""
        text = enforce_read_only_sqlpp(statement)
        if self._query is None:
            await self._clients()
        assert self._query is not None
        body: dict[str, Any] = {
            "statement": text,
            "readonly": True,
            "timeout": f"{int(timeout_seconds or self._timeout)}s",
            "scan_consistency": self.config.get("scan_consistency") or "not_bounded",
        }
        for key, value in (named_args or {}).items():
            if not isinstance(key, str) or not key.lstrip("$").isidentifier():
                raise ValueError(f"invalid named argument: {key!r}")
            body["$" + key.lstrip("$")] = value
        resp = await self._query.post("/query/service", json=body)
        try:
            doc = resp.json()
        except ValueError as e:
            raise CouchbaseError(
                f"Couchbase query service returned non-JSON (HTTP {resp.status_code}): "
                f"{resp.text[:300]}"
            ) from e
        if resp.status_code >= 400 or doc.get("status") not in ("success", None) or doc.get("errors"):
            errors = doc.get("errors") or []
            msg = "; ".join(f"{e.get('code')}: {e.get('msg')}" for e in errors) or resp.text[:300]
            raise CouchbaseError(f"Couchbase query failed (HTTP {resp.status_code}): {msg}")
        return list(doc.get("results") or [])

    async def _mgmt_get(self, path: str) -> Any:
        _, mgmt = await self._clients()
        resp = await mgmt.get(path)
        if resp.status_code >= 400:
            raise CouchbaseError(
                f"Couchbase management API {path} failed (HTTP {resp.status_code}): {resp.text[:300]}"
            )
        return resp.json()

    # --- Keyspaces ---

    def keyspace(self, table: str, schema: str | None = None) -> tuple[str, str, str]:
        """Resolve ``table`` (+ optional ``schema`` = ``bucket[.scope]``) to (bucket, scope, collection)."""
        parts = split_path(table)
        if len(parts) == 3:
            return parts[0], parts[1], parts[2]
        prefix = split_path(schema) if schema else []
        if len(parts) == 2:
            bucket = prefix[0] if prefix else self._bucket
            if not bucket:
                raise ValueError(
                    f"cannot resolve {table!r}: give bucket.scope.collection or configure a bucket"
                )
            return bucket, parts[0], parts[1]
        if len(parts) != 1:
            raise ValueError(f"invalid Couchbase keyspace: {table!r}")
        if len(prefix) == 2:
            return prefix[0], prefix[1], parts[0]
        if len(prefix) == 1:
            return prefix[0], self._scope, parts[0]
        if self._bucket:
            return self._bucket, self._scope, parts[0]
        # A bare name with no bucket configured is a bucket's default collection.
        return parts[0], "_default", "_default"

    def keyspace_ref(self, table: str, schema: str | None = None) -> str:
        """Backticked ``bucket.scope.collection`` path for ``table``."""
        b, s, c = self.keyspace(table, schema)
        return ".".join(quote_name(p) for p in (b, s, c))

    async def _collections(self) -> list[tuple[str, str, str]]:
        buckets = await self._mgmt_get("/pools/default/buckets")
        names = sorted(b.get("name") for b in buckets if b.get("name"))
        if self._bucket:
            names = [n for n in names if n == self._bucket]
        out: list[tuple[str, str, str]] = []
        for bucket in names:
            doc = await self._mgmt_get(f"/pools/default/buckets/{quote(bucket, safe='')}/scopes")
            for scope in doc.get("scopes", []):
                sname = scope.get("name")
                if not sname or sname in _SYSTEM_SCOPES:
                    continue
                for coll in scope.get("collections", []):
                    if coll.get("name"):
                        out.append((bucket, sname, coll["name"]))
        return sorted(out)

    # --- Schema ---

    async def list_tables(self, schema: str | None = None) -> list[dict[str, Any]]:
        """Every collection as name=collection, schema=``bucket.scope``, fully_qualified=backticked path."""
        out = []
        for b, s, c in await self._collections():
            if schema and schema not in (b, f"{b}.{s}"):
                continue
            out.append({
                "name": c,
                "schema": f"{b}.{s}",
                "fully_qualified": ".".join(quote_name(p) for p in (b, s, c)),
            })
        return out

    async def describe_table(self, table: str, schema: str | None = None) -> SchemaResponse:
        """Infer fields by sampling ``sample_size`` documents (one nested level, dot paths)."""
        ks = self.keyspace_ref(table, schema)
        docs = await self._run(
            f"SELECT META({DOC_ALIAS}).id AS k, {DOC_ALIAS} AS doc FROM {ks} AS {DOC_ALIAS} "
            f"LIMIT {self._sample_size}"
        )
        fields: dict[str, dict[str, Any]] = {}
        for row in docs:
            doc = row.get("doc") if isinstance(row, dict) else None
            if isinstance(doc, dict):
                _collect_fields(doc, fields)
        n = len(docs)
        columns = [ColumnInfo(
            name=DOC_KEY_COLUMN, data_type="string", native_type="document key",
            nullable=False, primary_key=True,
        )]
        for name, info in sorted(fields.items()):
            types = sorted(info["types"] - {"null"})
            # JSON has one number type: Couchbase returns 3.0 as 3, so a
            # float field shows up as integer in some documents. Merge them.
            if types == ["double", "integer"]:
                types = ["double"]
            native = types[0] if len(types) == 1 else ("mixed" if types else "null")
            columns.append(ColumnInfo(
                name=name,
                data_type=normalize_type(native) if native not in ("mixed", "null") else "unknown",
                native_type=native if native != "mixed" else "mixed(" + ",".join(types) + ")",
                nullable=info["count"] < n or "null" in info["types"],
            ))
        return SchemaResponse(
            name=table, database_type=self.database_type, columns=columns,
            row_count=await self.count_rows(table, schema), table_type="COLLECTION",
        )

    # --- Query ---

    async def execute_query(self, *args: Any, **kwargs: Any) -> QueryResponse:
        """Legacy alias for :meth:`execute`."""
        return await self.execute(*args, **kwargs)

    @staticmethod
    def _statement_of(query: str | dict | list) -> tuple[str, dict[str, Any] | None]:
        if isinstance(query, str):
            return query, None
        if isinstance(query, dict):
            stmt = query.get("statement")
            if not isinstance(stmt, str):
                raise ValueError("Couchbase query object needs a string 'statement'")
            unknown = set(query) - {"statement", "args", "named_args"}
            if unknown:
                raise ValueError(f"unknown Couchbase query keys: {sorted(unknown)}")
            args = query.get("args", query.get("named_args"))
            if args is not None and not isinstance(args, dict):
                raise ValueError("'args' must be an object of named parameters")
            return stmt, args
        raise ValueError(
            f"Couchbase expects a SQL++ string or {{statement, args}}, got {type(query).__name__}"
        )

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
        """Run one read-only SQL++ statement.

        SELECT / WITH statements are wrapped as a subquery so the row cap,
        grid sort and offset are applied server-side:
        ``SELECT RAW _q FROM (<statement>) AS _q ORDER BY ... LIMIT ... OFFSET ...``.
        EXPLAIN / INFER run as written.
        """
        raw, args = self._statement_of(query)
        direction = _sort_direction(order_dir)
        statement = enforce_read_only_sqlpp(raw)
        kind = statement_kind(statement)
        start = time.perf_counter()
        if kind in ("SELECT", "WITH"):
            wrapped = f"SELECT RAW _q FROM ({statement}) AS _q"
            if order_by:
                wrapped += f" ORDER BY {field_expr(order_by, '_q')} {direction}"
            wrapped += f" LIMIT {int(max_rows) + 1}"
            if offset:
                wrapped += f" OFFSET {int(offset)}"
            results = await self._run(wrapped, args, timeout_seconds)
        else:
            if order_by or offset:
                raise ValueError("order_by / offset apply to SELECT / WITH statements only")
            results = await self._run(statement, args, timeout_seconds)
        truncated = len(results) > max_rows
        rows = [_row(r) for r in results[:max_rows]]
        elapsed = int((time.perf_counter() - start) * 1000)
        return QueryResponse(
            columns=_columns(rows), rows=rows, row_count=len(rows),
            execution_time_ms=elapsed, database_type=self.database_type,
            query=statement, query_type="n1ql", truncated=truncated,
        )

    async def count_query(self, query: str | dict | list) -> int:
        """Exact result count: ``SELECT RAW COUNT(*) FROM (<statement>) AS _q``."""
        raw, args = self._statement_of(query)
        statement = enforce_read_only_sqlpp(raw)
        if statement_kind(statement) not in ("SELECT", "WITH"):
            raise ValueError("count_query applies to SELECT / WITH statements only")
        res = await self._run(f"SELECT RAW COUNT(*) FROM ({statement}) AS _q", args)
        return int(res[0]) if res else 0

    async def explain(self, query: str | dict | list, analyze: bool = False) -> ExplainResult:
        """SQL++ ``EXPLAIN`` (plans only; ``analyze`` is not supported)."""
        if analyze:
            raise ValueError("Couchbase EXPLAIN never executes; use analyze=False")
        raw, args = self._statement_of(query)
        statement = enforce_read_only_sqlpp(raw)
        if statement_kind(statement) != "EXPLAIN":
            statement = f"EXPLAIN {statement}"
        res = await self._run(statement, args)
        plan = res[0] if res else {}
        import json as _json

        return ExplainResult(
            plan_text=_json.dumps(plan, indent=2, default=str),
            plan_json=plan if isinstance(plan, dict) else {"plan": plan},
        )

    async def sample(self, table: str, limit: int = 5) -> QueryResponse:
        """First ``limit`` documents (SQL++ has no random sampling clause)."""
        ks = self.keyspace_ref(table)
        stmt = (
            f"SELECT META({DOC_ALIAS}).id AS {DOC_KEY_COLUMN}, {DOC_ALIAS}.* "
            f"FROM {ks} AS {DOC_ALIAS} LIMIT {int(limit)}"
        )
        return await self._plain(stmt)

    async def read_rows(
        self,
        table: str,
        limit: int,
        offset: int = 0,
        order_by: str | None = None,
        order_dir: str = "asc",
    ) -> QueryResponse:
        """Stable page ordered by document key (or ``order_by``) with LIMIT/OFFSET."""
        direction = _sort_direction(order_dir)
        ks = self.keyspace_ref(table)
        order = field_expr(order_by) if order_by and order_by != DOC_KEY_COLUMN else f"META({DOC_ALIAS}).id"
        stmt = (
            f"SELECT META({DOC_ALIAS}).id AS {DOC_KEY_COLUMN}, {DOC_ALIAS}.* "
            f"FROM {ks} AS {DOC_ALIAS} ORDER BY {order} {direction} "
            f"LIMIT {int(limit)} OFFSET {int(offset)}"
        )
        return await self._plain(stmt)

    async def _plain(self, stmt: str) -> QueryResponse:
        rows = [_row(r) for r in await self._run(stmt)]
        return QueryResponse(
            columns=_columns(rows), rows=rows, row_count=len(rows),
            database_type=self.database_type, query=stmt, query_type="n1ql",
        )

    async def count_rows(self, table: str, schema: str | None = None) -> int:
        """Exact document count of a collection."""
        res = await self._run(
            f"SELECT RAW COUNT(*) FROM {self.keyspace_ref(table, schema)} AS {DOC_ALIAS}"
        )
        return int(res[0]) if res else 0

    # --- analyze_column ---

    async def analyze_column(
        self,
        table: str,
        column: str,
        where_clause: str | None = None,
        top_n: int = 10,
        schema: str | None = None,
    ) -> dict[str, Any]:
        """Single-field profile computed with SQL++ aggregates.

        ``column`` is a dot path into the document. ``where_clause`` is a
        SQL++ boolean expression over the document alias ``d``
        (``d.<field> = "<value>"``). A field counts as null when it is
        NULL *or* MISSING; ``schema`` may carry ``bucket[.scope]``.
        """
        if isinstance(top_n, bool) or not isinstance(top_n, int) or not 1 <= top_n <= 100:
            raise ValueError(f"top_n must be in [1, 100]; got {top_n!r}")
        ks = self.keyspace_ref(table, schema)
        f = field_expr(column)
        cond = f"({where_clause})" if where_clause and where_clause.strip() else None
        if cond is not None:
            enforce_read_only_sqlpp(f"SELECT RAW 1 FROM {ks} AS {DOC_ALIAS} WHERE {cond}")

        def where(*parts: str | None) -> str:
            got = [p for p in parts if p]
            return (" WHERE " + " AND ".join(got)) if got else ""

        src = f"FROM {ks} AS {DOC_ALIAS}"
        types = await self._run(
            f"SELECT TYPE({f}) AS t, COUNT(*) AS n {src}{where(f'{f} IS VALUED', cond)} "
            f"GROUP BY TYPE({f})"
        )
        type_names = sorted(str(r.get("t")) for r in types if isinstance(r, dict))
        if len(type_names) == 1:
            schema_type: str | None = type_names[0]
            inferred = _INFERRED_BY_TYPE.get(type_names[0], "other")
        elif type_names:
            schema_type = "mixed(" + ",".join(type_names) + ")"
            inferred = "other"
        else:
            schema_type = None
            inferred = "unknown"
        numeric = f"CASE WHEN ISNUMBER({f}) THEN {f} ELSE NULL END"
        core = await self._run(
            f"SELECT COUNT(*) AS row_count, COUNT({f}) AS non_null_count, "
            f"COUNT(DISTINCT {f}) AS distinct_count, MIN({f}) AS min_val, MAX({f}) AS max_val, "
            f"AVG({numeric}) AS avg_val, STDDEV_SAMP({numeric}) AS stddev_val "
            f"{src}{where(cond)}"
        )
        c = core[0] if core else {}
        top = await self._run(
            f"SELECT {f} AS `value`, COUNT(*) AS `count` {src}{where(f'{f} IS VALUED', cond)} "
            f"GROUP BY {f} ORDER BY COUNT(*) DESC LIMIT {int(top_n)}"
        )
        row_count = int(c.get("row_count") or 0)
        non_null = int(c.get("non_null_count") or 0)
        distinct = int(c.get("distinct_count") or 0)
        null_count = max(row_count - non_null, 0)
        is_numeric = inferred == "numeric"
        envelope: dict[str, Any] = {
            "row_count": row_count,
            "non_null_count": non_null,
            "null_count": null_count,
            "null_rate": (null_count / row_count) if row_count else 0.0,
            "distinct_count": distinct,
            "cardinality_ratio": (distinct / row_count) if row_count else 0.0,
            "min": _json_safe(c.get("min_val")),
            "max": _json_safe(c.get("max_val")),
            "mean": float(c["avg_val"]) if is_numeric and c.get("avg_val") is not None else None,
            "stddev": (
                float(c["stddev_val"]) if is_numeric and c.get("stddev_val") is not None else None
            ),
            "top_values": [
                {"value": _json_safe(r.get("value")), "count": int(r.get("count") or 0)}
                for r in top if isinstance(r, dict)
            ],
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

    # --- Metadata ---

    async def get_version(self) -> str:
        """``Couchbase <implementationVersion>`` from ``/pools``."""
        doc = await self._mgmt_get("/pools")
        return f"Couchbase {doc.get('implementationVersion', 'unknown')}"

    async def get_database_stats(self) -> DatabaseStats:
        """Item count, disk/data use and collection count across visible buckets."""
        buckets = await self._mgmt_get("/pools/default/buckets")
        if self._bucket:
            buckets = [b for b in buckets if b.get("name") == self._bucket]
        items = disk = data = 0
        for b in buckets:
            stats = b.get("basicStats") or {}
            items += int(stats.get("itemCount") or 0)
            disk += int(stats.get("diskUsed") or 0)
            data += int(stats.get("dataUsed") or 0)
        collections = await self._collections()
        return DatabaseStats(
            database_name=self._bucket or "cluster",
            database_type=self.database_type,
            version=await self.get_version(),
            total_size=_format_bytes(disk),
            total_size_bytes=disk,
            table_count=len(collections),
            extra={"buckets": len(buckets), "item_count": items, "data_used_bytes": data},
        )

    async def get_table_stats(self, table: str, schema: str | None = None) -> TableStats:
        """Exact document count of the collection (per-collection sizes are not exposed)."""
        b, s, c = self.keyspace(table, schema)
        return TableStats(
            name=table, row_count=await self.count_rows(table, schema),
            extra={"bucket": b, "scope": s, "collection": c},
        )

    async def get_indexes(self, table: str, schema: str | None = None) -> list[IndexInfo]:
        """GSI / primary indexes on the collection, from ``system:indexes``."""
        b, s, c = self.keyspace(table, schema)
        rows = await self._run(
            "SELECT i.name, i.index_key, i.is_primary, i.`using` AS idx_using "
            "FROM system:indexes AS i "
            "WHERE (i.bucket_id = $b AND i.scope_id = $s AND i.keyspace_id = $c) "
            "OR (i.bucket_id IS MISSING AND i.keyspace_id = $b "
            "AND $s = '_default' AND $c = '_default')",
            {"b": b, "s": s, "c": c},
        )
        return [
            IndexInfo(
                name=str(r.get("name")), table=table,
                columns=[str(k) for k in (r.get("index_key") or [])],
                index_type=str(r.get("idx_using") or "gsi"),
                primary=bool(r.get("is_primary")),
            )
            for r in rows if isinstance(r, dict)
        ]

    # --- Chart classification / access control ---

    def classify_result_columns(self, columns: list[Any], rows: list[list[Any]]) -> list[ColumnRole]:
        """Delegate to the SQL-family default."""
        return classify_result_columns_sql(columns, rows)

    def enforce_read_only(self, query: Any) -> None:
        """Raise ReadOnlyViolationError when ``query`` is not a single SQL++ read."""
        try:
            stmt = query.get("statement") if isinstance(query, dict) else query
            enforce_read_only_sqlpp(stmt)
        except ReadOnlyQueryError as e:
            raise ReadOnlyViolationError(READ_ONLY_ERROR_MSG) from e

    async def introspect_scope(self) -> dict:
        """Buckets as databases, scopes as schemas, collections as leaf objects."""
        collections = await self._collections()
        by_bucket: dict[str, set[str]] = {}
        objects = []
        for b, s, c in collections:
            by_bucket.setdefault(b, set()).add(s)
            objects.append({
                "database": b, "schema": s, "name": c, "object_type": "collection",
                "is_writable_target": False, "is_federation_route": False,
            })
        databases = [
            {
                "name": b,
                "schema_count": len(scopes),
                "table_count": sum(1 for o in objects if o["database"] == b),
            }
            for b, scopes in sorted(by_bucket.items())
        ]
        return {"databases": databases, "objects": objects}


def _collect_fields(doc: dict[str, Any], fields: dict[str, dict[str, Any]], prefix: str = "") -> None:
    for key, value in doc.items():
        name = f"{prefix}.{key}" if prefix else key
        info = fields.setdefault(name, {"types": set(), "count": 0})
        info["count"] += 1
        info["types"].add(_native_type(value))
        if isinstance(value, dict) and not prefix:
            _collect_fields(value, fields, name)


def _row(result: Any) -> dict[str, Any]:
    """One SQL++ result → a row dict (scalars from ``SELECT RAW`` land under ``value``)."""
    if isinstance(result, dict):
        return {k: _json_safe(v) for k, v in result.items()}
    return {"value": _json_safe(result)}


def _columns(rows: list[dict[str, Any]]) -> list[str]:
    seen: dict[str, None] = {}
    for r in rows:
        for k in r:
            seen.setdefault(k, None)
    return list(seen)


def _sort_direction(order_dir: str) -> str:
    direction = (order_dir or "asc").lower()
    if direction == "asc":
        return "ASC"
    if direction == "desc":
        return "DESC"
    raise ValueError(f"unknown sort direction: {order_dir!r} (expected 'asc' or 'desc')")


def _format_bytes(n: float) -> str:
    for unit in ("B", "KB", "MB", "GB", "TB"):
        if n < 1024:
            return f"{n:.1f} {unit}" if n != int(n) else f"{int(n)} {unit}"
        n /= 1024
    return f"{n:.1f} PB"


__all__ = [
    "DOC_ALIAS",
    "DOC_KEY_COLUMN",
    "CouchbaseConnector",
    "CouchbaseError",
    "field_expr",
    "quote_name",
    "split_path",
]
