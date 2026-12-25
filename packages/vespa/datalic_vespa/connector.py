"""Vespa connector — read-only Query API client with the datalic-db-core interface.

Vespa stores documents by *schema* (document type). Mapping onto the universal
``DatabaseConnector`` contract:

- ``list_tables``    -> the configured ``schemas``, or the ``.sd`` files of the
                        deployed application package (config server, read-only)
- ``describe_table`` -> fields parsed from the schema file (types, attribute /
                        index flags; ``tensor<float>(x[N])`` -> vector column),
                        or typed from a 5-hit sample when no schema source is set
- ``execute``        -> one JSON object of Query API parameters POSTed to
                        ``/search/``; grouping results become rows
- ``vector_search``  -> ``{targetHits:K}nearestNeighbor(<field>, <input>)``
                        with an optional YQL filter, ranked by a configured
                        rank profile
- ``analyze_column`` -> one YQL grouping request (counts, distinct groups,
                        min / max / avg / stddev, top values)

Every HTTP call passes :func:`read_guard.check_endpoint` first.
"""

from __future__ import annotations

import json
import logging
import re
import time
from typing import Any

import httpx

from datalic_vespa.read_guard import validate_query as _read_only_guard
from datalic_db_core import ColumnInfo, DatabaseStats, QueryResponse, SchemaResponse, TableStats
from datalic_db_core import normalize_type

from datalic_vespa.authoring import AUTHORING_GUIDANCE
from datalic_vespa.filters import compile_filter
from datalic_vespa.grouping import columns_of, grouping_rows, hit_children
from datalic_vespa.read_guard import check_endpoint, check_schema_name, check_yql, validate_query

logger = logging.getLogger(__name__)

_EMBED_TEXT_MSG = (
    "query contains an unresolved 'embed_text' key. The driver never calls "
    "an embedding model — text-to-vector resolution happens above the driver."
)

_FIELD_DECL = re.compile(r"\bfield\s+([A-Za-z_][A-Za-z0-9_]*)\s+type\s+([^{\n]+?)\s*\{([^}]*)\}",
                         re.DOTALL)
_TENSOR_DIMS = re.compile(r"tensor<[^>]+>\((\w+)\[(\d+)\]\)")
_NUMERIC = ("int", "long", "float", "double", "byte")

# Vespa field types -> a spelling db-core's normalizer understands.
_TYPE_ALIASES = {"int": "int", "long": "long", "float": "float", "double": "double",
                 "byte": "int", "bool": "boolean", "string": "string", "uri": "string",
                 "raw": "binary", "position": "json", "predicate": "string"}


class VespaError(RuntimeError):
    """The container answered with an error status or a result-level error."""

    def __init__(self, status: int, message: str) -> None:
        super().__init__(f"Vespa {status}: {message}")
        self.status = status


class VespaConnector:
    """Read-only Vespa connector: YQL search, grouping, nearest-neighbor search."""

    database_type = "vespa"
    #: This dialect's read guard, for db-core's ``enforce_read_only_native`` (the app and the SDK
    #: governance check query text with it before it reaches the connection).
    read_only_guard = staticmethod(_read_only_guard)
    authoring_guidance = AUTHORING_GUIDANCE
    # An object is a bare schema name — no database, no schema level above it.
    OBJECT_REF_LEVELS = 1

    def __init__(
        self, config: dict[str, Any], *, transport: httpx.AsyncBaseTransport | None = None,
    ) -> None:
        self.config = config
        self._transport = transport
        self._client: httpx.AsyncClient | None = None
        self._config_client: httpx.AsyncClient | None = None

    # --- Connection ---

    def _client_kwargs(self) -> dict[str, Any]:
        headers = {"Content-Type": "application/json"}
        if self.config.get("token"):
            headers["Authorization"] = f"Bearer {self.config['token']}"
        kwargs: dict[str, Any] = {
            "headers": headers, "timeout": float(self.config.get("timeout", 60)),
            "verify": self.config.get("verify_tls", True), "transport": self._transport,
        }
        if self.config.get("cert") and self.config.get("key"):
            kwargs["cert"] = (self.config["cert"], self.config["key"])
        return kwargs

    async def connect(self) -> None:
        """Open the HTTP client(s) and prove the container answers."""
        if self._client is not None:
            return
        url = str(self.config.get("url") or "http://localhost:8080").rstrip("/")
        self._client = httpx.AsyncClient(base_url=url, **self._client_kwargs())
        if self.config.get("config_url"):
            self._config_client = httpx.AsyncClient(
                base_url=str(self.config["config_url"]).rstrip("/"), **self._client_kwargs())
        await self._request("GET", "/state/v1/health")

    async def disconnect(self) -> None:
        """Close the HTTP client(s)."""
        for client in (self._client, self._config_client):
            if client is not None:
                await client.aclose()
        self._client = self._config_client = None

    async def test_connection(self) -> bool:
        """True when the container's health page reports up."""
        try:
            await self.connect()
            status = await self._request("GET", "/state/v1/health")
            return (status.get("status") or {}).get("code") == "up"
        except Exception as e:
            logger.warning("[vespa.test_connection] failed: %s", e, exc_info=True)
            return False

    async def _request(self, method: str, path: str, body: dict | None = None,
                       *, config_server: bool = False) -> Any:
        """Send one allowlisted request; return JSON (or text for schema files)."""
        check_endpoint(method, path)
        if self._client is None:
            await self.connect()
        client = self._config_client if config_server else self._client
        if client is None:
            raise ValueError("no config_url configured for schema discovery")
        resp = await client.request(method, path, json=body)
        if resp.status_code >= 400:
            raise VespaError(resp.status_code, resp.text[:500])
        if path.endswith(".sd"):
            return resp.text
        return resp.json() if resp.content else {}

    def _app_path(self) -> str:
        app = self.config.get("application") or {}
        return ("/application/v2/tenant/{tenant}/application/{application}/environment/"
                "{environment}/region/{region}/instance/{instance}/content/schemas/").format(
            tenant=app.get("tenant", "default"), application=app.get("application", "default"),
            environment=app.get("environment", "prod"), region=app.get("region", "default"),
            instance=app.get("instance", "default"))

    async def _search(self, body: dict[str, Any]) -> dict[str, Any]:
        out = await self._request("POST", "/search/", body)
        errors = (out.get("root") or {}).get("errors")
        if errors:
            first = errors[0]
            raise VespaError(int(first.get("code", 400)), str(first.get("message")))
        return out

    # --- Schema ---

    async def list_tables(self, schema: str | None = None) -> list[dict[str, Any]]:
        """Schemas from config (``schemas``) or the application package's ``.sd`` files."""
        names = [s["name"] if isinstance(s, dict) else s for s in self.config.get("schemas") or []]
        if not names and self.config.get("config_url"):
            listing = await self._request("GET", self._app_path(), config_server=True)
            names = [str(u).rstrip("/").rsplit("/", 1)[-1].removesuffix(".sd") for u in listing]
        if not names:
            raise ValueError(
                'Vespa has no schema listing on the query endpoint: set "schemas" '
                '(or "config_url") in the connection config'
            )
        names = [check_schema_name(n) for n in names]
        return [{"name": n, "schema": None, "fully_qualified": n} for n in sorted(names)]

    async def _schema_fields(self, table: str) -> list[dict[str, Any]] | None:
        """Declared fields: from config, else the schema file, else None."""
        for s in self.config.get("schemas") or []:
            if isinstance(s, dict) and s.get("name") == table and s.get("fields"):
                return list(s["fields"])
        if self.config.get("config_url"):
            text = await self._request("GET", f"{self._app_path()}{table}.sd", config_server=True)
            return parse_schema_fields(text)
        return None

    async def describe_table(self, table: str, schema: str | None = None) -> SchemaResponse:
        """Fields of a schema (declared when available, else sampled)."""
        name = check_schema_name(table)
        fields = await self._schema_fields(name)
        columns = [ColumnInfo(name="documentid", data_type="string", native_type="string",
                              nullable=False, primary_key=True)]
        if fields is None:
            sample = await self.sample(name, 5)
            fields = [{"name": c, "type": _json_type(next(
                (r.get(c) for r in sample.rows if r.get(c) is not None), None))}
                for c in sample.columns if c not in ("documentid", "_relevance")]
        for f in fields:
            ftype = str(f.get("type", ""))
            flags = list(f.get("indexing") or [])
            dims = _TENSOR_DIMS.search(ftype)
            if dims:
                native, data_type = f"vector({dims.group(2)}, {ftype})", "array"
                flags.append("vector: search with vector_search")
            elif ftype.startswith(("array<", "weightedset<")):
                native, data_type = ftype, "array"
            else:
                native, data_type = ftype, normalize_type(_TYPE_ALIASES.get(ftype, ftype))
            columns.append(ColumnInfo(name=f["name"], data_type=data_type, native_type=native,
                                      description=", ".join(flags) or None))
        return SchemaResponse(name=name, database_type="vespa", columns=columns,
                              row_count=await self.count_rows(name), table_type="SCHEMA")

    # --- Query ---

    async def execute_query(self, *args: Any, **kwargs: Any) -> QueryResponse:
        """Legacy alias for :meth:`execute`."""
        return await self.execute(*args, **kwargs)

    async def execute(
        self, query: str | dict | list, max_rows: int = 1000,
        timeout_seconds: int | None = None, order_by: str | None = None,
        order_dir: str = "asc", offset: int = 0, cursor: str | None = None,
    ) -> QueryResponse:
        """Run one Query API request (see :mod:`read_guard`).

        ``order_by`` is refused: sorting belongs in the YQL (``order by``),
        where the model controls it next to the rest of the statement.
        """
        if isinstance(query, dict) and "embed_text" in query:
            raise ValueError(_EMBED_TEXT_MSG)
        body = validate_query(query)
        if order_by:
            raise ValueError('Vespa sorts in the YQL itself: add "order by <field> asc|desc"')
        if "hits" not in body and " limit " not in f" {body['yql'].lower()} ":
            body["hits"] = int(max_rows)
        if offset:
            body["offset"] = int(offset)
        if timeout_seconds:
            body.setdefault("timeout", f"{int(timeout_seconds)}s")
        start = time.perf_counter()
        out = await self._search(body)
        elapsed = int((time.perf_counter() - start) * 1000)
        root = out.get("root") or {}
        hits = [_hit_row(h) for h in hit_children(root)]
        rows = grouping_rows(root) + hits
        total = (root.get("fields") or {}).get("totalCount")
        first = int(body.get("offset", 0) or 0)
        truncated = bool(hits) and total is not None and first + len(hits) < int(total)
        return QueryResponse(
            columns=columns_of(rows), rows=rows, row_count=len(rows), execution_time_ms=elapsed,
            database_type="vespa", query=json.dumps(body, default=str), query_type="search",
            truncated=truncated, total_row_count=total,
        )

    # --- Vector search ---

    async def vector_search(
        self, collection: str, vector: list[float], top_k: int = 10,
        filter: dict | None = None,
    ) -> QueryResponse:
        """``top_k`` nearest documents by ``nearestNeighbor`` (approximate, HNSW).

        Needs the schema's tensor field (``vector_field``), a rank profile that
        declares the query input and ranks by ``closeness`` (``rank_profile``,
        default ``semantic``) and that input's name (``vector_input``, default
        ``q``). Relevance is closeness — higher is closer — so rows are labeled
        ``score_kind = "similarity"``.
        """
        _validate_vector(vector)
        schema = check_schema_name(collection)
        field = check_schema_name(self.config.get("vector_field") or "embedding")
        input_name = check_schema_name(self.config.get("vector_input") or "q")
        where = f"{{targetHits:{int(top_k)}}}nearestNeighbor({field}, {input_name})"
        compiled = compile_filter(filter)
        if compiled:
            where = f"{where} and ({compiled})"
        body = {
            "yql": f"select * from {schema} where {where}",
            "hits": int(top_k),
            "ranking": self.config.get("rank_profile") or "semantic",
            f"input.query({input_name})": list(vector),
        }
        resp = await self.execute(body, max_rows=top_k)
        for row in resp.rows:
            row.pop(field, None)
            row["_score"] = row.pop("_relevance", None)
            row["score_kind"] = "similarity"
        resp.columns = columns_of(resp.rows)
        return resp

    # --- Column profile ---

    async def analyze_column(
        self, table: str, column: str, where_clause: str | None = None,
        top_n: int = 10, schema: str | None = None,
    ) -> dict[str, Any]:
        """Profile one attribute with one grouping request.

        ``where_clause`` is a YQL boolean expression; ``schema`` is accepted
        for the shared protocol and ignored. The field must be an attribute
        (grouping reads attributes). ``null_count`` is ``None``: a Vespa
        attribute without a value reads as its type's default, so missing
        values cannot be told apart from that default by a query.
        """
        name = check_schema_name(table)
        col = check_schema_name(column)
        if top_n < 1 or top_n > 100:
            raise ValueError(f"top_n must be in [1, 100]; got {top_n}")
        if where_clause and ("|" in where_clause or ";" in where_clause):
            raise ValueError("where_clause must be a plain YQL condition (no | or ;)")
        fields = await self._schema_fields(name) or []
        declared = next((f for f in fields if f.get("name") == col), None)
        ftype = str((declared or {}).get("type", ""))
        is_numeric = ftype in _NUMERIC
        stats = f", min({col}), max({col}), avg({col}), stddev({col})" if is_numeric else ""
        yql = (f"select * from {name} where {where_clause or 'true'} limit 0 | "
               f"all(output(count(){stats}) "
               f"all(group({col}) output(count()) max({int(top_n)}) order(-count()) "
               f"each(output(count()))))")
        check_yql(yql)
        out = await self._search({"yql": yql})
        rows = grouping_rows(out.get("root") or {})
        head = rows[0] if rows else {}
        groups = [r for r in rows if col in r]
        row_count = int(head.get("count") or 0)
        distinct = int(groups[0].get(f"{col}.count") or len(groups)) if groups else 0
        top = [{"value": g[col], "count": int(g.get("count") or 0)} for g in groups][:top_n]
        return {
            "row_count": row_count,
            "non_null_count": None,
            "null_count": None,
            "null_count_skipped_reason": "a missing attribute reads as its type's default value",
            "null_rate": None,
            "distinct_count": distinct,
            "cardinality_ratio": (distinct / row_count) if row_count else 0.0,
            "min": head.get(f"min({col})"),
            "max": head.get(f"max({col})"),
            "mean": head.get(f"avg({col})"),
            "stddev": head.get(f"stddev({col})"),
            "top_values": top or None,
            "top_values_skipped_reason": None if top else "field has zero distinct values",
            "inferred_type": "numeric" if is_numeric else ("boolean" if ftype == "bool" else "string"),
            "schema_type": ftype or None,
        }

    # --- Metadata ---

    async def get_version(self) -> str:
        """``"Vespa <version>"`` from ``/ApplicationStatus``."""
        status = await self._request("GET", "/ApplicationStatus")
        return f"Vespa {(status.get('application') or {}).get('vespa', {}).get('version', 'unknown')}"

    async def get_database_stats(self) -> DatabaseStats:
        """Schema count and document total."""
        tables = await self.list_tables()
        total = 0
        for t in tables:
            total += await self.count_rows(t["name"])
        return DatabaseStats(database_name=str(self.config.get("url", "")), database_type="vespa",
                             version=await self.get_version(), table_count=len(tables),
                             extra={"documents": total})

    async def get_table_stats(self, table: str, schema: str | None = None) -> TableStats:
        """Document count of one schema."""
        return TableStats(name=table, row_count=await self.count_rows(table))

    async def count_rows(self, table: str, schema: str | None = None) -> int:
        """Document count (``where true limit 0`` → ``totalCount``)."""
        name = check_schema_name(table)
        out = await self._search({"yql": f"select * from {name} where true limit 0"})
        return int(((out.get("root") or {}).get("fields") or {}).get("totalCount") or 0)

    async def sample(self, table: str, limit: int = 5) -> QueryResponse:
        """First ``limit`` documents of ``where true``."""
        name = check_schema_name(table)
        return await self.execute({"yql": f"select * from {name} where true",
                                   "hits": int(limit)}, max_rows=limit)


# --- Pure helpers ---------------------------------------------------------------


def parse_schema_fields(text: str) -> list[dict[str, Any]]:
    """Fields declared in a ``.sd`` schema file: name, type and indexing flags."""
    fields = []
    for name, ftype, block in _FIELD_DECL.findall(text):
        indexing = re.search(r"indexing\s*:\s*([^\n]+)", block)
        flags = [p.strip() for p in indexing.group(1).split("|")] if indexing else []
        fields.append({"name": name, "type": ftype.strip(), "indexing": flags})
    return fields


def _hit_row(hit: dict[str, Any]) -> dict[str, Any]:
    """One hit -> one row: its fields, ``documentid`` first, relevance as ``_relevance``."""
    fields = dict(hit.get("fields") or {})
    fields.pop("sddocname", None)
    row = {"documentid": fields.pop("documentid", hit.get("id"))}
    row.update(fields)
    row["_relevance"] = hit.get("relevance")
    return row


def _json_type(value: Any) -> str:
    """Vespa-style type label for a sampled JSON value (bool before int)."""
    if isinstance(value, bool):
        return "bool"
    if isinstance(value, int):
        return "long"
    if isinstance(value, float):
        return "double"
    if isinstance(value, list):
        return "array<string>"
    if isinstance(value, dict):
        return "position"
    return "string"


def _validate_vector(vector: Any) -> None:
    """Require a non-empty list of numbers (bool is refused before int)."""
    if not isinstance(vector, list) or not vector:
        raise ValueError("vector must be a non-empty list of numbers")
    for v in vector:
        if isinstance(v, bool) or not isinstance(v, (int, float)):
            raise ValueError(f"vector elements must be numbers, got {type(v).__name__}")
