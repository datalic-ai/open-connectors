"""Amazon Neptune connector — read-only openCypher and Gremlin over HTTPS.

Neptune serves both languages on one cluster endpoint:

* openCypher — ``POST {endpoint}/openCypher`` with form fields ``query``
  (and optional JSON ``parameters``); answers ``{"results": [...]}``.
* Gremlin — ``POST {endpoint}/gremlin`` with JSON ``{"gremlin": ...}``;
  answers typed GraphSON, decoded by :mod:`datalic_neptune.graphson`.

The connection's ``language`` config picks the default for string payloads
and for the connector's own catalog/profile queries; a payload
``{"language": "gremlin"|"opencypher", "query": ...}`` overrides it per call.
Every user query passes the language's read guard before it is sent. When
``iam_auth`` is set, requests are SigV4-signed (service ``neptune-db``) with
botocore (optional extra ``iam``).

Node labels and edge labels are the "tables": ``list_tables`` reports them
with ``schema`` ``"node"`` / ``"edge"`` and ``fully_qualified``
``"node:<label>"`` / ``"edge:<label>"``.
"""

from __future__ import annotations

import json
import logging
import math
import time
from typing import Any
from urllib.parse import urlencode, urlparse

import httpx

from datalic_neptune.read_guard import enforce_read_only_opencypher as _read_only_guard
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
from datalic_neptune.authoring import AUTHORING_GUIDANCE
from datalic_neptune.graphson import decode_graphson
from datalic_neptune.read_guard import (
    cypher_top_level_tail,
    enforce_cypher_filter_expression,
    enforce_gremlin_filter_steps,
    enforce_read_only_gremlin,
    enforce_read_only_opencypher,
)

logger = logging.getLogger(__name__)

OPENCYPHER = "opencypher"
GREMLIN = "gremlin"
LANGUAGES = (OPENCYPHER, GREMLIN)
_KINDS = ("node", "edge")
_GREMLIN_TERMINALS = (".toList()", ".toSet()", ".next()", ".hasNext()", ".explain()")


class NeptuneQueryError(RuntimeError):
    """The server rejected a request (syntax error, timeout, auth, ...)."""


class NeptuneConnector:
    """Read-only Amazon Neptune connector (openCypher + Gremlin)."""

    database_type = "neptune"
    #: This dialect's read guard, for db-core's ``enforce_read_only_native`` (the app and the SDK
    #: governance check query text with it before it reaches the connection).
    read_only_guard = staticmethod(_read_only_guard)
    authoring_guidance = AUTHORING_GUIDANCE
    # A Neptune object is <cluster>.<label>: no schema level beyond node/edge.
    OBJECT_REF_LEVELS = 2

    def __init__(
        self, config: dict[str, Any], *, transport: httpx.AsyncBaseTransport | None = None,
    ) -> None:
        self.config = config
        self._transport = transport
        self._client: httpx.AsyncClient | None = None
        lang = str(config.get("language") or OPENCYPHER).lower()
        if lang not in LANGUAGES:
            raise ValueError(f"unknown Neptune language {lang!r} (expected one of {LANGUAGES})")
        self.language = lang
        self._sample_size = int(config.get("sample_size", 100))
        self._timeout = float(config.get("timeout_seconds", 30))

    # --- Connection ---

    def _base_url(self) -> str:
        url = self.config.get("endpoint") or self.config.get("url")
        if url:
            return str(url).rstrip("/")
        use_ssl = self.config.get("use_ssl", self.config.get("ssl", True))
        scheme = "https" if use_ssl else "http"
        host = self.config.get("host", "localhost")
        port = int(self.config.get("port", 8182))
        return f"{scheme}://{host}:{port}"

    async def connect(self) -> None:
        """Open the HTTP client and verify the endpoint answers."""
        if self._client is not None:
            return
        kwargs: dict[str, Any] = {
            "base_url": self._base_url(),
            "timeout": self._timeout,
            "verify": bool(self.config.get("verify_ssl", True)),
        }
        if self._transport is not None:
            kwargs["transport"] = self._transport
        self._client = httpx.AsyncClient(**kwargs)
        try:
            await self._ping()
        except Exception:
            await self.disconnect()
            raise

    async def disconnect(self) -> None:
        """Close the HTTP client."""
        if self._client is not None:
            await self._client.aclose()
            self._client = None

    async def test_connection(self) -> bool:
        """Return True when the endpoint answers a status / trivial read."""
        try:
            await self.connect()
            await self._ping()
            return True
        except Exception as e:
            logger.warning("[neptune.test_connection] failed: %s", e, exc_info=True)
            return False

    async def _ping(self) -> None:
        status = await self._status()
        if status is not None:
            return
        if self.language == GREMLIN:
            await self._gremlin("g.inject(1)")
        else:
            await self._cypher("RETURN 1 AS ok")

    # --- HTTP ---

    async def _ensure(self) -> httpx.AsyncClient:
        if self._client is None:
            await self.connect()
        assert self._client is not None
        return self._client

    def _sign_headers(self, method: str, url: str, body: bytes,
                      headers: dict[str, str]) -> dict[str, str]:
        """SigV4-sign a request for service ``neptune-db`` (IAM database auth)."""
        try:
            import botocore.session
            from botocore.auth import SigV4Auth
            from botocore.awsrequest import AWSRequest
            from botocore.credentials import Credentials
        except ImportError as e:
            raise RuntimeError(
                "iam_auth needs botocore: pip install 'datalic-neptune[iam]'"
            ) from e
        region = self.config.get("region") or self.config.get("aws_region")
        if not region:
            raise ValueError("iam_auth requires 'region'")
        key = self.config.get("aws_access_key_id")
        if key:
            creds = Credentials(key, self.config.get("aws_secret_access_key", ""),
                                self.config.get("aws_session_token"))
        else:
            creds = botocore.session.get_session().get_credentials()
            if creds is None:
                raise ValueError("iam_auth: no AWS credentials found")
        request = AWSRequest(method=method, url=url, data=body, headers=dict(headers))
        SigV4Auth(creds, "neptune-db", region).add_auth(request)
        return dict(request.headers.items())

    async def _send(self, method: str, path: str, body: bytes = b"",
                    content_type: str | None = None) -> httpx.Response:
        client = await self._ensure()
        headers: dict[str, str] = {}
        if content_type:
            headers["Content-Type"] = content_type
        url = f"{self._base_url()}{path}"
        if self.config.get("iam_auth"):
            headers = self._sign_headers(method, url, body, headers)
        return await client.request(method, path, content=body or None, headers=headers)

    @staticmethod
    def _decode(resp: httpx.Response) -> dict[str, Any]:
        try:
            data = resp.json()
        except ValueError as e:
            raise NeptuneQueryError(
                f"Neptune returned non-JSON (HTTP {resp.status_code}): {resp.text[:200]}"
            ) from e
        if resp.status_code >= 400:
            msg = None
            if isinstance(data, dict):
                msg = data.get("detailedMessage") or data.get("message") or (
                    (data.get("status") or {}).get("message"))
            raise NeptuneQueryError(f"Neptune error (HTTP {resp.status_code}): {msg or data}")
        return data if isinstance(data, dict) else {"results": data}

    async def _status(self) -> dict[str, Any] | None:
        """``GET /status`` (Neptune only); None when the server has no such endpoint."""
        resp = await self._send("GET", "/status")
        # A plain Gremlin Server has no /status route; auth failures must
        # still surface, so only "no such route" style answers mean absent.
        if 400 <= resp.status_code < 500 and resp.status_code not in (401, 403):
            return None
        return self._decode(resp)

    async def _cypher(self, query: str, params: dict[str, Any] | None = None) -> list[Any]:
        form: dict[str, str] = {"query": query}
        if params:
            form["parameters"] = json.dumps(params)
        resp = await self._send("POST", "/openCypher", urlencode(form).encode(),
                                "application/x-www-form-urlencoded")
        data = self._decode(resp)
        return list(data.get("results") or [])

    async def _gremlin(self, query: str) -> list[Any]:
        resp = await self._send("POST", "/gremlin", json.dumps({"gremlin": query}).encode(),
                                "application/json")
        data = self._decode(resp)
        result = decode_graphson((data.get("result") or {}).get("data"))
        if result is None:
            return []
        return result if isinstance(result, list) else [result]

    async def _run(self, lang: str, query: str) -> list[Any]:
        if lang == OPENCYPHER:
            return await self._cypher(query)
        if lang == GREMLIN:
            return await self._gremlin(query)
        raise ValueError(f"unknown Neptune language {lang!r}")

    # --- payload ---

    def _resolve(self, query: Any) -> tuple[str, str]:
        """Return (language, text) for a string or {"language", "query"} payload."""
        if isinstance(query, str):
            stripped = query.strip()
            if stripped.startswith("{"):
                try:
                    return self._resolve(json.loads(stripped))
                except json.JSONDecodeError as e:
                    raise ValueError(f"payload looks like JSON but does not parse: {e}") from e
            return self.language, query
        if isinstance(query, dict):
            lang = str(query.get("language") or self.language).lower()
            if lang not in LANGUAGES:
                raise ValueError(f"unknown Neptune language {lang!r} (expected one of {LANGUAGES})")
            text = query.get("query")
            if not isinstance(text, str):
                raise ValueError('payload must carry the query text under "query"')
            return lang, text
        raise ValueError(
            f"Neptune expects a query string or {{language, query}}; got {type(query).__name__}"
        )

    @staticmethod
    def _guard(lang: str, text: str) -> str:
        if lang == OPENCYPHER:
            return enforce_read_only_opencypher(text)
        if lang == GREMLIN:
            return enforce_read_only_gremlin(text)
        raise ValueError(f"unknown Neptune language {lang!r}")

    # --- Schema ---

    async def _labels(self) -> dict[str, list[str]]:
        summary = await self._summary()
        if summary is not None:
            return {"node": sorted(summary.get("nodeLabels") or []),
                    "edge": sorted(summary.get("edgeLabels") or [])}
        if self.language == GREMLIN:
            nodes = await self._gremlin("g.V().label().dedup()")
            edges = await self._gremlin("g.E().label().dedup()")
        else:
            nodes = [r.get("l") for r in await self._cypher(
                "MATCH (n) UNWIND labels(n) AS l RETURN DISTINCT l")]
            edges = [r.get("t") for r in await self._cypher(
                "MATCH ()-[r]->() RETURN DISTINCT type(r) AS t")]
        return {"node": sorted(str(x) for x in nodes if x is not None),
                "edge": sorted(str(x) for x in edges if x is not None)}

    async def _summary(self) -> dict[str, Any] | None:
        """Neptune's graph summary (labels + counts) when statistics are enabled."""
        resp = await self._send("GET", "/propertygraph/statistics/summary")
        if resp.status_code >= 400:
            logger.info("[neptune.summary] unavailable (HTTP %s); falling back to queries",
                        resp.status_code)
            return None
        data = self._decode(resp)
        return ((data.get("payload") or {}).get("graphSummary")) or None

    async def list_tables(self, schema: str | None = None) -> list[dict[str, Any]]:
        """Node labels and edge labels (``schema`` filters to "node" or "edge")."""
        labels = await self._labels()
        out = []
        for kind in _KINDS:
            if schema and schema != kind:
                continue
            for label in labels[kind]:
                out.append({"name": label, "schema": kind, "fully_qualified": f"{kind}:{label}"})
        return out

    @staticmethod
    def _table(table: str, schema: str | None = None) -> tuple[str, str]:
        """Resolve ``node:<label>`` / ``edge:<label>`` / bare label → (kind, label)."""
        if not isinstance(table, str) or not table.strip():
            raise ValueError(f"invalid label: {table!r}")
        kind = schema or "node"
        label = table
        for k in _KINDS:
            if table.startswith(f"{k}:"):
                kind, label = k, table[len(k) + 1:]
        if kind not in _KINDS:
            raise ValueError(f"unknown table kind {kind!r} (expected 'node' or 'edge')")
        if not label or "`" in label or "\n" in label:
            raise ValueError(f"invalid label: {label!r}")
        return kind, label

    @staticmethod
    def _prop(name: str) -> str:
        if not isinstance(name, str) or not name or "`" in name or "\n" in name:
            raise ValueError(f"invalid property name: {name!r}")
        return name

    def _cypher_pattern(self, kind: str, label: str) -> str:
        if kind == "node":
            return f"MATCH (n:`{label}`)"
        return f"MATCH ()-[n:`{label}`]->()"

    @staticmethod
    def _gremlin_base(kind: str, label: str) -> str:
        return f"g.{'V' if kind == 'node' else 'E'}().hasLabel({_gq(label)})"

    async def _element_rows(self, kind: str, label: str, limit: int, offset: int = 0,
                            order_by: str | None = None, order_dir: str = "asc",
                            random: bool = False) -> list[dict[str, Any]]:
        direction = _sort_dir(order_dir)
        if self.language == GREMLIN:
            q = self._gremlin_base(kind, label)
            if random:
                q += f".sample({int(limit)})"
            else:
                key = _gq(self._prop(order_by)) if order_by else "T.id"
                q += f".order().by({key}, Order.{direction})"
                q += f".range({int(offset)}, {int(offset) + int(limit)})"
            raw = await self._gremlin(q + ".elementMap()")
            return [_flatten_element_map(r) for r in raw if isinstance(r, dict)]
        ret = "id(n) AS id, properties(n) AS props"
        if kind == "edge":
            ret += ", id(startNode(n)) AS outV, id(endNode(n)) AS inV"
        order = (f"ORDER BY n.`{self._prop(order_by)}` {direction.upper()} " if order_by
                 else f"ORDER BY id(n) {direction.upper()} ")
        if random:
            order = "ORDER BY rand() "
        q = (f"{self._cypher_pattern(kind, label)} RETURN {ret} {order}"
             f"SKIP {int(offset)} LIMIT {int(limit)}")
        rows = []
        for r in await self._cypher(q):
            row = {"id": r.get("id")}
            if kind == "edge":
                row["outV"], row["inV"] = r.get("outV"), r.get("inV")
            row.update(r.get("props") or {})
            rows.append(row)
        return rows

    async def describe_table(self, table: str, schema: str | None = None) -> SchemaResponse:
        """Infer properties by sampling elements of the label."""
        kind, label = self._table(table, schema)
        rows = await self._element_rows(kind, label, self._sample_size)
        fields: dict[str, dict[str, Any]] = {}
        fixed = {"id", "outV", "inV"}
        for row in rows:
            for k, v in row.items():
                if k in fixed:
                    continue
                info = fields.setdefault(k, {"types": set(), "count": 0})
                info["count"] += 1
                if v is not None:
                    info["types"].add(_value_type(v))
        columns = [ColumnInfo(name="id", data_type="string", native_type="id",
                              nullable=False, primary_key=True)]
        if kind == "edge":
            columns += [ColumnInfo(name="outV", data_type="string", native_type="id",
                                   nullable=False),
                        ColumnInfo(name="inV", data_type="string", native_type="id",
                                   nullable=False)]
        for name in sorted(fields):
            native = _native_type_label(fields[name]["types"])
            columns.append(ColumnInfo(
                name=name, data_type=normalize_type(native), native_type=native,
                nullable=fields[name]["count"] < len(rows),
            ))
        return SchemaResponse(
            name=label, database_type=self.database_type, columns=columns,
            row_count=await self.count_rows(table, schema),
            table_type="LABEL",
        )

    # --- Query ---

    async def execute_query(self, *args: Any, **kwargs: Any) -> QueryResponse:
        """Legacy alias for :meth:`execute`."""
        return await self.execute(*args, **kwargs)

    async def execute(
        self, query: str | dict | list, max_rows: int = 1000, timeout_seconds: int | None = None,
        order_by: str | None = None, order_dir: str = "asc", offset: int = 0,
        cursor: str | None = None,
    ) -> QueryResponse:
        """Run a read-only openCypher or Gremlin query and return tabular rows."""
        lang, text = self._resolve(query)
        text = self._guard(lang, text)
        direction = _sort_dir(order_dir)
        if lang == OPENCYPHER:
            to_run = self._page_cypher(text, max_rows, order_by, direction, offset)
        else:
            to_run = self._page_gremlin(text, max_rows, order_by, direction, offset)
        start = time.perf_counter()
        raw = await self._run(lang, to_run)
        elapsed = int((time.perf_counter() - start) * 1000)
        rows = [_to_row(r) for r in raw[:max_rows]]
        return QueryResponse(
            columns=_columns_of(rows), rows=rows, row_count=len(rows),
            execution_time_ms=elapsed, database_type=self.database_type,
            query=text, query_type=lang, truncated=len(raw) > max_rows,
        )

    def _page_cypher(self, text: str, max_rows: int, order_by: str | None,
                     direction: str, offset: int) -> str:
        tail = cypher_top_level_tail(text)
        paged = bool(order_by) or bool(offset)
        if "UNION" in tail:
            if paged:
                raise ValueError("sorting/paging a UNION query is not supported; "
                                 "add ORDER BY / SKIP / LIMIT inside the query instead")
            return text
        out = text
        if order_by:
            if "ORDER" in tail or "SKIP" in tail or "LIMIT" in tail:
                raise ValueError("the query already orders or pages its result; "
                                 "remove its ORDER BY / SKIP / LIMIT to sort from the grid")
            out += f" ORDER BY `{self._prop(order_by)}` {direction.upper()}"
        if offset:
            if "SKIP" in tail or "LIMIT" in tail:
                raise ValueError("the query already pages its result (SKIP/LIMIT)")
            out += f" SKIP {int(offset)}"
        if "LIMIT" not in tail:
            out += f" LIMIT {int(max_rows) + 1}"
        return out

    def _page_gremlin(self, text: str, max_rows: int, order_by: str | None,
                      direction: str, offset: int) -> str:
        if text.replace(" ", "").endswith(_GREMLIN_TERMINALS):
            if order_by or offset:
                raise ValueError("cannot sort/page a traversal that ends in a terminal step; "
                                 "remove .toList()/.next()")
            return text
        out = text
        if order_by:
            out += f".order().by({_gq(self._prop(order_by))}, Order.{direction})"
        if offset:
            out += f".range({int(offset)}, {int(offset) + int(max_rows) + 1})"
        else:
            out += f".limit({int(max_rows) + 1})"
        return out

    async def sample(self, table: str, limit: int = 5) -> QueryResponse:
        """Random sample of elements of a label."""
        kind, label = self._table(table)
        rows = await self._element_rows(kind, label, limit, random=True)
        return self._response(rows)

    async def read_rows(
        self, table: str, limit: int, offset: int = 0,
        order_by: str | None = None, order_dir: str = "asc",
    ) -> QueryResponse:
        """Deterministic page of elements ordered by id or ``order_by``."""
        kind, label = self._table(table)
        rows = await self._element_rows(kind, label, limit, offset, order_by, order_dir)
        return self._response(rows)

    def _response(self, rows: list[dict[str, Any]]) -> QueryResponse:
        data = [_to_row(r) for r in rows]
        return QueryResponse(columns=_columns_of(data), rows=data, row_count=len(data),
                             database_type=self.database_type, query_type=self.language)

    async def count_rows(self, table: str, schema: str | None = None) -> int:
        """Exact element count for a label."""
        kind, label = self._table(table, schema)
        if self.language == GREMLIN:
            res = await self._gremlin(self._gremlin_base(kind, label) + ".count()")
            return int(res[0]) if res else 0
        res = await self._cypher(f"{self._cypher_pattern(kind, label)} RETURN count(n) AS c")
        return int(res[0].get("c") or 0) if res else 0

    # --- analyze_column ---

    async def analyze_column(
        self,
        table: str,
        column: str,
        where_clause: str | None = None,
        top_n: int = 10,
        schema: str | None = None,
    ) -> dict[str, Any]:
        """Single-property profile computed natively.

        ``table`` is a label (``node:<label>`` / ``edge:<label>`` or bare, with
        ``schema`` "node"/"edge"). ``column`` is a property key.
        ``where_clause`` is, in openCypher, a boolean expression over ``n``
        (``n.status = 'x'``); in Gremlin, a step chain appended after the
        label filter (``.has('status', 'x')``).
        """
        kind, label = self._table(table, schema)
        prop = self._prop(column)
        if isinstance(top_n, bool) or not isinstance(top_n, int) or not 1 <= top_n <= 100:
            raise ValueError(f"top_n must be in [1, 100]; got {top_n!r}")
        if self.language == GREMLIN:
            stats = await self._profile_gremlin(kind, label, prop, where_clause, top_n)
        else:
            stats = await self._profile_cypher(kind, label, prop, where_clause, top_n)
        row_count = int(stats["row_count"] or 0)
        non_null = int(stats["non_null"] or 0)
        distinct = int(stats["distinct"] or 0)
        probe = stats["probe"]
        inferred = _inferred_type(probe)
        null_count = max(row_count - non_null, 0)
        envelope: dict[str, Any] = {
            "row_count": row_count,
            "non_null_count": non_null,
            "null_count": null_count,
            "null_rate": (null_count / row_count) if row_count else 0.0,
            "distinct_count": distinct,
            "cardinality_ratio": (distinct / row_count) if row_count else 0.0,
            "min": stats.get("min"),
            "max": stats.get("max"),
            "mean": _float_or_none(stats.get("mean")) if inferred == "numeric" else None,
            "stddev": _float_or_none(stats.get("stddev")) if inferred == "numeric" else None,
            "top_values": stats["top"],
            "top_values_skipped_reason": None,
            "inferred_type": inferred,
            "schema_type": _value_type(probe) if probe is not None else None,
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

    async def _profile_cypher(self, kind: str, label: str, prop: str,
                              where: str | None, top_n: int) -> dict[str, Any]:
        head = self._cypher_pattern(kind, label)
        if where:
            head += f" WHERE ({enforce_cypher_filter_expression(where)})"
        head += f" WITH n.`{prop}` AS v"
        probe_q = f"{head} WHERE v IS NOT NULL RETURN v LIMIT 1"
        top_q = (f"{head} WHERE v IS NOT NULL RETURN v AS value, count(*) AS c "
                 f"ORDER BY c DESC LIMIT {int(top_n)}")
        for q in (probe_q, top_q):
            enforce_read_only_opencypher(q)
        probe_rows = await self._cypher(probe_q)
        probe = probe_rows[0].get("v") if probe_rows else None
        numeric = _inferred_type(probe) == "numeric"
        agg = ("count(*) AS row_count, count(v) AS non_null, count(DISTINCT v) AS dc, "
               "min(v) AS mn, max(v) AS mx")
        if numeric:
            agg += ", avg(v) AS mean, stDev(v) AS sd"
        core_q = f"{head} RETURN {agg}"
        enforce_read_only_opencypher(core_q)
        core_rows = await self._cypher(core_q)
        core = core_rows[0] if core_rows else {}
        top = [{"value": r.get("value"), "count": int(r.get("c") or 0)}
               for r in await self._cypher(top_q)]
        return {"row_count": core.get("row_count"), "non_null": core.get("non_null"),
                "distinct": core.get("dc"), "min": core.get("mn"), "max": core.get("mx"),
                "mean": core.get("mean"), "stddev": core.get("sd"), "probe": probe, "top": top}

    async def _profile_gremlin(self, kind: str, label: str, prop: str,
                               where: str | None, top_n: int) -> dict[str, Any]:
        base = self._gremlin_base(kind, label)
        if where:
            base += enforce_gremlin_filter_steps(where)
        p = _gq(prop)
        vals = f"{base}.values({p})"
        queries = {
            "row_count": f"{base}.count()",
            "non_null": f"{base}.has({p}).count()",
            "distinct": f"{vals}.dedup().count()",
            "probe": f"{vals}.limit(1)",
            "top": (f"{vals}.groupCount().unfold().order().by(values, desc).limit({int(top_n)})"
                    f".project('value', 'count').by(keys).by(values)"),
        }
        for q in queries.values():
            enforce_read_only_gremlin(q)

        async def one(q: str) -> Any:
            res = await self._gremlin(q)
            return res[0] if res else None

        out: dict[str, Any] = {k: await one(q) for k, q in queries.items() if k != "top"}
        out["top"] = [{"value": r.get("value"), "count": int(r.get("count") or 0)}
                      for r in await self._gremlin(queries["top"]) if isinstance(r, dict)]
        out["min"] = out["max"] = out["mean"] = out["stddev"] = None
        if out["probe"] is not None and int(out["non_null"] or 0) > 0:
            out["min"] = await one(f"{vals}.min()")
            out["max"] = await one(f"{vals}.max()")
            if _inferred_type(out["probe"]) == "numeric":
                mean = await one(f"{vals}.mean()")
                sq = await one(f"{vals}.math('_ * _').mean()")
                out["mean"] = mean
                n = int(out["non_null"] or 0)
                if mean is not None and sq is not None and n > 1:
                    var_pop = max(float(sq) - float(mean) ** 2, 0.0)
                    out["stddev"] = math.sqrt(var_pop * n / (n - 1))
        return out

    # --- Metadata ---

    async def get_version(self) -> str:
        """Engine version from ``/status`` (Neptune) or a generic label."""
        status = await self._status()
        if status is None:
            return "Gremlin/openCypher endpoint (no /status)"
        return f"Neptune {status.get('dbEngineVersion', 'unknown')}"

    async def get_database_stats(self) -> DatabaseStats:
        """Label counts plus node/edge totals (graph summary when enabled)."""
        version = await self.get_version()
        summary = await self._summary()
        tables = await self.list_tables()
        if summary is not None:
            nodes, edges = summary.get("numNodes"), summary.get("numEdges")
        elif self.language == GREMLIN:
            nodes = (await self._gremlin("g.V().count()") or [None])[0]
            edges = (await self._gremlin("g.E().count()") or [None])[0]
        else:
            node_rows = await self._cypher("MATCH (n) RETURN count(n) AS c")
            edge_rows = await self._cypher("MATCH ()-[r]->() RETURN count(r) AS c")
            nodes = node_rows[0].get("c") if node_rows else None
            edges = edge_rows[0].get("c") if edge_rows else None
        host = urlparse(self._base_url()).hostname or ""
        return DatabaseStats(
            database_name=host, database_type=self.database_type, version=version,
            table_count=len(tables),
            extra={"nodes": nodes, "edges": edges,
                   "node_labels": sum(1 for t in tables if t["schema"] == "node"),
                   "edge_labels": sum(1 for t in tables if t["schema"] == "edge")},
        )

    async def get_table_stats(self, table: str, schema: str | None = None) -> TableStats:
        """Element count for a label."""
        kind, label = self._table(table, schema)
        return TableStats(name=label, row_count=await self.count_rows(table, schema),
                          extra={"kind": kind})

    # --- Access control / chart helpers ---

    def classify_result_columns(
        self, columns: list[Any], rows: list[list[Any]],
    ) -> list[ColumnRole]:
        """Delegate to the shared default classification."""
        return classify_result_columns_sql(columns, rows)

    def enforce_read_only(self, query: Any) -> None:
        """Raise ReadOnlyViolationError when ``query`` is not a provable read."""
        try:
            lang, text = self._resolve(query)
            self._guard(lang, text)
        except (ReadOnlyQueryError, ValueError) as e:
            raise ReadOnlyViolationError(READ_ONLY_ERROR_MSG) from e

    async def introspect_scope(self) -> dict:
        """One database (the cluster); node and edge labels as objects."""
        tables = await self.list_tables()
        host = urlparse(self._base_url()).hostname or "neptune"
        return {
            "databases": [{"name": host, "schema_count": 2, "table_count": len(tables)}],
            "objects": [
                {"database": host, "schema": t["schema"], "name": t["name"],
                 "object_type": f"{t['schema']}_label", "is_writable_target": False,
                 "is_federation_route": False}
                for t in tables
            ],
        }


# --- Helpers ---


def _gq(value: str) -> str:
    """Quote a value as a single-quoted Gremlin string literal."""
    escaped = value.replace("\\", "\\\\").replace("'", "\\'")
    if "\n" in escaped or "\r" in escaped:
        raise ValueError(f"newlines are not allowed in names: {value!r}")
    return f"'{escaped}'"


def _sort_dir(order_dir: str | None) -> str:
    direction = (order_dir or "asc").lower()
    if direction not in ("asc", "desc"):
        raise ValueError(f"unknown sort direction: {order_dir!r} (expected 'asc' or 'desc')")
    return direction


def _flatten_element_map(item: dict[str, Any]) -> dict[str, Any]:
    """elementMap() → {id, outV/inV, <props>} (label dropped: it is the table)."""
    row: dict[str, Any] = {"id": item.get("id")}
    for direction, key in (("OUT", "outV"), ("IN", "inV")):
        ref = item.get(direction)
        if isinstance(ref, dict):
            row[key] = ref.get("id")
    for k, v in item.items():
        if k not in ("id", "label", "IN", "OUT"):
            row[k] = v
    return row


def _to_row(item: Any) -> dict[str, Any]:
    if isinstance(item, dict):
        return {str(k): v for k, v in item.items()}
    return {"value": item}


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


def _native_type_label(types: set[str]) -> str:
    if not types:
        return "null"
    if types == {"integer", "double"}:
        return "double"
    if len(types) > 1:
        return "mixed"
    return next(iter(types))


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


def _float_or_none(value: Any) -> float | None:
    if value is None or isinstance(value, bool):
        return None
    try:
        return float(value)
    except (TypeError, ValueError):
        logger.warning("[neptune.analyze_column] non-numeric aggregate %r", value)
        return None
