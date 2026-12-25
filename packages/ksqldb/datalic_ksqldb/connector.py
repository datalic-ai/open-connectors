"""Apache Kafka through ksqlDB — read-only pull queries and bounded push queries.

Config::

    {
        "url": "http://localhost:8088",   # the ksqlDB server (Confluent Cloud: its ksqlDB endpoint)
        "username": "...",                 # basic auth (Confluent Cloud: the ksqlDB API key)
        "password": "...",                 #             (and its secret)
        "verify_tls": true,
        "timeout": 30,                     # seconds per request
        "push_seconds": 20                 # wall-clock cap for a push query (EMIT CHANGES)
    }

Mapping onto the universal connector contract:

- ``list_tables``    -> ``SHOW STREAMS`` + ``SHOW TABLES`` (objects of type STREAM / TABLE)
- ``describe_table`` -> ``DESCRIBE <name>`` (KEY columns are the primary key)
- ``read_rows``      -> a pull query ``SELECT * FROM <name> LIMIT n`` (a stream's
                        topic is scanned from the start; a table returns its current state)
- ``execute``        -> one guarded statement: a pull query, a push query bounded by a
                        LIMIT and ``push_seconds``, or a SHOW / LIST / DESCRIBE / EXPLAIN
- ``analyze_column`` -> computed here from a bounded pull-query scan (pull queries
                        cannot aggregate)

Every statement text is composed here; caller text passes
:func:`datalic_ksqldb.read_guard.assert_read_only` first.
"""

from __future__ import annotations

import asyncio
import json
import logging
import math
import time
from collections import Counter
from typing import Any

from datalic_db_core import ColumnInfo, QueryResponse, SchemaResponse, normalize_type

from datalic_ksqldb.authoring import AUTHORING_GUIDANCE
from datalic_ksqldb.read_guard import KsqlQueryRefused, KsqlStatement, assert_read_only, check_name

logger = logging.getLogger(__name__)

#: The most rows a scan reads for counting or column analysis.
SCAN_CAP = 50000
PUSH_SECONDS_DEFAULT = 20.0
_NUMERIC = ("integer", "float", "decimal")


class KsqlError(RuntimeError):
    """The ksqlDB server refused or failed a statement."""


def _read_only_guard(query: object) -> None:
    """``read_only_guard`` for db-core's ``enforce_read_only_native``."""
    assert_read_only(query)


class KsqlDBConnector:
    """Read-only ksqlDB connector (one ksqlDB server / cluster)."""

    database_type = "ksqldb"
    authoring_guidance = AUTHORING_GUIDANCE
    #: Pull queries cannot aggregate; the engine computes figures from listings.
    query_aggregates = False
    read_only_guard = staticmethod(_read_only_guard)

    def __init__(self, config: dict[str, Any] | None = None, *, transport: Any = None) -> None:
        self.config = dict(config or {})
        url = str(self.config.get("url") or self.config.get("host") or "http://localhost:8088")
        if "://" not in url:
            url = f"http://{url}:{int(self.config.get('port') or 8088)}"
        self._url = url.rstrip("/")
        self._timeout = float(self.config.get("timeout") or 30)
        self._push_seconds = float(self.config.get("push_seconds") or PUSH_SECONDS_DEFAULT)
        self._transport = transport
        self._client: Any = None

    # --- lifecycle -------------------------------------------------------------------
    def _http(self) -> Any:
        if self._client is None:
            import httpx

            auth = None
            if self.config.get("username"):
                auth = (str(self.config["username"]), str(self.config.get("password") or ""))
            kwargs: dict[str, Any] = {"base_url": self._url, "auth": auth, "timeout": self._timeout,
                                      "verify": bool(self.config.get("verify_tls", True))}
            if self._transport is not None:
                kwargs["transport"] = self._transport
            self._client = httpx.AsyncClient(**kwargs)
        return self._client

    async def connect(self) -> None:
        """Check the server answers ``/info``."""
        await self.get_version()

    async def disconnect(self) -> None:
        """Close the HTTP client."""
        client, self._client = self._client, None
        if client is not None:
            await client.aclose()

    async def test_connection(self) -> bool:
        """True when the server reports itself RUNNING."""
        try:
            info = await self._info()
            return str(info.get("serverStatus", "RUNNING")).upper() == "RUNNING"
        except Exception as e:  # noqa: BLE001 — a failed probe is the answer
            logger.warning("[ksqldb] test_connection failed: %s", e, exc_info=True)
            return False

    async def _info(self) -> dict[str, Any]:
        r = await self._http().get("/info")
        if r.status_code >= 400:
            raise KsqlError(f"ksqlDB /info answered {r.status_code}: {r.text[:200]}")
        return (r.json() or {}).get("KsqlServerInfo") or {}

    async def get_version(self) -> str:
        """``ksqlDB <version>``."""
        return f"ksqlDB {(await self._info()).get('version', '(unknown version)')}"

    # --- transport -----------------------------------------------------------------
    async def _ksql(self, statement: str) -> list[dict[str, Any]]:
        """POST one admin statement to ``/ksql``; the server's entity list."""
        r = await self._http().post("/ksql", json={"ksql": statement, "streamsProperties": {}},
                                    headers={"Accept": "application/vnd.ksql.v1+json"})
        body = _json(r.text)
        if r.status_code >= 400 or (isinstance(body, dict) and body.get("@type", "").endswith("error")):
            raise KsqlError(_error_text(body, r))
        return body if isinstance(body, list) else [body]

    async def _select(self, st: KsqlStatement, cap: int) -> tuple[list[str], list[str], list[list[Any]], bool, str]:
        """Run a SELECT through ``/query-stream``; read at most ``cap`` rows.

        Returns ``(columns, column types, rows, truncated, stop reason)``. A push
        query also stops at the ``push_seconds`` wall-clock cap.
        """
        text = st.text
        if st.kind == "push" and not st.has_limit:
            text = text.rstrip(";") + f" LIMIT {cap};"
        props = {"auto.offset.reset": "earliest"}
        columns: list[str] = []
        types: list[str] = []
        rows: list[list[Any]] = []
        truncated, reason = False, "complete"
        deadline = self._push_seconds if st.kind == "push" else None

        async def read() -> None:
            nonlocal columns, types, truncated, reason
            async with self._http().stream(
                    "POST", "/query-stream", json={"sql": text, "properties": props},
                    headers={"Accept": "application/vnd.ksqlapi.delimited.v1"},
                    timeout=None if st.kind == "push" else self._timeout) as r:
                if r.status_code >= 400:
                    raise KsqlError(_error_text(_json((await r.aread()).decode()), r))
                async for line in r.aiter_lines():
                    if not line.strip():
                        continue
                    item = _json(line)
                    if isinstance(item, dict):
                        if "columnNames" in item:
                            columns, types = list(item["columnNames"]), list(item.get("columnTypes") or [])
                            continue
                        if item.get("@type", "").endswith("error") or "error_code" in item:
                            raise KsqlError(_error_text(item, r))
                        continue
                    if isinstance(item, list):
                        if len(rows) >= cap:
                            truncated, reason = True, "row cap"
                            return
                        rows.append(item)

        try:
            if deadline is not None:
                await asyncio.wait_for(read(), timeout=deadline)
            else:
                await read()
        except asyncio.TimeoutError:
            reason = f"stopped after {deadline:g} s"
            truncated = True
        return columns, types, rows, truncated, reason

    # --- catalog -------------------------------------------------------------------
    async def list_tables(self, schema: str | None = None) -> list[dict[str, Any]]:
        """Streams and tables as ``{name, schema, table_type, fully_qualified, topic}`` (internal ones left out)."""
        out: list[dict[str, Any]] = []
        for verb, key, kind in (("SHOW STREAMS;", "streams", "STREAM"), ("SHOW TABLES;", "tables", "TABLE")):
            for entity in await self._ksql(verb):
                for item in entity.get(key) or []:
                    name = str(item.get("name") or "")
                    if not name or name == "KSQL_PROCESSING_LOG":
                        continue
                    out.append({"name": name, "schema": None, "table_type": kind, "fully_qualified": name,
                                "topic": item.get("topic"), "format": item.get("valueFormat")})
        return sorted(out, key=lambda t: t["name"])

    async def _describe(self, name: str) -> dict[str, Any]:
        n = check_name(name, "stream or table name")
        entities = await self._ksql(f"DESCRIBE {n};")
        desc = next((e.get("sourceDescription") for e in entities if e.get("sourceDescription")), None)
        if not desc:
            raise ValueError(f"No stream or table {name!r}")
        return desc

    async def describe_table(self, table: str, schema: str | None = None) -> SchemaResponse:
        """Fields from ``DESCRIBE``; KEY columns are the primary key."""
        desc = await self._describe(table)
        cols = []
        for f in desc.get("fields") or []:
            native = _type_name(f.get("schema") or {})
            cols.append(ColumnInfo(name=str(f.get("name")), data_type=normalize_type(native), native_type=native,
                                   primary_key=f.get("type") == "KEY",
                                   description="key column" if f.get("type") == "KEY" else None))
        kind = str(desc.get("type") or "STREAM").upper()
        return SchemaResponse(name=str(desc.get("name") or table), database_type=self.database_type,
                              columns=cols, row_count=None, table_type=kind)

    async def introspect_scope(self) -> dict:
        """One database (the ksqlDB cluster) holding its streams and tables."""
        objects: list[dict[str, Any]] = []
        try:
            for t in await self.list_tables():
                objects.append({"database": "ksqldb", "schema": None, "name": t["name"],
                                "object_type": t["table_type"].lower(), "is_writable_target": False,
                                "is_federation_route": False})
        except Exception as e:  # noqa: BLE001 — scope is best effort
            logger.warning("ksqldb introspect_scope failed: %s", e, exc_info=True)
        return {"databases": [{"name": "ksqldb", "schema_count": 1, "table_count": len(objects)}], "objects": objects}

    # --- reads -----------------------------------------------------------------------
    def enforce_read_only(self, query: object) -> None:
        """Refuse anything but one read-only statement (as ``PermissionError``)."""
        try:
            assert_read_only(query)
        except KsqlQueryRefused as e:
            raise PermissionError(str(e)) from e

    async def execute(self, query: str | dict | list, max_rows: int = 1000, timeout_seconds: int | None = None,
                      offset: int = 0, **_: Any) -> QueryResponse:
        """Run one guarded statement; at most ``max_rows`` rows come back.

        A push query (``EMIT CHANGES``) is bounded by a LIMIT and the
        ``push_seconds`` cap; its rows are the changes seen in that window.
        """
        try:
            st = assert_read_only(query)
        except KsqlQueryRefused as e:
            raise PermissionError(str(e)) from e
        start = time.perf_counter()
        if st.verb == "SELECT":
            cap = int(max_rows) + int(offset)
            columns, _, raw, truncated, reason = await self._select(st, cap)
            raw = raw[int(offset):]
            rows = [dict(zip(columns, r)) for r in raw]
            if st.kind == "push":
                logger.info("[ksqldb] push query returned %d rows (%s)", len(rows), reason)
            return QueryResponse(columns=columns, rows=rows, row_count=len(rows),
                                 execution_time_ms=int((time.perf_counter() - start) * 1000),
                                 database_type=self.database_type, query=st.text,
                                 query_type="ksql_push" if st.kind == "push" else "ksql",
                                 truncated=truncated)
        rows = _admin_rows(await self._ksql(st.text))
        cols: dict[str, None] = {}
        for r in rows:
            for k in r:
                cols.setdefault(k, None)
        truncated = len(rows) > max_rows
        rows = rows[:max_rows]
        return QueryResponse(columns=list(cols), rows=rows, row_count=len(rows),
                             execution_time_ms=int((time.perf_counter() - start) * 1000),
                             database_type=self.database_type, query=st.text, query_type="ksql", truncated=truncated)

    execute_query = execute

    async def sample(self, table: str, limit: int = 5) -> QueryResponse:
        """The first ``limit`` rows (oldest first for a stream)."""
        return await self.read_rows(table, limit)

    async def read_rows(self, table: str, limit: int, offset: int = 0, order_by: str | None = None,
                        order_dir: str = "asc") -> QueryResponse:
        """Rows ``offset .. offset+limit`` of a pull-query scan; ``order_by`` sorts that page here."""
        n = check_name(table, "stream or table name")
        res = await self.execute(f"SELECT * FROM {n} LIMIT {int(offset) + int(limit)};", max_rows=limit,
                                 offset=offset)
        if order_by:
            if order_by not in res.columns:
                raise ValueError(f"unknown column {order_by!r} for {table}")
            if order_dir.lower() not in ("asc", "desc"):
                raise ValueError(f"unknown sort direction: {order_dir!r}")
            res.rows.sort(key=lambda r: (r.get(order_by) is None, r.get(order_by)), reverse=order_dir.lower() == "desc")
        return res

    async def _scan(self, table: str, column: str | None = None) -> list[dict[str, Any]]:
        n = check_name(table, "stream or table name")
        what = check_name(column, "column") if column else "*"
        st = assert_read_only(f"SELECT {what} FROM {n} LIMIT {SCAN_CAP + 1};")
        columns, _, raw, _, _ = await self._select(st, SCAN_CAP + 1)
        if len(raw) > SCAN_CAP:
            raise ValueError(f"{table} holds more than {SCAN_CAP:,} rows; a pull-query scan cannot count it")
        return [dict(zip(columns, r)) for r in raw]

    async def count_rows(self, table: str, schema: str | None = None) -> int:
        """Rows a pull-query scan returns (refuses above :data:`SCAN_CAP`)."""
        return len(await self._scan(table))

    async def analyze_column(self, table: str, column: str, where_clause: str | None = None, top_n: int = 10,
                             schema: str | None = None) -> dict[str, Any]:
        """Counts, distinct, numeric stats and top values, computed here from a bounded scan.

        ``where_clause`` is not supported: a pull query cannot express every
        predicate, and a client-side filter would need a parser.
        """
        if where_clause:
            raise ValueError("ksqlDB column analysis takes no where_clause; filter with a pull query instead")
        if top_n < 1 or top_n > 100:
            raise ValueError(f"top_n must be in [1, 100]; got {top_n}")
        desc = await self.describe_table(table)
        col = next((c for c in desc.columns if c.name == column), None)
        if col is None:
            raise ValueError(f"unknown column {column!r} for {table}")
        values = [r.get(column) for r in await self._scan(table, column)]
        return column_envelope(values, col.data_type, top_n)


def column_envelope(values: list[Any], data_type: str, top_n: int) -> dict[str, Any]:
    """The analyze_column envelope for one column's values."""
    row_count = len(values)
    present = [v for v in values if v is not None]
    hashable = [json.dumps(v, sort_keys=True) if isinstance(v, (list, dict)) else v for v in present]
    distinct = len(set(hashable))
    env: dict[str, Any] = {
        "row_count": row_count, "non_null_count": len(present), "null_count": row_count - len(present),
        "null_rate": (row_count - len(present)) / row_count if row_count else 0.0,
        "distinct_count": distinct, "cardinality_ratio": distinct / row_count if row_count else 0.0,
        "min": None, "max": None, "mean": None, "stddev": None, "top_values": [],
        "top_values_skipped_reason": None, "schema_type": data_type,
        "inferred_type": "numeric" if data_type in _NUMERIC else "datetime" if data_type in ("datetime", "date")
        else "boolean" if data_type == "boolean" else "string",
    }
    nums = [float(v) for v in present if isinstance(v, (int, float)) and not isinstance(v, bool)]
    if data_type in _NUMERIC and nums:
        mean = sum(nums) / len(nums)
        env.update(min=min(nums), max=max(nums), mean=mean,
                   stddev=math.sqrt(sum((x - mean) ** 2 for x in nums) / (len(nums) - 1)) if len(nums) > 1 else None)
    elif data_type in ("datetime", "date", "string") and present and all(isinstance(v, str) for v in present):
        env.update(min=min(present), max=max(present))
    if distinct == 0:
        env["top_values_skipped_reason"] = "no values"
    elif distinct > top_n * 10:
        env["top_values_skipped_reason"] = f"high cardinality ({distinct:,} distinct > threshold {top_n * 10:,})"
    else:
        env["top_values"] = [{"value": v, "count": c} for v, c in Counter(hashable).most_common(top_n)]
    return env


def _type_name(schema: dict[str, Any]) -> str:
    t = str(schema.get("type") or "UNKNOWN")
    if t == "ARRAY" and schema.get("memberSchema"):
        return f"ARRAY<{_type_name(schema['memberSchema'])}>"
    if t == "MAP" and schema.get("memberSchema"):
        return f"MAP<STRING, {_type_name(schema['memberSchema'])}>"
    if t == "STRUCT":
        return "STRUCT<" + ", ".join(f"{f.get('name')} {_type_name(f.get('schema') or {})}"
                                     for f in schema.get("fields") or []) + ">"
    return t


def _admin_rows(entities: list[dict[str, Any]]) -> list[dict[str, Any]]:
    """Rows for a SHOW / LIST / DESCRIBE / EXPLAIN answer."""
    rows: list[dict[str, Any]] = []
    for e in entities:
        kind = e.get("@type")
        if kind in ("streams", "tables"):
            rows += [{k: v for k, v in x.items()} for x in e.get(kind) or []]
        elif kind == "kafka_topics":
            rows += [{"name": t.get("name"), "replicas": t.get("replicaInfo")} for t in e.get("topics") or []]
        elif kind == "queries":
            rows += [{"id": q.get("id"), "type": q.get("queryType"), "state": q.get("state"),
                      "sinks": q.get("sinks"), "query": q.get("queryString")} for q in e.get("queries") or []]
        elif kind == "sourceDescription":
            d = e.get("sourceDescription") or {}
            rows += [{"column": f.get("name"), "type": _type_name(f.get("schema") or {}),
                      "key": f.get("type") == "KEY"} for f in d.get("fields") or []]
        elif kind == "queryDescription":
            d = e.get("queryDescription") or {}
            rows.append({"id": d.get("id"), "statement": d.get("statementText"),
                         "plan": d.get("executionPlan"), "topology": d.get("topology")})
        else:
            body = {k: v for k, v in e.items() if k not in ("@type", "statementText", "warnings")}
            for v in body.values():
                if isinstance(v, list) and v and all(isinstance(x, dict) for x in v):
                    rows += v
                    break
            else:
                rows.append({"result": json.dumps(body, default=str)})
    return rows


def _json(text: str) -> Any:
    try:
        return json.loads(text)
    except ValueError:
        return {"message": text[:500]}


def _error_text(body: Any, r: Any) -> str:
    msg = body.get("message") if isinstance(body, dict) else None
    return f"ksqlDB: {(msg or str(body))[:500].strip()} (HTTP {getattr(r, 'status_code', '?')})"


__all__ = ["KsqlDBConnector", "KsqlError", "SCAN_CAP", "column_envelope"]
