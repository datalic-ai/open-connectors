"""Aerospike connector — read-only record reads with the datalic-db-core interface.

Key-value mapping onto the universal connector contract:

- ``list_tables``     -> sets, per namespace (schema = namespace)
- ``describe_table``  -> ``key`` plus every bin seen in a bounded sample, with
                         the secondary indexes that cover a bin
- ``read_rows``       -> a bounded scan (Aerospike has no order or offset;
                         the window up to the page is read and sliced)
- ``execute``         -> one JSON read request (get / batch_get / secondary-
                         index query / scan), validated by
                         :mod:`datalic_aerospike.read_guard`
- ``analyze_column``  -> a profile of one bin over a bounded sample

Info commands are composed only here, from a fixed allowlist
(:data:`INFO_COMMANDS`) — a request can never name one. Every driver call
lives in :class:`AerospikeBackend`, so the connector logic is unit-testable
with a fake backend. The aerospike client is synchronous; calls run in a
worker thread.
"""
from __future__ import annotations

import asyncio
import json
import logging
import re
import threading
import time
from typing import Any

from datalic_aerospike.read_guard import validate_read as _read_only_guard
from datalic_db_core import ColumnInfo, QueryResponse, SchemaResponse, normalize_type

from datalic_aerospike.authoring import AUTHORING_GUIDANCE
from datalic_aerospike.profile import profile_values
from datalic_aerospike.read_guard import AerospikeWriteRefused, ReadRequest, validate_read

logger = logging.getLogger(__name__)

MAX_SCAN = 10000
DESCRIBE_SAMPLE = 200
ANALYZE_SAMPLE = 2000
_NS = re.compile(r"^[A-Za-z0-9_][A-Za-z0-9_\-]{0,30}$")

#: The only info commands this connector sends. ``{ns}`` is a validated namespace name.
INFO_COMMANDS = {"namespaces": "namespaces", "sets": "sets/{ns}", "build": "build", "sindex": "sindex-list:ns={ns}"}

Record = tuple[Any, dict[str, Any]]  # (user key or digest, bins)


def info_command(name: str, ns: str | None = None) -> str:
    """The info command string for an allowlisted ``name``."""
    if name not in INFO_COMMANDS:
        raise ValueError(f"unknown info command: {name!r}")
    if "{ns}" in INFO_COMMANDS[name]:
        if not ns or not _NS.match(ns):
            raise ValueError(f"Invalid namespace: {ns!r}")
        return INFO_COMMANDS[name].format(ns=ns)
    return INFO_COMMANDS[name]


def info_body(response: str) -> str:
    """The value part of an info response (``"<cmd>\\t<value>\\n"`` -> ``<value>``)."""
    text = (response or "").strip()
    return text.split("\t", 1)[1] if "\t" in text else text


def parse_kv_list(body: str) -> list[dict[str, str]]:
    """Parse ``a=1:b=2;a=3:b=4`` (sets, sindex-list) into dicts."""
    out = []
    for item in body.split(";"):
        item = item.strip()
        if not item:
            continue
        d = {}
        for pair in item.split(":"):
            k, _, v = pair.partition("=")
            d[k] = v
        out.append(d)
    return out


class AerospikeBackend:
    """The only place the aerospike client is called."""

    def __init__(self, config: dict[str, Any]) -> None:
        self._config = config
        self._client: Any = None
        self._lock = threading.Lock()

    def _connect(self) -> Any:
        with self._lock:
            if self._client is not None:
                return self._client
            import aerospike

            hosts = self._config.get("hosts") or self._config.get("host") or "127.0.0.1"
            port = int(self._config.get("port") or 3000)
            if isinstance(hosts, str):
                hosts = [h.strip() for h in hosts.split(",")]
            cfg: dict[str, Any] = {
                "hosts": [(h.rsplit(":", 1)[0], int(h.rsplit(":", 1)[1])) if ":" in h else (h, port) for h in hosts],
                "policies": {"read": {"total_timeout": int(float(self._config.get("timeout", 10)) * 1000)}},
            }
            if self._config.get("tls_name"):
                cfg["tls"] = {"enable": True}
                cfg["hosts"] = [(h, p, self._config["tls_name"]) for h, p in cfg["hosts"]]
            user = self._config.get("username") or self._config.get("user")
            if user:
                cfg["user"], cfg["password"] = user, self._config.get("password") or ""
            self._client = aerospike.client(cfg).connect()
            return self._client

    def close(self) -> None:
        with self._lock:
            if self._client is not None:
                self._client.close()
            self._client = None

    def info(self, name: str, ns: str | None = None) -> str:
        return info_body(self._connect().info_random_node(info_command(name, ns)))

    def read(self, req: ReadRequest) -> list[Record]:
        from aerospike import exception as aex
        from aerospike import predicates

        client = self._connect()
        if req.op == "get":
            try:
                _key, _meta, bins = client.select((req.namespace, req.set, req.key), req.bins) if req.bins else \
                    client.get((req.namespace, req.set, req.key))
            except aex.RecordNotFound:
                return []
            # A point read does not echo the stored user key; it is the key asked for.
            return [(req.key, bins or {})]
        if req.op == "batch_get":
            keys = [(req.namespace, req.set, k) for k in req.keys]
            res = client.batch_read(keys, req.bins or None)
            out = []
            for asked, br in zip(req.keys, res.batch_records):
                if br.result == 0 and br.record is not None:
                    _key, _meta, bins = br.record
                    out.append((asked, bins or {}))
            return out
        q = client.query(req.namespace, req.set)
        if req.bins:
            q.select(*req.bins)
        if req.op == "query":
            if req.between is not None:
                q.where(predicates.between(req.where_bin, req.between[0], req.between[1]))
            else:
                q.where(predicates.equals(req.where_bin, req.equals))
        elif req.op == "scan":
            pass
        else:
            raise ValueError(f"unknown read op: {req.op!r}")
        q.max_records = req.limit
        return [(_user_key(k), b or {}) for k, _m, b in q.results({"total_timeout": 30000})][: req.limit]


def _user_key(key: Any) -> Any:
    """The record's user key when stored (``POLICY_KEY_SEND``), else its digest as hex."""
    if isinstance(key, tuple) and len(key) >= 3:
        if key[2] is not None:
            return key[2]
        if len(key) >= 4 and key[3] is not None:
            return "digest:" + bytes(key[3]).hex()
    return key


def plain(value: Any) -> Any:
    """A JSON-friendly copy of a bin value."""
    if value is None or isinstance(value, (str, int, float, bool)):
        return value
    if isinstance(value, (bytes, bytearray)):
        try:
            return bytes(value).decode("utf-8")
        except UnicodeDecodeError:
            return "0x" + bytes(value).hex()
    if isinstance(value, dict):
        return {str(k): plain(v) for k, v in value.items()}
    if isinstance(value, (list, tuple)):
        return [plain(v) for v in value]
    return str(value)


def _bin_type(values: list[Any]) -> str:
    present = [v for v in values if v is not None]
    if not present:
        return "unknown"
    kinds = {type(v) for v in present}
    if kinds <= {int}:
        return "integer"
    if kinds <= {int, float}:
        return "float"
    if kinds <= {bool}:
        return "boolean"
    if kinds <= {str}:
        return "string"
    if kinds <= {list}:
        return "array"
    if kinds <= {dict}:
        return "json"
    return "string"


class AerospikeConnector:
    """Read-only Aerospike driver."""

    database_type = "aerospike"
    #: This dialect's read guard: query text is checked with it before it reaches the connection.
    read_only_guard = staticmethod(_read_only_guard)
    OBJECT_REF_LEVELS = 2  # namespace.set
    authoring_guidance = AUTHORING_GUIDANCE

    def __init__(self, config: dict[str, Any], client: Any = None) -> None:
        self.config = dict(config)
        ns = self.config.get("namespace") or self.config.get("database") or None
        if ns and not _NS.match(ns):
            raise ValueError(f"Invalid namespace: {ns!r}")
        self._namespace = ns
        self._backend = client if client is not None else AerospikeBackend(self.config)

    # --- lifecycle -----------------------------------------------------------
    async def connect(self) -> None:
        connect = getattr(self._backend, "_connect", None)
        if connect is not None:
            await asyncio.to_thread(connect)

    async def disconnect(self) -> None:
        await asyncio.to_thread(self._backend.close)

    async def test_connection(self) -> bool:
        try:
            await self.get_version()
            return True
        except Exception as e:  # noqa: BLE001 - a failed probe is the answer
            logger.warning("[aerospike] test_connection failed: %s", e, exc_info=True)
            return False

    async def get_version(self) -> str:
        return f"Aerospike {(await asyncio.to_thread(self._backend.info, 'build')).strip()}"

    # --- catalog -------------------------------------------------------------
    async def _namespaces(self, schema: str | None) -> list[str]:
        if schema or self._namespace:
            return [schema or self._namespace]
        body = await asyncio.to_thread(self._backend.info, "namespaces")
        return sorted(n for n in body.split(";") if n)

    def _split(self, table: str, schema: str | None = None) -> tuple[str, str]:
        if "." in table and not schema:
            schema, table = table.split(".", 1)
        ns = schema or self._namespace
        if not ns:
            raise ValueError(f"Name the namespace for {table!r} (namespace.set)")
        return ns, table

    async def list_tables(self, schema: str | None = None) -> list[dict[str, Any]]:
        """Sets as ``{name, schema, fully_qualified, type, row_count}`` (schema = namespace)."""
        out = []
        for ns in await self._namespaces(schema):
            for s in parse_kv_list(await asyncio.to_thread(self._backend.info, "sets", ns)):
                name = s.get("set")
                if not name:
                    continue
                objects = s.get("objects") or s.get("n_objects")
                out.append({"name": name if (schema or self._namespace) else f"{ns}.{name}", "schema": ns,
                            "fully_qualified": f"{ns}.{name}", "type": "SET",
                            "row_count": int(objects) if objects and objects.isdigit() else None})
        return sorted(out, key=lambda t: t["fully_qualified"])

    async def _read(self, req: ReadRequest) -> list[dict[str, Any]]:
        rows = []
        for key, bins in await asyncio.to_thread(self._backend.read, req):
            row: dict[str, Any] = {"key": plain(key)}
            for b in sorted(bins):
                row[b] = plain(bins[b])
            rows.append(row)
        return rows

    async def _sindexes(self, ns: str, set_name: str) -> dict[str, str]:
        try:
            body = await asyncio.to_thread(self._backend.info, "sindex", ns)
        except Exception as e:  # noqa: BLE001 - indexes are decoration on describe; report and go on
            logger.warning("[aerospike] sindex-list failed for %s: %s", ns, e, exc_info=True)
            return {}
        out = {}
        for ix in parse_kv_list(body):
            if ix.get("set") in (set_name, None) and ix.get("bin"):
                out[ix["bin"]] = f"{ix.get('indexname', '?')} ({(ix.get('type') or ix.get('bin_type') or '').lower()})"
        return out

    async def describe_table(self, table: str, schema: str | None = None) -> SchemaResponse:
        """``key`` plus every bin seen in a bounded sample (and its secondary index, if any)."""
        ns, st = self._split(table, schema)
        rows = await self._read(validate_read({"namespace": ns, "set": st, "limit": DESCRIBE_SAMPLE}))
        indexes = await self._sindexes(ns, st)
        cols = [ColumnInfo(name="key", data_type=normalize_type("string"), native_type="user key", primary_key=True, nullable=False)]
        for name in sorted({c for r in rows for c in r if c != "key"}):
            values = [r.get(name) for r in rows]
            native = "bin" + (f" · secondary index {indexes[name]}" if name in indexes else "")
            cols.append(ColumnInfo(name=name, data_type=normalize_type(_bin_type(values)), native_type=native,
                                   sample_values=[v for v in values if v is not None][:3]))
        count = next((t["row_count"] for t in await self.list_tables(ns) if t["schema"] == ns and t["fully_qualified"] == f"{ns}.{st}"), None)
        return SchemaResponse(name=table, database_type=self.database_type, columns=cols, row_count=count, table_type="SET")

    async def introspect_scope(self) -> dict:
        sets = await self.list_tables()
        spaces: dict[str, int] = {}
        for t in sets:
            spaces[t["schema"]] = spaces.get(t["schema"], 0) + 1
        return {"databases": [{"name": k, "schema_count": 1, "table_count": n} for k, n in sorted(spaces.items())],
                "objects": [{"database": t["schema"], "schema": None, "name": t["fully_qualified"].split(".", 1)[1],
                             "object_type": "set", "is_writable_target": False, "is_federation_route": False} for t in sets]}

    # --- reads ---------------------------------------------------------------
    def _response(self, rows: list[dict[str, Any]], query: str, start: float, truncated: bool = False) -> QueryResponse:
        cols: list[str] = []
        for r in rows:
            for c in r:
                if c not in cols:
                    cols.append(c)
        return QueryResponse(columns=cols, rows=rows, row_count=len(rows), execution_time_ms=int((time.perf_counter() - start) * 1000),
                             database_type=self.database_type, query=query, query_type="aerospike_read", truncated=truncated)

    async def execute(self, query: str | dict | list, max_rows: int = 1000, timeout_seconds: int | None = None, **_: Any) -> QueryResponse:
        """Run one JSON read request; writes, UDFs, info and admin calls are refused."""
        if isinstance(query, list):
            raise AerospikeWriteRefused("Run one read request at a time")
        req = validate_read(query, default_namespace=self._namespace, default_limit=min(max_rows, 100))
        want = min(req.limit, max_rows)
        if req.op in ("query", "scan"):
            req.limit = want + 1
        start = time.perf_counter()
        rows = await self._read(req)
        shown = query if isinstance(query, str) else json.dumps(query, sort_keys=True, default=str)
        return self._response(rows[:want], shown, start, truncated=len(rows) > want)

    execute_query = execute

    async def sample(self, table: str, limit: int = 5) -> QueryResponse:
        return await self.read_rows(table, limit)

    async def read_rows(self, table: str, limit: int, offset: int = 0, order_by: str | None = None, order_dir: str = "asc") -> QueryResponse:
        """A bounded scan. Aerospike has no order or offset: the window up to the page is read and sliced, unsorted."""
        if order_by:
            raise ValueError("Aerospike scans return records in partition order; it cannot sort")
        if offset + limit > MAX_SCAN:
            raise ValueError(f"Aerospike pages are read from the scan start; stay within the first {MAX_SCAN} records")
        ns, st = self._split(table)
        start = time.perf_counter()
        rows = await self._read(validate_read({"namespace": ns, "set": st, "limit": max(1, offset + limit)}))
        return self._response(rows[offset:offset + limit], f'{{"namespace": "{ns}", "set": "{st}", "limit": {offset + limit}}}', start)

    async def analyze_column(self, table: str, column: str, where_clause: str | None = None, top_n: int = 10,
                             schema: str | None = None) -> dict[str, Any]:
        """Profile one bin over a bounded sample.

        ``where_clause`` is an optional JSON secondary-index predicate:
        ``{"bin": <bin>, "equals": <v>}`` or ``{"bin": <bin>, "between": [lo, hi]}``.
        ``schema`` is the namespace.
        """
        if not isinstance(column, str) or not column:
            raise ValueError(f"invalid column name: {column!r}")
        ns, st = self._split(table, schema)
        body: dict[str, Any] = {"namespace": ns, "set": st, "limit": ANALYZE_SAMPLE}
        if column != "key":
            body["bins"] = [column]
        if where_clause:
            try:
                body["where"] = json.loads(where_clause)
            except json.JSONDecodeError as e:
                raise AerospikeWriteRefused(f"where_clause is a JSON predicate: {e.msg}") from e
        rows = await self._read(validate_read(body))
        env = profile_values([r.get(column) for r in rows], top_n, sampled=True, schema_type="bin" if column != "key" else "key")
        env["sample_limit"] = ANALYZE_SAMPLE
        return env


__all__ = ["AerospikeBackend", "AerospikeConnector", "INFO_COMMANDS", "info_body", "info_command", "parse_kv_list", "plain"]
