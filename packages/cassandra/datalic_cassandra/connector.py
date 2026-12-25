"""Cassandra / ScyllaDB connector — read-only CQL with the datalic-db-core interface.

Wide-column mapping onto the universal connector contract:

- ``list_tables``     -> tables of the configured keyspace (or every non-system keyspace)
- ``describe_table``  -> columns with their role: ``partition key`` / ``clustering ASC|DESC`` / regular
- ``read_rows``       -> a bounded token-order read (CQL has no OFFSET; pages are sliced)
- ``read_partition``  -> one partition, optionally narrowed on the first clustering column
- ``partition_keys``  -> distinct partition keys with their row counts (bounded)
- ``execute``         -> one ``SELECT`` statement; anything else is refused

All CQL is composed here (the dialect's own package). The python driver is
synchronous, so calls run in a worker thread.
"""
from __future__ import annotations

import asyncio
import datetime as _dt
import decimal
import logging
import re
import time
import uuid
from typing import Any

from datalic_db_core import ColumnInfo, IndexInfo, QueryResponse, SchemaResponse, normalize_type

from datalic_cassandra.authoring import AUTHORING_GUIDANCE

logger = logging.getLogger(__name__)

_IDENT = re.compile(r"^[A-Za-z_][A-Za-z0-9_]{0,47}$")
_SYSTEM_KEYSPACES = frozenset({"system", "system_auth", "system_schema", "system_distributed", "system_traces",
                               "system_views", "system_virtual_schema", "system_distributed_everywhere"})
_READ_FIRST = frozenset({"SELECT"})
_WRITE_WORDS = re.compile(r"\b(INSERT|UPDATE|DELETE|DROP|CREATE|ALTER|TRUNCATE|GRANT|REVOKE|BATCH|USE)\b", re.I)
#: Largest window a paged ``read_rows`` reads to reach its offset.
MAX_SCAN = 10000
_CQL_TO_NORMAL = {"int": "integer", "bigint": "integer", "smallint": "integer", "tinyint": "integer", "varint": "integer",
                  "counter": "integer", "float": "float", "double": "float", "decimal": "float", "text": "string",
                  "varchar": "string", "ascii": "string", "uuid": "string", "timeuuid": "string", "inet": "string",
                  "boolean": "boolean", "timestamp": "datetime", "date": "date", "time": "string", "blob": "binary"}
_SK_OPS = {"=": "=", ">=": ">=", "<=": "<=", ">": ">", "<": "<"}


class CqlWriteRefused(ValueError):
    """The statement is not a single read."""


def assert_cql_read_only(cql: str) -> str:
    """Return the statement without a trailing ``;`` or raise :class:`CqlWriteRefused`."""
    text = re.sub(r"--[^\n]*|//[^\n]*|/\*.*?\*/", " ", cql or "", flags=re.S).strip().rstrip(";").strip()
    if not text:
        raise CqlWriteRefused("Empty CQL statement")
    if ";" in text:
        raise CqlWriteRefused("Run one CQL statement at a time")
    first = text.split(None, 1)[0].upper()
    if first not in _READ_FIRST:
        raise CqlWriteRefused(f"{first} is not a read; only SELECT runs here")
    if _WRITE_WORDS.search(re.sub(r"'(?:[^']|'')*'", "''", text)):
        raise CqlWriteRefused("The statement contains a write keyword")
    return text


#: Native protocol versions the python driver can pin.
_PROTOCOL_VERSIONS = frozenset({3, 4, 5})


def _protocol_version(configured: Any, default: int) -> int:
    """The protocol version to pin: the ``protocol_version`` config value, else the engine default.

    A pinned version is never negotiated down by the driver, so a value the
    server does not speak fails the connect outright — which is why each
    engine key carries its own default.
    """
    if configured is None or configured == "":
        return default
    if isinstance(configured, bool):
        raise ValueError(f"protocol_version must be one of {sorted(_PROTOCOL_VERSIONS)}, got {configured!r}")
    try:
        version = int(configured)
    except (TypeError, ValueError) as e:
        raise ValueError(f"protocol_version must be one of {sorted(_PROTOCOL_VERSIONS)}, got {configured!r}") from e
    if version not in _PROTOCOL_VERSIONS:
        raise ValueError(f"protocol_version must be one of {sorted(_PROTOCOL_VERSIONS)}, got {configured!r}")
    return version


def _ident(name: str, what: str) -> str:
    if not _IDENT.match(name or ""):
        raise ValueError(f"Invalid {what}: {name!r}")
    return name


def plain(value: Any) -> Any:
    """A JSON-friendly copy of a driver value (UUID, Decimal, sets, maps, dates)."""
    if value is None or isinstance(value, (str, int, float)):
        return value
    if isinstance(value, decimal.Decimal):
        return int(value) if value == value.to_integral_value() else float(value)
    if isinstance(value, uuid.UUID):
        return str(value)
    if isinstance(value, (_dt.datetime, _dt.date, _dt.time)):
        if isinstance(value, _dt.datetime) and value.tzinfo is None:
            value = value.replace(tzinfo=_dt.timezone.utc)
        return value.isoformat()
    if isinstance(value, dict) or hasattr(value, "items"):
        return {str(plain(k)): plain(v) for k, v in value.items()}
    if isinstance(value, (list, tuple, set, frozenset)) or hasattr(value, "__iter__") and not isinstance(value, (bytes, bytearray)):
        return [plain(v) for v in value]
    if isinstance(value, (bytes, bytearray)):
        return "0x" + bytes(value).hex()
    if hasattr(value, "date") and callable(getattr(value, "date")):  # cassandra.util.Date
        return str(value)
    return str(value)


def coerce_key(cql_type: str, raw: Any) -> Any:
    """Turn a key typed as text (a URL query) into the column's CQL type."""
    t = cql_type.lower()
    if raw is None:
        raise ValueError("A partition key value is required")
    if t in ("int", "bigint", "smallint", "tinyint", "varint", "counter"):
        return int(raw)
    if t in ("float", "double"):
        return float(raw)
    if t == "decimal":
        return decimal.Decimal(str(raw))
    if t in ("uuid", "timeuuid"):
        return uuid.UUID(str(raw))
    if t == "boolean":
        return str(raw).lower() in ("1", "true", "yes")
    if t == "timestamp":
        s = str(raw).replace("Z", "+00:00")
        d = _dt.datetime.fromisoformat(s)
        return d if d.tzinfo else d.replace(tzinfo=_dt.timezone.utc)
    if t == "date":
        return _dt.date.fromisoformat(str(raw))
    return str(raw)


class CassandraConnector:
    """Read-only Apache Cassandra driver (ScyllaDB is the :class:`ScyllaDBConnector` key)."""

    database_type = "cassandra"
    OBJECT_REF_LEVELS = 2  # keyspace.table
    #: Native protocol version pinned at connect. Cassandra 4/5 speak v5;
    #: a ``protocol_version`` config value overrides it per connection.
    PROTOCOL_VERSION = 5
    #: Engine-specific internal keyspaces hidden on top of the shared set.
    EXTRA_SYSTEM_KEYSPACES: frozenset[str] = frozenset()
    #: Query-writing note db-core hands to the model that authors CQL.
    authoring_guidance = AUTHORING_GUIDANCE

    def __init__(self, config: dict[str, Any]) -> None:
        self.config = config
        hosts = config.get("hosts") or config.get("host") or "127.0.0.1"
        self._hosts = [h.strip() for h in hosts.split(",")] if isinstance(hosts, str) else list(hosts)
        self._port = int(config.get("port") or 9042)
        ks = config.get("keyspace") or config.get("database") or None
        self._keyspace = _ident(ks, "keyspace") if ks else None
        self._protocol_version = _protocol_version(config.get("protocol_version"), self.PROTOCOL_VERSION)
        self._cluster: Any = None
        self._session: Any = None

    @property
    def system_keyspaces(self) -> frozenset[str]:
        """Internal keyspaces this engine keeps out of table listings."""
        return _SYSTEM_KEYSPACES | self.EXTRA_SYSTEM_KEYSPACES

    # --- lifecycle -----------------------------------------------------------
    def _connect_sync(self) -> None:
        from cassandra.auth import PlainTextAuthProvider
        from cassandra.cluster import Cluster
        from cassandra.policies import DCAwareRoundRobinPolicy
        from cassandra.query import dict_factory

        user = self.config.get("username") or self.config.get("user")
        auth = PlainTextAuthProvider(user, self.config.get("password") or "") if user else None
        self._cluster = Cluster(self._hosts, port=self._port, auth_provider=auth, protocol_version=self._protocol_version,
                                load_balancing_policy=DCAwareRoundRobinPolicy(),
                                connect_timeout=float(self.config.get("timeout", 10)))
        self._session = self._cluster.connect()
        self._session.row_factory = dict_factory
        self._session.default_timeout = float(self.config.get("timeout", 30))

    async def connect(self) -> None:
        if self._session is None:
            await asyncio.to_thread(self._connect_sync)

    async def disconnect(self) -> None:
        if self._cluster is not None:
            await asyncio.to_thread(self._cluster.shutdown)
        self._cluster = self._session = None

    async def test_connection(self) -> bool:
        try:
            await self.get_version()
            return True
        except Exception as e:  # noqa: BLE001 - a failed probe is the answer
            logger.warning("[cassandra] test_connection failed: %s", e, exc_info=True)
            return False

    async def _run(self, cql: str, params: tuple | list | None = None, fetch: int | None = None) -> list[dict[str, Any]]:
        await self.connect()

        def go() -> list[dict[str, Any]]:
            from cassandra.query import SimpleStatement

            st = SimpleStatement(cql, fetch_size=min(fetch or 5000, 5000))
            out: list[dict[str, Any]] = []
            for row in self._session.execute(st, params):
                out.append(row)
                if fetch and len(out) >= fetch:
                    break
            return out

        return await asyncio.to_thread(go)

    # --- catalog -------------------------------------------------------------
    def _split(self, table: str, schema: str | None = None) -> tuple[str, str]:
        if "." in table and not schema:
            schema, table = table.split(".", 1)
        ks = schema or self._keyspace
        if not ks:
            raise ValueError(f"Name the keyspace for {table!r} (keyspace.table)")
        return _ident(ks, "keyspace"), _ident(table, "table name")

    async def list_tables(self, schema: str | None = None) -> list[dict[str, Any]]:
        """Tables as ``{name, schema, fully_qualified, type}`` (schema = keyspace)."""
        ks = schema or self._keyspace
        if ks:
            rows = await self._run("SELECT keyspace_name, table_name FROM system_schema.tables WHERE keyspace_name = %s", (_ident(ks, "keyspace"),))
        else:
            rows = [r for r in await self._run("SELECT keyspace_name, table_name FROM system_schema.tables") if r["keyspace_name"] not in self.system_keyspaces]
        out = []
        for r in sorted(rows, key=lambda r: (r["keyspace_name"], r["table_name"])):
            name = r["table_name"] if self._keyspace else f"{r['keyspace_name']}.{r['table_name']}"
            out.append({"name": name, "schema": r["keyspace_name"], "fully_qualified": f"{r['keyspace_name']}.{r['table_name']}", "type": "TABLE"})
        return out

    async def _columns(self, ks: str, table: str) -> list[dict[str, Any]]:
        rows = await self._run("SELECT column_name, kind, position, clustering_order, type FROM system_schema.columns "
                               "WHERE keyspace_name = %s AND table_name = %s", (ks, table))
        if not rows:
            raise ValueError(f"No table {ks}.{table}")
        rank = {"partition_key": 0, "clustering": 1, "static": 2, "regular": 3}
        return sorted(rows, key=lambda r: (rank.get(r["kind"], 9), r["position"], r["column_name"]))

    async def key_columns(self, table: str, schema: str | None = None) -> dict[str, Any]:
        """``{partition: [(name, type)], clustering: [(name, type, order)]}`` for a table."""
        ks, t = self._split(table, schema)
        cols = await self._columns(ks, t)
        return {"keyspace": ks, "table": t,
                "partition": [(c["column_name"], c["type"]) for c in cols if c["kind"] == "partition_key"],
                "clustering": [(c["column_name"], c["type"], (c["clustering_order"] or "asc").upper()) for c in cols if c["kind"] == "clustering"]}

    async def describe_table(self, table: str, schema: str | None = None) -> SchemaResponse:
        """Columns with their key role in ``native_type`` (``int · partition key``)."""
        ks, t = self._split(table, schema)
        cols = []
        for c in await self._columns(ks, t):
            role = {"partition_key": "partition key", "clustering": f"clustering {(c['clustering_order'] or 'asc').upper()}",
                    "static": "static"}.get(c["kind"], "")
            base = re.split(r"[<(]", c["type"])[0]
            cols.append(ColumnInfo(name=c["column_name"], data_type=normalize_type(_CQL_TO_NORMAL.get(base, "array" if base in ("list", "set", "map", "frozen") else "string")),
                                   native_type=f"{c['type']} · {role}" if role else c["type"],
                                   primary_key=c["kind"] in ("partition_key", "clustering"), nullable=c["kind"] == "regular"))
        return SchemaResponse(name=table, database_type=self.database_type, columns=cols, row_count=None, table_type="TABLE")

    async def get_indexes(self, table: str, schema: str | None = None) -> list[IndexInfo]:
        """The primary key plus secondary / SAI indexes."""
        k = await self.key_columns(table, schema)
        pk = "(" + ", ".join(n for n, _ in k["partition"]) + ")" + "".join(f", {n}" for n, _, _ in k["clustering"])
        out = [IndexInfo(name="PRIMARY KEY", table=k["table"], columns=[pk], index_type="partition + clustering", primary=True, unique=True)]
        for r in await self._run("SELECT index_name, kind, options FROM system_schema.indexes WHERE keyspace_name = %s AND table_name = %s",
                                 (k["keyspace"], k["table"])):
            opts = r.get("options") or {}
            out.append(IndexInfo(name=r["index_name"], table=k["table"], columns=[str(opts.get("target", ""))],
                                 index_type=self._index_type(r.get("kind"), opts)))
        return out

    def _index_type(self, kind: str | None, options: dict[str, Any]) -> str:
        """Human label for one ``system_schema.indexes`` row (Cassandra spelling)."""
        cls = str(options.get("class_name") or kind or "")
        return "SAI (storage-attached index)" if "StorageAttached" in cls or "sai" in cls.lower() else (cls or "secondary")

    async def get_ddl(self, table: str, schema: str | None = None) -> str:
        ks, t = self._split(table, schema)
        await self.connect()

        def go() -> str:
            self._cluster.refresh_table_metadata(ks, t)
            meta = self._cluster.metadata.keyspaces[ks].tables[t]
            return meta.export_as_string()

        return await asyncio.to_thread(go)

    async def get_version(self) -> str:
        """``Apache Cassandra <release_version>`` from ``system.local``."""
        rows = await self._run("SELECT release_version FROM system.local")
        return f"Apache Cassandra {rows[0]['release_version']}" if rows else "Cassandra"

    async def introspect_scope(self) -> dict:
        rows = await self._run("SELECT keyspace_name, table_name FROM system_schema.tables")
        kss: dict[str, int] = {}
        for r in rows:
            if r["keyspace_name"] not in self.system_keyspaces:
                kss[r["keyspace_name"]] = kss.get(r["keyspace_name"], 0) + 1
        return {"databases": [{"name": k, "schema_count": 1, "table_count": n} for k, n in sorted(kss.items())],
                "objects": [{"database": r["keyspace_name"], "schema": None, "name": r["table_name"], "object_type": "table",
                             "is_writable_target": False, "is_federation_route": False}
                            for r in rows if r["keyspace_name"] not in self.system_keyspaces]}

    # --- reads ---------------------------------------------------------------
    def _response(self, rows: list[dict[str, Any]], cql: str, start: float, truncated: bool = False, **kw: Any) -> QueryResponse:
        data = [{k: plain(v) for k, v in r.items()} for r in rows]
        return QueryResponse(columns=list(data[0].keys()) if data else [], rows=data, row_count=len(data),
                             execution_time_ms=int((time.perf_counter() - start) * 1000), database_type=self.database_type,
                             query=cql, query_type="cql", truncated=truncated, **kw)

    async def execute(self, query: str | dict | list, max_rows: int = 1000, timeout_seconds: int | None = None, **_: Any) -> QueryResponse:
        """Run one ``SELECT`` (a write or several statements are refused)."""
        if not isinstance(query, str):
            raise ValueError("Cassandra takes a CQL string")
        cql = assert_cql_read_only(query)
        start = time.perf_counter()
        rows = await self._run(cql, fetch=max_rows + 1)
        return self._response(rows[:max_rows], cql, start, truncated=len(rows) > max_rows)

    execute_query = execute

    async def sample(self, table: str, limit: int = 5) -> QueryResponse:
        return await self.read_rows(table, limit)

    async def read_rows(self, table: str, limit: int, offset: int = 0, order_by: str | None = None, order_dir: str = "asc") -> QueryResponse:
        """Rows in token (partition) order. CQL has no OFFSET, so the window up to the page is read and sliced."""
        if order_by:
            raise ValueError("Cassandra sorts only inside one partition, by its clustering columns; open a partition to sort")
        ks, t = self._split(table)
        if offset + limit > MAX_SCAN:
            raise ValueError(f"Cassandra pages are read from the start; stay within the first {MAX_SCAN} rows")
        cql = f"SELECT * FROM {ks}.{t} LIMIT {int(offset) + int(limit)}"
        start = time.perf_counter()
        rows = await self._run(cql, fetch=offset + limit)
        return self._response(rows[offset:offset + limit], cql, start)

    async def count_rows(self, table: str, schema: str | None = None) -> int:
        ks, t = self._split(table, schema)
        rows = await self._run(f"SELECT COUNT(*) AS n FROM {ks}.{t}")
        return int(rows[0]["n"]) if rows else 0

    async def read_partition(self, table: str, key: Any, *, clustering_op: str | None = None, clustering_value: Any = None,
                             clustering_value2: Any = None, desc: bool | None = None, limit: int = 100,
                             schema: str | None = None) -> QueryResponse:
        """One partition (``key`` is the value of a single-column partition key, or a dict for a composite one).

        ``clustering_op`` narrows on the first clustering column: ``=``, ``>=``, ``<=``, ``>``, ``<`` or ``between``.
        ``desc`` flips the table's clustering order.
        """
        k = await self.key_columns(table, schema)
        parts = k["partition"]
        values = key if isinstance(key, dict) else {parts[0][0]: key}
        if len(parts) != len(values) or any(n not in values for n, _ in parts):
            raise ValueError(f"Give a value for every partition key column: {', '.join(n for n, _ in parts)}")
        where = [f"{n} = %s" for n, _ in parts]
        params: list[Any] = [coerce_key(ty, values[n]) for n, ty in parts]
        ck = k["clustering"][0] if k["clustering"] else None
        if clustering_op:
            if ck is None:
                raise ValueError("This table has no clustering column to narrow on")
            if clustering_op == "between":
                where += [f"{ck[0]} >= %s", f"{ck[0]} <= %s"]
                params += [coerce_key(ck[1], clustering_value), coerce_key(ck[1], clustering_value2)]
            elif clustering_op in _SK_OPS:
                where.append(f"{ck[0]} {_SK_OPS[clustering_op]} %s")
                params.append(coerce_key(ck[1], clustering_value))
            else:
                raise ValueError(f"unknown clustering operator: {clustering_op!r}")
        order = ""
        if desc is not None and ck is not None:
            natural_desc = ck[2] == "DESC"
            if desc != natural_desc:
                order = f" ORDER BY {ck[0]} {'DESC' if desc else 'ASC'}"
        cql = f"SELECT * FROM {k['keyspace']}.{k['table']} WHERE {' AND '.join(where)}{order} LIMIT {max(1, min(int(limit), 5000))}"
        start = time.perf_counter()
        rows = await self._run(cql, params)
        shown = cql
        for p in params:
            shown = shown.replace("%s", repr(plain(p)) if isinstance(plain(p), str) else str(plain(p)), 1)
        return self._response(rows, shown, start)

    async def partition_keys(self, table: str, limit: int = 50, schema: str | None = None) -> list[dict[str, Any]]:
        """Up to ``limit`` distinct partition keys (token order) with each one's row count."""
        k = await self.key_columns(table, schema)
        names = ", ".join(n for n, _ in k["partition"])
        keys = await self._run(f"SELECT DISTINCT {names} FROM {k['keyspace']}.{k['table']} LIMIT {max(1, min(int(limit), 500))}")
        out = []
        where = " AND ".join(f"{n} = %s" for n, _ in k["partition"])
        for r in keys:
            n = await self._run(f"SELECT COUNT(*) AS n FROM {k['keyspace']}.{k['table']} WHERE {where}", [r[c] for c, _ in k["partition"]])
            out.append({"key": {c: plain(r[c]) for c, _ in k["partition"]}, "rows": int(n[0]["n"]) if n else 0})
        return out


#: Leading ``major.minor.patch`` of a ScyllaDB build string ("6.2.3-0.20250119.bff9ddde1283").
_SCYLLA_VERSION_RE = re.compile(r"^(\d+(?:\.\d+){0,2})")


class ScyllaDBConnector(CassandraConnector):
    """ScyllaDB — CQL-compatible, served by the same driver with three engine differences.

    - Protocol: ScyllaDB speaks native protocol v4; the v5 pin Cassandra uses
      makes the handshake fail, so the default here is 4.
    - Version: ``system.local.release_version`` is a fixed Cassandra-compat
      value, not the ScyllaDB release; the real build lives in
      ``system.versions``.
    - Indexes: ScyllaDB has global secondary indexes (backed by a
      materialized view) and local ones (scoped to one partition, whose
      target names the partition key); neither carries a ``class_name``.
    """

    database_type = "scylladb"
    PROTOCOL_VERSION = 4
    #: ScyllaDB's own internal keyspaces, on top of Cassandra's: the
    #: encryption-at-rest key store and the raft-based auth keyspace some
    #: releases create (6.2 shows only the shared ``system*`` set).
    EXTRA_SYSTEM_KEYSPACES: frozenset[str] = frozenset({
        "system_replicated_keys", "system_auth_v2", "system_distributed_everywhere",
    })

    async def get_version(self) -> str:
        """``ScyllaDB <x.y.z>`` from ``system.versions`` (``release_version`` is a compat value)."""
        rows = await self._run("SELECT version FROM system.versions")
        raw = str(rows[0].get("version") or "") if rows else ""
        if not raw:
            raise RuntimeError("ScyllaDB did not report a version in system.versions; is this a ScyllaDB node?")
        m = _SCYLLA_VERSION_RE.match(raw)
        return f"ScyllaDB {m.group(1) if m else raw}"

    def _index_type(self, kind: str | None, options: dict[str, Any]) -> str:
        """``local secondary`` when the target pins the partition key, else ``global secondary``.

        A custom index (``kind = CUSTOM``) keeps its class name so it is never
        mislabelled as one of the built-in kinds.
        """
        if str(kind or "").upper() == "CUSTOM":
            return str(options.get("class_name") or "custom")
        target = str(options.get("target", "")).lstrip()
        if target.startswith("{") and '"pk"' in target:
            return "local secondary"
        return "global secondary"
