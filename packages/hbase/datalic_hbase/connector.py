"""Apache HBase connector — read-only row-key reads over the Thrift gateway.

Wide-column mapping onto the universal connector contract:

- ``list_tables``     -> tables (``namespace:table`` outside the default namespace)
- ``describe_table``  -> ``row_key`` plus one ``family:qualifier`` column per
                         qualifier seen in a bounded sample (families with no
                         sampled cells are listed as ``family:*``)
- ``read_rows``       -> rows in row-key order (HBase has no OFFSET; the
                         window up to the page is read and sliced)
- ``execute``         -> one JSON read request (get / multi_get / prefix /
                         range / scan), validated by :mod:`datalic_hbase.read_guard`
- ``analyze_column``  -> a profile of one ``family:qualifier`` over a bounded sample

Every driver call lives in :class:`HBaseBackend`, so the connector logic is
unit-testable with a fake backend. happybase is synchronous; calls run in a
worker thread.
"""
from __future__ import annotations

import asyncio
import logging
import threading
import time
from typing import Any

from datalic_hbase.read_guard import validate_read as _read_only_guard
from datalic_db_core import ColumnInfo, QueryResponse, SchemaResponse, normalize_type

from datalic_hbase.authoring import AUTHORING_GUIDANCE
from datalic_hbase.profile import as_number, decode_bytes, profile_values
from datalic_hbase.read_guard import HBaseWriteRefused, ReadRequest, validate_read

logger = logging.getLogger(__name__)

#: Largest window a paged ``read_rows`` reads to reach its offset.
MAX_SCAN = 10000
#: Rows read to discover qualifiers in ``describe_table``.
DESCRIBE_SAMPLE = 200
#: Rows read to profile one column in ``analyze_column``.
ANALYZE_SAMPLE = 2000

Cells = dict[str, bytes]  # "family:qualifier" -> latest cell value


def prefix_end(prefix: bytes) -> bytes | None:
    """The first key after every key starting with ``prefix`` (None = to the end)."""
    p = bytearray(prefix)
    while p:
        if p[-1] < 0xFF:
            p[-1] += 1
            return bytes(p)
        p.pop()
    return None


class HBaseBackend:
    """The only place happybase (the HBase Thrift 1 client) is called.

    A happybase connection is not thread-safe, so every call holds a lock.
    """

    def __init__(self, config: dict[str, Any]) -> None:
        self._config = config
        self._conn: Any = None
        self._lock = threading.Lock()

    def _connect(self) -> Any:
        if self._conn is not None:
            return self._conn
        import happybase

        self._conn = happybase.Connection(
            host=self._config.get("host") or "127.0.0.1", port=int(self._config.get("port") or 9090),
            timeout=int(float(self._config.get("timeout", 30)) * 1000),
            transport=self._config.get("transport") or "buffered", protocol=self._config.get("protocol") or "binary",
            autoconnect=True,
        )
        return self._conn

    def close(self) -> None:
        with self._lock:
            if self._conn is not None:
                self._conn.close()
            self._conn = None

    def list_tables(self) -> list[str]:
        with self._lock:
            return sorted(t.decode() if isinstance(t, bytes) else str(t) for t in self._connect().tables())

    def families(self, table: str) -> list[str]:
        with self._lock:
            fams = self._connect().table(table).families()
        return sorted(f.decode() if isinstance(f, bytes) else str(f) for f in fams)

    def read(self, req: ReadRequest) -> list[tuple[bytes, Cells]]:
        cols = [c.encode() for c in req.columns] or None
        with self._lock:
            table = self._connect().table(req.table)
            if req.op == "get":
                data = table.row(req.row_key.encode(), columns=cols)
                return [(req.row_key.encode(), _cells(data))] if data else []
            if req.op == "multi_get":
                return [(k, _cells(d)) for k, d in table.rows([k.encode() for k in req.row_keys], columns=cols)]
            kwargs: dict[str, Any] = {"columns": cols, "limit": req.limit, "filter": req.filter, "batch_size": min(req.limit, 1000)}
            if req.op == "prefix":
                kwargs["row_prefix"] = req.prefix.encode()
            elif req.op == "range":
                kwargs.update(row_start=req.start.encode() if req.start else None, row_stop=req.end.encode() if req.end else None)
            elif req.op == "scan":
                pass
            else:
                raise ValueError(f"unknown read op: {req.op!r}")
            return [(k, _cells(d)) for k, d in table.scan(**kwargs)]


def _cells(data: dict[Any, bytes]) -> Cells:
    return {(k.decode("utf-8", "backslashreplace") if isinstance(k, bytes) else str(k)): v for k, v in data.items()}


def qualify(table: str, namespace: str | None) -> str:
    """``namespace:table`` for an unqualified name in a non-default namespace."""
    if namespace and namespace != "default" and ":" not in table:
        return f"{namespace}:{table}"
    return table


def row_dict(key: bytes, cells: Cells) -> dict[str, Any]:
    """One result row: ``row_key`` then each ``family:qualifier`` decoded."""
    out: dict[str, Any] = {"row_key": decode_bytes(key)}
    for col in sorted(cells):
        out[col] = decode_bytes(cells[col])
    return out


def _infer_type(values: list[Any]) -> str:
    present = [v for v in values if v is not None]
    if not present:
        return "unknown"
    if all(isinstance(v, int) and not isinstance(v, bool) for v in present):
        return "integer"
    nums = [as_number(v) for v in present]
    if all(n is not None for n in nums):
        return "integer" if all(float(n).is_integer() for n in nums) else "float"
    return "string"


class HBaseConnector:
    """Read-only Apache HBase driver (Thrift 1)."""

    database_type = "hbase"
    #: This dialect's read guard, for db-core's ``enforce_read_only_native`` (checks query text
    #: before it reaches the connection).
    read_only_guard = staticmethod(_read_only_guard)
    OBJECT_REF_LEVELS = 2  # namespace:table
    authoring_guidance = AUTHORING_GUIDANCE

    def __init__(self, config: dict[str, Any], client: Any = None) -> None:
        self.config = dict(config)
        self._namespace = self.config.get("namespace") or None
        self._backend = client if client is not None else HBaseBackend(self.config)

    # --- lifecycle -----------------------------------------------------------
    async def connect(self) -> None:
        connect = getattr(self._backend, "_connect", None)
        if connect is not None:
            await asyncio.to_thread(connect)

    async def disconnect(self) -> None:
        await asyncio.to_thread(self._backend.close)

    async def test_connection(self) -> bool:
        try:
            await self.list_tables()
            return True
        except Exception as e:  # noqa: BLE001 - a failed probe is the answer
            logger.warning("[hbase] test_connection failed: %s", e, exc_info=True)
            return False

    async def get_version(self) -> str:
        return "Apache HBase (Thrift gateway)"

    # --- catalog -------------------------------------------------------------
    async def list_tables(self, schema: str | None = None) -> list[dict[str, Any]]:
        """Tables as ``{name, schema, fully_qualified, type}`` (schema = namespace)."""
        ns = schema or self._namespace
        out = []
        for full in await asyncio.to_thread(self._backend.list_tables):
            space, _, short = full.rpartition(":")
            space = space or "default"
            if ns and space != ns:
                continue
            out.append({"name": full, "schema": space, "fully_qualified": full if ":" in full else f"default:{full}", "type": "TABLE"})
        return out

    async def _read(self, req: ReadRequest) -> list[dict[str, Any]]:
        return [row_dict(k, c) for k, c in await asyncio.to_thread(self._backend.read, req)]

    async def describe_table(self, table: str, schema: str | None = None) -> SchemaResponse:
        """``row_key`` plus every ``family:qualifier`` seen in a bounded sample."""
        table = qualify(table, schema)
        req = validate_read({"table": table, "limit": DESCRIBE_SAMPLE})
        families = await asyncio.to_thread(self._backend.families, table)
        rows = await self._read(req)
        cols = [ColumnInfo(name="row_key", data_type=normalize_type("string"), native_type="bytes · row key", primary_key=True, nullable=False)]
        seen_fams: set[str] = set()
        names = sorted({c for r in rows for c in r if c != "row_key"})
        for name in names:
            fam = name.split(":", 1)[0]
            seen_fams.add(fam)
            values = [r.get(name) for r in rows]
            samples = [v for v in values if v is not None][:3]
            cols.append(ColumnInfo(name=name, data_type=normalize_type(_infer_type(values)), native_type=f"bytes · family {fam}",
                                   sample_values=samples))
        for fam in families:
            if fam not in seen_fams:
                cols.append(ColumnInfo(name=f"{fam}:*", data_type=normalize_type("binary"), native_type=f"bytes · family {fam} (no cells sampled)"))
        return SchemaResponse(name=table, database_type=self.database_type, columns=cols, row_count=None, table_type="TABLE")

    async def introspect_scope(self) -> dict:
        tables = await self.list_tables()
        spaces: dict[str, int] = {}
        for t in tables:
            spaces[t["schema"]] = spaces.get(t["schema"], 0) + 1
        return {"databases": [{"name": k, "schema_count": 1, "table_count": n} for k, n in sorted(spaces.items())],
                "objects": [{"database": t["schema"], "schema": None, "name": t["name"], "object_type": "table",
                             "is_writable_target": False, "is_federation_route": False} for t in tables]}

    # --- reads ---------------------------------------------------------------
    def _response(self, rows: list[dict[str, Any]], query: str, start: float, truncated: bool = False) -> QueryResponse:
        cols: list[str] = []
        for r in rows:
            for c in r:
                if c not in cols:
                    cols.append(c)
        return QueryResponse(columns=cols, rows=rows, row_count=len(rows), execution_time_ms=int((time.perf_counter() - start) * 1000),
                             database_type=self.database_type, query=query, query_type="hbase_read", truncated=truncated)

    async def execute(self, query: str | dict | list, max_rows: int = 1000, timeout_seconds: int | None = None, **_: Any) -> QueryResponse:
        """Run one JSON read request; writes and anything unrecognised are refused."""
        if isinstance(query, list):
            raise HBaseWriteRefused("Run one read request at a time")
        req = validate_read(query, default_limit=min(max_rows, 100))
        want = min(req.limit, max_rows)
        req.limit = want + 1 if req.op != "get" else req.limit
        start = time.perf_counter()
        rows = await self._read(req)
        import json

        shown = query if isinstance(query, str) else json.dumps(query, sort_keys=True)
        return self._response(rows[:want], shown, start, truncated=len(rows) > want)

    execute_query = execute

    async def sample(self, table: str, limit: int = 5) -> QueryResponse:
        return await self.read_rows(table, limit)

    async def read_rows(self, table: str, limit: int, offset: int = 0, order_by: str | None = None, order_dir: str = "asc") -> QueryResponse:
        """Rows in row-key order; HBase has no OFFSET, so the window up to the page is read and sliced."""
        if order_by and order_by != "row_key":
            raise ValueError("HBase returns rows in row-key order only")
        if order_dir.lower() != "asc":
            raise ValueError("HBase scans row keys ascending only")
        if offset + limit > MAX_SCAN:
            raise ValueError(f"HBase pages are read from the first row; stay within the first {MAX_SCAN} rows")
        req = validate_read({"table": table, "limit": max(1, offset + limit)})
        start = time.perf_counter()
        rows = await self._read(req)
        return self._response(rows[offset:offset + limit], f'{{"table": "{table}", "limit": {offset + limit}}}', start)

    async def analyze_column(self, table: str, column: str, where_clause: str | None = None, top_n: int = 10,
                             schema: str | None = None) -> dict[str, Any]:
        """Profile one ``family:qualifier`` (or ``row_key``) over a bounded sample.

        ``where_clause`` narrows the rows: a plain string is a row-key prefix; a
        JSON object may carry ``prefix``, ``start``/``end`` and a read-only
        ``filter``. ``schema`` is the namespace when ``table`` is unqualified.
        """
        table = qualify(table, schema)
        if not isinstance(column, str) or not column:
            raise ValueError(f"invalid column name: {column!r}")
        body: dict[str, Any] = {"table": table, "limit": ANALYZE_SAMPLE}
        if column != "row_key":
            body["columns"] = [column]
        if where_clause:
            body.update(_where(where_clause))
        req = validate_read(body)
        rows = await self._read(req)
        values = [r.get(column) for r in rows]
        if column != "row_key":
            # A row read through a column filter comes back only when it has the
            # cell, so a missing cell never shows up as a null; say so instead of
            # reporting a misleading 0% null rate.
            env = profile_values(values, top_n, sampled=True, schema_type="cell")
            env["null_count_note"] = "rows without this cell are not returned by a column-filtered read"
        else:
            env = profile_values(values, top_n, sampled=True, schema_type="row_key")
        env["sample_limit"] = ANALYZE_SAMPLE
        return env


def _where(where_clause: str) -> dict[str, Any]:
    import json

    text = where_clause.strip()
    if text.startswith("{"):
        try:
            obj = json.loads(text)
        except json.JSONDecodeError as e:
            raise HBaseWriteRefused(f"where_clause is not valid JSON: {e.msg}") from e
        if not isinstance(obj, dict) or not set(obj) <= {"prefix", "start", "end", "filter"}:
            raise HBaseWriteRefused("where_clause may carry only prefix, start/end or filter")
        return obj
    return {"prefix": text}


__all__ = ["HBaseBackend", "HBaseConnector", "prefix_end", "qualify", "row_dict"]
