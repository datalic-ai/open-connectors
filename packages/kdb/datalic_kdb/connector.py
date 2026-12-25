"""kdb+ connector — read-only q select / exec over IPC (PyKX).

Mapping onto the universal connector contract:

- ``list_tables``     -> ``tables[]`` of the root namespace
- ``describe_table``  -> ``meta`` (q type char → Datalic type; key columns flagged)
- ``read_rows``       -> ``select[offset limit;<col] from t``
- ``execute``         -> one guarded ``select`` / ``exec``, capped with ``sublist``
- ``analyze_column``  -> counts, distinct, min/max/avg/sdev and top values

Every q fragment is composed here. Caller text passes
:func:`datalic_kdb.read_guard.assert_read_only` before it is wrapped; the
wrappers use only names validated by :func:`check_name`.

PyKX is imported lazily and runs in unlicensed mode by default, which
supports IPC to a remote q process and conversion of results to Python.
"""
from __future__ import annotations

import asyncio
import datetime as _dt
import logging
import os
import time
import uuid
from typing import Any

from datalic_kdb.read_guard import assert_read_only as _read_only_guard
from datalic_db_core import ColumnInfo, QueryResponse, SchemaResponse

from datalic_kdb.authoring import AUTHORING_GUIDANCE
from datalic_kdb.profile import new_envelope
from datalic_kdb.read_guard import assert_read_only, check_name

logger = logging.getLogger(__name__)

#: q ``meta`` type char → (Datalic type, q type name).
Q_TYPES: dict[str, tuple[str, str]] = {
    "b": ("boolean", "boolean"), "g": ("string", "guid"), "x": ("integer", "byte"), "h": ("integer", "short"),
    "i": ("integer", "int"), "j": ("integer", "long"), "e": ("float", "real"), "f": ("float", "float"),
    "c": ("string", "char"), "s": ("string", "symbol"), "p": ("datetime", "timestamp"), "m": ("date", "month"),
    "d": ("date", "date"), "z": ("datetime", "datetime"), "n": ("string", "timespan"), "u": ("string", "minute"),
    "v": ("string", "second"), "t": ("string", "time"), " ": ("array", "mixed list"),
}
_NUMERIC = frozenset("xhijef")
_ORDERED = frozenset("xhijefpmdznuvt")
MAX_ROWS_CAP = 100000


def q_type(char: str) -> tuple[str, str]:
    """``meta`` type char → ``(datalic_type, native_type)``; uppercase means a list column."""
    if not isinstance(char, str) or len(char) != 1:
        raise ValueError(f"unknown q type char: {char!r}")
    if char.isupper():
        inner = Q_TYPES.get(char.lower())
        if inner is None:
            raise ValueError(f"unknown q type char: {char!r}")
        return "array", f"list of {inner[1]}"
    if char not in Q_TYPES:
        raise ValueError(f"unknown q type char: {char!r}")
    return Q_TYPES[char]


def plain(value: Any) -> Any:
    """A JSON-friendly copy of a converted q value."""
    if value is None or isinstance(value, (bool, int, float, str)):
        if isinstance(value, float) and value != value:  # q null float arrives as NaN
            return None
        return value
    if isinstance(value, bytes):
        return value.decode("utf-8", "replace")
    if isinstance(value, (_dt.datetime, _dt.date, _dt.time)):
        return value.isoformat()
    if isinstance(value, _dt.timedelta):
        return str(value)
    if isinstance(value, uuid.UUID):
        return str(value)
    if isinstance(value, dict):
        return {str(plain(k)): plain(v) for k, v in value.items()}
    if isinstance(value, (list, tuple)):
        return [plain(v) for v in value]
    if hasattr(value, "item"):  # numpy scalar
        return plain(value.item())
    if hasattr(value, "tolist"):
        return plain(value.tolist())
    return str(value)


def to_rows(value: Any) -> list[dict[str, Any]]:
    """Turn a converted q result (table dict-of-lists, list, dict, atom) into rows."""
    if isinstance(value, dict) and value and all(isinstance(v, list) for v in value.values()) and \
            len({len(v) for v in value.values()}) == 1:
        cols = list(value)
        return [{str(c): plain(value[c][k]) for c in cols} for k in range(len(value[cols[0]]))]
    if isinstance(value, dict):
        return [{"key": plain(k), "value": plain(v)} for k, v in value.items()]
    if isinstance(value, list):
        return [r if isinstance(r, dict) else {"value": plain(r)} for r in (plain(v) for v in value)]
    return [{"value": plain(value)}]


class KdbConnector:
    """Read-only kdb+ driver over q IPC."""

    database_type = "kdb"
    #: This dialect's read guard, for ``enforce_read_only_native`` (query text is checked with it
    #: before it reaches the connection).
    read_only_guard = staticmethod(_read_only_guard)
    authoring_guidance = AUTHORING_GUIDANCE

    def __init__(self, config: dict[str, Any] | None = None, client: Any = None) -> None:
        self.config = dict(config or {})
        self._host = str(self.config.get("host") or "localhost")
        self._port = int(self.config.get("port") or 5000)
        self._timeout = float(self.config.get("timeout") or 30)
        self._client = client
        self._owns_client = client is None

    # --- lifecycle -----------------------------------------------------------
    def _open(self) -> Any:
        if not self.config.get("licensed"):
            os.environ.setdefault("PYKX_UNLICENSED", "true")
        import pykx

        return pykx.SyncQConnection(host=self._host, port=self._port,
                                    username=self.config.get("username") or "",
                                    password=self.config.get("password") or "",
                                    timeout=self._timeout, tls=bool(self.config.get("tls", False)))

    async def connect(self) -> None:
        """Open the IPC connection."""
        if self._client is None:
            self._client = await asyncio.to_thread(self._open)
            self._owns_client = True

    async def disconnect(self) -> None:
        """Close the IPC connection this connector opened."""
        if self._client is not None and self._owns_client and hasattr(self._client, "close"):
            await asyncio.to_thread(self._client.close)
        self._client = None

    async def test_connection(self) -> bool:
        """True when the q process answers a version request."""
        try:
            await self.get_version()
            return True
        except Exception as e:  # noqa: BLE001 - a failed probe is the answer
            logger.warning("[kdb] test_connection failed: %s", e, exc_info=True)
            return False

    async def _q(self, text: str) -> Any:
        await self.connect()

        def go() -> Any:
            res = self._client(text)
            return res.py() if hasattr(res, "py") else res

        return await asyncio.to_thread(go)

    # --- catalog -------------------------------------------------------------
    async def get_version(self) -> str:
        """``kdb+ <.z.K> <.z.k>``."""
        v = await self._q('"kdb+ ", (string .z.K), " ", string .z.k')
        text = plain(v)
        return text if isinstance(text, str) else f"kdb+ {text}"

    async def list_tables(self, schema: str | None = None) -> list[dict[str, Any]]:
        """Root-namespace tables as ``{name, schema, fully_qualified, type}`` (``schema`` is ignored)."""
        names = plain(await self._q("string tables[]")) or []
        return [{"name": n, "schema": None, "fully_qualified": n, "type": "TABLE"} for n in sorted(names)]

    async def _meta(self, table: str) -> tuple[list[dict[str, Any]], list[str]]:
        t = check_name(table, "table name")
        meta = to_rows(await self._q(f"{{update string c, string t from 0!meta x}} {t}"))
        keys = plain(await self._q(f"string keys {t}")) or []
        if not meta:
            raise ValueError(f"No table {table!r}")
        return meta, keys

    async def describe_table(self, table: str, schema: str | None = None) -> SchemaResponse:
        """Columns from ``meta``; key columns of a keyed table are the primary key."""
        meta, keys = await self._meta(table)
        cols = []
        for r in meta:
            dtype, native = q_type(r["t"] if r["t"] else " ")
            if r.get("a"):
                native = f"{native} · attr {r['a']}"
            cols.append(ColumnInfo(name=r["c"], data_type=dtype, native_type=native, primary_key=r["c"] in keys))
        return SchemaResponse(name=table, database_type=self.database_type, columns=cols, row_count=None,
                              table_type="KEYED TABLE" if keys else "TABLE")

    async def introspect_scope(self) -> dict:
        """One database (the q process) holding its root-namespace tables."""
        tables = await self.list_tables()
        return {"databases": [{"name": "root", "schema_count": 1, "table_count": len(tables)}],
                "objects": [{"database": "root", "schema": None, "name": t["name"], "object_type": "table",
                             "is_writable_target": False, "is_federation_route": False} for t in tables]}

    # --- reads ---------------------------------------------------------------
    def _response(self, rows: list[dict[str, Any]], query: str, start: float, truncated: bool = False) -> QueryResponse:
        cols: dict[str, None] = {}
        for r in rows:
            for k in r:
                cols.setdefault(k, None)
        return QueryResponse(columns=list(cols), rows=rows, row_count=len(rows),
                             execution_time_ms=int((time.perf_counter() - start) * 1000),
                             database_type=self.database_type, query=query, query_type="q", truncated=truncated)

    async def execute(self, query: str | dict | list, max_rows: int = 1000, timeout_seconds: int | None = None,
                      **_: Any) -> QueryResponse:
        """Run one guarded ``select`` / ``exec``; at most ``max_rows`` rows come back."""
        q = assert_read_only(query)
        cap = min(int(max_rows) + 1, MAX_ROWS_CAP)
        start = time.perf_counter()
        # Unkey a keyed result so rows carry their key columns; cap on the server side.
        res = await self._q(f"{{$[99h=type x;$[98h=type key x;0!x;x];x]}} {cap} sublist ({q})")
        rows = to_rows(res)
        return self._response(rows[:max_rows], q, start, truncated=len(rows) > max_rows)

    execute_query = execute

    async def sample(self, table: str, limit: int = 5) -> QueryResponse:
        """The first ``limit`` rows."""
        return await self.read_rows(table, limit)

    async def read_rows(self, table: str, limit: int, offset: int = 0, order_by: str | None = None,
                        order_dir: str = "asc") -> QueryResponse:
        """Rows ``offset .. offset+limit`` in table order, or sorted by ``order_by``."""
        t = check_name(table, "table name")
        meta, _ = await self._meta(t)
        names = [r["c"] for r in meta]
        sort = ""
        if order_by:
            if order_by not in names:
                raise ValueError(f"unknown column {order_by!r} for {t}")
            arrow = {"asc": "<", "desc": ">"}.get(order_dir.lower())
            if arrow is None:
                raise ValueError(f"unknown sort direction: {order_dir!r}")
            sort = f";{arrow}{check_name(order_by, 'column')}"
        q = f"select[{int(offset)} {int(limit)}{sort}] from 0!{t}"
        start = time.perf_counter()
        return self._response(to_rows(await self._q(q)), q, start)

    async def count_rows(self, table: str, schema: str | None = None) -> int:
        """``count t``."""
        return int(plain(await self._q(f"count {check_name(table, 'table name')}")) or 0)

    async def analyze_column(self, table: str, column: str, where_clause: str | None = None, top_n: int = 10,
                             schema: str | None = None) -> dict[str, Any]:
        """Counts, distinct, numeric stats and top values for one column.

        ``where_clause`` is a q where phrase (without ``where``); it is checked
        by the read guard as ``select from <table> where <clause>``.
        ``schema`` is accepted and ignored (q has no schema level here).
        """
        if top_n < 1 or top_n > 100:
            raise ValueError(f"top_n must be in [1, 100]; got {top_n}")
        t = check_name(table, "table name")
        c = check_name(column, "column")
        meta, _ = await self._meta(t)
        types = {r["c"]: (r["t"] or " ") for r in meta}
        if c not in types:
            raise ValueError(f"unknown column {column!r} for {t}")
        w = ""
        if where_clause:
            assert_read_only(f"select from {t} where {where_clause}")
            w = f" where {where_clause}"
        src = f"from 0!{t}{w}"
        row_count = int(plain(await self._q(f"exec count i {src}")) or 0)
        env = new_envelope(row_count, "column")
        nn = int(plain(await self._q(f"exec sum not null {c} {src}")) or 0) if types[c].islower() else row_count
        env["non_null_count"] = nn
        env["null_count"] = row_count - nn
        env["null_rate"] = env["null_count"] / row_count if row_count else 0.0
        tc = types[c]
        env["inferred_type"] = {"b": "boolean", "s": "string", "c": "string", "g": "string"}.get(
            tc, "numeric" if tc in _NUMERIC else "datetime" if tc in "pmdz" else "unknown")
        if tc.isupper() or tc == " ":
            env["top_values_skipped_reason"] = "list column"
            return env
        env["distinct_count"] = int(plain(await self._q(f"exec count distinct {c} {src}")) or 0)
        env["cardinality_ratio"] = env["distinct_count"] / row_count if row_count else 0.0
        if tc in _ORDERED and nn:
            env["min"] = plain(await self._q(f"exec min {c} {src}"))
            env["max"] = plain(await self._q(f"exec max {c} {src}"))
        if tc in _NUMERIC and nn:
            env["mean"] = plain(await self._q(f"exec avg {c} {src}"))
            env["stddev"] = plain(await self._q(f"exec sdev {c} {src}")) if nn > 1 else None
        threshold = top_n * 10
        if env["distinct_count"] == 0:
            env["top_values_skipped_reason"] = "no values"
        elif env["distinct_count"] > threshold:
            env["top_values_skipped_reason"] = (f"high cardinality ({env['distinct_count']:,} distinct > "
                                                f"threshold {threshold:,})")
        else:
            top = to_rows(await self._q(f"0!select[{top_n};>n] n:count i by v:{c} {src}"))
            env["top_values"] = [{"value": r["v"], "count": int(r["n"])} for r in top if r["v"] not in (None, "")]
        return env


__all__ = ["KdbConnector", "MAX_ROWS_CAP", "Q_TYPES", "plain", "q_type", "to_rows"]
