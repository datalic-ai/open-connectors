"""Google Cloud Bigtable connector — read-only row-key reads with the datalic-db-core interface.

Wide-column mapping onto the universal connector contract:

- ``list_tables``     -> tables of the configured instance
- ``describe_table``  -> ``row_key`` plus one ``family:qualifier`` column per
                         qualifier seen in a bounded sample (families with no
                         sampled cells are listed as ``family:*``)
- ``read_rows``       -> rows in row-key order (Bigtable has no OFFSET; the
                         window up to the page is read and sliced)
- ``execute``         -> one JSON read request (get / multi_get / prefix /
                         range / scan), validated by :mod:`datalic_bigtable.read_guard`
- ``analyze_column``  -> a profile of one ``family:qualifier`` over a bounded sample

Every driver call lives in :class:`BigtableBackend`, so the connector logic is
unit-testable with a fake backend. The google-cloud-bigtable client is
synchronous; calls run in a worker thread.
"""
from __future__ import annotations

import asyncio
import logging
import os
import time
from typing import Any

from datalic_bigtable.read_guard import validate_read as _read_only_guard
from datalic_db_core import ColumnInfo, QueryResponse, SchemaResponse, normalize_type

from datalic_bigtable.authoring import AUTHORING_GUIDANCE
from datalic_bigtable.profile import as_number, decode_bytes, profile_values
from datalic_bigtable.read_guard import BigtableWriteRefused, ReadRequest, validate_read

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


class BigtableBackend:
    """The only place google-cloud-bigtable is called."""

    def __init__(self, config: dict[str, Any]) -> None:
        self._config = config
        self._instance: Any = None

    def _connect(self) -> Any:
        if self._instance is not None:
            return self._instance
        from google.cloud import bigtable

        emulator = self._config.get("emulator_host")
        if emulator:
            # The client library reads the emulator address from this variable
            # when the client is built; it is set at connect time, never at import.
            os.environ["BIGTABLE_EMULATOR_HOST"] = str(emulator)
        kwargs: dict[str, Any] = {"project": self._config["project"], "admin": True}
        info = self._config.get("credentials_json")
        if info and not emulator:
            import json

            from google.oauth2 import service_account

            data = json.loads(info) if isinstance(info, str) else info
            kwargs["credentials"] = service_account.Credentials.from_service_account_info(data)
        client = bigtable.Client(**kwargs)
        self._instance = client.instance(self._config["instance"])
        return self._instance

    def close(self) -> None:
        self._instance = None

    def list_tables(self) -> list[str]:
        return sorted(t.table_id for t in self._connect().list_tables())

    def families(self, table: str) -> list[str]:
        return sorted(self._connect().table(table).list_column_families())

    def read(self, req: ReadRequest) -> list[tuple[bytes, Cells]]:
        from google.cloud.bigtable import row_filters as rf
        from google.cloud.bigtable.row_set import RowSet

        table = self._connect().table(req.table)
        latest: Any = rf.CellsColumnLimitFilter(1)
        if req.columns:
            parts = []
            for c in req.columns:
                fam, _, qual = c.partition(":")
                fam_f = rf.FamilyNameRegexFilter(_re2_literal(fam))
                parts.append(rf.RowFilterChain([fam_f, rf.ColumnQualifierRegexFilter(_re2_literal(qual).encode())]) if qual else fam_f)
            narrowed = parts[0] if len(parts) == 1 else rf.RowFilterUnion(parts)
            latest = rf.RowFilterChain([narrowed, rf.CellsColumnLimitFilter(1)])
        kwargs: dict[str, Any] = {"filter_": latest, "limit": req.limit}
        if req.op == "get":
            row = table.read_row(req.row_key.encode(), filter_=latest)
            return [] if row is None else [_cells(row)]
        if req.op == "multi_get":
            rs = RowSet()
            for k in req.row_keys:
                rs.add_row_key(k.encode())
            kwargs["row_set"] = rs
        elif req.op == "prefix":
            start = req.prefix.encode()
            kwargs.update(start_key=start, end_key=prefix_end(start))
        elif req.op == "range":
            kwargs.update(start_key=req.start.encode() if req.start else None, end_key=req.end.encode() if req.end else None)
        elif req.op == "scan":
            pass
        else:
            raise ValueError(f"unknown read op: {req.op!r}")
        return [_cells(r) for r in table.read_rows(**kwargs)]


def _re2_literal(text: str) -> str:
    """Escape ``text`` for an RE2 pattern that must match it exactly."""
    import re

    return "^" + re.escape(text) + "$"


def _cells(row: Any) -> tuple[bytes, Cells]:
    out: Cells = {}
    for fam, cols in row.cells.items():
        for qual, cells in cols.items():
            if cells:
                q = qual.decode("utf-8", "backslashreplace") if isinstance(qual, bytes) else str(qual)
                out[f"{fam}:{q}"] = cells[0].value
    return row.row_key, out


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


class BigtableConnector:
    """Read-only Google Cloud Bigtable driver."""

    database_type = "bigtable"
    #: This dialect's read guard, for db-core's ``enforce_read_only_native`` (query text is checked
    #: with it before it reaches the connection).
    read_only_guard = staticmethod(_read_only_guard)
    OBJECT_REF_LEVELS = 1  # table (the instance is the connection)
    authoring_guidance = AUTHORING_GUIDANCE

    def __init__(self, config: dict[str, Any], client: Any = None) -> None:
        self.config = dict(config)
        if client is None:
            for f in ("project", "instance"):
                if not self.config.get(f):
                    raise ValueError(f"Bigtable needs {f!r}")
        self._backend = client if client is not None else BigtableBackend(self.config)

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
            logger.warning("[bigtable] test_connection failed: %s", e, exc_info=True)
            return False

    async def get_version(self) -> str:
        return f"Cloud Bigtable ({'emulator' if self.config.get('emulator_host') else 'instance ' + str(self.config.get('instance'))})"

    # --- catalog -------------------------------------------------------------
    async def list_tables(self, schema: str | None = None) -> list[dict[str, Any]]:
        """Tables as ``{name, schema, fully_qualified, type}`` (schema = instance)."""
        inst = str(self.config.get("instance") or "")
        names = await asyncio.to_thread(self._backend.list_tables)
        return [{"name": n, "schema": inst, "fully_qualified": f"{inst}.{n}" if inst else n, "type": "TABLE"} for n in names]

    async def _read(self, req: ReadRequest) -> list[dict[str, Any]]:
        return [row_dict(k, c) for k, c in await asyncio.to_thread(self._backend.read, req)]

    async def describe_table(self, table: str, schema: str | None = None) -> SchemaResponse:
        """``row_key`` plus every ``family:qualifier`` seen in a bounded sample."""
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
        names = await asyncio.to_thread(self._backend.list_tables)
        inst = str(self.config.get("instance") or "")
        return {"databases": [{"name": inst, "schema_count": 1, "table_count": len(names)}],
                "objects": [{"database": inst, "schema": None, "name": n, "object_type": "table",
                             "is_writable_target": False, "is_federation_route": False} for n in names]}

    # --- reads ---------------------------------------------------------------
    def _response(self, rows: list[dict[str, Any]], query: str, start: float, truncated: bool = False) -> QueryResponse:
        cols: list[str] = []
        for r in rows:
            for c in r:
                if c not in cols:
                    cols.append(c)
        return QueryResponse(columns=cols, rows=rows, row_count=len(rows), execution_time_ms=int((time.perf_counter() - start) * 1000),
                             database_type=self.database_type, query=query, query_type="bigtable_read", truncated=truncated)

    async def execute(self, query: str | dict | list, max_rows: int = 1000, timeout_seconds: int | None = None, **_: Any) -> QueryResponse:
        """Run one JSON read request; writes and anything unrecognised are refused."""
        if isinstance(query, list):
            raise BigtableWriteRefused("Run one read request at a time")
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
        """Rows in row-key order; Bigtable has no OFFSET, so the window up to the page is read and sliced."""
        if order_by and order_by != "row_key":
            raise ValueError("Bigtable returns rows in row-key order only")
        if order_dir.lower() != "asc":
            raise ValueError("Bigtable scans row keys ascending only")
        if offset + limit > MAX_SCAN:
            raise ValueError(f"Bigtable pages are read from the first row; stay within the first {MAX_SCAN} rows")
        req = validate_read({"table": table, "limit": max(1, offset + limit)})
        start = time.perf_counter()
        rows = await self._read(req)
        return self._response(rows[offset:offset + limit], f'{{"table": "{table}", "limit": {offset + limit}}}', start)

    async def analyze_column(self, table: str, column: str, where_clause: str | None = None, top_n: int = 10,
                             schema: str | None = None) -> dict[str, Any]:
        """Profile one ``family:qualifier`` (or ``row_key``) over a bounded sample.

        ``where_clause`` narrows the rows: a plain string is a row-key prefix; a
        JSON object may carry ``prefix`` or ``start``/``end``. ``schema`` is
        accepted for the shared call shape and ignored (the instance is the scope).
        """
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
            raise BigtableWriteRefused(f"where_clause is not valid JSON: {e.msg}") from e
        if not isinstance(obj, dict) or not set(obj) <= {"prefix", "start", "end"}:
            raise BigtableWriteRefused("where_clause may carry only prefix or start/end")
        return obj
    return {"prefix": text}


__all__ = ["BigtableBackend", "BigtableConnector", "prefix_end", "row_dict"]
