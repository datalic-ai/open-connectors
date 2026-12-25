"""TDengine connector — read-only TDengine SQL over the REST interface (taosAdapter).

Time-series mapping onto the universal connector contract:

- ``list_tables``     -> super tables and normal tables of the database (child
  tables are instances of a super table and are reached through it)
- ``describe_table``  -> columns and tags (``native_type`` ends in ``· tag``)
- ``read_rows``       -> rows in timestamp order, paged with LIMIT / OFFSET
- ``execute``         -> one ``SELECT`` / ``SHOW`` / ``DESCRIBE``; anything else is refused
- ``analyze_column``  -> counts, distinct, min/max/avg/stddev and top values

Every SQL string is composed here and passes the same read guard as caller SQL.
"""
from __future__ import annotations

import base64
import datetime as _dt
import logging
import re
import time
from typing import Any

from datalic_db_core import ColumnInfo, QueryResponse, SchemaResponse

from datalic_tdengine.authoring import AUTHORING_GUIDANCE
from datalic_tdengine.profile import new_envelope
from datalic_tdengine.read_guard import assert_read_only, has_top_level_limit

logger = logging.getLogger(__name__)

_IDENT = re.compile(r"^[A-Za-z_][A-Za-z0-9_]{0,191}$")
_SYSTEM_DBS = frozenset({"information_schema", "performance_schema"})
_NUMERIC = ("TINYINT", "SMALLINT", "INT", "BIGINT", "FLOAT", "DOUBLE", "DECIMAL")
_TYPE_MAP = {"TIMESTAMP": "datetime", "BOOL": "boolean", "FLOAT": "float", "DOUBLE": "float", "DECIMAL": "float",
             "TINYINT": "integer", "SMALLINT": "integer", "INT": "integer", "BIGINT": "integer",
             "BINARY": "string", "VARCHAR": "string", "NCHAR": "string", "JSON": "json",
             "VARBINARY": "binary", "GEOMETRY": "binary", "BLOB": "binary", "MEDIUMBLOB": "binary"}
#: Largest result ``execute`` pulls for a SELECT that has no LIMIT of its own.
MAX_ROWS_CAP = 100000


def ident(name: str, what: str = "identifier") -> str:
    """Return ``name`` when it is a plain identifier, else raise ``ValueError``."""
    if not isinstance(name, str) or not _IDENT.match(name):
        raise ValueError(f"Invalid {what}: {name!r}")
    return name


def normal_type(native: str) -> str:
    """TDengine column type (``INT UNSIGNED``, ``VARCHAR``) → Datalic type token."""
    base = (native or "").upper().split("(")[0].split()[0] if native else ""
    return _TYPE_MAP.get(base, "unknown")


def plain(value: Any) -> Any:
    """A JSON-friendly copy of a REST value."""
    if isinstance(value, (_dt.datetime, _dt.date)):
        return value.isoformat()
    if isinstance(value, (bytes, bytearray)):
        return "0x" + bytes(value).hex()
    return value


class TDengineConnector:
    """Read-only TDengine driver over the REST ``/rest/sql`` endpoint."""

    database_type = "tdengine"
    authoring_guidance = AUTHORING_GUIDANCE
    OBJECT_REF_LEVELS = 2  # database.table

    def __init__(self, config: dict[str, Any] | None = None, client: Any = None) -> None:
        self.config = dict(config or {})
        self._url = str(self.config.get("url") or f"http://{self.config.get('host', 'localhost')}:"
                        f"{self.config.get('port', 6041)}").rstrip("/")
        db = self.config.get("database") or None
        self._db = ident(db, "database") if db else None
        self._timeout = float(self.config.get("timeout") or 30)
        self._client = client
        self._owns_client = client is None

    # --- lifecycle -----------------------------------------------------------
    async def connect(self) -> None:
        """Open the HTTP client (no request is sent)."""
        if self._client is not None:
            return
        import httpx

        headers = {"Content-Type": "text/plain"}
        if self.config.get("token"):
            headers["Authorization"] = f"Taosd {self.config['token']}"
        else:
            user = self.config.get("username") or self.config.get("user") or "root"
            pw = self.config.get("password") or ""
            headers["Authorization"] = "Basic " + base64.b64encode(f"{user}:{pw}".encode()).decode()
        self._client = httpx.AsyncClient(base_url=self._url, headers=headers, timeout=self._timeout,
                                         verify=bool(self.config.get("verify_tls", True)))
        self._owns_client = True

    async def disconnect(self) -> None:
        """Close the HTTP client this connector opened."""
        if self._client is not None and self._owns_client:
            await self._client.aclose()
        self._client = None

    async def test_connection(self) -> bool:
        """True when the server answers ``SELECT SERVER_VERSION()``."""
        try:
            await self.get_version()
            return True
        except Exception as e:  # noqa: BLE001 - a failed probe is the answer
            logger.warning("[tdengine] test_connection failed: %s", e, exc_info=True)
            return False

    async def _sql(self, sql: str) -> tuple[list[str], list[str], list[list[Any]]]:
        text = assert_read_only(sql)
        await self.connect()
        path = f"/rest/sql/{self._db}" if self._db else "/rest/sql"
        resp = await self._client.post(path, content=text.encode())
        try:
            body = resp.json()
        except ValueError as e:
            raise ValueError(f"TDengine returned HTTP {resp.status_code} without JSON: {resp.text[:200]}") from e
        if body.get("code", 0) != 0:
            raise ValueError(f"TDengine error {body.get('code')}: {body.get('desc', '')}")
        meta = body.get("column_meta") or []
        return [m[0] for m in meta], [m[1] for m in meta], body.get("data") or []

    async def _dicts(self, sql: str) -> list[dict[str, Any]]:
        cols, _, data = await self._sql(sql)
        return [dict(zip(cols, (plain(v) for v in row))) for row in data]

    def _split(self, table: str, schema: str | None = None) -> tuple[str, str]:
        if "." in table and not schema:
            schema, table = table.split(".", 1)
        db = schema or self._db
        if not db:
            raise ValueError(f"Name the database for {table!r} (database.table)")
        return ident(db, "database"), ident(table, "table name")

    # --- catalog -------------------------------------------------------------
    async def get_version(self) -> str:
        """Server product and version."""
        _, _, data = await self._sql("SELECT SERVER_VERSION()")
        return f"TDengine {data[0][0]}" if data else "TDengine"

    async def list_tables(self, schema: str | None = None) -> list[dict[str, Any]]:
        """Super tables and normal tables as ``{name, schema, fully_qualified, type}``."""
        db = ident(schema or self._db or "", "database")
        stables = await self._dicts(f"SELECT stable_name FROM information_schema.ins_stables WHERE db_name = '{db}'")
        normals = await self._dicts(f"SELECT table_name FROM information_schema.ins_tables "
                                    f"WHERE db_name = '{db}' AND type = 'NORMAL_TABLE'")
        out = [{"name": r["stable_name"], "schema": db, "fully_qualified": f"{db}.{r['stable_name']}",
                "type": "SUPER TABLE"} for r in stables]
        out += [{"name": r["table_name"], "schema": db, "fully_qualified": f"{db}.{r['table_name']}", "type": "TABLE"}
                for r in normals]
        return sorted(out, key=lambda t: t["name"])

    async def _describe(self, db: str, table: str) -> list[dict[str, Any]]:
        rows = await self._dicts(f"DESCRIBE {db}.{table}")
        if not rows:
            raise ValueError(f"No table {db}.{table}")
        return rows

    async def describe_table(self, table: str, schema: str | None = None) -> SchemaResponse:
        """Columns then tags; the first (timestamp) column is the primary key."""
        db, t = self._split(table, schema)
        cols = []
        for i, r in enumerate(await self._describe(db, t)):
            is_tag = str(r.get("note") or "").upper() == "TAG"
            native = str(r.get("type"))
            if native.upper() in ("VARCHAR", "BINARY", "NCHAR", "VARBINARY") and r.get("length"):
                native = f"{native}({r['length']})"
            cols.append(ColumnInfo(name=r["field"], data_type=normal_type(native),
                                   native_type=f"{native} · tag" if is_tag else native,
                                   primary_key=i == 0, nullable=i != 0))
        return SchemaResponse(name=t, database_type=self.database_type, columns=cols, row_count=None,
                              table_type="TABLE")

    async def introspect_scope(self) -> dict:
        """Databases (system ones hidden) and the configured database's tables."""
        dbs = [r["name"] for r in await self._dicts("SHOW DATABASES") if r.get("name") not in _SYSTEM_DBS]
        objects = []
        for db in dbs if not self._db else [self._db]:
            for t in await self.list_tables(db):
                objects.append({"database": db, "schema": None, "name": t["name"],
                                "object_type": "super_table" if t["type"] == "SUPER TABLE" else "table",
                                "is_writable_target": False, "is_federation_route": False})
        return {"databases": [{"name": d, "schema_count": 1, "table_count": sum(o["database"] == d for o in objects)}
                              for d in dbs], "objects": objects}

    # --- reads ---------------------------------------------------------------
    def _response(self, rows: list[dict[str, Any]], cols: list[str], sql: str, start: float,
                  truncated: bool = False) -> QueryResponse:
        return QueryResponse(columns=cols, rows=rows, row_count=len(rows),
                             execution_time_ms=int((time.perf_counter() - start) * 1000),
                             database_type=self.database_type, query=sql, query_type="sql", truncated=truncated)

    async def execute(self, query: str | dict | list, max_rows: int = 1000, timeout_seconds: int | None = None,
                      **_: Any) -> QueryResponse:
        """Run one read statement. A SELECT without its own LIMIT is capped at ``max_rows + 1``."""
        if not isinstance(query, str):
            raise ValueError("TDengine takes a SQL string")
        sql = assert_read_only(query)
        run = sql
        if sql.lstrip("( ").upper().startswith("SELECT") and not has_top_level_limit(sql):
            run = f"SELECT * FROM ({sql}) LIMIT {min(int(max_rows) + 1, MAX_ROWS_CAP)}"
        start = time.perf_counter()
        cols, _, data = await self._sql(run)
        rows = [dict(zip(cols, (plain(v) for v in row))) for row in data]
        return self._response(rows[:max_rows], cols, sql, start, truncated=len(rows) > max_rows)

    execute_query = execute

    async def sample(self, table: str, limit: int = 5) -> QueryResponse:
        """The first ``limit`` rows in timestamp order."""
        return await self.read_rows(table, limit)

    async def read_rows(self, table: str, limit: int, offset: int = 0, order_by: str | None = None,
                        order_dir: str = "asc") -> QueryResponse:
        """Rows ordered by ``order_by`` (default: the timestamp column), paged with LIMIT/OFFSET."""
        db, t = self._split(table)
        names = [r["field"] for r in await self._describe(db, t)]
        key = order_by or names[0]
        if key not in names:
            raise ValueError(f"unknown column {key!r} for {db}.{t}")
        direction = {"asc": "ASC", "desc": "DESC"}.get(order_dir.lower())
        if direction is None:
            raise ValueError(f"unknown sort direction: {order_dir!r}")
        sql = f"SELECT * FROM {db}.{t} ORDER BY `{key}` {direction} LIMIT {int(limit)} OFFSET {int(offset)}"
        start = time.perf_counter()
        cols, _, data = await self._sql(sql)
        return self._response([dict(zip(cols, (plain(v) for v in row))) for row in data], cols, sql, start)

    async def count_rows(self, table: str, schema: str | None = None) -> int:
        """Total rows (across every child table for a super table)."""
        db, t = self._split(table, schema)
        _, _, data = await self._sql(f"SELECT COUNT(*) FROM {db}.{t}")
        return int(data[0][0]) if data else 0

    async def analyze_column(self, table: str, column: str, where_clause: str | None = None, top_n: int = 10,
                             schema: str | None = None) -> dict[str, Any]:
        """Counts, distinct, numeric stats and top values for one column or tag.

        ``where_clause`` is a TDengine boolean expression (without ``WHERE``);
        the composed statement passes the read guard like any caller SQL.
        """
        if top_n < 1 or top_n > 100:
            raise ValueError(f"top_n must be in [1, 100]; got {top_n}")
        db, t = self._split(table, schema)
        desc = {r["field"]: r for r in await self._describe(db, t)}
        if column not in desc:
            raise ValueError(f"unknown column {column!r} for {db}.{t}")
        native = str(desc[column]["type"]).upper()
        is_tag = str(desc[column].get("note") or "").upper() == "TAG"
        c = f"`{ident(column, 'column')}`"
        src = f"{db}.{t}" + (f" WHERE {where_clause}" if where_clause else "")
        _, _, data = await self._sql(f"SELECT COUNT(*), COUNT({c}) FROM {src}")
        row_count, non_null = (int(data[0][0]), int(data[0][1])) if data else (0, 0)
        env = new_envelope(row_count, "tag" if is_tag else "column")
        env["non_null_count"] = non_null
        env["null_count"] = row_count - non_null
        env["null_rate"] = env["null_count"] / row_count if row_count else 0.0
        base = native.split("(")[0].split()[0]
        if base in _NUMERIC:
            env["inferred_type"] = "numeric"
            _, _, s = await self._sql(f"SELECT MIN({c}), MAX({c}), AVG({c}), STDDEV({c}) FROM {src}")
            if s:
                env["min"], env["max"], env["mean"], env["stddev"] = s[0]
        elif base == "TIMESTAMP":
            env["inferred_type"] = "datetime"
            _, _, s = await self._sql(f"SELECT MIN({c}), MAX({c}) FROM {src}")
            if s:
                env["min"], env["max"] = plain(s[0][0]), plain(s[0][1])
        elif base == "BOOL":
            env["inferred_type"] = "boolean"
        else:
            env["inferred_type"] = "string"
        _, _, d = await self._sql(f"SELECT COUNT(*) FROM (SELECT DISTINCT {c} FROM {src})")
        env["distinct_count"] = int(d[0][0]) if d else 0
        env["cardinality_ratio"] = env["distinct_count"] / row_count if row_count else 0.0
        threshold = top_n * 10
        if env["distinct_count"] == 0:
            env["top_values_skipped_reason"] = "no values"
        elif env["distinct_count"] > threshold:
            env["top_values_skipped_reason"] = (f"high cardinality ({env['distinct_count']:,} distinct > "
                                                f"threshold {threshold:,})")
        else:
            _, _, top = await self._sql(f"SELECT {c}, COUNT(*) AS n FROM {src} GROUP BY {c} ORDER BY n DESC LIMIT {top_n}")
            env["top_values"] = [{"value": plain(v), "count": int(n)} for v, n in top if v is not None]
        return env


__all__ = ["MAX_ROWS_CAP", "TDengineConnector", "ident", "normal_type", "plain"]
