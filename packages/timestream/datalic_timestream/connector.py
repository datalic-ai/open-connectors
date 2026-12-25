"""Amazon Timestream for LiveAnalytics connector — read-only SQL over the query API.

Config::

    {
        "region": "us-east-1",
        "database": "iot",                 # default database for browsing (optional)
        "access_key_id": "...",            # optional: else the AWS profile / environment / instance role
        "secret_access_key": "...",
        "session_token": "...",
        "profile": "datalic-ro"            # a named profile from ~/.aws
    }

Introspection uses Timestream's own statements through the same ``query``
call: ``SHOW DATABASES``, ``SHOW TABLES FROM``, ``DESCRIBE``.
"""

from __future__ import annotations

import asyncio
import logging
import time
from collections.abc import Callable
from typing import Any

from datalic_db_core import (
    BaseSQLColumnStatsMixin,
    ColumnInfo,
    QueryResponse,
    SchemaResponse,
    classify_result_columns_sql,
    normalize_type,
)
from datalic_db_core.security import validate_identifier

from datalic_timestream.authoring import AUTHORING_GUIDANCE
from datalic_timestream.read_guard import enforce_timestream_read_only, raise_if_not_read_only

logger = logging.getLogger(__name__)

#: Timestream scalar type → a type name db-core's normalizer knows.
SCALAR_TYPES: dict[str, str] = {
    "VARCHAR": "varchar", "BOOLEAN": "boolean", "BIGINT": "bigint", "DOUBLE": "double", "INTEGER": "integer",
    "TIMESTAMP": "timestamp", "DATE": "date", "TIME": "time", "INTERVAL_DAY_TO_SECOND": "interval",
    "INTERVAL_YEAR_TO_MONTH": "interval", "UNKNOWN": "unknown",
}
_PAGE = 1000


class TimestreamQueryError(RuntimeError):
    """Timestream refused or failed a query."""


def _quote(identifier: str) -> str:
    return '"' + str(identifier).replace('"', '""') + '"'


def column_type(info: dict[str, Any]) -> str:
    """A ``ColumnInfo.Type`` from the query API → a readable type name."""
    t = info or {}
    if "ScalarType" in t:
        return SCALAR_TYPES.get(t["ScalarType"], t["ScalarType"].lower())
    if "ArrayColumnInfo" in t:
        return f"array<{column_type(t['ArrayColumnInfo'].get('Type') or {})}>"
    if "TimeSeriesMeasureValueColumnInfo" in t:
        return "timeseries"
    if "RowColumnInfo" in t:
        return "row"
    raise ValueError(f"unknown Timestream column type: {t!r}")


def datum_value(datum: dict[str, Any], typ: dict[str, Any]) -> Any:
    """One ``Data`` cell → a Python value, converted by its column type."""
    if datum.get("NullValue"):
        return None
    if "ScalarValue" in datum:
        raw, scalar = datum["ScalarValue"], (typ or {}).get("ScalarType")
        if scalar in ("BIGINT", "INTEGER"):
            return int(raw)
        if scalar == "DOUBLE":
            return float(raw)
        if scalar == "BOOLEAN":
            return raw.lower() == "true"
        return raw
    if "ArrayValue" in datum:
        inner = ((typ or {}).get("ArrayColumnInfo") or {}).get("Type") or {}
        return [datum_value(d, inner) for d in datum["ArrayValue"]]
    if "TimeSeriesValue" in datum:
        inner = ((typ or {}).get("TimeSeriesMeasureValueColumnInfo") or {}).get("Type") or {}
        return [{"time": p.get("Time"), "value": datum_value(p.get("Value") or {}, inner)}
                for p in datum["TimeSeriesValue"]]
    if "RowValue" in datum:
        cols = (typ or {}).get("RowColumnInfo") or []
        return {c.get("Name") or f"c{i}": datum_value(d, c.get("Type") or {})
                for i, (c, d) in enumerate(zip(cols, datum["RowValue"].get("Data") or []))}
    return None


class TimestreamConnector(BaseSQLColumnStatsMixin):
    """Read-only Amazon Timestream for LiveAnalytics connector (one region)."""

    database_type = "timestream"
    authoring_guidance = AUTHORING_GUIDANCE
    #: Timestream SQL has duration literals (``ago(15m)``) and ``measure_value::double`` that a
    #: plain Trino parse refuses; the app and the SDK reach this guard (which reads them)
    #: through db-core's ``enforce_read_only_native`` instead of parsing the text themselves.
    read_only_guard = staticmethod(enforce_timestream_read_only)

    def __init__(self, config: dict[str, Any] | None = None, *, client: Any = None,
                 client_factory: Callable[[], Any] | None = None) -> None:
        self.config = dict(config or {})
        if client is None and client_factory is None and not self.config.get("region"):
            raise ValueError("Timestream needs 'region'")
        self._database = str(self.config.get("database") or "")
        self._client = client
        self._factory = client_factory

    # --- lifecycle -------------------------------------------------------------------
    def _open(self) -> Any:
        if self._factory is not None:
            return self._factory()
        import boto3

        cfg = self.config
        session = boto3.Session(profile_name=cfg.get("profile") or None,
                                aws_access_key_id=cfg.get("access_key_id") or None,
                                aws_secret_access_key=cfg.get("secret_access_key") or None,
                                aws_session_token=cfg.get("session_token") or None,
                                region_name=cfg.get("region"))
        return session.client("timestream-query")

    async def connect(self) -> None:
        """Create the query client (boto3 discovers the endpoint on first use)."""
        if self._client is None:
            self._client = await asyncio.to_thread(self._open)

    async def disconnect(self) -> None:
        """Drop the client."""
        client, self._client = self._client, None
        close = getattr(client, "close", None)
        if callable(close):
            await asyncio.to_thread(close)

    async def test_connection(self) -> bool:
        """True when ``SHOW DATABASES`` answers."""
        try:
            await self.list_schemas()
            return True
        except Exception as e:  # noqa: BLE001 — a failed probe is the answer
            logger.warning("[timestream] test_connection failed: %s", e, exc_info=True)
            return False

    # --- transport -------------------------------------------------------------------
    def _query_pages(self, sql: str, cap: int | None) -> tuple[list[str], list[tuple]]:
        columns: list[str] = []
        types: list[dict[str, Any]] = []
        rows: list[tuple] = []
        token = None
        while True:
            kwargs: dict[str, Any] = {"QueryString": sql, "MaxRows": _PAGE}
            if token:
                kwargs["NextToken"] = token
            page = self._client.query(**kwargs)
            if not columns:
                info = page.get("ColumnInfo") or []
                columns = [c.get("Name") or f"_col{i}" for i, c in enumerate(info)]
                types = [c.get("Type") or {} for c in info]
            for r in page.get("Rows") or []:
                rows.append(tuple(datum_value(d, t) for d, t in zip(r.get("Data") or [], types)))
                if cap is not None and len(rows) >= cap:
                    return columns, rows
            token = page.get("NextToken")
            if not token:
                return columns, rows

    async def _run(self, sql: str, cap: int | None = None) -> tuple[list[str], list[tuple]]:
        await self.connect()
        try:
            return await asyncio.to_thread(self._query_pages, sql, cap)
        except Exception as e:
            raise TimestreamQueryError(f"Timestream: {_one_line(e)}") from e

    async def _dict_rows(self, sql: str) -> list[dict[str, Any]]:
        columns, rows = await self._run(sql)
        return [dict(zip(columns, r)) for r in rows]

    # --- catalog ---------------------------------------------------------------------
    async def list_schemas(self) -> list[str]:
        """Databases (``SHOW DATABASES``)."""
        _, rows = await self._run("SHOW DATABASES")
        return sorted(str(r[0]) for r in rows if r and r[0])

    async def list_tables(self, schema: str | None = None) -> list[dict[str, Any]]:
        """Tables of ``schema`` (default: the configured database; none: every database)."""
        dbs = [schema or self._database] if (schema or self._database) else await self.list_schemas()
        out: list[dict[str, Any]] = []
        for db in dbs:
            validate_identifier(db, "database name")
            _, rows = await self._run(f"SHOW TABLES FROM {_quote(db)}")
            for r in rows:
                name = str(r[0])
                out.append({"name": name, "schema": db, "table_type": "TABLE",
                            "fully_qualified": f"{_quote(db)}.{_quote(name)}"})
        return out

    def _split(self, table: str, schema: str | None) -> tuple[str, str]:
        if schema is None and "." in table:
            schema, table = table.split(".", 1)
        db = schema or self._database
        if not db:
            raise ValueError("Timestream needs a database for the table (set 'database' or pass one)")
        validate_identifier(db, "database name")
        validate_identifier(table, "table name")
        return db, table

    def _fqn(self, table: str, schema: str | None = None) -> str:
        db, t = self._split(table, schema)
        return f"{_quote(db)}.{_quote(t)}"

    async def _describe(self, db: str, table: str) -> list[dict[str, Any]]:
        return await self._dict_rows(f"DESCRIBE {_quote(db)}.{_quote(table)}")

    async def describe_table(self, table: str, schema: str | None = None) -> SchemaResponse:
        """Columns from ``DESCRIBE``; each column's Timestream role (dimension, measure, time) is its description."""
        db, t = self._split(table, schema)
        rows = await self._describe(db, t)
        if not rows:
            raise ValueError(f"table not found or has no columns: {db}.{t}")
        cols = []
        for r in rows:
            vals = list(r.values())
            name, native = str(vals[0]), str(vals[1] if len(vals) > 1 else "")
            role = str(vals[2]) if len(vals) > 2 and vals[2] else None
            cols.append(ColumnInfo(name=name, data_type=normalize_type(native), native_type=native,
                                   description=role.replace("_", " ").lower() if role else None))
        return SchemaResponse(name=t, database_type=self.database_type, columns=cols, row_count=None)

    async def introspect_scope(self) -> dict:
        """Scope for access control: the databases and their tables."""
        databases, objects = [], []
        try:
            for db in ([self._database] if self._database else await self.list_schemas()):
                tables = await self.list_tables(db)
                databases.append({"name": db, "schema_count": 1, "table_count": len(tables)})
                objects += [{"database": db, "schema": None, "name": x["name"], "object_type": "table",
                             "is_writable_target": False, "is_federation_route": False} for x in tables]
        except Exception as e:  # noqa: BLE001 — scope is best effort
            logger.warning("timestream introspect_scope failed: %s", e, exc_info=True)
        return {"databases": databases, "objects": objects}

    # --- reads -----------------------------------------------------------------------
    def enforce_read_only(self, query: str) -> None:
        """Refuse anything but one read-only statement (canonical error)."""
        raise_if_not_read_only(query)

    async def execute(self, query: str | dict | list, max_rows: int = 1000, timeout_seconds: int | None = None,
                      order_by: str | None = None, order_dir: str = "asc", offset: int = 0) -> QueryResponse:
        """Run one read-only statement; at most ``max_rows`` rows come back."""
        if not isinstance(query, str):
            raise ValueError("Timestream requires a SQL query string")
        self.enforce_read_only(query)
        direction = (order_dir or "asc").lower()
        if direction not in ("asc", "desc"):
            raise ValueError(f"unknown sort direction: {order_dir!r} (expected 'asc' or 'desc')")
        run = query.strip().rstrip(";")
        cap = int(max_rows) + int(offset) + 1
        if order_by:
            validate_identifier(order_by, "order_by column")
            run = f"SELECT * FROM ({run}) AS _q ORDER BY {_quote(order_by)} {direction.upper()} LIMIT {cap}"
        start = time.perf_counter()
        columns, raw = await self._run(run, cap=cap)
        raw = raw[int(offset):]
        truncated = len(raw) > max_rows
        rows = [dict(zip(columns, r)) for r in raw[:max_rows]]
        return QueryResponse(columns=columns, rows=rows, row_count=len(rows),
                             execution_time_ms=int((time.perf_counter() - start) * 1000),
                             database_type=self.database_type, query=query, truncated=truncated)

    async def execute_query(self, *args: Any, **kwargs: Any) -> QueryResponse:
        """Legacy alias for :meth:`execute`."""
        return await self.execute(*args, **kwargs)

    async def sample(self, table: str, limit: int = 5) -> QueryResponse:
        """The newest ``limit`` rows."""
        return await self.execute(f"SELECT * FROM {self._fqn(table)} ORDER BY time DESC LIMIT {int(limit)}",
                                  max_rows=limit)

    async def read_rows(self, table: str, limit: int, offset: int = 0, order_by: str | None = None,
                        order_dir: str = "asc") -> QueryResponse:
        """Rows ``offset .. offset+limit``, newest first unless ``order_by`` is given."""
        direction = (order_dir or "asc").lower()
        if direction not in ("asc", "desc"):
            raise ValueError(f"unknown sort direction: {order_dir!r} (expected 'asc' or 'desc')")
        if order_by:
            validate_identifier(order_by, "order_by column")
            order = f"{_quote(order_by)} {direction.upper()}"
        else:
            order = "time DESC"
        q = f"SELECT * FROM {self._fqn(table)} ORDER BY {order} LIMIT {int(limit) + int(offset)}"
        return await self.execute(q, max_rows=limit, offset=offset)

    async def count_rows(self, table: str, schema: str | None = None) -> int:
        """Exact ``COUNT(*)`` (scans the table: billed by bytes scanned)."""
        _, rows = await self._run(f"SELECT COUNT(*) FROM {self._fqn(table, schema)}")
        return int(rows[0][0]) if rows else 0

    async def count_query(self, query: str | dict | list) -> int:
        """Exact row count of a read query's result."""
        if not isinstance(query, str):
            raise ValueError("Timestream requires a SQL query string")
        self.enforce_read_only(query)
        _, rows = await self._run(f"SELECT COUNT(*) FROM ({query.strip().rstrip(';')}) AS _c")
        return int(rows[0][0]) if rows else 0

    async def get_version(self) -> str:
        """Timestream has no version to report; name the service and region."""
        return f"Amazon Timestream for LiveAnalytics ({self.config.get('region') or 'default region'})"

    def classify_result_columns(self, columns: list, rows: list):
        """Delegate to the SQL-family default."""
        return classify_result_columns_sql(columns, rows)

    # --- BaseSQLColumnStatsMixin plumbing ------------------------------------------------
    async def _execute_stats_query(self, query: str, params: list | None = None) -> list[dict[str, Any]]:
        if params:
            raise ValueError("Timestream stats queries take no bound parameters")
        return await self._dict_rows(query)

    def _get_schema(self) -> str:
        return self._database

    def _quote(self, identifier: str) -> str:  # type: ignore[override]
        return _quote(identifier)

    async def _get_columns(self, table: str, schema: str) -> list[dict[str, str]]:
        rows = await self._describe(schema, table)
        out = []
        for r in rows:
            vals = list(r.values())
            out.append({"column_name": str(vals[0]), "data_type": str(vals[1] if len(vals) > 1 else "").lower()})
        return out

    def _avg_expression(self, col: str) -> str:
        return f"AVG(CAST({col} AS DOUBLE))"

    def _stddev_expression(self, col: str) -> str:
        return f"STDDEV_SAMP(CAST({col} AS DOUBLE))"


def _one_line(e: BaseException) -> str:
    return " ".join(str(e).split())[:500]


__all__ = ["SCALAR_TYPES", "TimestreamConnector", "TimestreamQueryError", "column_type", "datum_value"]
