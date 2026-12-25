"""Azure Data Explorer (Kusto) connector — read-only KQL over the query endpoint.

Config::

    {
        "cluster": "https://mycluster.westeurope.kusto.windows.net",
        "database": "Telemetry",
        "auth": "azcli",            # azcli | app | token | none
        "tenant_id": "...",         # app
        "client_id": "...",         # app
        "client_secret": "...",     # app
        "access_token": "...",      # token (a Microsoft Entra access token for the cluster)
        "timeout": 60               # seconds per query (server timeout)
    }

``auth: none`` is for the Kusto emulator (Kustainer), which has no sign-in.
``azcli`` uses this computer's ``az login``.

Mapping onto the universal connector contract:

- ``list_tables``    -> ``.show database schema as json``: tables and materialized views
- ``describe_table`` -> the same schema document (Kusto has no keys)
- ``read_rows``      -> ``['T'] | take n`` (sorted with ``sort by`` when asked)
- ``execute``        -> one guarded KQL query, capped with ``| take``
- ``analyze_column`` -> ``summarize count(), dcount(), min(), max(), avg(), stdev()`` and a top-N
"""

from __future__ import annotations

import asyncio
import datetime as _dt
import json
import logging
import time
import uuid
from decimal import Decimal
from typing import Any

from datalic_db_core import ColumnInfo, QueryResponse, SchemaResponse

from datalic_kusto.authoring import AUTHORING_GUIDANCE
from datalic_kusto.read_guard import KqlQueryRefused, assert_read_only, check_name, display_name, quote_name

logger = logging.getLogger(__name__)

#: Kusto scalar type → Datalic type.
KUSTO_TYPES: dict[str, str] = {
    "bool": "boolean", "boolean": "boolean", "datetime": "datetime", "date": "datetime", "dynamic": "json",
    "guid": "string", "uuid": "string", "int": "integer", "long": "integer", "real": "float", "double": "float",
    "string": "string", "timespan": "string", "time": "string", "decimal": "decimal",
}
_NUMERIC = frozenset({"int", "long", "real", "double", "decimal"})
_ORDERED = _NUMERIC | {"datetime", "date", "timespan", "time", "string"}
AUTH_MODES = ("azcli", "app", "token", "none")


class KustoQueryError(RuntimeError):
    """Kusto refused or failed a request."""


def kusto_type(name: str) -> str:
    """A Kusto type name (``long``, ``System.Int64`` is not one) → Datalic type; unknown raises."""
    key = (name or "").strip().lower()
    if key not in KUSTO_TYPES:
        raise ValueError(f"unknown Kusto type: {name!r}")
    return KUSTO_TYPES[key]


def plain(value: Any) -> Any:
    """A JSON-friendly copy of one Kusto cell."""
    if value is None or isinstance(value, (bool, int, str)):
        return value
    if isinstance(value, float):
        return None if value != value else value
    if isinstance(value, Decimal):
        return value
    if isinstance(value, (_dt.datetime, _dt.date)):
        return value.isoformat()
    if isinstance(value, _dt.timedelta):
        return str(value)
    if isinstance(value, uuid.UUID):
        return str(value)
    if isinstance(value, dict):
        return {str(k): plain(v) for k, v in value.items()}
    if isinstance(value, (list, tuple)):
        return [plain(v) for v in value]
    return str(value)


def _read_only_guard(query: object) -> None:
    """``read_only_guard`` for db-core's ``enforce_read_only_native``."""
    assert_read_only(query)


class KustoConnector:
    """Read-only Azure Data Explorer / Kusto connector (one database)."""

    database_type = "kusto"
    authoring_guidance = AUTHORING_GUIDANCE
    read_only_guard = staticmethod(_read_only_guard)

    def __init__(self, config: dict[str, Any] | None = None, *, client: Any = None) -> None:
        self.config = dict(config or {})
        self._cluster = str(self.config.get("cluster") or self.config.get("url") or self.config.get("host") or "")
        self._database = str(self.config.get("database") or "")
        if client is None and (not self._cluster or not self._database):
            raise ValueError("Kusto needs 'cluster' and 'database'")
        self._auth = str(self.config.get("auth") or ("none" if _is_local(self._cluster) else "azcli")).lower()
        if self._auth not in AUTH_MODES:
            raise ValueError(f"unknown Kusto auth: {self._auth!r} (expected one of {', '.join(AUTH_MODES)})")
        self._timeout = int(self.config.get("timeout") or 60)
        self._client = client
        self._schema: dict[str, Any] | None = None

    # --- lifecycle -------------------------------------------------------------------
    def _open(self) -> Any:
        from azure.kusto.data import KustoClient, KustoConnectionStringBuilder as K

        c = self._cluster
        if self._auth == "none":
            kcsb = K.with_no_authentication(c)
        elif self._auth == "azcli":
            kcsb = K.with_az_cli_authentication(c)
        elif self._auth == "app":
            kcsb = K.with_aad_application_key_authentication(
                c, str(self.config.get("client_id") or ""), str(self.config.get("client_secret") or ""),
                str(self.config.get("tenant_id") or ""))
        elif self._auth == "token":
            kcsb = K.with_aad_application_token_authentication(c, str(self.config.get("access_token") or ""))
        else:  # pragma: no cover — validated in __init__
            raise ValueError(f"unknown Kusto auth: {self._auth!r}")
        return KustoClient(kcsb)

    async def connect(self) -> None:
        """Open the client (requests sign in lazily)."""
        if self._client is None:
            self._client = await asyncio.to_thread(self._open)

    async def disconnect(self) -> None:
        """Close the client this connector opened."""
        client, self._client = self._client, None
        self._schema = None
        close = getattr(client, "close", None)
        if callable(close):
            await asyncio.to_thread(close)

    async def test_connection(self) -> bool:
        """True when the database answers ``print 1``."""
        try:
            _, rows = await self._query("print ok=1")
            return bool(rows)
        except Exception as e:  # noqa: BLE001 — a failed probe is the answer
            logger.warning("[kusto] test_connection failed: %s", e, exc_info=True)
            return False

    # --- transport -------------------------------------------------------------------
    def _properties(self) -> Any:
        from azure.kusto.data import ClientRequestProperties

        p = ClientRequestProperties()
        p.set_option(ClientRequestProperties.request_timeout_option_name, _dt.timedelta(seconds=self._timeout))
        return p

    async def _call(self, kind: str, text: str) -> tuple[list[str], list[str], list[list[Any]]]:
        await self.connect()

        def go() -> tuple[list[str], list[str], list[list[Any]]]:
            if kind == "query":
                resp = self._client.execute_query(self._database, text, self._properties())
            elif kind == "mgmt":
                resp = self._client.execute_mgmt(self._database, text)
            else:  # pragma: no cover — internal dispatch
                raise ValueError(f"unknown Kusto request kind: {kind!r}")
            table = resp.primary_results[0]
            cols = [c.column_name for c in table.columns]
            types = [c.column_type for c in table.columns]
            return cols, types, [[plain(v) for v in row] for row in table]

        try:
            return await asyncio.to_thread(go)
        except Exception as e:
            raise KustoQueryError(f"Kusto: {_one_line(e)}") from e

    async def _query(self, kql: str) -> tuple[list[str], list[list[Any]]]:
        cols, _, rows = await self._call("query", kql)
        return cols, rows

    # --- catalog ---------------------------------------------------------------------
    async def _database_schema(self) -> dict[str, Any]:
        if self._schema is None:
            _, _, rows = await self._call("mgmt", ".show database schema as json")
            doc = json.loads(rows[0][0]) if rows and isinstance(rows[0][0], str) else (rows[0][0] if rows else {})
            dbs = (doc or {}).get("Databases") or {}
            self._schema = next(iter(dbs.values()), {}) if dbs else {}
        return self._schema

    async def list_tables(self, schema: str | None = None) -> list[dict[str, Any]]:
        """Tables and materialized views: ``{name, schema, table_type, fully_qualified}``."""
        doc = await self._database_schema()
        out = []
        for key, kind in (("Tables", "TABLE"), ("MaterializedViews", "MATERIALIZED VIEW")):
            for name in sorted((doc.get(key) or {})):
                out.append({"name": name, "schema": None, "table_type": kind, "fully_qualified": display_name(name)})
        return out

    async def _columns(self, table: str) -> tuple[list[dict[str, Any]], str]:
        table = check_name(table, "table name")
        doc = await self._database_schema()
        for key, kind in (("Tables", "TABLE"), ("MaterializedViews", "MATERIALIZED VIEW")):
            entity = (doc.get(key) or {}).get(table)
            if entity:
                return list(entity.get("OrderedColumns") or []), kind
        raise ValueError(f"No table {table!r} in {self._database}")

    async def describe_table(self, table: str, schema: str | None = None) -> SchemaResponse:
        """Columns and their Kusto types (Kusto has no primary or foreign keys)."""
        table = check_name(table, "table name")
        cols, kind = await self._columns(table)
        out = []
        for c in cols:
            native = str(c.get("CslType") or "")
            out.append(ColumnInfo(name=str(c.get("Name")), data_type=KUSTO_TYPES.get(native.lower(), "unknown"),
                                  native_type=native, description=c.get("DocString") or None))
        return SchemaResponse(name=table, database_type=self.database_type, columns=out, row_count=None,
                              table_type=kind)

    async def introspect_scope(self) -> dict:
        """One database holding its tables and materialized views."""
        objects: list[dict[str, Any]] = []
        try:
            for t in await self.list_tables():
                objects.append({"database": self._database, "schema": None, "name": t["name"],
                                "object_type": "table", "is_writable_target": False, "is_federation_route": False})
        except Exception as e:  # noqa: BLE001 — scope is best effort
            logger.warning("kusto introspect_scope failed: %s", e, exc_info=True)
        return {"databases": [{"name": self._database, "schema_count": 1, "table_count": len(objects)}],
                "objects": objects}

    async def get_version(self) -> str:
        """``Kusto <engine version>``."""
        try:
            _, _, rows = await self._call("mgmt", ".show version")
            ver = rows[0][1] if rows and len(rows[0]) > 1 else None
        except KustoQueryError as e:
            logger.info("[kusto] .show version unavailable: %s", e)
            ver = None
        return f"Kusto {ver}" if ver else "Kusto (unknown version)"

    # --- reads -----------------------------------------------------------------------
    def enforce_read_only(self, query: object) -> None:
        """Refuse anything but a read-only KQL query (as ``PermissionError``)."""
        try:
            assert_read_only(query)
        except KqlQueryRefused as e:
            raise PermissionError(str(e)) from e

    def _response(self, cols: list[str], rows: list[list[Any]], query: str, start: float,
                  truncated: bool) -> QueryResponse:
        return QueryResponse(columns=cols, rows=[dict(zip(cols, r)) for r in rows], row_count=len(rows),
                             execution_time_ms=int((time.perf_counter() - start) * 1000),
                             database_type=self.database_type, query=query, query_type="kql", truncated=truncated)

    async def execute(self, query: str | dict | list, max_rows: int = 1000, timeout_seconds: int | None = None,
                      order_by: str | None = None, order_dir: str = "asc", offset: int = 0, **_: Any) -> QueryResponse:
        """Run one guarded KQL query; at most ``max_rows`` rows come back."""
        try:
            kql = assert_read_only(query)
        except KqlQueryRefused as e:
            raise PermissionError(str(e)) from e
        direction = (order_dir or "asc").lower()
        if direction not in ("asc", "desc"):
            raise ValueError(f"unknown sort direction: {order_dir!r} (expected 'asc' or 'desc')")
        tail = ""
        if order_by:
            tail += f"\n| sort by {quote_name(order_by)} {direction}"
        cap = int(max_rows) + int(offset) + 1
        tail += f"\n| take {cap}"
        start = time.perf_counter()
        cols, rows = await self._query(kql + tail)
        rows = rows[int(offset):]
        truncated = len(rows) > max_rows
        return self._response(cols, rows[:max_rows], kql, start, truncated)

    execute_query = execute

    async def sample(self, table: str, limit: int = 5) -> QueryResponse:
        """``limit`` rows."""
        return await self.read_rows(table, limit)

    async def read_rows(self, table: str, limit: int, offset: int = 0, order_by: str | None = None,
                        order_dir: str = "asc") -> QueryResponse:
        """Rows ``offset .. offset+limit`` (sorted by ``order_by`` when given)."""
        return await self.execute(quote_name(table), max_rows=limit, order_by=order_by, order_dir=order_dir,
                                  offset=offset)

    async def count_rows(self, table: str, schema: str | None = None) -> int:
        """``T | count``."""
        _, rows = await self._query(f"{quote_name(table)} | count")
        return int(rows[0][0]) if rows else 0

    async def count_query(self, query: str | dict | list) -> int:
        """Rows a read query returns (``<query> | count``)."""
        try:
            kql = assert_read_only(query)
        except KqlQueryRefused as e:
            raise PermissionError(str(e)) from e
        _, rows = await self._query(f"{kql}\n| count")
        return int(rows[0][0]) if rows else 0

    async def analyze_column(self, table: str, column: str, where_clause: str | None = None, top_n: int = 10,
                             schema: str | None = None) -> dict[str, Any]:
        """Counts, distinct, numeric stats and top values for one column.

        ``where_clause`` is a KQL predicate (without ``where``); it is guarded
        as ``<table> | where <clause>``.
        """
        if top_n < 1 or top_n > 100:
            raise ValueError(f"top_n must be in [1, 100]; got {top_n}")
        table = check_name(table, "table name")
        cols, _ = await self._columns(table)
        types = {str(c.get("Name")): str(c.get("CslType") or "").lower() for c in cols}
        if column not in types:
            raise ValueError(f"unknown column {column!r} for {table}")
        src = quote_name(table)
        if where_clause:
            src = assert_read_only(f"{src} | where {where_clause}")
        c, t = quote_name(column), types[column]
        aggs = ["row_count=count()", f"non_null=countif(isnotnull({c}) and tostring({c}) != '')",
                f"distinct_count=dcount({c})"]
        if t in _ORDERED:
            aggs += [f"min_val=min({c})", f"max_val=max({c})"]
        if t in _NUMERIC:
            aggs += [f"avg_val=avg({c})", f"stddev_val=stdev({c})"]
        cnames, rows = await self._query(f"{src} | summarize {', '.join(aggs)}")
        core = dict(zip(cnames, rows[0])) if rows else {}
        row_count = int(core.get("row_count") or 0)
        non_null = int(core.get("non_null") or 0)
        distinct = int(core.get("distinct_count") or 0)
        env: dict[str, Any] = {
            "row_count": row_count, "non_null_count": non_null, "null_count": row_count - non_null,
            "null_rate": (row_count - non_null) / row_count if row_count else 0.0,
            "distinct_count": distinct, "cardinality_ratio": distinct / row_count if row_count else 0.0,
            "min": core.get("min_val"), "max": core.get("max_val"), "mean": core.get("avg_val"),
            "stddev": core.get("stddev_val"), "top_values": [], "top_values_skipped_reason": None,
            "schema_type": t,
            "inferred_type": "numeric" if t in _NUMERIC else "datetime" if t in ("datetime", "date") else
            "boolean" if t in ("bool", "boolean") else "string",
        }
        if t == "dynamic":
            env["top_values_skipped_reason"] = "dynamic column"
        elif distinct == 0:
            env["top_values_skipped_reason"] = "no values"
        elif distinct > top_n * 10:
            env["top_values_skipped_reason"] = f"high cardinality ({distinct:,} distinct > threshold {top_n * 10:,})"
        else:
            _, top = await self._query(f"{src} | where isnotnull({c}) | summarize cnt=count() by v={c} "
                                       f"| top {int(top_n)} by cnt desc")
            env["top_values"] = [{"value": r[0], "count": int(r[1])} for r in top]
        return env

    def classify_result_columns(self, columns: list, rows: list):
        """Delegate to the SQL-family default (it reads values, not query text)."""
        from datalic_db_core import classify_result_columns_sql

        return classify_result_columns_sql(columns, rows)


def _is_local(url: str) -> bool:
    return any(h in url for h in ("localhost", "127.0.0.1", "[::1]"))


def _one_line(e: BaseException) -> str:
    return " ".join(str(e).split())[:500]


__all__ = ["AUTH_MODES", "KUSTO_TYPES", "KustoConnector", "KustoQueryError", "kusto_type", "plain"]
