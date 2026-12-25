"""Firebolt connector — firebolt-sdk DB-API, read-only.

Firebolt is a managed cloud warehouse; there is no local server. The
connector authenticates with a service account (client id + secret) and
binds one database + engine per connection, through the official
``firebolt-sdk`` DB-API (``firebolt.db.connect``). The SDK is synchronous,
so every call runs in a worker thread (``asyncio.to_thread``).

Config::

    {
        "client_id": "...",               # service account id
        "client_secret": "...",           # service account secret
        "account_name": "my-account",
        "database": "analytics",          # Firebolt database (= catalog)
        "engine_name": "reader_engine",   # engine that runs the queries
        "schema": "public",               # default schema
        "api_endpoint": "api.app.firebolt.io",  # override for other regions/envs
        "timeout_seconds": 120
    }

Read-only by construction: every user query passes the AST guard in
:mod:`datalic_firebolt.read_guard` before it reaches the SDK; the
connector itself only sends SELECT / EXPLAIN / information_schema reads;
and the README tells operators to give the service account a role with
USAGE + SELECT only.
"""

from __future__ import annotations

import asyncio
import logging
import threading
import time
from collections.abc import Callable
from typing import Any

from datalic_db_core import (
    BaseSQLColumnStatsMixin,
    ColumnInfo,
    DatabaseStats,
    ExplainResult,
    QueryResponse,
    SchemaResponse,
    TableStats,
    classify_result_columns_sql,
    normalize_type,
)
from datalic_db_core.security import validate_identifier

from datalic_firebolt.authoring import AUTHORING_GUIDANCE
from datalic_firebolt.read_guard import raise_if_not_read_only


logger = logging.getLogger(__name__)

DEFAULT_SCHEMA = "public"
DEFAULT_API_ENDPOINT = "api.app.firebolt.io"

#: Firebolt's own information_schema table types for user relations.
_TABLE_TYPES = ("BASE TABLE", "EXTERNAL", "FACT", "DIMENSION")


def _quote(identifier: str) -> str:
    """Firebolt identifier quoting: ``"name"`` with ``"`` doubled."""
    return '"' + str(identifier).replace('"', '""') + '"'


def _default_connect(**kwargs: Any) -> Any:
    """Open a firebolt-sdk DB-API connection (imported lazily: import-time purity)."""
    from firebolt.client.auth import ClientCredentials
    from firebolt.db import connect

    client_id = kwargs.pop("client_id")
    client_secret = kwargs.pop("client_secret")
    return connect(auth=ClientCredentials(client_id, client_secret), **kwargs)


class FireboltConnector(BaseSQLColumnStatsMixin):
    """Read-only Firebolt connector (one database + engine per connection)."""

    database_type = "firebolt"
    authoring_guidance = AUTHORING_GUIDANCE

    def __init__(
        self,
        config: dict[str, Any],
        *,
        connect_factory: Callable[..., Any] | None = None,
    ) -> None:
        self.config = config or {}
        self._client_id = self.config.get("client_id")
        self._client_secret = self.config.get("client_secret")
        self._account = self.config.get("account_name")
        self._database = self.config.get("database")
        self._engine = self.config.get("engine_name")
        self._api_endpoint = self.config.get("api_endpoint") or DEFAULT_API_ENDPOINT
        self._schema = self.config.get("schema") or DEFAULT_SCHEMA
        self._timeout_s = int(self.config.get("timeout_seconds", 120))
        self._connect_factory = connect_factory or _default_connect
        self._conn: Any | None = None
        # The SDK connection is not documented as thread-safe; serialise
        # cursor use across the worker threads asyncio.to_thread picks.
        self._lock = threading.Lock()

    # --- Connection -------------------------------------------------------

    async def connect(self) -> None:
        """Authenticate and bind the configured database + engine."""
        if self._conn is not None:
            return
        missing = [k for k, v in (("client_id", self._client_id),
                                  ("client_secret", self._client_secret),
                                  ("account_name", self._account)) if not v]
        if missing:
            raise ValueError(f"Firebolt config is missing: {', '.join(missing)}")
        kwargs: dict[str, Any] = {
            "client_id": self._client_id,
            "client_secret": self._client_secret,
            "account_name": self._account,
            "api_endpoint": self._api_endpoint,
        }
        if self._database:
            kwargs["database"] = self._database
        if self._engine:
            kwargs["engine_name"] = self._engine
        self._conn = await asyncio.to_thread(lambda: self._connect_factory(**kwargs))

    async def disconnect(self) -> None:
        """Close the SDK connection."""
        if self._conn is not None:
            conn, self._conn = self._conn, None
            await asyncio.to_thread(conn.close)

    async def test_connection(self) -> bool:
        """True when ``SELECT 1`` runs on the bound engine."""
        try:
            _, rows = await self._run("SELECT 1")
            return bool(rows)
        except Exception as e:
            logger.warning("[firebolt] test_connection failed: %s", e, exc_info=True)
            return False

    # --- Internal helpers -------------------------------------------------

    async def _run(
        self,
        sql: str,
        params: list[Any] | None = None,
        max_rows: int | None = None,
        timeout_seconds: int | None = None,
    ) -> tuple[list[str], list[tuple]]:
        """Run one statement (already guarded); return ``(columns, rows)``.

        ``max_rows`` fetches at most that many rows from the cursor so a
        huge result is never fully materialised client-side.
        """
        await self.connect()
        timeout = timeout_seconds or self._timeout_s

        def _go() -> tuple[list[str], list[tuple]]:
            with self._lock:
                cur = self._conn.cursor()
                try:
                    cur.execute(sql, params or None, timeout_seconds=timeout)
                    cols = [d[0] for d in (cur.description or [])]
                    rows = cur.fetchmany(max_rows) if max_rows else cur.fetchall()
                    return cols, [tuple(r) for r in rows]
                finally:
                    try:
                        cur.close()
                    except Exception as e:  # noqa: BLE001
                        logger.warning("[firebolt] cursor close failed: %s", e)

        return await asyncio.to_thread(_go)

    async def _dict_rows(self, sql: str, params: list[Any] | None = None) -> list[dict[str, Any]]:
        cols, rows = await self._run(sql, params)
        return [dict(zip(cols, r)) for r in rows]

    def _fqn(self, table: str, schema: str | None = None) -> str:
        validate_identifier(table, "table name")
        s = schema or self._schema
        validate_identifier(s, "schema name")
        return f"{_quote(s)}.{_quote(table)}"

    # --- Introspection ----------------------------------------------------

    async def list_catalogs(self) -> list[str]:
        """Databases visible to the service account (Firebolt catalogs)."""
        rows = await self._dict_rows(
            "SELECT catalog_name AS c FROM information_schema.catalogs ORDER BY catalog_name"
        )
        return [str(r["c"]) for r in rows]

    async def list_schemas(self) -> list[str]:
        """Schemas of the bound database."""
        rows = await self._dict_rows(
            "SELECT schema_name AS s FROM information_schema.schemata ORDER BY schema_name"
        )
        return [str(r["s"]) for r in rows]

    async def _list_relations(self, schema: str | None, types: tuple[str, ...]) -> list[dict]:
        s = schema or self._schema
        marks = ", ".join("?" for _ in types)
        rows = await self._dict_rows(
            "SELECT table_name AS n, table_type AS t FROM information_schema.tables "
            f"WHERE table_schema = ? AND table_type IN ({marks}) ORDER BY table_name",
            [s, *types],
        )
        return [
            {
                "name": str(r["n"]),
                "schema": s,
                "table_type": "VIEW" if str(r["t"]).upper() == "VIEW" else "TABLE",
                "fully_qualified": f"{_quote(s)}.{_quote(str(r['n']))}",
            }
            for r in rows
        ]

    async def list_tables(self, schema: str | None = None) -> list[dict[str, str]]:
        """Tables and views of ``schema`` with their quoted qualified name.

        Return-item shape:
            {"name": "<bare>", "schema": "<schema>", "table_type": "TABLE"|"VIEW",
             "fully_qualified": '"<schema>"."<bare>"'}
        """
        return await self._list_relations(schema, (*_TABLE_TYPES, "VIEW"))

    async def list_views(self, schema: str | None = None) -> list[dict[str, str]]:
        """Views only."""
        return await self._list_relations(schema, ("VIEW",))

    async def describe_table(self, table: str, schema: str | None = None) -> SchemaResponse:
        """Columns from information_schema.columns; rows/bytes from tables."""
        validate_identifier(table, "table name")
        s = schema or self._schema
        rows = await self._dict_rows(
            "SELECT column_name AS n, data_type AS t, is_nullable AS nl "
            "FROM information_schema.columns WHERE table_schema = ? AND table_name = ? "
            "ORDER BY ordinal_position",
            [s, table],
        )
        if not rows:
            raise ValueError(f"table not found: {s}.{table}")
        columns = [
            ColumnInfo(
                name=str(r["n"]),
                data_type=normalize_type(str(r["t"])),
                native_type=str(r["t"]),
                nullable=str(r.get("nl", "YES")).upper() in ("YES", "TRUE", "1"),
            )
            for r in rows
        ]
        stats = await self.get_table_stats(table, schema=s)
        return SchemaResponse(
            name=table, database_type=self.database_type, columns=columns,
            row_count=stats.row_count, total_size=stats.total_size,
            total_size_bytes=stats.total_size_bytes,
            table_type=(stats.extra or {}).get("table_type", "TABLE"),
        )

    # --- Query ------------------------------------------------------------

    async def execute_query(self, *args: Any, **kwargs: Any) -> QueryResponse:
        """Legacy alias for :meth:`execute`."""
        return await self.execute(*args, **kwargs)

    async def execute(
        self,
        query: str | dict | list,
        max_rows: int = 1000,
        timeout_seconds: int | None = None,
        order_by: str | None = None,
        order_dir: str = "asc",
        offset: int = 0,
    ) -> QueryResponse:
        """Run one read-only Firebolt statement.

        At most ``max_rows + 1`` rows are fetched so truncation is
        detectable. Grid sort/paging wraps the query as a subquery; Firebolt
        spells the tail ``ORDER BY ... LIMIT n OFFSET m``.
        """
        if not isinstance(query, str):
            raise ValueError("Firebolt requires a SQL query string")
        self.enforce_read_only(query)
        direction = (order_dir or "asc").lower()
        if direction not in ("asc", "desc"):
            raise ValueError(f"unknown sort direction: {order_dir!r} (expected 'asc' or 'desc')")

        run_query = query.rstrip().rstrip(";")
        if order_by or offset:
            tail = ""
            if order_by:
                validate_identifier(order_by, "order_by column")
                tail += f" ORDER BY {_quote(order_by)} {direction.upper()}"
            if max_rows:
                tail += f" LIMIT {int(max_rows) + 1}"
            if offset:
                tail += f" OFFSET {int(offset)}"
            run_query = f"SELECT * FROM ({run_query}) AS _q{tail}"

        start = time.perf_counter()
        columns, raw = await self._run(
            run_query, max_rows=(int(max_rows) + 1) if max_rows else None,
            timeout_seconds=timeout_seconds,
        )
        elapsed = int((time.perf_counter() - start) * 1000)
        truncated = bool(max_rows) and len(raw) > max_rows
        if truncated:
            raw = raw[:max_rows]
        rows = [dict(zip(columns, r)) for r in raw]
        return QueryResponse(
            columns=columns, rows=rows, row_count=len(rows), execution_time_ms=elapsed,
            database_type=self.database_type, query=query, truncated=truncated,
        )

    async def explain(self, query: str | dict | list, analyze: bool = False) -> ExplainResult:
        """``EXPLAIN`` the guarded query. ANALYZE executes it, so it is refused."""
        if not isinstance(query, str):
            raise ValueError("Firebolt requires a SQL query string for EXPLAIN")
        if analyze:
            raise ValueError("EXPLAIN ANALYZE executes the query; refused on a read-only connection")
        self.enforce_read_only(query)
        _, rows = await self._run(f"EXPLAIN {query.rstrip().rstrip(';')}")
        return ExplainResult(plan_text="\n".join(str(r[0]) for r in rows))

    # --- Metadata / stats -------------------------------------------------

    async def get_version(self) -> str:
        """Engine version via ``SELECT version()``."""
        try:
            _, rows = await self._run("SELECT version()")
            if rows and rows[0][0]:
                return f"Firebolt {rows[0][0]}"
        except Exception as e:
            logger.warning("[firebolt] version() unavailable: %s", e)
        return "Firebolt (unknown version)"

    async def get_database_stats(self) -> DatabaseStats:
        """Table count and compressed size of the bound database."""
        version = await self.get_version()
        rows = await self._dict_rows(
            "SELECT COUNT(*) AS n, SUM(compressed_bytes) AS b FROM information_schema.tables "
            "WHERE table_schema NOT IN ('information_schema')"
        )
        r = rows[0] if rows else {}
        size = int(r["b"]) if r.get("b") is not None else None
        return DatabaseStats(
            database_name=self._database or "", database_type=self.database_type,
            version=version, table_count=int(r.get("n") or 0), total_size_bytes=size,
            total_size=_format_bytes(size) if size is not None else None,
            extra={"engine": self._engine, "schema": self._schema},
        )

    async def get_table_stats(self, table: str, schema: str | None = None) -> TableStats:
        """Rows and bytes from information_schema.tables (metadata, no scan).

        Falls back to an exact ``COUNT(*)`` when the metadata has no row
        count (views, external tables).
        """
        validate_identifier(table, "table name")
        s = schema or self._schema
        rows = await self._dict_rows(
            "SELECT table_type AS t, number_of_rows AS r, compressed_bytes AS cb, "
            "uncompressed_bytes AS ub, last_altered AS la FROM information_schema.tables "
            "WHERE table_schema = ? AND table_name = ?",
            [s, table],
        )
        r = rows[0] if rows else {}
        ttype = "VIEW" if str(r.get("t", "")).upper() == "VIEW" else "TABLE"
        row_count = int(r["r"]) if r.get("r") is not None else None
        if row_count is None and ttype == "TABLE" and r:
            try:
                row_count = await self.count_rows(table, schema=s)
            except Exception as e:
                logger.warning("[firebolt] COUNT(*) fallback failed for %s.%s: %s", s, table, e)
        size = int(r["cb"]) if r.get("cb") is not None else None
        return TableStats(
            name=table, row_count=row_count, total_size_bytes=size,
            total_size=_format_bytes(size) if size is not None else None,
            last_modified=str(r["la"]) if r.get("la") is not None else None,
            extra={"table_type": ttype,
                   "uncompressed_bytes": int(r["ub"]) if r.get("ub") is not None else None},
        )

    async def sample(self, table: str, limit: int = 5) -> QueryResponse:
        """First ``limit`` rows of a table."""
        return await self.execute(f"SELECT * FROM {self._fqn(table)} LIMIT {int(limit)}",
                                  max_rows=limit)

    async def read_rows(
        self, table: str, limit: int, offset: int = 0,
        order_by: str | None = None, order_dir: str = "asc",
    ) -> QueryResponse:
        """Deterministic preview read (SupportsRowRead), ``LIMIT n OFFSET m``."""
        direction = (order_dir or "asc").lower()
        if direction not in ("asc", "desc"):
            raise ValueError(f"unknown sort direction: {order_dir!r} (expected 'asc' or 'desc')")
        order = ""
        if order_by:
            validate_identifier(order_by, "order_by column")
            order = f" ORDER BY {_quote(order_by)} {direction.upper()}"
        q = f"SELECT * FROM {self._fqn(table)}{order} LIMIT {int(limit)}"
        if offset:
            q += f" OFFSET {int(offset)}"
        return await self.execute(q, max_rows=limit)

    async def count_rows(self, table: str, schema: str | None = None) -> int:
        """Exact ``COUNT(*)`` (SupportsRowCount)."""
        _, rows = await self._run(f"SELECT COUNT(*) FROM {self._fqn(table, schema)}")
        return int(rows[0][0]) if rows else 0

    async def count_query(self, query: str | dict | list) -> int:
        """Exact row count of a read query's result (SupportsQueryCount)."""
        if not isinstance(query, str):
            raise ValueError("Firebolt requires a SQL query string")
        self.enforce_read_only(query)
        inner = query.rstrip("; \n\t")
        _, rows = await self._run(f"SELECT COUNT(*) FROM ({inner}) AS _c")
        return int(rows[0][0]) if rows else 0

    # --- BaseSQLColumnStatsMixin plumbing (analyze_column / column stats) ---

    async def _execute_stats_query(
        self, query: str, params: list | None = None,
    ) -> list[dict[str, Any]]:
        return await self._dict_rows(query, list(params) if params else None)

    def _get_schema(self) -> str:
        return self._schema

    def _quote(self, identifier: str) -> str:  # type: ignore[override]
        return _quote(identifier)

    async def _get_columns(self, table: str, schema: str) -> list[dict[str, str]]:
        return await self._dict_rows(
            "SELECT column_name AS column_name, data_type AS data_type "
            "FROM information_schema.columns WHERE table_schema = ? AND table_name = ? "
            "ORDER BY ordinal_position",
            [schema, table],
        )

    def _cast_to_varchar(self, expr: str) -> str:
        return f"CAST({expr} AS TEXT)"

    def _stddev_expression(self, col: str) -> str:
        return f"STDDEV_SAMP({col})"

    # --- Chart-axis classification / read-only --------------------------

    def classify_result_columns(self, columns: list, rows: list):
        """Delegate to the SQL-family default."""
        return classify_result_columns_sql(columns, rows)

    def enforce_read_only(self, query: str) -> None:
        """Refuse anything but one read-only Firebolt statement (canonical error)."""
        raise_if_not_read_only(query)

    async def introspect_scope(self) -> dict:
        """Scope for access control: the databases (catalogs) visible here."""
        databases: list[dict[str, Any]] = []
        try:
            for c in await self.list_catalogs():
                databases.append({"name": c, "schema_count": 0, "table_count": 0})
        except Exception as e:
            logger.warning("firebolt introspect_scope failed: %s", e, exc_info=True)
        return {"databases": databases, "objects": []}


def _format_bytes(n: int) -> str:
    size = float(n)
    for unit in ("B", "KB", "MB", "GB", "TB"):
        if size < 1024:
            return f"{size:.1f} {unit}"
        size /= 1024
    return f"{size:.1f} PB"


__all__ = ["FireboltConnector"]
