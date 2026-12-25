"""Google Cloud Spanner connector — read-only, GoogleSQL and PostgreSQL-interface databases.

Config::

    {
        "project": "my-project",
        "instance": "my-instance",
        "database": "my-db",
        "service_account_info": {...},     # a service-account key (JSON), or
        "service_account_file": "~/key.json",
        "access_token": "...",              # a user OAuth token
        "emulator_host": "localhost:9010",  # the Cloud Spanner emulator: no credentials
        "database_role": "reader"           # fine-grained access control role (optional)
    }

With none of the credential fields, Application Default Credentials are used.

Read-only twice: every user query passes :mod:`datalic_spanner.read_guard`
first, then runs in a single-use read-only snapshot, where Spanner refuses
DML itself. Introspection reads ``INFORMATION_SCHEMA`` the same way.
"""

from __future__ import annotations

import asyncio
import base64
import datetime as _dt
import logging
import time
from collections.abc import Callable
from decimal import Decimal
from typing import Any

from datalic_db_core import (
    BaseSQLColumnStatsMixin,
    ColumnInfo,
    DatabaseStats,
    QueryResponse,
    SchemaResponse,
    TableStats,
    classify_result_columns_sql,
    normalize_type,
)
from datalic_db_core.security import validate_identifier

from datalic_spanner.authoring import GOOGLESQL_GUIDANCE, POSTGRESQL_GUIDANCE
from datalic_spanner.read_guard import raise_if_not_read_only

logger = logging.getLogger(__name__)

#: A query runner: SQL text → (column names, rows). Tests inject one; the
#: real one runs the SQL in a single-use read-only snapshot.
Runner = Callable[[str], tuple[list[str], list[tuple]]]

_GOOGLESQL = "googlesql"
_POSTGRESQL = "postgresql"


class SpannerQueryError(RuntimeError):
    """Spanner refused or failed a statement."""


def plain(value: Any) -> Any:
    """A JSON-friendly copy of one Spanner cell value."""
    if value is None or isinstance(value, (bool, int, float, str)):
        return value
    if isinstance(value, Decimal):
        return value  # exact; the caller's JSON layer decides how to print it
    if isinstance(value, (_dt.datetime, _dt.date)):
        return value.isoformat()
    if isinstance(value, bytes):
        return base64.b64encode(value).decode("ascii")
    if isinstance(value, dict):
        return {str(k): plain(v) for k, v in value.items()}
    if isinstance(value, (list, tuple)):
        return [plain(v) for v in value]
    return str(value)


class SpannerConnector(BaseSQLColumnStatsMixin):
    """Read-only Cloud Spanner connector (one database)."""

    database_type = "spanner"
    product_name = "Spanner"
    authoring_guidance = GOOGLESQL_GUIDANCE

    def __init__(self, config: dict[str, Any] | None = None, *, runner: Runner | None = None,
                 dialect: str | None = None) -> None:
        self.config = dict(config or {})
        for key in ("project", "instance", "database"):
            if not self.config.get(key) and runner is None:
                raise ValueError(f"Spanner needs '{key}'")
        self._runner = runner
        self._dialect = dialect
        self._client: Any = None
        self._database: Any = None
        self._lock = asyncio.Lock()
        if dialect is not None:
            self._set_dialect(dialect)

    # --- dialect -----------------------------------------------------------------
    def _set_dialect(self, dialect: str) -> None:
        if dialect not in (_GOOGLESQL, _POSTGRESQL):
            raise ValueError(f"unknown Spanner dialect: {dialect!r}")
        self._dialect = dialect
        # Instance attribute: db-core reads the note from the connection's own connector.
        self.authoring_guidance = POSTGRESQL_GUIDANCE if dialect == _POSTGRESQL else GOOGLESQL_GUIDANCE

    @property
    def dialect(self) -> str:
        """``googlesql`` or ``postgresql`` (GoogleSQL until connected)."""
        return self._dialect or _GOOGLESQL

    @property
    def _pg(self) -> bool:
        return self.dialect == _POSTGRESQL

    def _quote(self, identifier: str) -> str:  # type: ignore[override]
        """Backticks on GoogleSQL, double quotes on PostgreSQL databases."""
        if self._pg:
            return '"' + str(identifier).replace('"', '""') + '"'
        return "`" + str(identifier).replace("`", "\\`") + "`"

    def _lit(self, value: str) -> str:
        """A string literal (only ever for validated identifiers)."""
        return "'" + str(value).replace("\\", "\\\\").replace("'", "\\'" if not self._pg else "''") + "'"

    # --- connection --------------------------------------------------------------
    def _credentials(self) -> Any:
        cfg = self.config
        if cfg.get("emulator_host"):
            from google.auth.credentials import AnonymousCredentials

            return AnonymousCredentials()
        info = cfg.get("service_account_info")
        if info:
            import json

            from google.oauth2 import service_account

            data = json.loads(info) if isinstance(info, str) else info
            return service_account.Credentials.from_service_account_info(data)
        if cfg.get("service_account_file"):
            import os

            from google.oauth2 import service_account

            return service_account.Credentials.from_service_account_file(
                os.path.expanduser(str(cfg["service_account_file"])))
        if cfg.get("access_token"):
            from google.oauth2.credentials import Credentials

            return Credentials(token=str(cfg["access_token"]))
        return None  # Application Default Credentials

    def _open(self) -> Any:
        from google.cloud import spanner

        kwargs: dict[str, Any] = {"project": self.config["project"], "credentials": self._credentials()}
        if self.config.get("emulator_host"):
            kwargs["client_options"] = {"api_endpoint": str(self.config["emulator_host"])}
            kwargs["disable_builtin_metrics"] = True
        self._client = spanner.Client(**kwargs)
        instance = self._client.instance(self.config["instance"])
        role = self.config.get("database_role")
        db = instance.database(self.config["database"], database_role=role) if role else \
            instance.database(self.config["database"])
        db.reload()  # fails fast on a missing database or no permission; also loads the dialect
        return db

    async def connect(self) -> None:
        """Open the database handle and read its SQL dialect."""
        if self._runner is not None or self._database is not None:
            return
        async with self._lock:
            if self._database is not None:
                return
            try:
                db = await asyncio.to_thread(self._open)
            except Exception as e:
                raise SpannerQueryError(f"Spanner: {_one_line(e)}") from e
            self._database = db
            dialect = getattr(getattr(db, "database_dialect", None), "name", "") or ""
            self._set_dialect(_POSTGRESQL if dialect.upper() == "POSTGRESQL" else _GOOGLESQL)

    async def disconnect(self) -> None:
        """Drop the database handle (the client's channels close with it)."""
        self._database = None
        client, self._client = self._client, None
        close = getattr(client, "close", None)
        if callable(close):
            try:
                await asyncio.to_thread(close)
            except Exception as e:  # noqa: BLE001 — closing must not mask the caller's flow
                logger.warning("[spanner] client close failed: %s", e)

    async def test_connection(self) -> bool:
        """True when the database answers ``SELECT 1``."""
        try:
            _, rows = await self._run("SELECT 1")
            return bool(rows)
        except Exception as e:  # noqa: BLE001 — a failed probe is the answer
            logger.warning("[spanner] test_connection failed: %s", e, exc_info=True)
            return False

    def _snapshot_run(self, sql: str) -> tuple[list[str], list[tuple]]:
        with self._database.snapshot() as snap:
            result = snap.execute_sql(sql)
            rows = [tuple(r) for r in result]
            columns = [f.name for f in (result.fields or [])]
        return columns, rows

    async def _run(self, sql: str) -> tuple[list[str], list[tuple]]:
        """Run one connector-composed or already guarded statement."""
        await self.connect()
        fn = self._runner or self._snapshot_run
        try:
            columns, rows = await asyncio.to_thread(fn, sql)
        except Exception as e:
            raise SpannerQueryError(f"Spanner: {_one_line(e)}") from e
        return columns, [tuple(plain(v) for v in r) for r in rows]

    async def _dict_rows(self, sql: str) -> list[dict[str, Any]]:
        columns, rows = await self._run(sql)
        return [dict(zip(columns, r)) for r in rows]

    # --- introspection -----------------------------------------------------------
    def _info(self, view: str) -> str:
        return f"information_schema.{view}" if self._pg else f"INFORMATION_SCHEMA.{view.upper()}"

    def _user_schema_filter(self, col: str) -> str:
        """Leave out Spanner's own schemas."""
        if self._pg:
            return f"{col} NOT IN ('information_schema', 'pg_catalog', 'spanner_sys')"
        return f"{col} NOT IN ('INFORMATION_SCHEMA', 'SPANNER_SYS')"

    def _default_schema(self) -> str:
        return "public" if self._pg else ""

    async def list_schemas(self) -> list[str]:
        """Schemas holding user tables (GoogleSQL's nameless default schema is ``""``)."""
        await self.connect()
        rows = await self._dict_rows(
            f"SELECT DISTINCT table_schema AS s FROM {self._info('tables')} "
            f"WHERE {self._user_schema_filter('table_schema')} ORDER BY s")
        return [str(r["s"] or "") for r in rows]

    def _relation(self, schema: str, name: str, table_type: str) -> dict[str, Any]:
        fq = f"{self._quote(schema)}.{self._quote(name)}" if schema else self._quote(name)
        return {"name": name, "schema": schema or None, "table_type": table_type, "fully_qualified": fq}

    async def list_tables(self, schema: str | None = None) -> list[dict[str, Any]]:
        """Tables and views; ``schema`` None lists every user schema.

        Item shape: ``{"name", "schema", "table_type": "TABLE"|"VIEW", "fully_qualified"}``.
        """
        await self.connect()
        where = self._user_schema_filter("table_schema")
        if schema is not None:
            if schema:
                validate_identifier(schema, "schema name")
            where = f"table_schema = {self._lit(schema)}"
        rows = await self._dict_rows(
            f"SELECT table_schema AS s, table_name AS n, table_type AS t FROM {self._info('tables')} "
            f"WHERE {where} ORDER BY s, n")
        return [self._relation(str(r["s"] or ""), str(r["n"]),
                               "VIEW" if "VIEW" in str(r["t"] or "").upper() else "TABLE") for r in rows]

    def _split(self, table: str, schema: str | None) -> tuple[str, str]:
        """``(schema, table)`` — a dotted ``sch.t`` name splits; else the default schema."""
        if schema is None and "." in table:
            schema, table = table.split(".", 1)
        validate_identifier(table, "table name")
        s = self._default_schema() if schema is None else schema
        if s:
            validate_identifier(s, "schema name")
        return s, table

    def _fqn(self, table: str, schema: str | None = None) -> str:
        s, t = self._split(table, schema)
        return f"{self._quote(s)}.{self._quote(t)}" if s else self._quote(t)

    async def _columns(self, schema: str, table: str) -> list[dict[str, Any]]:
        type_col = "spanner_type" if self._pg else "SPANNER_TYPE"
        return await self._dict_rows(
            f"SELECT column_name AS c, {type_col} AS t, is_nullable AS n FROM {self._info('columns')} "
            f"WHERE table_schema = {self._lit(schema)} AND table_name = {self._lit(table)} "
            f"ORDER BY ordinal_position")

    async def _primary_key(self, schema: str, table: str) -> list[str]:
        rows = await self._dict_rows(
            f"SELECT column_name AS c FROM {self._info('index_columns')} "
            f"WHERE table_schema = {self._lit(schema)} AND table_name = {self._lit(table)} "
            f"AND index_type = 'PRIMARY_KEY' ORDER BY ordinal_position")
        return [str(r["c"]) for r in rows]

    async def _foreign_keys(self, schema: str, table: str) -> dict[str, str]:
        """Column → ``<referenced table>.<referenced column>``."""
        tc, kcu, ccu = self._info("table_constraints"), self._info("key_column_usage"), \
            self._info("constraint_column_usage")
        try:
            rows = await self._dict_rows(
                f"SELECT kcu.column_name AS c, ccu.table_name AS rt, ccu.column_name AS rc "
                f"FROM {tc} AS tc JOIN {kcu} AS kcu ON tc.constraint_name = kcu.constraint_name "
                f"AND tc.constraint_schema = kcu.constraint_schema "
                f"JOIN {ccu} AS ccu ON tc.constraint_name = ccu.constraint_name "
                f"AND tc.constraint_schema = ccu.constraint_schema "
                f"WHERE tc.constraint_type = 'FOREIGN KEY' AND tc.table_schema = {self._lit(schema)} "
                f"AND tc.table_name = {self._lit(table)}")
        except SpannerQueryError as e:
            logger.warning("[spanner] foreign keys of %s unavailable: %s", table, e)
            return {}
        return {str(r["c"]): f"{r['rt']}.{r['rc']}" for r in rows}

    async def describe_table(self, table: str, schema: str | None = None) -> SchemaResponse:
        """Columns, primary key and foreign keys from ``INFORMATION_SCHEMA`` (no scan)."""
        await self.connect()
        s, t = self._split(table, schema)
        cols = await self._columns(s, t)
        if not cols:
            raise ValueError(f"table not found or has no columns: {t}")
        pk = set(await self._primary_key(s, t))
        fks = await self._foreign_keys(s, t)
        columns = []
        for r in cols:
            native = str(r["t"] or "")
            columns.append(ColumnInfo(
                name=str(r["c"]), data_type=normalize_type(native), native_type=native,
                nullable=str(r.get("n") or "YES").upper() == "YES", primary_key=str(r["c"]) in pk,
                foreign_key=fks.get(str(r["c"]))))
        views = {x["name"] for x in await self.list_tables(s) if x["table_type"] == "VIEW"}
        return SchemaResponse(name=t, database_type=self.database_type, columns=columns, row_count=None,
                              table_type="VIEW" if t in views else "TABLE")

    async def introspect_scope(self) -> dict:
        """Scope for access control: the one database and its tables."""
        objects: list[dict[str, Any]] = []
        try:
            for t in await self.list_tables():
                objects.append({"database": self.config.get("database"), "schema": t["schema"],
                                "name": t["name"], "object_type": t["table_type"].lower(),
                                "is_writable_target": False, "is_federation_route": False})
        except Exception as e:  # noqa: BLE001 — scope is best effort, the caller shows what was found
            logger.warning("spanner introspect_scope failed: %s", e, exc_info=True)
        return {"databases": [{"name": self.config.get("database"), "schema_count": 1,
                               "table_count": len(objects)}], "objects": objects}

    # --- query -------------------------------------------------------------------
    def enforce_read_only(self, query: str) -> None:
        """Refuse anything but one read-only statement (canonical error).

        Before the database's dialect is known (not connected yet), a query is
        refused only when it is not a read in either dialect — so a write is
        refused without opening a connection, and the exact check runs again
        after connecting.
        """
        if self._dialect is None:
            try:
                raise_if_not_read_only(query, dialect=_GOOGLESQL)
            except PermissionError:
                raise_if_not_read_only(query, dialect=_POSTGRESQL)
            return
        raise_if_not_read_only(query, dialect=self.dialect)

    async def execute(self, query: str | dict | list, max_rows: int = 1000, timeout_seconds: int | None = None,
                      order_by: str | None = None, order_dir: str = "asc", offset: int = 0) -> QueryResponse:
        """Run one read-only statement in a read-only snapshot; at most ``max_rows`` rows come back."""
        if not isinstance(query, str):
            raise ValueError("Spanner requires a SQL query string")
        self.enforce_read_only(query)
        await self.connect()
        self.enforce_read_only(query)
        direction = (order_dir or "asc").lower()
        if direction not in ("asc", "desc"):
            raise ValueError(f"unknown sort direction: {order_dir!r} (expected 'asc' or 'desc')")
        run = query.strip().rstrip(";")
        cap = int(max_rows) + 1 if max_rows else None
        if order_by or offset or cap:
            tail = ""
            if order_by:
                validate_identifier(order_by, "order_by column")
                tail += f" ORDER BY {self._quote(order_by)} {direction.upper()}"
            if cap:
                tail += f" LIMIT {cap}"
            if offset:
                tail += f" OFFSET {int(offset)}"
            run = f"SELECT * FROM ({run}) AS _q{tail}"
        start = time.perf_counter()
        columns, raw = await self._run(run)
        elapsed = int((time.perf_counter() - start) * 1000)
        truncated = bool(max_rows) and len(raw) > max_rows
        raw = raw[:max_rows] if max_rows else raw
        rows = [dict(zip(columns, r)) for r in raw]
        return QueryResponse(columns=columns, rows=rows, row_count=len(rows), execution_time_ms=elapsed,
                             database_type=self.database_type, query=query, truncated=truncated)

    async def execute_query(self, *args: Any, **kwargs: Any) -> QueryResponse:
        """Legacy alias for :meth:`execute`."""
        return await self.execute(*args, **kwargs)

    async def sample(self, table: str, limit: int = 5) -> QueryResponse:
        """The first ``limit`` rows."""
        return await self.read_rows(table, limit)

    async def read_rows(self, table: str, limit: int, offset: int = 0, order_by: str | None = None,
                        order_dir: str = "asc") -> QueryResponse:
        """Rows ``offset .. offset+limit`` (sorted by ``order_by`` when given)."""
        direction = (order_dir or "asc").lower()
        if direction not in ("asc", "desc"):
            raise ValueError(f"unknown sort direction: {order_dir!r} (expected 'asc' or 'desc')")
        order = ""
        if order_by:
            validate_identifier(order_by, "order_by column")
            order = f" ORDER BY {self._quote(order_by)} {direction.upper()}"
        q = f"SELECT * FROM {self._fqn(table)}{order} LIMIT {int(limit)}"
        if offset:
            q += f" OFFSET {int(offset)}"
        return await self.execute(q, max_rows=limit)

    async def count_rows(self, table: str, schema: str | None = None) -> int:
        """Exact ``COUNT(*)``."""
        _, rows = await self._run(f"SELECT COUNT(*) FROM {self._fqn(table, schema)}")
        return int(rows[0][0]) if rows else 0

    async def count_query(self, query: str | dict | list) -> int:
        """Exact row count of a read query's result."""
        if not isinstance(query, str):
            raise ValueError("Spanner requires a SQL query string")
        self.enforce_read_only(query)
        await self.connect()
        self.enforce_read_only(query)
        _, rows = await self._run(f"SELECT COUNT(*) FROM ({query.strip().rstrip(';')}) AS _c")
        return int(rows[0][0]) if rows else 0

    async def get_version(self) -> str:
        """Spanner has no server version; the dialect is the useful fact."""
        await self.connect()
        return f"Spanner ({'PostgreSQL interface' if self._pg else 'GoogleSQL'})"

    async def get_database_stats(self) -> DatabaseStats:
        """Version and table count."""
        tables = await self.list_tables()
        return DatabaseStats(database_name=str(self.config.get("database") or ""), database_type=self.database_type,
                             version=await self.get_version(), table_count=len(tables),
                             extra={"dialect": self.dialect, "instance": self.config.get("instance")})

    async def get_table_stats(self, table: str, schema: str | None = None) -> TableStats:
        """Exact row count (Spanner keeps no cheap row-count statistic)."""
        return TableStats(name=table, row_count=await self.count_rows(table, schema),
                          extra={"row_count_source": "count"})

    def classify_result_columns(self, columns: list, rows: list):
        """Delegate to the SQL-family default."""
        return classify_result_columns_sql(columns, rows)

    # --- BaseSQLColumnStatsMixin plumbing ------------------------------------------
    async def _execute_stats_query(self, query: str, params: list | None = None) -> list[dict[str, Any]]:
        if params:
            raise ValueError("Spanner stats queries take no bound parameters")
        return await self._dict_rows(query)

    def _get_schema(self) -> str:
        return self._default_schema()

    def _unqualified_default_schema(self) -> bool:
        return not self._pg

    async def _get_columns(self, table: str, schema: str) -> list[dict[str, str]]:
        cols = await self._columns(schema, table)
        # The mixin matches on base type names: STRING(MAX) → string, INT64 → int64.
        return [{"column_name": str(r["c"]), "data_type": str(r["t"] or "").split("(")[0].split("<")[0].lower()}
                for r in cols]

    def _avg_expression(self, col: str) -> str:
        return f"AVG(CAST({col} AS {'double precision' if self._pg else 'FLOAT64'}))"

    def _stddev_expression(self, col: str) -> str:
        return f"STDDEV_SAMP(CAST({col} AS {'double precision' if self._pg else 'FLOAT64'}))"

    def _cast_to_varchar(self, expr: str) -> str:
        return f"CAST({expr} AS {'varchar' if self._pg else 'STRING'})"


def _one_line(e: BaseException) -> str:
    text = getattr(e, "message", None) or str(e)
    return " ".join(str(text).split())[:500]


__all__ = ["SpannerConnector", "SpannerQueryError", "plain"]
