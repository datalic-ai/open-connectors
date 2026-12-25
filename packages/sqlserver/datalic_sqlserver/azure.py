"""Azure Synapse SQL and Microsoft Fabric warehouse keys on the SQL Server driver.

Both speak TDS and T-SQL, so they ride this family package (thin subclasses,
like MariaDB on MySQL) instead of a second driver. What differs from a
SQL Server instance — and is therefore overridden here, and only here:

* **Authentication.** Fabric accepts Microsoft Entra ID only; Synapse takes
  Entra or SQL logins. The ODBC ``Authentication=`` keyword picks the mode;
  ``Encrypt=yes`` is always on (both are internet-facing Azure endpoints).
* **Paging.** Synapse dedicated SQL pools reject ``OFFSET … FETCH``, so grid
  paging uses ``ROW_NUMBER() OVER (…)`` + ``TOP``, which every Synapse pool
  and Fabric accept.
* **Plans.** ``SET SHOWPLAN_TEXT`` is unsupported. Synapse dedicated pools
  use the ``EXPLAIN`` statement; Fabric returns ``SHOWPLAN_XML``.
* **Stats.** ``sys.allocation_units`` / ``sys.database_files`` /
  ``sys.dm_exec_*`` are missing or meaningless on these services, so table
  stats are an exact ``COUNT_BIG(*)`` and database stats skip what the
  service cannot report.

Read-only enforcement is the family's T-SQL guard unchanged, which also
refuses ``OPENROWSET`` — on Synapse serverless, expose lake files to Datalic
through views or external tables created by an admin instead.
"""

from __future__ import annotations

import dataclasses
import logging
from typing import Any

from datalic_db_core import (
    DatabaseStats,
    ExplainResult,
    QueryResponse,
    RunningQuery,
    SchemaResponse,
    SlowQuery,
    TableStats,
)
from datalic_db_core.security import quote_identifier, validate_identifier

from datalic_sqlserver.connector import SQLServerConnector
from datalic_sqlserver.read_guard import enforce_mssql_read_only

logger = logging.getLogger(__name__)

#: Datalic ``auth`` values → ODBC Driver 18 ``Authentication=`` keyword.
#: ``None`` means a plain SQL login (no Authentication keyword).
AUTH_MODES: dict[str, str | None] = {
    "sql": None,
    "entra_password": "ActiveDirectoryPassword",
    "entra_service_principal": "ActiveDirectoryServicePrincipal",
    "entra_managed_identity": "ActiveDirectoryMsi",
    "entra_interactive": "ActiveDirectoryInteractive",
    "entra_integrated": "ActiveDirectoryIntegrated",
}

_ROW_NUMBER_COL = "__datalic_rn"

#: Query-writing note for the model authoring T-SQL against these services
#: (exposed as ``authoring_guidance``; structure only, no business vocabulary).
AZURE_SQL_AUTHORING_GUIDANCE = (
    "Write ONE T-SQL SELECT statement. Quote identifiers with square brackets "
    "([<schema>].[<table>]). Cap rows with SELECT TOP (<n>) — there is no LIMIT, "
    "and OFFSET ... FETCH is not available on Synapse dedicated pools. Use "
    "COUNT_BIG(*) for large counts, STDEV / STDEVP for standard deviation, "
    "DATETRUNC or DATEADD/DATEDIFF for time buckets, and CAST(... AS NVARCHAR(4000)) "
    "for text. Read-only: DML/DDL, EXEC, SELECT ... INTO and OPENROWSET / "
    "OPENQUERY / OPENDATASOURCE are refused — read lake data through the views "
    "or external tables that exist in the database."
)


def _odbc_value(value: str) -> str:
    """Brace-quote an ODBC attribute value so ``;`` / ``}`` cannot inject keys."""
    return "{" + str(value).replace("}", "}}") + "}"


class _AzureSqlMixin:
    """Behaviour shared by the Synapse and Fabric keys (see module docstring)."""

    #: Auth modes this service accepts; overridden per key.
    allowed_auth: frozenset[str] = frozenset(AUTH_MODES)
    default_auth: str = "entra_service_principal"
    service_label: str = "Azure SQL"
    authoring_guidance: str = AZURE_SQL_AUTHORING_GUIDANCE

    config: dict[str, Any]

    def _build_connection_string(self) -> str:
        """ODBC DSN with mandatory encryption and the chosen Entra/SQL auth."""
        c = self.config
        auth = (c.get("auth") or self.default_auth).lower()
        if auth not in AUTH_MODES:
            raise ValueError(f"unknown auth mode: {auth!r} (expected one of {sorted(AUTH_MODES)})")
        if auth not in self.allowed_auth:
            raise ValueError(
                f"{self.service_label} does not accept auth={auth!r}; "
                f"use one of {sorted(self.allowed_auth)}"
            )
        host = self._sanitize_conn_value(c.get("host", ""), "host")  # type: ignore[attr-defined]
        if not host:
            raise ValueError(f"{self.service_label} requires 'host' (the SQL endpoint)")
        port = int(c.get("port", 1433))
        database = self._sanitize_conn_value(c.get("database", ""), "database")  # type: ignore[attr-defined]
        driver = self._sanitize_conn_value(  # type: ignore[attr-defined]
            c.get("driver", "ODBC Driver 18 for SQL Server"), "driver",
        )
        parts = [
            f"DRIVER={{{driver}}}",
            f"SERVER=tcp:{host},{port}",
            f"DATABASE={database}",
            "Encrypt=yes",
            "TrustServerCertificate=no",
            f"Connection Timeout={int(c.get('login_timeout', 30))}",
        ]
        keyword = AUTH_MODES[auth]
        if keyword:
            parts.append(f"Authentication={keyword}")
        user = c.get("client_id") if auth == "entra_service_principal" else None
        user = user or c.get("user") or c.get("username")
        secret = c.get("client_secret") if auth == "entra_service_principal" else None
        secret = secret or c.get("password")
        if auth in ("sql", "entra_password", "entra_service_principal"):
            if not user or not secret:
                raise ValueError(f"auth={auth!r} needs a user/client_id and password/client_secret")
        if user:
            parts.append(f"UID={_odbc_value(user)}")
        if secret and auth in ("sql", "entra_password", "entra_service_principal"):
            parts.append(f"PWD={_odbc_value(secret)}")
        return ";".join(parts)

    async def _fetch(self, sql: str, *params: Any) -> list[tuple]:
        if self._pool is None:  # type: ignore[attr-defined]
            await self.connect()  # type: ignore[attr-defined]
        async with self._pool.acquire() as conn:  # type: ignore[attr-defined]
            async with conn.cursor() as cur:
                if params:
                    await cur.execute(sql, *params)
                else:
                    await cur.execute(sql)
                return list(await cur.fetchall())

    # --- Introspection ----------------------------------------------------

    async def list_catalogs(self) -> list[str]:
        """Databases on the endpoint (Fabric: warehouses + lakehouse SQL endpoints)."""
        rows = await self._fetch(
            "SELECT name FROM sys.databases "
            "WHERE name NOT IN ('master','tempdb','model','msdb') ORDER BY name"
        )
        return [r[0] for r in rows]

    async def list_schemas(self) -> list[str]:
        """Schemas of the connected database."""
        rows = await self._fetch(
            "SELECT SCHEMA_NAME FROM INFORMATION_SCHEMA.SCHEMATA "
            "WHERE SCHEMA_NAME NOT IN ('sys','INFORMATION_SCHEMA','guest') "
            "AND SCHEMA_NAME NOT LIKE 'db[_]%' ORDER BY SCHEMA_NAME"
        )
        return [r[0] for r in rows]

    async def list_views(self, schema: str | None = None) -> list[dict[str, str]]:
        """Views in ``schema`` with the bracket-quoted qualified name."""
        s = schema or self._schema  # type: ignore[attr-defined]
        rows = await self._fetch(
            "SELECT TABLE_NAME FROM INFORMATION_SCHEMA.VIEWS WHERE TABLE_SCHEMA = ? "
            "ORDER BY TABLE_NAME", s,
        )
        return [
            {"name": r[0], "schema": s, "table_type": "VIEW", "fully_qualified": f"[{s}].[{r[0]}]"}
            for r in rows
        ]

    async def describe_table(self, table: str, schema: str | None = None) -> SchemaResponse:
        """Family describe, tagged with this key's database type."""
        res = await super().describe_table(table, schema)  # type: ignore[misc]
        return dataclasses.replace(res, database_type=self.database_type)  # type: ignore[attr-defined]

    # --- Query ------------------------------------------------------------

    async def execute(
        self,
        query: str | dict | list,
        max_rows: int = 1000,
        timeout_seconds: int | None = None,
        order_by: str | None = None,
        order_dir: str = "asc",
        offset: int = 0,
    ) -> QueryResponse:
        """Family execute; grid sort/paging via ROW_NUMBER instead of OFFSET/FETCH.

        The user query is guarded first, then wrapped::

            SELECT TOP (n+1) * FROM (
              SELECT _q.*, ROW_NUMBER() OVER (ORDER BY <col|(SELECT NULL)>) AS [__datalic_rn]
              FROM (<query>) AS _q) AS _p
            WHERE [__datalic_rn] > <offset> ORDER BY [__datalic_rn]

        and the helper column is dropped from the result.
        """
        if not isinstance(query, str):
            raise ValueError(f"{self.service_label} requires a SQL query string")
        direction = (order_dir or "asc").lower()
        if direction not in ("asc", "desc"):
            raise ValueError(f"unknown sort direction: {order_dir!r} (expected 'asc' or 'desc')")
        if not (order_by or offset):
            res = await super().execute(query, max_rows=max_rows,  # type: ignore[misc]
                                        timeout_seconds=timeout_seconds)
            return dataclasses.replace(res, database_type=self.database_type)  # type: ignore[attr-defined]

        enforce_mssql_read_only(query)
        if order_by:
            validate_identifier(order_by, "order_by column")
            order_expr = f"{quote_identifier(order_by, '[')} {direction.upper()}"
        else:
            order_expr = "(SELECT NULL)"
        inner = query.rstrip("; \n\t")
        top = f"TOP ({int(max_rows) + 1}) " if max_rows else ""
        wrapped = (
            f"SELECT {top}* FROM (SELECT _q.*, ROW_NUMBER() OVER (ORDER BY {order_expr}) "
            f"AS [{_ROW_NUMBER_COL}] FROM ({inner}) AS _q) AS _p "
            f"WHERE [{_ROW_NUMBER_COL}] > {int(offset)} ORDER BY [{_ROW_NUMBER_COL}]"
        )
        res = await super().execute(wrapped, max_rows=max_rows,  # type: ignore[misc]
                                    timeout_seconds=timeout_seconds)
        columns = [c for c in res.columns if c != _ROW_NUMBER_COL]
        rows = [{k: v for k, v in r.items() if k != _ROW_NUMBER_COL} for r in res.rows]
        return dataclasses.replace(
            res, columns=columns, rows=rows, query=query,
            database_type=self.database_type,  # type: ignore[attr-defined]
        )

    async def read_rows(
        self, table: str, limit: int, offset: int = 0,
        order_by: str | None = None, order_dir: str = "asc",
    ) -> QueryResponse:
        """Deterministic preview read through the ROW_NUMBER paging path."""
        validate_identifier(table, "table name")
        s = self._schema  # type: ignore[attr-defined]
        fqn = f"{quote_identifier(s, '[')}.{quote_identifier(table, '[')}"
        if order_by or offset:
            return await self.execute(
                f"SELECT * FROM {fqn}", max_rows=limit,
                order_by=order_by, order_dir=order_dir, offset=offset,
            )
        return await self.execute(f"SELECT TOP {int(limit)} * FROM {fqn}", max_rows=limit)

    # --- Stats ------------------------------------------------------------

    async def get_table_stats(self, table: str, schema: str | None = None) -> TableStats:
        """Exact row count; these services expose no reliable allocation stats."""
        s = schema or self._schema  # type: ignore[attr-defined]
        validate_identifier(table, "table name")
        validate_identifier(s, "schema name")
        rows = await self._fetch(
            f"SELECT COUNT_BIG(*) FROM {quote_identifier(s, '[')}.{quote_identifier(table, '[')}"
        )
        return TableStats(name=table, row_count=int(rows[0][0]) if rows else None)

    async def get_database_stats(self) -> DatabaseStats:
        """Version, database name and table count (no file/session DMVs)."""
        version = (await self._fetch("SELECT @@VERSION"))[0][0]
        name = (await self._fetch("SELECT DB_NAME()"))[0][0]
        count = (await self._fetch(
            "SELECT COUNT(*) FROM INFORMATION_SCHEMA.TABLES WHERE TABLE_TYPE = 'BASE TABLE'"
        ))[0][0]
        return DatabaseStats(
            database_name=name or self._database,  # type: ignore[attr-defined]
            database_type=self.database_type,  # type: ignore[attr-defined]
            version=str(version), table_count=int(count or 0),
            extra={"service": self.service_label},
        )

    async def get_slow_queries(self, limit: int = 10) -> list[SlowQuery]:
        """Not offered: the plan-cache DMVs are absent on these services."""
        raise NotImplementedError(
            f"{self.service_label} does not expose plan-cache statistics; "
            "use the service's query insights in the Azure portal"
        )


class SynapseConnector(_AzureSqlMixin, SQLServerConnector):
    """Azure Synapse Analytics — dedicated or serverless SQL pool endpoint."""

    database_type = "synapse"
    service_label = "Azure Synapse"
    allowed_auth = frozenset(AUTH_MODES)
    default_auth = "entra_service_principal"

    async def explain(self, query: str | dict | list, analyze: bool = False) -> ExplainResult:
        """Dedicated pools: the ``EXPLAIN`` statement (XML plan). Serverless has none."""
        if not isinstance(query, str):
            raise ValueError("EXPLAIN requires SQL string")
        if analyze:
            raise ValueError("Synapse has no EXPLAIN ANALYZE; use analyze=False")
        enforce_mssql_read_only(query)
        rows = await self._fetch(f"EXPLAIN {query.rstrip('; ')}")
        return ExplainResult(plan_text="\n".join(str(r[0]) for r in rows))

    async def get_running_queries(self) -> list[RunningQuery]:
        """Dedicated pools: active requests from ``sys.dm_pdw_exec_requests``."""
        rows = await self._fetch(
            "SELECT request_id, command, status, total_elapsed_time, session_id "
            "FROM sys.dm_pdw_exec_requests "
            "WHERE status NOT IN ('Completed','Failed','Cancelled') "
            "AND session_id <> SESSION_ID()"
        )
        return [
            RunningQuery(pid=str(r[0]), query=str(r[1] or ""), state=str(r[2]).lower(),
                         duration_ms=float(r[3] or 0))
            for r in rows
        ]


class FabricConnector(_AzureSqlMixin, SQLServerConnector):
    """Microsoft Fabric — warehouse or lakehouse SQL analytics endpoint."""

    database_type = "fabric"
    service_label = "Microsoft Fabric"
    # Fabric's SQL endpoints accept Microsoft Entra ID only — no SQL logins.
    allowed_auth = frozenset(a for a in AUTH_MODES if a != "sql")
    default_auth = "entra_service_principal"

    async def explain(self, query: str | dict | list, analyze: bool = False) -> ExplainResult:
        """Estimated plan via ``SET SHOWPLAN_XML ON`` on a dedicated connection."""
        if not isinstance(query, str):
            raise ValueError("EXPLAIN requires SQL string")
        if analyze:
            raise ValueError("Fabric has no EXPLAIN ANALYZE; use analyze=False")
        enforce_mssql_read_only(query)
        if self._pool is None:
            await self.connect()
        async with self._pool.acquire() as conn:
            async with conn.cursor() as cur:
                await cur.execute("SET SHOWPLAN_XML ON")
                try:
                    await cur.execute(query)
                    rows = await cur.fetchall()
                finally:
                    await cur.execute("SET SHOWPLAN_XML OFF")
        return ExplainResult(plan_text="\n".join(str(r[0]) for r in rows) if rows else "")


__all__ = ["AUTH_MODES", "AZURE_SQL_AUTHORING_GUIDANCE", "FabricConnector", "SynapseConnector"]
