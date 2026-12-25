"""MotherDuck key on the DuckDB driver.

MotherDuck is DuckDB in the cloud: the same ``duckdb`` Python package opens
it with an ``md:<database>`` path plus a ``motherduck_token``. So it rides
this family package as a thin subclass (like MariaDB on MySQL). What differs
from a local DuckDB file — and is overridden here, and only here:

* **Connect.** ``md:<database>`` with the token passed in the DuckDB config
  dict (never in the path, which ends up in logs), ``saas_mode`` on by
  default so the client-side DuckDB cannot touch the local filesystem or
  load extensions, and ``custom_user_agent`` set.
* **Read-only is always on.** The token, not the connection, decides what
  the server allows, so the AST guard runs on every query regardless of the
  ``read_only`` config value. On top of the family DuckDB guard, the
  MotherDuck guard refuses the functions and replacement scans that read
  files, URLs or object storage (``read_csv``, ``read_parquet``, ``glob``,
  ``FROM 's3://…'``, …) and ``query()`` / ``query_table()``, which run SQL
  text the guard never parsed.
* **Several databases per connection.** MotherDuck attaches every database
  the account owns, so introspection filters on the connected database
  (``table_catalog``) instead of listing same-named schemas from all of them.
"""

from __future__ import annotations

import asyncio
import logging
import re
from typing import Any

import duckdb
from datalic_db_core import ColumnInfo, DatabaseStats, SchemaResponse, normalize_type
from datalic_db_core.read_guard import (
    ReadOnlyQueryError,
    ReadOnlyStatement,
    enforce_read_only_sql,
)
from datalic_db_core.security import quote_identifier, validate_identifier

from datalic_duckdb.connector import DuckDBConnector
from datalic_duckdb.read_guard import SIDE_EFFECT_FUNCTIONS as DUCKDB_SIDE_EFFECT_FUNCTIONS

logger = logging.getLogger(__name__)

#: Functions refused on a MotherDuck connection in addition to the DuckDB
#: family list: file / URL / object-store readers (data exfiltration and
#: server-side request forgery from MotherDuck's hosts), SQL-string
#: executors the guard cannot parse, and environment / secret access.
MOTHERDUCK_DENIED_FUNCTIONS: frozenset[str] = frozenset({
    "read_csv", "read_csv_auto", "readcsv", "sniff_csv",
    "read_parquet", "parquet_scan", "readparquet",
    "parquet_metadata", "parquet_schema", "parquet_file_metadata", "parquet_kv_metadata",
    "read_json", "read_json_auto", "read_json_objects", "read_json_objects_auto",
    "read_ndjson", "read_ndjson_auto", "read_ndjson_objects",
    "read_text", "read_blob", "read_xlsx", "glob",
    "iceberg_scan", "iceberg_metadata", "iceberg_snapshots", "delta_scan",
    "query", "query_table",
    "getenv", "duckdb_secrets", "load_aws_credentials",
})

# A table reference that is really a path or URL (DuckDB "replacement scan":
# ``FROM 'data.csv'`` / ``FROM 's3://bucket/*.parquet'``). sqlglot turns the
# string literal into an identifier, so the check is on the name's shape.
_PATHLIKE_TABLE = re.compile(
    r"(?:/|\\|://|^~|\.(?:csv|tsv|txt|parquet|json|jsonl|ndjson|xlsx|gz|zst|arrow|avro)$)",
    re.IGNORECASE,
)

MOTHERDUCK_AUTHORING_GUIDANCE = (
    "Write ONE DuckDB SQL SELECT statement (MotherDuck runs DuckDB SQL). Quote "
    "identifiers with double quotes; reference tables as \"<schema>\".\"<table>\" "
    "in the connected database. DuckDB extras are available: GROUP BY ALL, "
    "QUALIFY, date_trunc('<unit>', <col>), approx_count_distinct, quantile_cont, "
    "list / struct types. Always end with LIMIT <n>. Read-only: DML/DDL, ATTACH, "
    "COPY, file and URL readers (read_csv, read_parquet, FROM '<path>') and "
    "query() are refused."
)


def enforce_motherduck_read_only(sql: str) -> ReadOnlyStatement:
    """Refuse ``sql`` unless it is one read-only statement safe on MotherDuck.

    Runs db-core's AST guard in the DuckDB dialect with the DuckDB family
    denylist plus :data:`MOTHERDUCK_DENIED_FUNCTIONS`, then refuses any table
    reference that is a file path or URL. Raises
    :class:`~datalic_db_core.read_guard.ReadOnlyQueryError`.
    """
    from sqlglot import exp

    stmt = enforce_read_only_sql(
        sql, dialect="duckdb",
        denied_functions=DUCKDB_SIDE_EFFECT_FUNCTIONS | MOTHERDUCK_DENIED_FUNCTIONS,
    )
    root = stmt.root
    if isinstance(root, exp.Expression):
        for table in root.find_all(exp.Table):
            name = table.name or ""
            if name and _PATHLIKE_TABLE.search(name):
                raise ReadOnlyQueryError(
                    f"Read-only mode: reading a file or URL directly ({name!r}) is not "
                    f"allowed on a MotherDuck connection"
                )
    return stmt


class MotherDuckConnector(DuckDBConnector):
    """MotherDuck (cloud DuckDB) — read-only, one database per connection.

    Config::

        {
            "database": "my_db",      # MotherDuck database ("" = account default)
            "token": "<motherduck_token>",
            "schema": "main",
            "saas_mode": true         # keep the client from local file / extension access
        }
    """

    database_type = "motherduck"
    authoring_guidance = MOTHERDUCK_AUTHORING_GUIDANCE

    def __init__(self, config: dict[str, Any]) -> None:
        cfg = dict(config or {})
        self._database = str(cfg.get("database") or "")
        if self._database:
            validate_identifier(self._database, "database name")
            if any(ch in self._database for ch in "?&="):
                raise ValueError("database name must not contain URL parameters")
        self._token = cfg.get("token") or cfg.get("motherduck_token") or ""
        self._saas_mode = bool(cfg.get("saas_mode", True))
        cfg["path"] = f"md:{self._database}"
        super().__init__(cfg)
        # The guard always runs: a MotherDuck token, not this flag, decides
        # what the server would allow.
        self._read_only = True

    def _connect_args(self) -> tuple[str, dict[str, Any]]:
        """(path, duckdb config) — the token goes in config, never the path."""
        if not self._token:
            raise ValueError("MotherDuck requires 'token' (a MotherDuck access token)")
        path = self._path + ("?saas_mode=true" if self._saas_mode else "")
        conf: dict[str, Any] = {
            "motherduck_token": self._token,
            "custom_user_agent": "datalic-motherduck",
        }
        return path, conf

    async def connect(self) -> None:
        """Open ``md:<database>`` (token via config; read-only enforced by the guard)."""
        if self._conn is not None:
            return
        async with self._conn_lock:
            if self._conn is not None:
                return
            path, conf = self._connect_args()
            self._conn = await asyncio.to_thread(duckdb.connect, path, False, conf)
            if not self._database:
                row = await asyncio.to_thread(
                    lambda: self._conn.execute("SELECT current_database()").fetchone()
                )
                self._database = str(row[0]) if row else ""

    async def _run_on_cursor(self, fn):
        """Family cursor runner, pinned to the connected database.

        A DuckDB cursor is its own connection: it does not inherit a ``USE``
        issued on the parent, and a MotherDuck client has every account
        database attached. Without re-pinning, a bare ``FROM orders`` on a
        cursor can resolve against the wrong database or not at all.
        """
        db = self._database.replace('"', '""')
        schema = (self._schema or "main").replace("'", "''")

        def pinned(cur):
            if db:
                cur.execute(f'USE "{db}"')
                if schema != "main":
                    cur.execute(f"SET search_path = '{db}.{schema},{db}.main'")
            return fn(cur)

        return await super()._run_on_cursor(pinned)

    # --- Read-only ---------------------------------------------------------

    def enforce_read_only(self, query: str) -> None:
        """MotherDuck guard first (file/URL readers, query()), then the family guard."""
        from datalic_db_core.read_only import READ_ONLY_ERROR_MSG, ReadOnlyViolationError

        try:
            enforce_motherduck_read_only(query)
        except ReadOnlyQueryError as e:
            raise ReadOnlyViolationError(READ_ONLY_ERROR_MSG) from e
        super().enforce_read_only(query)

    # --- Introspection (scoped to the connected database) -----------------

    async def _rows(self, sql: str, params: list[Any]) -> list[tuple]:
        return await self._run_on_cursor(lambda cur: cur.execute(sql, params).fetchall())

    async def list_catalogs(self) -> list[str]:
        """MotherDuck databases visible to the token (excluding internal ones)."""
        rows = await self._rows(
            "SELECT database_name FROM duckdb_databases() WHERE NOT internal "
            "AND database_name NOT IN ('system', 'temp', 'md_information_schema') ORDER BY 1", [],
        )
        return [r[0] for r in rows]

    async def list_schemas(self) -> list[str]:
        """Schemas of the connected database."""
        await self.connect()
        rows = await self._rows(
            "SELECT schema_name FROM information_schema.schemata WHERE catalog_name = ? "
            "AND schema_name NOT IN ('information_schema', 'pg_catalog') ORDER BY 1",
            [self._database],
        )
        return [r[0] for r in rows]

    async def _relations(self, schema: str | None, views_only: bool) -> list[dict[str, str]]:
        """Relations of one schema, or of every schema of the connected database (``schema=None``).

        A MotherDuck database usually keeps its tables outside ``main``
        (``sample_data`` has ``nyc`` / ``hn`` / ``who`` … and an empty
        ``main``), so the unscoped listing walks every schema. A relation
        outside the configured default schema is named ``schema.table`` —
        the form :meth:`_target` (and so ``describe_table`` / ``read_rows`` /
        ``count_rows``) resolves back.
        """
        await self.connect()
        type_filter = "= 'VIEW'" if views_only else "IN ('BASE TABLE', 'VIEW', 'LOCAL TEMPORARY')"
        if schema:
            where, params = "table_schema = ?", [self._database, schema]
        else:
            where, params = "table_schema NOT IN ('information_schema', 'pg_catalog')", [self._database]
        rows = await self._rows(
            "SELECT table_schema, table_name, table_type FROM information_schema.tables "
            f"WHERE table_catalog = ? AND {where} AND table_type {type_filter} "
            "ORDER BY (table_schema <> ?), table_schema, table_name",
            [*params, self._schema],
        )
        return [
            {
                "name": n if schema or s == self._schema else f"{s}.{n}", "schema": s,
                "table_type": "VIEW" if t == "VIEW" else "TABLE",
                "fully_qualified": f'"{s}"."{n}"',
            }
            for s, n, t in rows
        ]

    def _target(self, table: str, schema: str | None = None) -> tuple[str, str]:
        """``(schema, table)`` for a listed name: ``orders`` (default schema) or ``nyc.taxi``."""
        if not schema and "." in table:
            schema, table = table.split(".", 1)
        s = schema or self._schema
        validate_identifier(table, "table name")
        validate_identifier(s, "schema name")
        return s, table

    async def list_tables(self, schema: str | None = None) -> list[dict[str, str]]:
        """Tables and views of ``schema`` — or of every schema — in the connected database only."""
        return await self._relations(schema, views_only=False)

    async def list_views(self, schema: str | None = None) -> list[dict[str, str]]:
        """Views of ``schema`` — or of every schema — in the connected database."""
        return await self._relations(schema, views_only=True)

    async def read_rows(
        self, table: str, limit: int, offset: int = 0,
        order_by: str | None = None, order_dir: str = "asc",
    ) -> Any:
        """Offset read of a listed relation in any schema (``nyc.taxi`` included)."""
        s, t = self._target(table)
        if s == self._schema:
            return await super().read_rows(t, limit, offset, order_by, order_dir)
        order = ""
        if order_by:
            validate_identifier(order_by, "order_by column")
            direction = (order_dir or "asc").lower()
            if direction not in ("asc", "desc"):
                raise ValueError(f"unknown sort direction: {order_dir!r} (expected 'asc' or 'desc')")
            order = f" ORDER BY {quote_identifier(order_by)} {direction.upper()}"
        return await self.execute(
            f"SELECT * FROM {quote_identifier(s)}.{quote_identifier(t)}{order} LIMIT {int(limit)} OFFSET {int(offset)}",
            max_rows=limit,
        )

    async def count_rows(self, table: str, schema: str | None = None) -> int:
        """Exact row count of a listed relation in any schema."""
        s, t = self._target(table, schema)
        return await super().count_rows(t, s)

    async def describe_table(self, table: str, schema: str | None = None) -> SchemaResponse:
        """Columns of ``schema.table`` in the connected database, plus exact row count."""
        await self.connect()
        s, table = self._target(table, schema)
        cols = await self._rows(
            "SELECT column_name, data_type, is_nullable FROM information_schema.columns "
            "WHERE table_catalog = ? AND table_schema = ? AND table_name = ? "
            "ORDER BY ordinal_position",
            [self._database, s, table],
        )
        if not cols:
            raise ValueError(f"table not found: {self._database}.{s}.{table}")
        count = await self._rows(f'SELECT COUNT(*) FROM "{s}"."{table}"', [])
        return SchemaResponse(
            name=table, database_type=self.database_type,
            columns=[
                ColumnInfo(name=c, data_type=normalize_type(t or ""), native_type=t or "",
                           nullable=(n == "YES"))
                for c, t, n in cols
            ],
            row_count=int(count[0][0]) if count else None,
        )

    async def _get_columns(self, table: str, schema: str) -> list[dict[str, str]]:
        """Column list for the stats mixin, scoped to the connected database."""
        await self.connect()
        rows = await self._rows(
            "SELECT column_name, data_type FROM information_schema.columns "
            "WHERE table_catalog = ? AND table_schema = ? AND table_name = ? "
            "ORDER BY ordinal_position",
            [self._database, schema, table],
        )
        return [{"column_name": c, "data_type": t} for c, t in rows]

    async def get_version(self) -> str:
        """DuckDB engine version as served by MotherDuck."""
        r = await self._run_on_cursor(lambda cur: cur.execute("SELECT version()").fetchone())
        return f"MotherDuck (DuckDB {r[0]})" if r else "MotherDuck"

    async def get_database_stats(self) -> DatabaseStats:
        """Connected database name, version and table count."""
        tables = await self.list_tables()
        return DatabaseStats(
            database_name=self._database, database_type=self.database_type,
            version=await self.get_version(), table_count=len(tables),
        )

    async def introspect_scope(self) -> dict:
        """Scope for access control: the MotherDuck databases the token can see."""
        try:
            names = await self.list_catalogs()
        except Exception as e:
            logger.warning("motherduck introspect_scope failed: %s", e, exc_info=True)
            names = []
        return {
            "databases": [{"name": n, "schema_count": 0, "table_count": 0} for n in names],
            "objects": [],
        }


__all__ = [
    "MOTHERDUCK_DENIED_FUNCTIONS",
    "MotherDuckConnector",
    "enforce_motherduck_read_only",
]
