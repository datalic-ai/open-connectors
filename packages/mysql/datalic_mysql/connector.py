"""
MySQL connector — wraps aiomysql with datalic-db-core unified interface.


Enhanced with queries from: neverinfamous/mysql-mcp, designcomputer/mysql_mcp_server
"""

from __future__ import annotations

import json
import logging
import re
import ssl as _ssl
import time
from typing import Any

import aiomysql

from datalic_db_core import (
    ColumnInfo,
    ColumnStats,
    DatabaseStats,
    ExplainResult,
    IndexInfo,
    QueryResponse,
    RunningQuery,
    SchemaResponse,
    SlowQuery,
    TableStats,
    classify_result_columns_sql,
    normalize_type,
)
from datalic_db_core.security import validate_identifier, quote_identifier
from datalic_mysql.read_guard import SQL_DIALECT, enforce_mysql_read_only
from datalic_mysql.authoring import ENGINE_AUTHORING_GUIDANCE
from datalic_mysql.engines import (
    AURORA_MYSQL,
    DORIS,
    EXPLAIN_DORIS,
    EXPLAIN_SINGLESTORE,
    EXPLAIN_STARROCKS,
    EXPLAIN_TIDB,
    PLANETSCALE,
    SINGLESTORE,
    STARROCKS,
    TIDB,
    MySQLWireEngine,
)
from datalic_db_core import BaseSQLColumnStatsMixin, BaseSQLCohortMixin

from datalic_mysql.writeback import MysqlWriteMixin
from datalic_mysql.rowwrite import MysqlRowWriteMixin
from datalic_mysql.access_policy import MysqlAccessPolicyMixin
from datalic_mysql.prep import MysqlPrepMixin
from datalic_mysql.prep_native import MysqlPrepNativeMixin
from datalic_mysql.objects import (
    MySQLObjectListMixin,
    MySQLObjectDDLMixin,
    MySQLObjectSearchMixin,
)


logger = logging.getLogger(__name__)


# ---------------------------------------------------------------------------
# Server-flavor detection (MySQL vs MariaDB)
# ---------------------------------------------------------------------------
#
# Both flavors speak the same wire protocol and are served by aiomysql, but
# they diverge on version-dependent SQL. The flavor is a property of the
# *server* — detected from the VERSION() string — never of the connector key,
# because a user can point either key at either server.

SERVER_FLAVOR_MYSQL = "mysql"
SERVER_FLAVOR_MARIADB = "mariadb"
# TiDB tells the truth in VERSION() ("8.0.11-TiDB-v7.5.1"), so it is
# detected from the server like MariaDB. The other MySQL-wire engines
# (SingleStore, StarRocks, Doris) answer VERSION() with a fake MySQL
# version; their flavor comes from the engine profile of their key.
SERVER_FLAVOR_TIDB = EXPLAIN_TIDB
SERVER_FLAVOR_SINGLESTORE = EXPLAIN_SINGLESTORE
SERVER_FLAVOR_STARROCKS = EXPLAIN_STARROCKS
SERVER_FLAVOR_DORIS = EXPLAIN_DORIS

# MariaDB VERSION() strings look like "11.4.2-MariaDB-ubu2404" or (behind a
# replication-compat prefix) "5.5.5-10.6.16-MariaDB-log".
_MARIADB_VERSION_RE = re.compile(r"(\d+\.\d+\.\d+)-MariaDB", re.IGNORECASE)


def detect_server_flavor(version: str) -> str:
    """Classify a VERSION() string as MySQL or MariaDB.

    MariaDB servers always embed "MariaDB" in VERSION(); genuine MySQL
    strings start with the numeric version ("8.0.36-0ubuntu0.22.04.1").
    Anything else raises — an unrecognized server must never silently be
    treated as MySQL 8, because flavor gates SQL composition downstream.
    """
    v = (version or "").strip()
    if "mariadb" in v.lower():
        return SERVER_FLAVOR_MARIADB
    if "-tidb-" in v.lower():
        return SERVER_FLAVOR_TIDB
    if v and v[0].isdigit():
        return SERVER_FLAVOR_MYSQL
    raise ValueError(f"unknown MySQL-family server flavor: {version!r}")


def compose_explain_sql(flavor: str, analyze: bool, query: str) -> tuple[str, bool]:
    """Compose the flavor-correct plan statement for ``explain()``.

    Returns ``(sql, plan_is_json)``.

    This is the one place the connector composes JSON-producing SQL, and
    the spelling differs by flavor:

    - MySQL 8: ``EXPLAIN ANALYZE`` (text tree) / ``EXPLAIN FORMAT=JSON``.
    - MariaDB: has no ``EXPLAIN ANALYZE`` — runtime stats come from its
      own ``ANALYZE FORMAT=JSON`` statement; plain ``EXPLAIN FORMAT=JSON``
      is spelled the same as MySQL.

    Unknown flavor raises instead of falling through to MySQL syntax,
    which would produce a confusing server-side syntax error.
    """
    if flavor == SERVER_FLAVOR_MYSQL:
        if analyze:
            return f"EXPLAIN ANALYZE {query}", False
        return f"EXPLAIN FORMAT=JSON {query}", True
    if flavor == SERVER_FLAVOR_MARIADB:
        if analyze:
            return f"ANALYZE FORMAT=JSON {query}", True
        return f"EXPLAIN FORMAT=JSON {query}", True
    if flavor in (SERVER_FLAVOR_TIDB, SERVER_FLAVOR_STARROCKS):
        # Both return the plan as rows of text; EXPLAIN ANALYZE runs the
        # (already guard-verified) read and adds runtime figures.
        return (f"EXPLAIN ANALYZE {query}" if analyze else f"EXPLAIN {query}"), False
    if flavor == SERVER_FLAVOR_SINGLESTORE:
        if analyze:
            raise NotImplementedError(
                "SingleStore has no EXPLAIN ANALYZE statement (runtime "
                "figures come from PROFILE, a separate two-step flow)"
            )
        return f"EXPLAIN JSON {query}", True
    if flavor == SERVER_FLAVOR_DORIS:
        if analyze:
            raise NotImplementedError(
                "Apache Doris has no EXPLAIN ANALYZE statement (runtime "
                "figures come from its query profile)"
            )
        return f"EXPLAIN {query}", False
    raise ValueError(f"unknown server flavor: {flavor!r}")


async def _run_read_only(
    conn: Any, cur: Any, sql: str, read_only_transaction: bool = True,
) -> tuple[list, list[str]]:
    """Run one read inside ``START TRANSACTION READ ONLY`` and roll it back.

    Defence in depth behind the parser guard: MySQL and MariaDB refuse
    any write to a table inside a read-only transaction (error 1792),
    whatever the guard missed. The transaction always ends in ROLLBACK so
    the pooled autocommit connection is handed back clean. Returns
    ``(rows, column_names)``.

    ``read_only_transaction=False`` is for engines with no read-only
    transaction (TiDB, SingleStore, StarRocks, Doris): the statement runs
    on its own and the parser guard is the only line — the engine README
    asks for a SELECT-only user for exactly that reason.
    """
    if not read_only_transaction:
        await cur.execute(sql)
        rows = await cur.fetchall()
        columns = [d[0] for d in cur.description] if cur.description else []
        return list(rows), columns
    await cur.execute("START TRANSACTION READ ONLY")
    try:
        await cur.execute(sql)
        rows = await cur.fetchall()
        columns = [d[0] for d in cur.description] if cur.description else []
    finally:
        await conn.rollback()
    return list(rows), columns

class MySQLConnector(
    MysqlWriteMixin,
    MysqlRowWriteMixin,
    MysqlAccessPolicyMixin,
    MysqlPrepMixin,
    MysqlPrepNativeMixin,
    BaseSQLColumnStatsMixin,
    BaseSQLCohortMixin,
    MySQLObjectListMixin,
    MySQLObjectDDLMixin,
    MySQLObjectSearchMixin,
):
    """Full-featured MySQL connector with performance_schema monitoring."""

    database_type = "mysql"
    # The MySQL-wire engine this key serves, or None for MySQL / MariaDB
    # (whose flavor is detected from VERSION()). Engine subclasses set it.
    ENGINE: MySQLWireEngine | None = None
    # A MySQL/MariaDB object is identified by database.table — there is no
    # schema level. The access policy drops the schema from an object key and
    # rejects a grant authored with one.
    OBJECT_REF_LEVELS = 2

    def __init__(self, config: dict[str, Any]) -> None:
        self.config = config
        self._pool: aiomysql.Pool | None = None
        self._database = config.get("database", "")
        self._server_flavor: str | None = None

    # --- Connection ---

    async def connect(self) -> None:
        if self._pool is not None:
            return
        self._pool = await aiomysql.create_pool(
            host=self.config.get("host", "localhost"),
            port=self.config.get(
                "port", self.ENGINE.default_port if self.ENGINE else 3306
            ),
            user=self.config.get("user") or self.config.get("username", "root"),
            password=(self.config.get("password") or "").strip(),
            db=self._database,
            charset=self.config.get("charset", "utf8mb4"),
            minsize=self.config.get("min_pool_size", 2),
            maxsize=self.config.get("max_pool_size", 10),
            autocommit=True,
            ssl=self._ssl_context(),
        )

    def _ssl_context(self) -> _ssl.SSLContext | None:
        """TLS settings for the pool: None (plain) or a verifying context.

        ``ssl`` in the config wins when present (``True`` / ``False``);
        otherwise hosted-only engines (PlanetScale, Aurora) default to TLS
        and everything else to plain, which is unchanged MySQL behaviour.
        ``ssl_ca`` points at a CA bundle for private certificate chains.
        ``tls_server_name`` (set when the connection runs through an SSH
        tunnel to 127.0.0.1) is the name the certificate is checked against.
        """
        wanted = self.config.get("ssl")
        if wanted is None:
            wanted = bool(self.ENGINE and self.ENGINE.tls_default)
        if isinstance(wanted, str):
            lowered = wanted.strip().lower()
            if lowered in ("1", "true", "require", "required", "verify", "on", "yes"):
                wanted = True
            elif lowered in ("0", "false", "disable", "disabled", "off", "no", ""):
                wanted = False
            else:
                raise ValueError(f"unknown ssl setting: {wanted!r}")
        if not wanted:
            return None
        from datalic_db_core.tls import named_context

        return named_context(self.config.get("tls_server_name"), self.config.get("ssl_ca") or None)

    @property
    def _sql_dialect(self) -> str:
        """The sqlglot dialect the read guard parses this connection's SQL with."""
        return self.ENGINE.sql_dialect if self.ENGINE else SQL_DIALECT

    @property
    def _read_only_transaction(self) -> bool:
        """True when the server honours ``START TRANSACTION READ ONLY``."""
        return self.ENGINE.read_only_transaction if self.ENGINE else True

    async def disconnect(self) -> None:
        if self._pool:
            self._pool.close()
            await self._pool.wait_closed()
            self._pool = None

    async def test_connection(self) -> bool:
        try:
            if not self._pool:
                await self.connect()
            async with self._pool.acquire() as conn:
                async with conn.cursor() as cur:
                    await cur.execute("SELECT 1")
            return True
        except Exception:
            return False

    # --- Schema ---

    async def list_tables(self, schema: str | None = None) -> list[dict[str, str]]:
        """Return tables with their schema-qualified canonical form.

        MySQL connections target a specific database (logical schema).
        Returning just the bare name forced callers to guess at
        qualification — surfacing the qualified form directly stops
        that guess at the source.

        Quoting uses MySQL's default backtick form, which works
        regardless of whether ANSI_QUOTES is set on the server. The
        string is ready to drop verbatim into an `exec_mysql` call.
        """
        schema = schema or self._database
        async with self._pool.acquire() as conn:
            async with conn.cursor() as cur:
                await cur.execute(
                    "SELECT TABLE_NAME FROM information_schema.TABLES "
                    "WHERE TABLE_SCHEMA = %s AND TABLE_TYPE IN ('BASE TABLE', 'VIEW') "
                    "ORDER BY TABLE_NAME", (schema,)
                )
                rows = await cur.fetchall()
                return [
                    {
                        "name": r[0],
                        "schema": schema,
                        "fully_qualified": f"`{schema}`.`{r[0]}`",
                    }
                    for r in rows
                ]

    async def describe_table(self, table: str, schema: str | None = None) -> SchemaResponse:
        schema = schema or self._database
        validate_identifier(table, "table name")
        validate_identifier(schema, "schema name")
        async with self._pool.acquire() as conn:
            async with conn.cursor() as cur:
                await cur.execute(
                    "SELECT COLUMN_NAME, DATA_TYPE, IS_NULLABLE, COLUMN_DEFAULT, "
                    "CHARACTER_MAXIMUM_LENGTH, NUMERIC_PRECISION, NUMERIC_SCALE, "
                    "COLUMN_KEY, COLUMN_COMMENT "
                    "FROM information_schema.COLUMNS "
                    "WHERE TABLE_SCHEMA = %s AND TABLE_NAME = %s "
                    "ORDER BY ORDINAL_POSITION", (schema, table)
                )
                rows = await cur.fetchall()

                # Row count
                await cur.execute(
                    "SELECT TABLE_ROWS FROM information_schema.TABLES "
                    "WHERE TABLE_SCHEMA = %s AND TABLE_NAME = %s", (schema, table)
                )
                count_row = await cur.fetchone()

        columns = []
        for r in rows:
            native = r[1]
            if r[4]:
                native = f"{native}({r[4]})"
            elif r[5] and r[6]:
                native = f"{native}({r[5]},{r[6]})"
            columns.append(ColumnInfo(
                name=r[0], data_type=normalize_type(native), native_type=native,
                nullable=r[2] == "YES", primary_key=r[7] == "PRI",
                default_value=r[3], description=r[8] or None,
            ))

        return SchemaResponse(
            # self.database_type, not a literal: the mariadb key must
            # label responses "mariadb" while sharing this code.
            name=table, database_type=self.database_type, columns=columns,
            row_count=int(count_row[0]) if count_row and count_row[0] else None,
        )

    # --- Query ---

    async def execute_query(self, *args, **kwargs):
        """Legacy alias for :meth:`execute`, the db-core standard method name.

        Some callers use the older ``execute_query`` name; keep both so
        neither path breaks. Delegates verbatim — same args, same result.
        """
        return await self.execute(*args, **kwargs)

    async def execute(
        self, query: str | dict | list, max_rows: int = 1000, timeout_seconds: int | None = None,
        order_by: str | None = None, order_dir: str = "asc", offset: int = 0,
    ) -> QueryResponse:
        if not isinstance(query, str):
            raise ValueError("MySQL requires SQL query string")
        # LLM-generated SQL often ends with ";". The LIMIT append below
        # would then produce "... ; LIMIT n" — a second, invalid
        # statement (MySQL error 1064 near 'LIMIT'). Strip the trailing
        # terminator before any clause is bolted on.
        query = query.strip()
        while query.endswith(";"):
            query = query[:-1].rstrip()
        statement = enforce_mysql_read_only(query, dialect=self._sql_dialect)
        start = time.perf_counter()

        direction = (order_dir or "asc").lower()
        if direction not in ("asc", "desc"):
            raise ValueError(
                f"unknown sort direction: {order_dir!r} (expected 'asc' or 'desc')"
            )

        q = query
        # Only a top-level LIMIT caps the result; a LIMIT in a subquery or a
        # string literal does not (the old substring test skipped the cap).
        has_limit = statement.has_row_limit
        # Grid-driven sort/paging: wrap in a subquery so a trailing ORDER BY /
        # LIMIT / OFFSET attaches cleanly regardless of the user's query shape.
        # Identifier quoting (backticks) and the OFFSET spelling are MySQL
        # dialect and live here, not in the cross-dialect router. With no
        # sort/offset the default path is unchanged — a bare LIMIT append.
        if order_by or offset:
            clauses = ""
            if order_by:
                validate_identifier(order_by, "order_by column")
                clauses += f" ORDER BY {quote_identifier(order_by, '`')} {direction.upper()}"
            if max_rows and not has_limit:
                clauses += f" LIMIT {max_rows + 1}"
            if offset:
                clauses += f" OFFSET {int(offset)}"
            q = f"SELECT * FROM ({query}) AS _q{clauses}"
        elif max_rows and not has_limit:
            q = f"{query} LIMIT {max_rows + 1}"

        async with self._pool.acquire() as conn:
            async with conn.cursor() as cur:
                rows, columns = await _run_read_only(
                    conn, cur, q, self._read_only_transaction
                )

        elapsed = int((time.perf_counter() - start) * 1000)
        truncated = max_rows and len(rows) > max_rows
        if truncated:
            rows = rows[:max_rows]

        data = [dict(zip(columns, r)) for r in rows] if columns else []
        return QueryResponse(
            columns=columns, rows=data, row_count=len(data),
            execution_time_ms=elapsed, database_type=self.database_type,
            query=query, truncated=bool(truncated),
        )

    # --- Metadata ---

    async def get_version(self) -> str:
        return await self._fetch_version_string()

    async def _fetch_version_string(self) -> str:
        """Return the raw ``SELECT VERSION()`` string from the server."""
        async with self._pool.acquire() as conn:
            async with conn.cursor() as cur:
                await cur.execute("SELECT VERSION()")
                r = await cur.fetchone()
                return r[0] if r else "Unknown"

    async def get_server_flavor(self) -> str:
        """Detect (and cache) whether the server is MySQL or MariaDB.

        Flavor comes from the server's VERSION() string, not from the
        connector key — either key can be pointed at either server, and
        flavor-gated SQL must follow what the server actually speaks.
        Raises ValueError if the server string is unrecognizable.
        """
        if self.ENGINE is not None and self.ENGINE.explain_flavor != SERVER_FLAVOR_MYSQL:
            # SingleStore / StarRocks / Doris report a fake MySQL VERSION(),
            # so the server string cannot tell them apart; the engine
            # profile of the key is the only signal. (TiDB is also
            # detectable from VERSION(); both answers agree.)
            return self.ENGINE.explain_flavor
        if self._server_flavor is None:
            self._server_flavor = detect_server_flavor(
                await self._fetch_version_string()
            )
        return self._server_flavor

    async def get_database_stats(self) -> DatabaseStats:
        async with self._pool.acquire() as conn:
            async with conn.cursor() as cur:
                await cur.execute("SELECT VERSION()")
                ver = (await cur.fetchone())[0]
                await cur.execute(
                    "SELECT SUM(DATA_LENGTH + INDEX_LENGTH) AS total, COUNT(*) AS tables "
                    "FROM information_schema.TABLES WHERE TABLE_SCHEMA = %s", (self._database,)
                )
                stats = await cur.fetchone()
                await cur.execute("SHOW STATUS LIKE 'Threads_connected'")
                conn_row = await cur.fetchone()

        size_bytes = int(stats[0]) if stats[0] else 0
        return DatabaseStats(
            database_name=self._database, database_type=self.database_type, version=ver,
            total_size=_format_bytes(size_bytes), total_size_bytes=size_bytes,
            table_count=stats[1] or 0,
            active_connections=int(conn_row[1]) if conn_row else None,
        )

    # --- EXPLAIN ---

    async def explain(self, query: str | dict | list, analyze: bool = False) -> ExplainResult:
        if not isinstance(query, str):
            raise ValueError("EXPLAIN requires SQL string")
        enforce_mysql_read_only(query, dialect=self._sql_dialect)
        # Plan-statement spelling is flavor-gated: MariaDB has no
        # EXPLAIN ANALYZE (its runtime-stats statement is ANALYZE
        # FORMAT=JSON). compose_explain_sql raises on unknown flavor.
        flavor = await self.get_server_flavor()
        sql, plan_is_json = compose_explain_sql(flavor, analyze, query)
        async with self._pool.acquire() as conn:
            async with conn.cursor() as cur:
                rows, _ = await _run_read_only(
                    conn, cur, sql, self._read_only_transaction
                )

        if not plan_is_json:
            # One plan line per row. MySQL's EXPLAIN ANALYZE has one column;
            # TiDB's plan table has several (id, estRows, task, ...), so the
            # cells of a row are joined rather than keeping only the first.
            text = "\n".join(
                " | ".join("" if c is None else str(c) for c in r) for r in rows
            ) if rows else ""
            return ExplainResult(plan_text=text)

        raw = rows[0][0] if rows else "{}"
        plan = json.loads(raw) if isinstance(raw, str) else raw
        return ExplainResult(plan_text=json.dumps(plan, indent=2), plan_json=plan)

    # --- Indexes ---

    async def get_indexes(self, table: str, schema: str | None = None) -> list[IndexInfo]:
        schema = schema or self._database
        validate_identifier(table, "table name")
        async with self._pool.acquire() as conn:
            async with conn.cursor() as cur:
                await cur.execute(
                    "SELECT INDEX_NAME, COLUMN_NAME, NON_UNIQUE, INDEX_TYPE, SEQ_IN_INDEX "
                    "FROM information_schema.STATISTICS "
                    "WHERE TABLE_SCHEMA = %s AND TABLE_NAME = %s "
                    "ORDER BY INDEX_NAME, SEQ_IN_INDEX", (schema, table)
                )
                rows = await cur.fetchall()

        idx_map: dict[str, dict] = {}
        for r in rows:
            name = r[0]
            if name not in idx_map:
                idx_map[name] = {
                    "columns": [], "unique": r[2] == 0,
                    "primary": name == "PRIMARY", "type": r[3],
                }
            idx_map[name]["columns"].append(r[1])

        return [
            IndexInfo(
                name=name, table=table, columns=info["columns"],
                index_type=info["type"].lower(), unique=info["unique"], primary=info["primary"],
            )
            for name, info in idx_map.items()
        ]

    # --- Table stats ---

    async def get_table_stats(self, table: str, schema: str | None = None) -> TableStats:
        schema = schema or self._database
        validate_identifier(table, "table name")
        async with self._pool.acquire() as conn:
            async with conn.cursor() as cur:
                await cur.execute(
                    "SELECT TABLE_ROWS, DATA_LENGTH, INDEX_LENGTH, UPDATE_TIME, ENGINE "
                    "FROM information_schema.TABLES "
                    "WHERE TABLE_SCHEMA = %s AND TABLE_NAME = %s", (schema, table)
                )
                r = await cur.fetchone()

        if not r:
            return TableStats(name=table)
        total = (r[1] or 0) + (r[2] or 0)
        return TableStats(
            name=table, row_count=r[0],
            total_size=_format_bytes(total), total_size_bytes=total,
            index_size=_format_bytes(r[2] or 0), index_size_bytes=r[2],
            last_modified=str(r[3]) if r[3] else None,
            extra={"engine": r[4]},
        )

    # --- Column Stats (Semantic Layer) ---

    async def get_column_stats(
        self, table: str, schema: str | None = None
    ) -> dict[str, ColumnStats]:
        """Get per-column statistics for MySQL."""
        schema = schema or self._database
        validate_identifier(table, "table name")
        validate_identifier(schema, "schema name")

        result: dict[str, ColumnStats] = {}

        async with self._pool.acquire() as conn:
            async with conn.cursor(aiomysql.DictCursor) as cur:
                # Total rows
                await cur.execute(f"SELECT COUNT(*) AS cnt FROM `{schema}`.`{table}`")
                row = await cur.fetchone()
                total_rows = int(row["cnt"]) if row else 0

                # Column list
                await cur.execute(
                    "SELECT COLUMN_NAME, DATA_TYPE FROM information_schema.COLUMNS "
                    "WHERE TABLE_SCHEMA = %s AND TABLE_NAME = %s ORDER BY ORDINAL_POSITION",
                    (schema, table),
                )
                col_rows = await cur.fetchall()

                for col_row in col_rows:
                    col_name = col_row["COLUMN_NAME"]
                    col_type = col_row["DATA_TYPE"].lower()
                    stats = ColumnStats(total_count=total_rows)

                    try:
                        await cur.execute(
                            f"SELECT COUNT(DISTINCT `{col_name}`) AS dc, "
                            f"SUM(`{col_name}` IS NULL) AS nc "
                            f"FROM `{schema}`.`{table}`"
                        )
                        r = await cur.fetchone()
                        if r:
                            stats.distinct_count = int(r["dc"] or 0)
                            stats.null_count = int(r["nc"] or 0)
                            stats.null_percentage = stats.null_count / total_rows if total_rows > 0 else 0
                            stats.is_unique = stats.distinct_count >= (total_rows - stats.null_count) * 0.99
                            stats.is_categorical = 0 < stats.distinct_count <= 50
                    except Exception:
                        pass

                    # Min/max/avg for numeric types
                    if col_type in ("int", "bigint", "smallint", "tinyint", "mediumint",
                                    "decimal", "numeric", "float", "double", "real"):
                        try:
                            await cur.execute(
                                f"SELECT MIN(`{col_name}`) AS mn, MAX(`{col_name}`) AS mx, "
                                f"AVG(`{col_name}`) AS av FROM `{schema}`.`{table}`"
                            )
                            r = await cur.fetchone()
                            if r and r["mn"] is not None:
                                stats.min_value = r["mn"]
                                stats.max_value = r["mx"]
                                stats.avg_value = float(r["av"]) if r["av"] is not None else None
                        except Exception:
                            pass
                    elif col_type in ("date", "datetime", "timestamp"):
                        try:
                            await cur.execute(
                                f"SELECT CAST(MIN(`{col_name}`) AS CHAR) AS mn, "
                                f"CAST(MAX(`{col_name}`) AS CHAR) AS mx FROM `{schema}`.`{table}`"
                            )
                            r = await cur.fetchone()
                            if r and r["mn"] is not None:
                                stats.min_value = r["mn"]
                                stats.max_value = r["mx"]
                        except Exception:
                            pass

                    # Top values for categorical
                    if stats.is_categorical:
                        try:
                            await cur.execute(
                                f"SELECT CAST(`{col_name}` AS CHAR) AS val, COUNT(*) AS cnt "
                                f"FROM `{schema}`.`{table}` WHERE `{col_name}` IS NOT NULL "
                                f"GROUP BY `{col_name}` ORDER BY cnt DESC LIMIT 20"
                            )
                            top_rows = await cur.fetchall()
                            if top_rows:
                                stats.sample_values = [
                                    {"value": r["val"], "count": int(r["cnt"]),
                                     "pct": round(int(r["cnt"]) / total_rows * 100, 1) if total_rows > 0 else 0}
                                    for r in top_rows
                                ]
                        except Exception:
                            pass

                    result[col_name] = stats

        return result

    # --- DDL (MySQL has SHOW CREATE TABLE natively) ---

    async def get_ddl(self, table: str, schema: str | None = None) -> str:
        validate_identifier(table, "table name")
        async with self._pool.acquire() as conn:
            async with conn.cursor() as cur:
                await cur.execute(f"SHOW CREATE TABLE {quote_identifier(table, '`')}")
                r = await cur.fetchone()
                return r[1] if r else ""

    # --- Slow queries (performance_schema) ---

    async def get_slow_queries(self, limit: int = 10) -> list[SlowQuery]:
        try:
            async with self._pool.acquire() as conn:
                async with conn.cursor() as cur:
                    await cur.execute(
                        "SELECT DIGEST_TEXT, COUNT_STAR, "
                        "AVG_TIMER_WAIT/1000000000 AS avg_ms, "
                        "SUM_TIMER_WAIT/1000000000 AS total_ms, "
                        "SUM_ROWS_EXAMINED "
                        "FROM performance_schema.events_statements_summary_by_digest "
                        "WHERE DIGEST_TEXT IS NOT NULL "
                        "ORDER BY AVG_TIMER_WAIT DESC LIMIT %s", (limit,)
                    )
                    rows = await cur.fetchall()
        except Exception:
            return []

        return [
            SlowQuery(
                query=r[0] or "", calls=r[1], avg_time_ms=float(r[2] or 0),
                total_time_ms=float(r[3] or 0), rows_examined=r[4],
            )
            for r in rows
        ]

    # --- Running queries ---

    async def get_running_queries(self) -> list[RunningQuery]:
        async with self._pool.acquire() as conn:
            async with conn.cursor() as cur:
                await cur.execute(
                    "SELECT ID, USER, HOST, DB, COMMAND, TIME, STATE, INFO "
                    "FROM information_schema.PROCESSLIST "
                    "WHERE COMMAND != 'Sleep' AND INFO IS NOT NULL "
                    "ORDER BY TIME DESC"
                )
                rows = await cur.fetchall()

        return [
            RunningQuery(
                pid=str(r[0]), user=r[1], database=r[3],
                state=r[6] or "active", query=r[7] or "",
                duration_ms=(r[5] or 0) * 1000,
            )
            for r in rows
        ]

    # --- Sample ---

    async def sample(self, table: str, limit: int = 5) -> QueryResponse:
        validate_identifier(table, "table name")
        return await self.execute(f"SELECT * FROM {quote_identifier(table, '`')} LIMIT {int(limit)}", max_rows=limit)

    async def read_rows(
        self, table: str, limit: int, offset: int = 0,
        order_by: str | None = None, order_dir: str = "asc",
    ) -> QueryResponse:
        """Deterministic offset read (datalic_db_core.SupportsRowRead).

        Same shape as sample() but with OFFSET, so the data-preview grid can
        page through the whole table instead of re-showing the first page.
        MySQL pages with ``LIMIT n OFFSET m``; backtick quoting as in sample().
        An optional ``ORDER BY`` (column backtick-quoted) lets the grid sort.
        """
        validate_identifier(table, "table name")
        direction = (order_dir or "asc").lower()
        if direction not in ("asc", "desc"):
            raise ValueError(
                f"unknown sort direction: {order_dir!r} (expected 'asc' or 'desc')"
            )
        order_clause = ""
        if order_by:
            validate_identifier(order_by, "order_by column")
            order_clause = f" ORDER BY {quote_identifier(order_by, '`')} {direction.upper()}"
        return await self.execute(
            f"SELECT * FROM {quote_identifier(table, '`')}{order_clause} "
            f"LIMIT {int(limit)} OFFSET {int(offset)}",
            max_rows=limit,
        )

    async def count_rows(self, table: str, schema: str | None = None) -> int:
        """Exact row count (datalic_db_core.SupportsRowCount).

        Pairs with read_rows so the browse grid can show the full total. Exact
        COUNT(*); ``schema`` is ignored — a MySQL connection is already scoped
        to one database.
        """
        validate_identifier(table, "table name")
        async with self._pool.acquire() as conn:
            async with conn.cursor() as cur:
                await cur.execute(f"SELECT COUNT(*) FROM {quote_identifier(table, '`')}")
                row = await cur.fetchone()
        return int(row[0]) if row else 0

    async def count_query(self, query: str | dict | list) -> int:
        """Exact row count of an arbitrary query result (SupportsQueryCount).

        Lets a SQL console show an exact "X of N" total instead of "50+ rows".
        The count wraps the user's query as a subquery —
        ``SELECT COUNT(*) FROM (<q>) AS _q`` — so an explicit LIMIT in the
        user's query is honored: the count reflects the rows the query actually
        returns. The subquery wrap, the backtick-free alias ``_q``, and the
        MySQL-dialect identifier rules live here in the connector, not in the
        cross-dialect caller.
        """
        if not isinstance(query, str):
            raise ValueError("MySQL requires SQL query string")
        enforce_mysql_read_only(query, dialect=self._sql_dialect)
        inner = query.rstrip("; \n\t")
        async with self._pool.acquire() as conn:
            async with conn.cursor() as cur:
                rows, _ = await _run_read_only(
                    conn, cur, f"SELECT COUNT(*) FROM ({inner}) AS _q",
                    self._read_only_transaction,
                )
        row = rows[0] if rows else None
        return int(row[0]) if row else 0

    # ------------------------------------------------------------------
    # BaseSQLColumnStatsMixin plumbing (for analyze_column)
    # ------------------------------------------------------------------
    #
    # MySQL dialect specifics vs. the mixin defaults:
    #   _quote                → backticks (MySQL's default identifier
    #                           quote; ANSI_QUOTES mode uses ", but we
    #                           can't assume it)
    #   _stddev_expression    → STDDEV_SAMP(col). Bare STDDEV is aliased
    #                           to STDDEV_POP in MySQL (population
    #                           stddev), not the sample stddev the
    #                           envelope documents.
    #   _get_schema           → self._database (MySQL's notion of
    #                           "schema" in information_schema queries)
    #   _avg_expression       → AVG(col). MySQL's implicit casts handle
    #                           DECIMAL/NUMERIC correctly; no DOUBLE
    #                           cast needed.

    def _quote(self, identifier: str) -> str:
        # Escape backticks inside identifiers by doubling.
        return "`" + identifier.replace("`", "``") + "`"

    def _stddev_expression(self, col: str) -> str:
        return f"STDDEV_SAMP({col})"

    def _avg_expression(self, col: str) -> str:
        return f"AVG({col})"

    def _cast_to_varchar(self, expr: str) -> str:
        # MySQL's CAST has no VARCHAR target; CHAR without a length keeps the whole text.
        return f"CAST({expr} AS CHAR)"

    def _get_schema(self) -> str:
        return self._database

    def _guard_stats_predicate(self, probe_sql: str) -> None:
        """Check a caller's ``where_clause`` with this engine's own list of refused functions."""
        enforce_mysql_read_only(probe_sql, dialect=self._sql_dialect)

    async def _execute_stats_query(
        self, query: str, params: list | None = None
    ) -> list[dict[str, Any]]:
        """Run a catalog/stats query via the aiomysql pool; return list[dict].

        Keys are normalized to lowercase. ``information_schema`` (and ``SHOW``)
        result columns come back in whatever case the server uses — many MySQL /
        MariaDB builds return them UPPERCASE (``SCHEMA_NAME``, ``TABLE_NAME``,
        ``ROUTINE_NAME``) — while every catalog handler (the shared ANSI base
        plus the MySQL databases/indexes/events/search handlers) indexes
        lowercase keys. Without this, a server's column-name casing raised
        ``KeyError: 'schema_name'`` and the navigator could list nothing. This is
        a metadata path only (never user row data), so lowercasing keys is safe.
        """
        if self._pool is None:
            await self.connect()
        async with self._pool.acquire() as conn:
            async with conn.cursor(aiomysql.DictCursor) as cur:
                if params:
                    await cur.execute(query, tuple(params))
                else:
                    await cur.execute(query)
                rows = await cur.fetchall()
                return [{str(k).lower(): v for k, v in row.items()} for row in rows]

    # ------------------------------------------------------------------
    # Chart-axis classification. SQL family follows the
    # default verbatim; the method is exposed here so future
    # dialect-specific tweaks (system columns, synthetic scores, etc.)
    # are a single-file change that doesn't ripple into its callers.
    # ------------------------------------------------------------------

    def classify_result_columns(
        self,
        columns: list,
        rows: list,
    ):
        """Delegate to the SQL-family default."""
        return classify_result_columns_sql(columns, rows)


class MariaDBConnector(MySQLConnector):
    """MariaDB connector — same wire protocol as MySQL, served by aiomysql.

    Thin subclass in the one-repo-many-keys pattern (like Presto/Athena on
    the Trino connector). Everything version-dependent is already gated on
    the *detected server flavor* in the base class (see
    ``get_server_flavor`` / ``compose_explain_sql``), so this class only
    pins the connector key and presents the version as a MariaDB one.
    """

    database_type = "mariadb"

    async def get_version(self) -> str:
        """Report the MariaDB flavor and version, cleanly.

        MariaDB VERSION() strings bury the flavor mid-string
        ("11.4.2-MariaDB-ubu2404", or "5.5.5-10.6.16-MariaDB-log" behind
        the replication-compat prefix). Lead with the flavor so version
        displays read "MariaDB 11.4.2" at a glance. If the server does
        not identify as MariaDB (a mariadb-key connection pointed at a
        genuine MySQL server), return the raw string unchanged and log —
        never mislabel the server.
        """
        raw = await self._fetch_version_string()
        m = _MARIADB_VERSION_RE.search(raw)
        if m:
            return f"MariaDB {m.group(1)}"
        if "mariadb" in raw.lower():
            # Flavor is visible but the shape is unusual — pass through.
            return raw
        logger.warning(
            "[mariadb-connector] server did not identify as MariaDB: %r", raw
        )
        return raw


# =========================================================================
# MySQL-wire engines (thin subclasses, one package — many connector keys)
# =========================================================================


class MySQLWireEngineConnector(MySQLConnector):
    """Base for MySQL-wire engines that are neither MySQL nor MariaDB.

    Everything engine-specific is read from the class's ``ENGINE`` profile
    (see :mod:`datalic_mysql.engines`): the read guard's grammar, whether a
    read-only transaction wraps each read, the plan spelling, the TLS and
    port defaults, and how the real version is found. Subclasses only pin
    the key and the profile, and opt out of catalog features the engine
    does not have (capability flag off *and* method set to ``None``, so the
    ``isinstance(conn, Supports…)`` gate and the capability agree).
    """

    ENGINE: MySQLWireEngine

    async def get_version(self) -> str:
        """Lead with the engine name and its real version.

        SingleStore, StarRocks and Doris answer ``VERSION()`` with a fake
        MySQL version, so the profile's probe is asked instead. A server
        that does not answer like this engine is reported raw (and logged),
        never mislabelled.
        """
        probe = self.ENGINE.version_probe or "SELECT VERSION()"
        async with self._pool.acquire() as conn:
            async with conn.cursor() as cur:
                await cur.execute(probe)
                row = await cur.fetchone()
        raw = str(row[0]) if row and row[0] is not None else ""
        return self.ENGINE.label_version(raw)

    async def get_database_stats(self) -> DatabaseStats:
        """Database overview with the engine's own version label."""
        stats = await super().get_database_stats()
        stats.version = await self.get_version()
        return stats


class TiDBConnector(MySQLWireEngineConnector):
    """TiDB — distributed MySQL-compatible SQL.

    - No read-only transaction (TiDB treats it as a no-op function and
      errors by default): the parser guard is the line.
    - Plans are a row table (``EXPLAIN`` / ``EXPLAIN ANALYZE``), no JSON.
    - No ``performance_schema`` statement digests → no slow-query list
      (TiDB keeps its own ``statements_summary`` with another shape).
    """

    database_type = "tidb"
    authoring_guidance = ENGINE_AUTHORING_GUIDANCE["tidb"]
    ENGINE = TIDB
    get_slow_queries = None  # type: ignore[assignment]


class SingleStoreConnector(MySQLWireEngineConnector):
    """SingleStore (formerly MemSQL) — MySQL wire, its own SQL dialect.

    - Parsed with sqlglot's ``singlestore`` grammar.
    - No read-only transaction; ``EXPLAIN JSON`` for plans and no
      ``EXPLAIN ANALYZE`` (runtime figures need the PROFILE flow).
    - Real version from ``@@memsql_version`` (``VERSION()`` is a MySQL
      compatibility string).
    - No ``performance_schema`` digests → no slow-query list.
    """

    database_type = "singlestore"
    authoring_guidance = ENGINE_AUTHORING_GUIDANCE["singlestore"]
    ENGINE = SINGLESTORE
    get_slow_queries = None  # type: ignore[assignment]


class PlanetScaleConnector(MySQLWireEngineConnector):
    """PlanetScale — hosted MySQL behind Vitess.

    - TLS on by default (PlanetScale refuses plain-text connections).
    - Read-only transactions and MySQL plan syntax pass through Vitess.
    - ``performance_schema`` is not exposed to tenants → no slow-query list.
    """

    database_type = "planetscale"
    authoring_guidance = ENGINE_AUTHORING_GUIDANCE["planetscale"]
    ENGINE = PLANETSCALE
    get_slow_queries = None  # type: ignore[assignment]


class StarRocksConnector(MySQLWireEngineConnector):
    """StarRocks — MPP analytics engine on the MySQL wire (FE port 9030).

    - Parsed with sqlglot's ``starrocks`` grammar.
    - No read-only transaction; text plans via ``EXPLAIN`` /
      ``EXPLAIN ANALYZE``.
    - Real version from ``current_version()``.
    - No ``performance_schema`` digests and no
      ``information_schema.PROCESSLIST`` → no slow-query or running-query
      list.
    """

    database_type = "starrocks"
    authoring_guidance = ENGINE_AUTHORING_GUIDANCE["starrocks"]
    ENGINE = STARROCKS
    get_slow_queries = None  # type: ignore[assignment]
    get_running_queries = None  # type: ignore[assignment]

    def _cast_to_varchar(self, expr: str) -> str:
        return f"CAST({expr} AS VARCHAR)"  # here CHAR without a length is CHAR(1)


class DorisConnector(MySQLWireEngineConnector):
    """Apache Doris — MPP analytics engine on the MySQL wire (FE port 9030).

    - Parsed with sqlglot's ``doris`` grammar.
    - No read-only transaction; text plans via ``EXPLAIN``; no
      ``EXPLAIN ANALYZE``.
    - Real version from ``@@version_comment``.
    - No ``performance_schema`` digests and no usable PROCESSLIST table →
      no slow-query or running-query list.
    """

    database_type = "doris"
    authoring_guidance = ENGINE_AUTHORING_GUIDANCE["doris"]
    ENGINE = DORIS
    get_slow_queries = None  # type: ignore[assignment]
    get_running_queries = None  # type: ignore[assignment]

    def _cast_to_varchar(self, expr: str) -> str:
        return f"CAST({expr} AS VARCHAR)"  # here CHAR without a length is CHAR(1)


class AuroraMySQLConnector(MySQLWireEngineConnector):
    """Amazon Aurora MySQL — MySQL 8 compatible, hosted on RDS.

    Behaves as MySQL in every respect the connector touches (read-only
    transactions, JSON plans, ``performance_schema`` when the parameter
    group enables it). The deltas are TLS on by default and the version
    label, which reports the Aurora release from ``AURORA_VERSION()``.
    """

    database_type = "aurora-mysql"
    authoring_guidance = ENGINE_AUTHORING_GUIDANCE["aurora-mysql"]
    ENGINE = AURORA_MYSQL


def _format_bytes(n: int) -> str:
    for unit in ("B", "KB", "MB", "GB", "TB"):
        if n < 1024:
            return f"{n:.1f} {unit}" if n != int(n) else f"{n} {unit}"
        n /= 1024
    return f"{n:.1f} PB"
