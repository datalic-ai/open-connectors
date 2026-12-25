"""
SQLite connector — wraps aiosqlite with datalic-db-core unified interface.

New implementation (no existing connector to port from).

"""

from __future__ import annotations

import logging
import os
import time
from pathlib import Path
from contextlib import asynccontextmanager
from typing import Any, AsyncIterator

import aiosqlite

from datalic_db_core import (
    ColumnInfo,
    ColumnStats,
    DatabaseStats,
    ExplainResult,
    IndexInfo,
    QueryResponse,
    SchemaResponse,
    TableStats,
    classify_result_columns_sql,
    normalize_type,
)
from datalic_db_core.security import validate_identifier, quote_identifier, validate_sqlite_path
from datalic_sqlite.read_guard import enforce_sqlite_read_only, raise_if_not_read_only
from datalic_db_core import BaseSQLColumnStatsMixin, BaseSQLCohortMixin

# datalic_db_core.read_only is imported lazily inside enforce_read_only (the only place it is
# used) so a consumer that ONLY introspects — connect / list_tables /
# describe_table / get_column_stats — doesn't drag in its dependency
# tree. The write/exec guard still enforces on execution.

from datalic_sqlite.access_policy import SqliteAccessPolicyMixin
from datalic_sqlite.text_search import SQLiteTextSearchMixin
from datalic_sqlite.vector_search import SQLiteVectorSearchMixin
from datalic_sqlite.writeback import SqliteWriteMixin

from datalic_sqlite.prep import SqlitePrepMixin
from datalic_sqlite.prep_native import SqlitePrepNativeMixin
from datalic_sqlite.rowwrite import SqliteRowWriteMixin
from datalic_sqlite.objects import (
    SQLiteObjectDDLMixin,
    SQLiteObjectListMixin,
    SQLiteObjectSearchMixin,
)


logger = logging.getLogger(__name__)


class SQLiteConnector(
    SqliteAccessPolicyMixin,
    SqliteWriteMixin,
    SqliteRowWriteMixin,
    SqlitePrepMixin,
    SqlitePrepNativeMixin,
    SQLiteObjectListMixin,
    SQLiteObjectDDLMixin,
    SQLiteObjectSearchMixin,
    BaseSQLColumnStatsMixin,
    BaseSQLCohortMixin,
    SQLiteTextSearchMixin,
    SQLiteVectorSearchMixin,
):
    """Lightweight SQLite connector with PRAGMA support."""

    database_type = "sqlite"
    # A SQLite object is identified by database.table. The engine reports the
    # attached-database name ("main") where a schema would sit, but no author
    # would grant `schema: "main"`; the access policy drops that level from an
    # object key and rejects a grant authored with a schema.
    OBJECT_REF_LEVELS = 2

    def __init__(self, config: dict[str, Any]) -> None:
        self.config = config
        self._path = config.get("database") or config.get("path", ":memory:")
        self._read_only = config.get("read_only", True)
        self._conn: aiosqlite.Connection | None = None

    # --- Connection ---

    async def connect(self) -> None:
        if self._conn is not None:
            return
        validate_sqlite_path(self._path)
        if self._read_only and self._path != ":memory:":
            # A read-only connection must leave the database file and its
            # directory untouched. Open it through SQLite's ``mode=ro`` URI
            # (the engine refuses every write, and a missing file is an error
            # rather than a new empty database) and do NOT switch the journal
            # to WAL: that is a persistent write to the file, and it created
            # ``-wal`` / ``-shm`` files next to a database the user only
            # meant to read.
            uri = f"{Path(self._path).resolve().as_uri()}?mode=ro"
            self._conn = await aiosqlite.connect(uri, uri=True)
            self._conn.row_factory = aiosqlite.Row
            await self._conn.execute("PRAGMA foreign_keys=ON")
            return
        self._conn = await aiosqlite.connect(self._path)
        self._conn.row_factory = aiosqlite.Row
        await self._conn.execute("PRAGMA journal_mode=WAL")
        await self._conn.execute("PRAGMA foreign_keys=ON")

    @asynccontextmanager
    async def _query_only(self, *, enabled: bool) -> AsyncIterator[None]:
        """Ask SQLite itself to refuse writes for the duration of one read.

        Defence in depth behind the parser guard: with ``PRAGMA
        query_only=ON`` SQLite rejects every statement that would change
        the database file (``attempt to write a readonly database``).
        It is switched on per read rather than per connection because the
        same connection also serves the connector's explicit write paths
        (row writes, writeback) when the connection is read-write.
        """
        if not enabled:
            yield
            return
        await self._conn.execute("PRAGMA query_only = ON")
        try:
            yield
        finally:
            await self._conn.execute("PRAGMA query_only = OFF")

    async def disconnect(self) -> None:
        if self._conn:
            await self._conn.close()
            self._conn = None

    async def test_connection(self) -> bool:
        try:
            if not self._conn:
                await self.connect()
            async with self._conn.execute("SELECT 1") as cur:
                await cur.fetchone()
            return True
        except Exception:
            return False

    # --- Schema ---

    async def list_tables(self, schema: str | None = None) -> list[dict[str, str]]:
        """Return tables with their schema-qualified canonical form.

        SQLite's default schema is ``main``. The qualified form
        ``"main"."<name>"`` round-trips through every SELECT / JOIN /
        DDL clause; consumers that don't care about schema can extract
        ``item["name"]``.

        Additional schemas can appear via ``ATTACH DATABASE``; callers
        targeting an attached DB pass its name via the ``schema``
        parameter. When the connector itself tracks a default (via
        ``_schema``), that value wins over the ``main`` literal.

        Quoting matches the SQL family default — ANSI double-quote on
        identifiers — which SQLite accepts in every SELECT, JOIN, and
        DDL clause. The string is ready to drop verbatim into an
        ``exec_sqlite`` call.
        """
        s = schema or getattr(self, "_schema", None) or "main"
        async with self._conn.execute(
            "SELECT name FROM sqlite_master WHERE type IN ('table', 'view') "
            "AND name NOT LIKE 'sqlite_%' ORDER BY name"
        ) as cur:
            names = [r[0] for r in await cur.fetchall()]
        return [
            {
                "name": n,
                "schema": s,
                "fully_qualified": f'"{s}"."{n}"',
            }
            for n in names
        ]

    async def describe_table(self, table: str, schema: str | None = None) -> SchemaResponse:
        validate_identifier(table, "table name")
        columns = []
        async with self._conn.execute(f"PRAGMA table_info({quote_identifier(table)})") as cur:
            for r in await cur.fetchall():
                # r: cid, name, type, notnull, dflt_value, pk
                columns.append(ColumnInfo(
                    name=r[1],
                    data_type=normalize_type(r[2] or "text"),
                    native_type=r[2] or "TEXT",
                    nullable=not r[3],
                    primary_key=bool(r[5]),
                    default_value=r[4],
                ))

        # Row count
        row_count = None
        try:
            async with self._conn.execute(f"SELECT COUNT(*) FROM {quote_identifier(table)}") as cur:
                row_count = (await cur.fetchone())[0]
        except Exception:
            pass

        return SchemaResponse(
            name=table, database_type="sqlite", columns=columns, row_count=row_count,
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
            raise ValueError("SQLite requires SQL query string")
        if self._read_only:
            enforce_sqlite_read_only(query)

        direction = (order_dir or "asc").lower()
        if direction not in ("asc", "desc"):
            raise ValueError(
                f"unknown sort direction: {order_dir!r} (expected 'asc' or 'desc')"
            )

        # Grid-driven sort/paging: wrap the user's query in a subquery so a
        # trailing ORDER BY / LIMIT / OFFSET attaches cleanly. SQLite uses ANSI
        # double-quote identifier quoting and `LIMIT n OFFSET m` — that dialect
        # detail lives here, not in the cross-dialect router. With no
        # sort/offset the default path is unchanged (run the query verbatim).
        run_query = query
        if order_by or offset:
            validate_identifier(order_by, "order_by column") if order_by else None
            clauses = ""
            if order_by:
                clauses += f" ORDER BY {quote_identifier(order_by)} {direction.upper()}"
            if max_rows:
                clauses += f" LIMIT {int(max_rows) + 1}"
            if offset:
                clauses += f" OFFSET {int(offset)}"
            run_query = f"SELECT * FROM ({query}){clauses}"

        start = time.perf_counter()
        async with self._query_only(enabled=self._read_only):
            async with self._conn.execute(run_query) as cur:
                rows = await cur.fetchmany(max_rows + 1) if max_rows else await cur.fetchall()
                columns = [d[0] for d in cur.description] if cur.description else []

        elapsed = int((time.perf_counter() - start) * 1000)
        truncated = max_rows and len(rows) > max_rows
        if truncated:
            rows = rows[:max_rows]

        data = [dict(zip(columns, r)) for r in rows] if columns else []
        return QueryResponse(
            columns=columns, rows=data, row_count=len(data),
            execution_time_ms=elapsed, database_type="sqlite",
            query=query, truncated=bool(truncated),
        )

    # --- Metadata ---

    async def get_version(self) -> str:
        async with self._conn.execute("SELECT sqlite_version()") as cur:
            r = await cur.fetchone()
            return f"SQLite {r[0]}" if r else "SQLite"

    async def get_database_stats(self) -> DatabaseStats:
        tables = await self.list_tables()
        version = await self.get_version()

        size_bytes = None
        if self._path != ":memory:" and os.path.exists(self._path):
            size_bytes = os.path.getsize(self._path)

        page_count = page_size = 0
        try:
            async with self._conn.execute("PRAGMA page_count") as cur:
                page_count = (await cur.fetchone())[0]
            async with self._conn.execute("PRAGMA page_size") as cur:
                page_size = (await cur.fetchone())[0]
        except Exception:
            pass

        db_size = size_bytes or (page_count * page_size)
        return DatabaseStats(
            database_name=os.path.basename(self._path) if self._path != ":memory:" else ":memory:",
            database_type="sqlite", version=version,
            total_size=_format_bytes(db_size) if db_size else None,
            total_size_bytes=db_size or None,
            table_count=len(tables),
        )

    # --- EXPLAIN ---

    async def explain(self, query: str | dict | list, analyze: bool = False) -> ExplainResult:
        if not isinstance(query, str):
            raise ValueError("EXPLAIN requires SQL string")
        enforce_sqlite_read_only(query)
        async with self._query_only(enabled=True):
            async with self._conn.execute(f"EXPLAIN QUERY PLAN {query}") as cur:
                rows = await cur.fetchall()

        text = "\n".join(f"  {r[3]}" if len(r) > 3 else str(r) for r in rows)
        return ExplainResult(plan_text=text)

    # --- Indexes (PRAGMA index_list + index_info) ---

    async def get_indexes(self, table: str, schema: str | None = None) -> list[IndexInfo]:
        validate_identifier(table, "table name")
        result = []
        async with self._conn.execute(f"PRAGMA index_list({quote_identifier(table)})") as cur:
            idx_rows = await cur.fetchall()

        for idx in idx_rows:
            # idx: seq, name, unique, origin, partial
            name = idx[1]
            unique = bool(idx[2])
            cols = []
            validate_identifier(name, "index name")
            async with self._conn.execute(f"PRAGMA index_info({quote_identifier(name)})") as cur:
                for col_row in await cur.fetchall():
                    cols.append(col_row[2])  # column name
            result.append(IndexInfo(
                name=name, table=table, columns=cols,
                index_type="btree", unique=unique,
                primary=idx[3] == "pk" if len(idx) > 3 else False,
            ))
        return result

    # --- Table stats ---

    async def get_table_stats(self, table: str, schema: str | None = None) -> TableStats:
        validate_identifier(table, "table name")
        row_count = None
        try:
            async with self._conn.execute(f"SELECT COUNT(*) FROM {quote_identifier(table)}") as cur:
                row_count = (await cur.fetchone())[0]
        except Exception:
            pass

        return TableStats(name=table, row_count=row_count)

    # --- DDL (sqlite_master has the original CREATE statement) ---

    async def get_ddl(self, table: str, schema: str | None = None) -> str:
        validate_identifier(table, "table name")
        async with self._conn.execute(
            "SELECT sql FROM sqlite_master WHERE name = ?", (table,)
        ) as cur:
            r = await cur.fetchone()
            return r[0] if r else ""

    # --- Column Stats (Semantic Layer) ---

    async def get_column_stats(
        self, table: str, schema: str | None = None
    ) -> dict[str, ColumnStats]:
        """Get per-column statistics for SQLite."""
        validate_identifier(table, "table name")
        result: dict[str, ColumnStats] = {}
        qt = quote_identifier(table)

        # Total rows
        try:
            async with self._conn.execute(f"SELECT COUNT(*) AS cnt FROM {qt}") as cur:
                row = await cur.fetchone()
                total_rows = row[0] if row else 0
        except Exception:
            return result

        # Column list via PRAGMA
        try:
            async with self._conn.execute(f"PRAGMA table_info({qt})") as cur:
                col_rows = await cur.fetchall()
        except Exception:
            return result

        for col_row in col_rows:
            col_name = col_row[1]
            col_type = (col_row[2] or "text").lower()
            qc = quote_identifier(col_name)
            stats = ColumnStats(total_count=total_rows)

            try:
                async with self._conn.execute(
                    f"SELECT COUNT(DISTINCT {qc}) AS dc, "
                    f"SUM(CASE WHEN {qc} IS NULL THEN 1 ELSE 0 END) AS nc "
                    f"FROM {qt}"
                ) as cur:
                    r = await cur.fetchone()
                    if r:
                        stats.distinct_count = int(r[0] or 0)
                        stats.null_count = int(r[1] or 0)
                        stats.null_percentage = stats.null_count / total_rows if total_rows > 0 else 0
                        stats.is_unique = stats.distinct_count >= (total_rows - stats.null_count) * 0.99
                        stats.is_categorical = 0 < stats.distinct_count <= 50
            except Exception:
                pass

            # Numeric min/max/avg
            if col_type in ("integer", "int", "real", "float", "double", "numeric", "decimal"):
                try:
                    async with self._conn.execute(
                        f"SELECT MIN({qc}), MAX({qc}), AVG(CAST({qc} AS REAL)) FROM {qt}"
                    ) as cur:
                        r = await cur.fetchone()
                        if r and r[0] is not None:
                            stats.min_value = r[0]
                            stats.max_value = r[1]
                            stats.avg_value = float(r[2]) if r[2] is not None else None
                except Exception:
                    pass
            elif col_type in ("date", "datetime", "timestamp"):
                try:
                    async with self._conn.execute(
                        f"SELECT MIN({qc}), MAX({qc}) FROM {qt}"
                    ) as cur:
                        r = await cur.fetchone()
                        if r and r[0] is not None:
                            stats.min_value = str(r[0])
                            stats.max_value = str(r[1])
                except Exception:
                    pass

            # Top values for categorical
            if stats.is_categorical:
                try:
                    async with self._conn.execute(
                        f"SELECT CAST({qc} AS TEXT) AS val, COUNT(*) AS cnt "
                        f"FROM {qt} WHERE {qc} IS NOT NULL "
                        f"GROUP BY {qc} ORDER BY cnt DESC LIMIT 20"
                    ) as cur:
                        top_rows = await cur.fetchall()
                        if top_rows:
                            stats.sample_values = [
                                {"value": r[0], "count": int(r[1]),
                                 "pct": round(int(r[1]) / total_rows * 100, 1) if total_rows > 0 else 0}
                                for r in top_rows
                            ]
                except Exception:
                    pass

            result[col_name] = stats

        return result

    # --- Sample ---

    async def sample(self, table: str, limit: int = 5) -> QueryResponse:
        validate_identifier(table, "table name")
        return await self.execute(f"SELECT * FROM {quote_identifier(table)} LIMIT {int(limit)}", max_rows=limit)

    async def read_rows(
        self, table: str, limit: int, offset: int = 0,
        order_by: str | None = None, order_dir: str = "asc",
    ) -> QueryResponse:
        """Deterministic offset read (datalic_db_core.SupportsRowRead).

        sample() with OFFSET so the data-preview grid can page through the whole
        table instead of re-showing the first page. An optional ``ORDER BY``
        (column quoted in SQLite's ANSI double-quote dialect) lets the grid sort.
        """
        validate_identifier(table, "table name")
        order = ""
        if order_by:
            validate_identifier(order_by, "order_by column")
            direction = (order_dir or "asc").lower()
            if direction not in ("asc", "desc"):
                raise ValueError(
                    f"unknown sort direction: {order_dir!r} (expected 'asc' or 'desc')"
                )
            order = f" ORDER BY {quote_identifier(order_by)} {direction.upper()}"
        return await self.execute(
            f"SELECT * FROM {quote_identifier(table)}{order} LIMIT {int(limit)} OFFSET {int(offset)}",
            max_rows=limit,
        )

    async def count_rows(self, table: str, schema: str | None = None) -> int:
        """Exact row count (datalic_db_core.SupportsRowCount). SQLite COUNT(*)
        is exact and cheap enough for the table-browse grid's total."""
        validate_identifier(table, "table name")
        async with self._conn.execute(f"SELECT COUNT(*) FROM {quote_identifier(table)}") as cur:
            row = await cur.fetchone()
            return int(row[0]) if row else 0

    async def count_query(self, query: str | dict | list) -> int:
        """Exact row count for an arbitrary query (datalic_db_core.SupportsQueryCount).

        Wraps the caller's SQL in a subquery so any explicit LIMIT the user wrote
        is honored — the count reflects the rows the query would actually return,
        not the raw table size. SQLite dialect: ``SELECT COUNT(*) FROM (<inner>) AS _c``,
        using ANSI double-quote identifiers. The alias ``_c`` matches SQLite's
        requirement that every derived table in a FROM clause have a name.

        Raises:
            ValueError: if ``query`` is not a string (SQLite requires SQL).
        """
        if not isinstance(query, str):
            raise ValueError("SQLite requires SQL query string")
        self.enforce_read_only(query)
        inner = query.rstrip("; \n\t")
        async with self._conn.execute(f"SELECT COUNT(*) FROM ({inner}) AS _c") as cur:
            row = await cur.fetchone()
        return int(row[0]) if row else 0

    # ------------------------------------------------------------------
    # BaseSQLColumnStatsMixin plumbing (for analyze_column)
    # ------------------------------------------------------------------
    #
    # SQLite has significant dialect differences from the mixin defaults:
    #   _quote              → default double-quote works (SQLite accepts
    #                         ", `, [] — we use ").
    #   _stddev_expression  → **NULL literal**. Core SQLite has no
    #                         STDDEV function. (The sqlean /
    #                         sqlite3-stdlib extensions add it, but we
    #                         can't assume they're loaded.) envelope
    #                         reports stddev=None; the agent sees a
    #                         missing value rather than a broken query.
    #                         Callers who need real stddev should pull
    #                         a sample via run_python_transform.
    #   _avg_expression     → AVG(col). SQLite's AVG returns a real,
    #                         no cast required.
    #   _get_columns        → override to PRAGMA table_info (SQLite has
    #                         no information_schema).
    #   _get_schema         → 'main' (SQLite's implicit main database
    #                         name; only rarely overridden for ATTACH'd
    #                         databases).

    def _stddev_expression(self, col: str) -> str:
        # SQLite core has no STDDEV; returning NULL keeps the query
        # compilable. The envelope will report stddev=None.
        return "NULL"

    def _avg_expression(self, col: str) -> str:
        return f"AVG({col})"

    def _get_schema(self) -> str:
        return "main"

    async def _get_columns(
        self, table: str, schema: str
    ) -> list[dict[str, str]]:
        """SQLite uses PRAGMA table_info instead of information_schema."""
        if self._conn is None:
            await self.connect()
        # PRAGMA table_info returns (cid, name, type, notnull, dflt_value, pk)
        query = f"PRAGMA table_info({quote_identifier(table)})"
        async with self._conn.execute(query) as cur:
            rows = await cur.fetchall()
        return [
            {"column_name": row["name"], "data_type": (row["type"] or "").lower()}
            for row in rows
        ]

    async def _execute_stats_query(
        self, query: str, params: list | None = None
    ) -> list[dict[str, Any]]:
        """Run a stats query via aiosqlite; return list[dict]."""
        if self._conn is None:
            await self.connect()
        async with self._conn.execute(query, params or []) as cur:
            rows = await cur.fetchall()
            # aiosqlite.Row is dict-like; convert for mixin consumption
            return [dict(row) for row in rows]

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

    # ------------------------------------------------------------------
    # Connection access control: SQLite-specific destructive surface and
    # full object taxonomy.
    # ------------------------------------------------------------------

    def enforce_read_only(self, query: str) -> None:
        """Block destructive SQL on read-only connections.

        Layers, in order:
          1. ``is_destructive_sql()`` from ``datalic_db_core.read_only`` — ANSI-family
             keyword regex (``INSERT``/``UPDATE``/``DELETE``/``DROP``/
             ``ALTER``/``CREATE``/``TRUNCATE``/``GRANT``/``REVOKE``/
             ``MERGE``/``REPLACE``).
          2. SQLite-specific destructive verbs the cross-dialect regex
             does not catch (``REINDEX``, ``VACUUM``, ``ANALYZE``).
          3. State-mutating ``PRAGMA`` writes — best-effort detection
             on ``PRAGMA name = value`` syntax.
          4. Extension loading — ``.load`` / ``load_extension(...)`` /
             ``SELECT load_extension(...)`` (loads arbitrary code).

        ``ATTACH DATABASE`` is logged as a warning but **not** blocked —
        it's a configuration action that opens a routing surface; any
        subsequent writes through the attached DB go through the same
        check. Document that attach broadens the credential's reach
        ( federation routes).

        Defense-in-depth note: when opening a SQLite connection with
        ``access_mode=read_only``, callers should also pass the
        ``?mode=ro`` URI flag to ``aiosqlite.connect`` — that's
        SQLite-side hard read-only enforcement beyond our regex
        ( Phase 5).

        Raises:
            ReadOnlyViolationError: when the query mutates state.
        """
        # Structural guard first: one parsed read statement, no write
        # or side-effecting function anywhere in the tree.
        raise_if_not_read_only(query)
        from datalic_db_core.read_only import (
            READ_ONLY_ERROR_MSG,
            ReadOnlyViolationError,
            is_destructive_sql,
        )

        # Layer 1: cross-dialect SQL keyword regex.
        if is_destructive_sql(query, dialect="sqlite"):
            raise ReadOnlyViolationError(READ_ONLY_ERROR_MSG)

        # Layer 2: SQLite-specific destructive verbs.
        if _SQLITE_EXTRA_DESTRUCTIVE_REGEX.search(query):
            raise ReadOnlyViolationError(READ_ONLY_ERROR_MSG)

        # Layer 3: state-mutating PRAGMA writes (best-effort —
        # ``PRAGMA <name> = <value>`` or ``PRAGMA <name>(<value>)``).
        if _SQLITE_PRAGMA_WRITE_REGEX.search(query):
            raise ReadOnlyViolationError(READ_ONLY_ERROR_MSG)

        # Layer 4: extension loading (arbitrary code execution).
        if _SQLITE_EXTENSION_LOAD_REGEX.search(query):
            raise ReadOnlyViolationError(READ_ONLY_ERROR_MSG)

        # ATTACH DATABASE — log a warning but don't block. The attach
        # itself doesn't write data; subsequent writes through it are
        # caught by this same gate when they fire.
        if _SQLITE_ATTACH_REGEX.search(query):
            logger.warning(
                "SQLite ATTACH DATABASE detected — broadens the "
                "credential's reach. Subsequent writes through the "
                "attached DB are still gated by this check."
            )

    async def introspect_scope(self) -> dict:
        """Introspect databases + leaf objects.

        Returns the IntrospectedObject taxonomy for the connection wizard.

        SQLite has one main database per file plus any attached
        databases (via ``ATTACH DATABASE``). Each row of
        ``PRAGMA database_list`` is one DB; ``main`` is the primary
        file, ``temp`` is the per-connection scratch DB. ``temp`` is
        skipped because it's a process-local artefact, not user data.

        The cross-dialect "database" maps to a row from
        ``PRAGMA database_list`` — a logical attached DB — and
        ``schema`` is unused (SQLite has no schema concept; tables
        live directly under a DB).

        For each DB the method emits:
          - the DB summary (``schema_count``, ``table_count``)
          - leaf objects from ``sqlite_master`` typed as
            ``table``, ``view``, ``index``, ``trigger``

        Triggers are advertised but tagged ``is_writable_target=False``
        because they fire on writes; an LLM seeing them in scope should
        understand they execute side-effects, not return data.
        """
        await self.connect()
        assert self._conn is not None  # for type checker
        databases: list[dict[str, Any]] = []
        objects: list[dict[str, Any]] = []

        async with self._conn.execute("PRAGMA database_list") as cur:
            db_rows = await cur.fetchall()

        for row in db_rows:
            # Row shape: (seq, name, file). 'main' / 'temp' / attached.
            db_name = row["name"] if hasattr(row, "keys") else row[1]
            if db_name == "temp":
                # Per-connection scratch DB; not user-visible scope.
                continue

            # Count tables + collect leaf objects from sqlite_master.
            # Filter sqlite_* internal tables (sequences, autoindex, etc.).
            qualified = "sqlite_master" if db_name == "main" else f"{quote_identifier(db_name)}.sqlite_master"
            sql = (
                f"SELECT type, name FROM {qualified} "  # noqa: S608
                f"WHERE name NOT LIKE 'sqlite_%' "
                f"ORDER BY type, name"
            )
            async with self._conn.execute(sql) as cur:
                master_rows = await cur.fetchall()

            table_count = sum(1 for r in master_rows if r["type"] == "table")
            for r in master_rows:
                obj_type = r["type"]  # 'table' | 'view' | 'index' | 'trigger'
                if obj_type not in ("table", "view", "index", "trigger"):
                    continue
                objects.append({
                    "database": db_name,
                    "schema": None,  # SQLite has no schema concept
                    "name": r["name"],
                    "object_type": obj_type,
                    "is_writable_target": obj_type == "table",
                    "is_federation_route": False,
                })

            databases.append({
                "name": db_name,
                "schema_count": 1,  # SQLite: no schemas
                "table_count": table_count,
            })

        return {"databases": databases, "objects": objects}


# ── Dialect-specific destructive-surface regexes ──────────────────────
# Compiled once at import time. Anchored to command position via
# (?:^|;) plus optional whitespace; case-insensitive; multiline so
# each statement in a multi-statement query is checked independently.
import re as _re  # noqa: E402  (intentional import-order; needed only here)

_SQLITE_EXTRA_DESTRUCTIVE_REGEX = _re.compile(
    r"(?:^|;)\s*(?:REINDEX|VACUUM|ANALYZE)\b",
    _re.IGNORECASE | _re.MULTILINE,
)
_SQLITE_PRAGMA_WRITE_REGEX = _re.compile(
    # PRAGMA <name> = <value>  OR  PRAGMA <name>(<value>)
    r"(?:^|;)\s*PRAGMA\s+\w+\s*(?:=|\()",
    _re.IGNORECASE | _re.MULTILINE,
)
_SQLITE_EXTENSION_LOAD_REGEX = _re.compile(
    # SELECT load_extension(...) or .load shell directive
    r"\bload_extension\s*\(",
    _re.IGNORECASE,
)
_SQLITE_ATTACH_REGEX = _re.compile(
    r"(?:^|;)\s*ATTACH\s+(?:DATABASE\s+)?",
    _re.IGNORECASE | _re.MULTILINE,
)


def _format_bytes(n: int) -> str:
    for unit in ("B", "KB", "MB", "GB", "TB"):
        if n < 1024:
            return f"{n:.1f} {unit}" if n != int(n) else f"{n} {unit}"
        n /= 1024
    return f"{n:.1f} PB"
