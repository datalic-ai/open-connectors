"""Base connector for read-only SQL over files, object storage and lakes.

Subclasses (``datalic-localfiles``, ``datalic-objectstore``,
``datalic-iceberg``, ``datalic-delta``, ``datalic-googlesheets``) supply two
hooks — :meth:`ScopedFileConnector._discover` (the catalog) and
:meth:`ScopedFileConnector._engine_settings` (roots, extensions,
credentials) — and
inherit the db-core connector surface: ``execute`` / ``list_tables`` /
``describe_table`` / ``sample`` / ``read_rows`` / ``count_rows`` /
``count_query`` / ``get_table_stats`` / ``analyze_column`` /
``introspect_scope``.

Access-policy enforcement is the DuckDB driver's own
(:class:`~datalic_duckdb.access_policy.DuckDBAccessPolicyMixin`): the same
masked / filtered / aggregating ``SELECT`` over the catalog view, folded into
an arbitrary query by CTE shadowing. On top of it a governed query may not
read storage directly (a file-reading function, a quoted path, a glob): that
would bypass the catalog view the policy is applied to.

Every connection built on this is read-only, always: there is no
``read_only`` switch. Each query passes :func:`.guard.enforce_scoped_read`
(db-core's AST guard + the path allowlist) and then runs inside the locked
DuckDB sandbox of :class:`.engine.ScopedDuckDB`.
"""

from __future__ import annotations

import asyncio
import logging
import time
from typing import Any, Mapping

from datalic_db_core import (
    AccessDenied,
    BaseSQLColumnStatsMixin,
    ColumnInfo,
    DatabaseStats,
    QueryResponse,
    SchemaResponse,
    TableStats,
    classify_result_columns_sql,
    normalize_type,
)
from datalic_db_core.read_guard import ReadOnlyQueryError
from datalic_db_core.security import validate_identifier

from datalic_duckdb.access_policy import GOVERNED_DENIED_NAMESPACES, DuckDBAccessPolicyMixin
from datalic_duckdb.scoped.engine import Dataset, EngineSettings, ScopedDuckDB, quote_ident
from datalic_duckdb.scoped.guard import (
    FILE_FUNCTIONS,
    ScopedReadPolicy,
    direct_storage_reads,
    enforce_scoped_read,
    referenced_table_names,
)


logger = logging.getLogger(__name__)

SCOPED_AUTHORING_GUIDANCE = (
    "This connection is DuckDB SQL over a read-only catalog of files. Query "
    "each object by its bare table name as listed (no schema qualifier unless "
    "the listing shows one). Only SELECT / WITH / DESCRIBE / SUMMARIZE / "
    "EXPLAIN are accepted; COPY, ATTACH, INSTALL, LOAD, SET and PRAGMA are "
    "refused. File-reading table functions are accepted only with a literal "
    "path inside the connection's configured roots; any other path or URL is "
    "refused, so prefer the listed table names."
)


def _canonical_read_only_error(e: ReadOnlyQueryError) -> Exception:
    """The engine's canonical read-only error when the engine is installed.

    Intentional fallback: this package does not require the engine (an
    introspection-only consumer has no use for it). Without it the guard's
    own ``ReadOnlyQueryError`` (a ``ValueError``) is raised unchanged.
    """
    try:
        from datalic_db_core.read_only import READ_ONLY_ERROR_MSG, ReadOnlyViolationError
    except ImportError:
        return e
    err = ReadOnlyViolationError(f"{READ_ONLY_ERROR_MSG} ({e})")
    err.__cause__ = e
    return err


#: A governed payload may not name a file-reading function: it would read
#: storage around the catalog view the access policy is applied to.
SCOPED_GOVERNED_DENIED_NAMESPACES: tuple = GOVERNED_DENIED_NAMESPACES + tuple(sorted(FILE_FUNCTIONS))


class ScopedFileConnector(DuckDBAccessPolicyMixin, BaseSQLColumnStatsMixin):
    """Read-only DuckDB SQL over a discovered catalog; see the module docstring."""

    # Exposed for the governed exec path's system-namespace refusal.
    governed_denied_namespaces = SCOPED_GOVERNED_DENIED_NAMESPACES

    database_type = "files"
    #: File-function families user SQL may call directly (see guard).
    families: frozenset[str] = frozenset({"files"})
    authoring_guidance = SCOPED_AUTHORING_GUIDANCE

    def __init__(self, config: dict[str, Any]) -> None:
        self.config = dict(config or {})
        self._schema = "main"
        self._engine: ScopedDuckDB | None = None
        self._datasets: dict[str, Dataset] = {}
        self._policy: ScopedReadPolicy | None = None
        self._lock = asyncio.Lock()
        timeout = self.config.get("query_timeout_seconds")
        self._default_timeout = float(timeout) if timeout else None

    # ------------------------------------------------------------------
    # Subclass hooks
    # ------------------------------------------------------------------

    def _engine_settings(self, datasets: list[Dataset]) -> EngineSettings:
        """Roots, extensions, credentials for this connection (may do I/O).

        Called after :meth:`_discover`, with its result, so the extensions
        loaded can follow the formats actually present.
        """
        raise NotImplementedError(f"{type(self).__name__} must implement _engine_settings")

    def _discover(self) -> list[Dataset]:
        """The catalog: one :class:`Dataset` per queryable object (may do I/O)."""
        raise NotImplementedError(f"{type(self).__name__} must implement _discover")

    # ------------------------------------------------------------------
    # Lifecycle
    # ------------------------------------------------------------------

    def _open_blocking(self) -> tuple[ScopedDuckDB, dict[str, Dataset], ScopedReadPolicy]:
        datasets = self._discover()
        settings = self._engine_settings(datasets)
        engine = ScopedDuckDB(settings)
        engine.open()
        catalog = {d.key: d for d in datasets}
        policy = ScopedReadPolicy(scope=settings.scope, families=self.families)
        return engine, catalog, policy

    async def connect(self) -> None:
        """Discover the catalog and open the sandboxed engine."""
        if self._engine is not None:
            return
        async with self._lock:
            if self._engine is not None:
                return
            engine, catalog, policy = await asyncio.to_thread(self._open_blocking)
            self._engine, self._datasets, self._policy = engine, catalog, policy

    async def disconnect(self) -> None:
        """Close the engine."""
        async with self._lock:
            if self._engine is not None:
                self._engine.close()
                self._engine = None

    async def refresh(self) -> int:
        """Re-discover the catalog (new files, new snapshots); return its size."""
        await self.disconnect()
        await self.connect()
        return len(self._datasets)

    async def test_connection(self) -> bool:
        """True when the catalog can be discovered and the engine opened."""
        try:
            await self.connect()
            await self._run(lambda cur: cur.execute("SELECT 1").fetchall())
            return True
        except Exception as e:
            logger.warning("[%s.test_connection] failed: %s", type(self).__name__, e)
            return False

    async def _run(self, fn, timeout: float | None = None) -> Any:
        await self.connect()
        assert self._engine is not None
        return await asyncio.to_thread(self._engine.run, fn, timeout or self._default_timeout)

    # ------------------------------------------------------------------
    # Catalog
    # ------------------------------------------------------------------

    def _dataset(self, table: str, schema: str | None = None) -> Dataset:
        key = table.lower() if not schema or schema == "main" else f"{schema}.{table}".lower()
        ds = self._datasets.get(key)
        if ds is None:
            raise ValueError(f"unknown table {table!r}" + (f" in {schema!r}" if schema else ""))
        return ds

    def _lookup(self, name: str) -> Dataset | None:
        """Catalog entry for a referenced (lowercased) name; ``main.x`` is ``x``."""
        ds = self._datasets.get(name)
        if ds is None and name.startswith("main."):
            ds = self._datasets.get(name[len("main."):])
        return ds

    async def _ensure_views_for(self, sql: str) -> None:
        names = referenced_table_names(sql)
        wanted = [ds for ds in (self._lookup(n) for n in names) if ds is not None]
        if wanted:
            assert self._engine is not None
            for ds in wanted:
                await asyncio.to_thread(self._engine.ensure_view, ds)

    async def list_datasets(self) -> list[dict[str, Any]]:
        """Every catalog object with its storage details (format, location, meta)."""
        await self.connect()
        return [
            {
                "name": d.name, "schema": d.schema, "kind": d.kind, "format": d.format,
                "location": d.location, **{k: v for k, v in d.meta.items() if v is not None},
            }
            for d in self._datasets.values()
        ]

    async def list_schemas(self) -> list[str]:
        """Schemas present in the catalog."""
        await self.connect()
        return sorted({d.schema for d in self._datasets.values()})

    async def list_tables(self, schema: str | None = None) -> list[dict[str, str]]:
        """Catalog objects as ``{"name", "schema", "fully_qualified"}``."""
        await self.connect()
        out = []
        for d in sorted(self._datasets.values(), key=lambda d: (d.schema, d.name)):
            if schema and d.schema != schema:
                continue
            fq = quote_ident(d.name) if d.schema == "main" else (
                f"{quote_ident(d.schema)}.{quote_ident(d.name)}"
            )
            out.append({"name": d.name, "schema": d.schema, "fully_qualified": fq})
        return out

    async def describe_table(self, table: str, schema: str | None = None) -> SchemaResponse:
        """Columns (DuckDB-inferred types) and, when cheap, the row count."""
        await self.connect()
        ds = self._dataset(table, schema)
        assert self._engine is not None
        await asyncio.to_thread(self._engine.ensure_view, ds)
        ref = f"{quote_ident(ds.schema)}.{quote_ident(ds.name)}"
        exact = bool(self.config.get("exact_row_counts"))

        def _run(cur):
            cols = cur.execute(
                "SELECT column_name, data_type, is_nullable FROM information_schema.columns "
                "WHERE table_schema = ? AND table_name = ? ORDER BY ordinal_position",
                [ds.schema, ds.name],
            ).fetchall()
            count = None
            if ds.count_is_cheap or exact:
                row = cur.execute(f"SELECT COUNT(*) FROM {ref}").fetchone()
                count = int(row[0]) if row else None
            return cols, count

        cols, count = await self._run(_run)
        if count is None and ds.meta.get("row_count") is not None:
            count = int(ds.meta["row_count"])
        return SchemaResponse(
            name=ds.name,
            database_type=self.database_type,
            columns=[
                ColumnInfo(
                    name=c[0], data_type=normalize_type(c[1] or ""), native_type=c[1] or "",
                    nullable=(c[2] == "YES"),
                )
                for c in cols
            ],
            row_count=count,
            total_size_bytes=ds.meta.get("size_bytes"),
            table_type="TABLE" if ds.source_sql is None else "VIEW",
        )

    async def get_table_stats(self, table: str, schema: str | None = None) -> TableStats:
        """Storage-level stats: location, format, size, partitions, versions."""
        await self.connect()
        ds = self._dataset(table, schema)
        return TableStats(
            name=ds.name,
            row_count=ds.meta.get("row_count"),
            total_size_bytes=ds.meta.get("size_bytes"),
            last_modified=ds.meta.get("modified"),
            extra={"kind": ds.kind, "format": ds.format, "location": ds.location,
                   **{k: v for k, v in ds.meta.items() if k not in ("size_bytes", "modified")}},
        )

    # ------------------------------------------------------------------
    # Query
    # ------------------------------------------------------------------

    def enforce_read_only(self, query: str) -> None:
        """Refuse ``query`` unless it is one in-scope read (raises)."""
        if self._policy is None:
            raise RuntimeError("connect() before running queries")
        try:
            enforce_scoped_read(query, self._policy)
        except ReadOnlyQueryError as e:
            raise _canonical_read_only_error(e) from e

    async def execute_query(self, *args, **kwargs) -> QueryResponse:
        """Legacy alias for :meth:`execute`."""
        return await self.execute(*args, **kwargs)

    async def execute(
        self,
        query: str | dict,
        max_rows: int = 1000,
        timeout_seconds: int | None = None,
        order_by: str | None = None,
        order_dir: str = "asc",
        offset: int = 0,
    ) -> QueryResponse:
        """Run one guarded read; optional grid sort / paging wraps it as a subquery."""
        if not isinstance(query, str):
            raise ValueError(f"{self.database_type} requires a SQL query string")
        await self.connect()
        self.enforce_read_only(query)
        direction = (order_dir or "asc").lower()
        if direction not in ("asc", "desc"):
            raise ValueError(f"unknown sort direction: {order_dir!r} (expected 'asc' or 'desc')")
        await self._ensure_views_for(query)

        run_query = query
        if order_by or offset:
            clauses = ""
            if order_by:
                validate_identifier(order_by, "order_by column")
                clauses += f" ORDER BY {quote_ident(order_by)} {direction.upper()}"
            if max_rows:
                clauses += f" LIMIT {int(max_rows) + 1}"
            if offset:
                clauses += f" OFFSET {int(offset)}"
            run_query = f"SELECT * FROM ({query.rstrip('; ')}){clauses}"

        fetch = int(max_rows) + 1 if max_rows else None

        def _run(cur):
            cur.execute(run_query)
            cols = [d[0] for d in cur.description] if cur.description else []
            rows = cur.fetchmany(fetch) if fetch else cur.fetchall()
            return cols, rows

        start = time.perf_counter()
        cols, rows = await self._run(_run, timeout_seconds)
        elapsed = int((time.perf_counter() - start) * 1000)
        truncated = bool(max_rows) and len(rows) > max_rows
        if truncated:
            rows = rows[:max_rows]
        data = [dict(zip(cols, r)) for r in rows]
        return QueryResponse(
            columns=cols, rows=data, row_count=len(data), execution_time_ms=elapsed,
            database_type=self.database_type, query=query, truncated=truncated,
        )

    async def sample(self, table: str, limit: int = 5) -> QueryResponse:
        """First ``limit`` rows of a catalog object."""
        await self.connect()
        ds = self._dataset(table)
        return await self.execute(
            f"SELECT * FROM {quote_ident(ds.name)} LIMIT {int(limit)}", max_rows=limit,
        )

    async def read_rows(
        self, table: str, limit: int, offset: int = 0,
        order_by: str | None = None, order_dir: str = "asc",
    ) -> QueryResponse:
        """Deterministic offset page of a catalog object (SupportsRowRead)."""
        await self.connect()
        ds = self._dataset(table)
        order = ""
        if order_by:
            validate_identifier(order_by, "order_by column")
            direction = (order_dir or "asc").lower()
            if direction not in ("asc", "desc"):
                raise ValueError(
                    f"unknown sort direction: {order_dir!r} (expected 'asc' or 'desc')"
                )
            order = f" ORDER BY {quote_ident(order_by)} {direction.upper()}"
        return await self.execute(
            f"SELECT * FROM {quote_ident(ds.name)}{order} "
            f"LIMIT {int(limit)} OFFSET {int(offset)}",
            max_rows=limit,
        )

    async def count_rows(self, table: str, schema: str | None = None) -> int:
        """Exact row count of a catalog object (SupportsRowCount)."""
        await self.connect()
        ds = self._dataset(table, schema)
        assert self._engine is not None
        await asyncio.to_thread(self._engine.ensure_view, ds)
        ref = f"{quote_ident(ds.schema)}.{quote_ident(ds.name)}"
        row = await self._run(lambda cur: cur.execute(f"SELECT COUNT(*) FROM {ref}").fetchone())
        return int(row[0]) if row else 0

    async def count_query(self, query: str | dict | list) -> int:
        """Exact row count of a guarded query (SupportsQueryCount)."""
        if not isinstance(query, str):
            raise ValueError(f"{self.database_type} requires a SQL query string")
        await self.connect()
        self.enforce_read_only(query)
        await self._ensure_views_for(query)
        inner = query.rstrip("; \n\t")
        row = await self._run(
            lambda cur: cur.execute(f"SELECT COUNT(*) FROM ({inner}) AS _c").fetchone()
        )
        return int(row[0]) if row else 0

    async def get_version(self) -> str:
        """DuckDB engine version."""
        row = await self._run(lambda cur: cur.execute("SELECT version()").fetchone())
        return f"DuckDB {row[0]}" if row else "DuckDB"

    async def get_database_stats(self) -> DatabaseStats:
        """Catalog size, total bytes where known, and the engine version."""
        await self.connect()
        sizes = [d.meta.get("size_bytes") for d in self._datasets.values()]
        known = [s for s in sizes if isinstance(s, int) and not isinstance(s, bool)]
        return DatabaseStats(
            database_name=self._database_label(),
            database_type=self.database_type,
            version=await self.get_version(),
            table_count=len(self._datasets),
            total_size_bytes=sum(known) if known else None,
            extra={"roots": self._policy.scope.allowed_directories() if self._policy else []},
        )

    def _database_label(self) -> str:
        return str(self.config.get("name") or self.database_type)

    async def introspect_scope(self) -> dict:
        """Connection-wizard taxonomy: one database, its schemas, every object."""
        await self.connect()
        label = self._database_label()
        objects = [
            {"database": label, "schema": d.schema, "name": d.name, "object_type": "table",
             "is_writable_target": False, "is_federation_route": False}
            for d in self._datasets.values()
        ]
        schemas = {d.schema for d in self._datasets.values()}
        return {
            "databases": [{"name": label, "schema_count": len(schemas),
                           "table_count": len(objects)}],
            "objects": objects,
        }

    # ------------------------------------------------------------------
    # Access policy (governed connections)
    # ------------------------------------------------------------------

    def assert_governed_payload(self, payload: Any) -> None:
        """Refuse a governed payload that reads storage around the catalog.

        The access policy is applied to each catalog object's view; a
        file-reading function, a quoted path (``FROM 'x.csv'``) or a glob
        reads the files themselves, so no mask, column denial or row filter
        would apply. Raises :class:`~datalic_db_core.AccessDenied`.
        """
        if not isinstance(payload, str):
            return
        found = direct_storage_reads(payload)
        if found:
            raise AccessDenied(
                f"the query reads storage directly ({', '.join(found)}) instead of "
                f"the listed tables, so the access policy cannot be applied — "
                f"refusing on a governed connection (fail closed). Query the "
                f"listed table names."
            )

    async def execute_scoped(
        self,
        query: str,
        scopes: Mapping[str, str],
        *,
        max_rows: int = 1000,
    ) -> QueryResponse:
        """Run ``query`` with every scoped object read through its scoped SELECT.

        The DuckDB driver's CTE shadowing, after one scoped-family check: a
        direct storage read is refused, since it would bypass the catalog
        views the policy scopes. (``execute`` creates the views the composed
        statement names, qualified ``main.x`` included.)
        """
        if not isinstance(query, str):
            raise ValueError(f"{self.database_type} requires a SQL query string")
        await self.connect()
        try:
            self.assert_governed_payload(query)
        except AccessDenied as e:
            raise ValueError(str(e)) from e
        return await super().execute_scoped(query, scopes, max_rows=max_rows)

    def classify_result_columns(self, columns: list, rows: list):
        """Chart-axis classification: the SQL-family default."""
        return classify_result_columns_sql(columns, rows)

    # ------------------------------------------------------------------
    # BaseSQLColumnStatsMixin plumbing (analyze_column / get_column_stats)
    # ------------------------------------------------------------------

    async def _get_columns(self, table: str, schema: str) -> list[dict[str, str]]:
        """Column list for the mixin; creates the catalog view first."""
        await self.connect()
        ds = self._dataset(table, schema)
        assert self._engine is not None
        await asyncio.to_thread(self._engine.ensure_view, ds)
        return await super()._get_columns(table, schema)

    async def _execute_stats_query(
        self, query: str, params: list | None = None,
    ) -> list[dict[str, Any]]:
        """Run a stats query built by the mixin over catalog views.

        Guarded like user SQL: ``analyze_column`` splices a caller-supplied
        ``where_clause`` into these queries.
        """
        await self.connect()
        self.enforce_read_only(query)
        await self._ensure_views_for(query)

        def _run(cur) -> list[dict[str, Any]]:
            cur.execute(query, params) if params else cur.execute(query)
            cols = [d[0] for d in cur.description] if cur.description else []
            return [dict(zip(cols, r)) for r in cur.fetchall()]

        return await self._run(_run)


__all__ = ["SCOPED_AUTHORING_GUIDANCE", "SCOPED_GOVERNED_DENIED_NAMESPACES", "ScopedFileConnector"]
