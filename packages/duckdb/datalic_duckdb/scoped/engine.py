"""A sandboxed in-memory DuckDB that reads only a connection's roots.

The file / lake connectors (local folders, object storage, Iceberg, Delta,
Google Sheets snapshots) all query through one of these. Opening one:

1. connects an in-memory database (no file on disk, nothing to write to);
2. loads the extensions the connector needs (``httpfs``, ``iceberg``,
   ``delta``, ``excel``, ``azure``) — loading happens *before* the sandbox,
   because a sandboxed DuckDB can no longer read its extension directory;
3. runs the connector's setup statements (``CREATE SECRET`` for storage
   credentials — never logged);
4. registers any fsspec filesystems and loads any in-memory snapshot tables;
5. applies the sandbox and locks it:

   * ``enable_external_access = false`` + ``allowed_directories`` = the
     connection's roots (native filesystems: local, S3, Azure), or, when an
     fsspec filesystem serves the store (GCS), every native filesystem is
     disabled with ``disabled_filesystems`` instead;
   * ``autoinstall_known_extensions`` / ``autoload_known_extensions`` off,
     ``python_enable_replacements`` off (a query cannot reach Python
     variables by name);
   * ``lock_configuration = true`` — nothing above can be changed later,
     even by a statement the read guard missed.

Catalog views are created on demand (first reference) so connecting to a
bucket with thousands of files does not open every one of them.
"""

from __future__ import annotations

import logging
import threading
from collections.abc import Callable
from dataclasses import dataclass, field
from typing import Any

import duckdb

from datalic_duckdb.scoped.path_scope import PathScope

logger = logging.getLogger(__name__)

#: DuckDB's native filesystems. In fsspec mode every one of these is disabled.
NATIVE_FILESYSTEMS: tuple[str, ...] = (
    "LocalFileSystem",
    "HTTPFileSystem",
    "S3FileSystem",
    "HuggingFaceFileSystem",
    "AzureBlobStorageFileSystem",
    "AzureDfsStorageFileSystem",
)


@dataclass
class Dataset:
    """One queryable object in a scoped connection's catalog.

    ``source_sql`` is the DuckDB table expression the catalog view selects
    from (``read_parquet('s3://b/p/x.parquet')``, ``iceberg_scan('...')``)
    or, for snapshot tables, ``None`` (the table already exists).
    """

    name: str
    source_sql: str | None
    kind: str  # file | partitioned | iceberg | delta | sheet
    format: str
    location: str
    schema: str = "main"
    count_is_cheap: bool = False
    meta: dict[str, Any] = field(default_factory=dict)

    @property
    def key(self) -> str:
        """Catalog lookup key: bare name in ``main``, ``schema.name`` elsewhere."""
        return self.name.lower() if self.schema == "main" else f"{self.schema}.{self.name}".lower()


@dataclass
class EngineSettings:
    """Everything a :class:`ScopedDuckDB` needs to open."""

    scope: PathScope
    extensions: tuple[str, ...] = ()
    setup_sql: tuple[str, ...] = ()
    fsspec_filesystems: tuple[Any, ...] = ()
    snapshot_tables: dict[tuple[str, str], Any] = field(default_factory=dict)
    memory_limit: str | None = None
    threads: int | None = None
    extension_directory: str | None = None
    allow_extension_install: bool = True


def quote_ident(name: str) -> str:
    """DuckDB identifier quoting (ANSI double quotes, embedded quotes doubled)."""
    return '"' + str(name).replace('"', '""') + '"'


def quote_literal(value: str) -> str:
    """DuckDB string literal quoting (single quotes, embedded quotes doubled)."""
    return "'" + str(value).replace("'", "''") + "'"


class ScopedDuckDB:
    """In-memory DuckDB with a locked file sandbox; see the module docstring."""

    def __init__(self, settings: EngineSettings) -> None:
        self.settings = settings
        self._conn: duckdb.DuckDBPyConnection | None = None
        self._view_lock = threading.Lock()
        self._views: set[str] = set()

    @property
    def connection(self) -> duckdb.DuckDBPyConnection:
        """The master connection (open)."""
        if self._conn is None:
            raise RuntimeError("scoped DuckDB engine is not open")
        return self._conn

    def open(self) -> None:
        """Open, load, set up and sandbox the database (blocking)."""
        if self._conn is not None:
            return
        s = self.settings
        conn = duckdb.connect(":memory:")
        try:
            if s.extension_directory:
                conn.execute(f"SET extension_directory = {quote_literal(s.extension_directory)}")
            if s.memory_limit:
                conn.execute(f"SET memory_limit = {quote_literal(s.memory_limit)}")
            if s.threads:
                conn.execute(f"SET threads = {int(s.threads)}")
            for ext in s.extensions:
                self._load_extension(conn, ext)
            for stmt in s.setup_sql:
                conn.execute(stmt)
            for fs in s.fsspec_filesystems:
                conn.register_filesystem(fs)
            for (schema, name), table in s.snapshot_tables.items():
                if schema != "main":
                    conn.execute(f"CREATE SCHEMA IF NOT EXISTS {quote_ident(schema)}")
                conn.register("__datalic_snapshot", table)
                conn.execute(
                    f"CREATE TABLE {quote_ident(schema)}.{quote_ident(name)} AS "
                    f"SELECT * FROM __datalic_snapshot"
                )
                conn.unregister("__datalic_snapshot")
            self._apply_sandbox(conn)
        except Exception:
            conn.close()
            raise
        self._conn = conn

    def close(self) -> None:
        """Close the master connection (idempotent)."""
        if self._conn is not None:
            self._conn.close()
            self._conn = None
            self._views.clear()

    def _load_extension(self, conn: duckdb.DuckDBPyConnection, ext: str) -> None:
        try:
            conn.execute(f"LOAD {ext}")
            return
        except duckdb.Error as first:
            if not self.settings.allow_extension_install:
                raise RuntimeError(
                    f"DuckDB extension {ext!r} is not installed and installing is "
                    f"disabled for this connection: {first}"
                ) from first
            logger.info("[ScopedDuckDB] installing DuckDB extension %s", ext)
        conn.execute(f"INSTALL {ext}")
        conn.execute(f"LOAD {ext}")

    def _apply_sandbox(self, conn: duckdb.DuckDBPyConnection) -> None:
        s = self.settings
        conn.execute("SET autoinstall_known_extensions = false")
        conn.execute("SET autoload_known_extensions = false")
        try:
            conn.execute("SET python_enable_replacements = false")
        except duckdb.Error as e:
            logger.warning("[ScopedDuckDB] could not disable Python replacement scans: %s", e)
        if s.fsspec_filesystems:
            registered = set(conn.list_filesystems())
            native = [fs for fs in NATIVE_FILESYSTEMS if fs in registered]
            conn.execute(f"SET disabled_filesystems = {quote_literal(','.join(native))}")
        else:
            dirs = ", ".join(quote_literal(d) for d in s.scope.allowed_directories())
            conn.execute(f"SET allowed_directories = [{dirs}]")
            conn.execute("SET enable_external_access = false")
        conn.execute("SET lock_configuration = true")

    def ensure_view(self, dataset: Dataset) -> None:
        """Create the catalog view for ``dataset`` on first use (thread-safe)."""
        if dataset.source_sql is None or dataset.key in self._views:
            return
        with self._view_lock:
            if dataset.key in self._views:
                return
            conn = self.connection
            if dataset.schema != "main":
                conn.execute(f"CREATE SCHEMA IF NOT EXISTS {quote_ident(dataset.schema)}")
            conn.execute(
                f"CREATE OR REPLACE VIEW {quote_ident(dataset.schema)}."
                f"{quote_ident(dataset.name)} AS SELECT * FROM {dataset.source_sql}"
            )
            self._views.add(dataset.key)

    def run(self, fn: Callable[[duckdb.DuckDBPyConnection], Any], timeout: float | None = None) -> Any:
        """Run ``fn(cursor)`` on a fresh cursor (blocking); interrupt after ``timeout`` s.

        DuckDB's master connection is not safe for concurrent use; a cursor
        is an isolated connection to the same in-memory database.
        """
        cur = self.connection.cursor()
        timer: threading.Timer | None = None
        if timeout:
            timer = threading.Timer(float(timeout), cur.interrupt)
            timer.daemon = True
            timer.start()
        try:
            return fn(cur)
        finally:
            if timer is not None:
                timer.cancel()
            try:
                cur.close()
            except duckdb.Error as e:
                logger.warning("[ScopedDuckDB.run] closing cursor failed: %s", e)


__all__ = [
    "NATIVE_FILESYSTEMS",
    "Dataset",
    "EngineSettings",
    "ScopedDuckDB",
    "quote_ident",
    "quote_literal",
]
