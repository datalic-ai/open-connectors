"""
Connector protocol interfaces.

Every datalic-* database library implements DatabaseConnector (required)
and optionally implements SupportsExplain, SupportsIndexes, etc.

Uses Python Protocol classes for structural subtyping — no inheritance required.
A connector "implements" an interface simply by having the right methods.
"""

from __future__ import annotations

from collections.abc import Mapping
from typing import Any, Protocol, runtime_checkable

from datalic_db_core.models import (
    ColumnStats,
    ConstraintInfo,
    DatabaseStats,
    ExplainResult,
    IndexInfo,
    KILL_MODE_TERMINATE,
    LockInfo,
    RowEdit,
    RowWritePreview,
    QueryResponse,
    RunningQuery,
    SchemaResponse,
    SlowQuery,
    TableStats,
)

# An item returned by ``DatabaseConnector.list_tables``. Either a bare table
# name, or a mapping carrying at least a ``"name"`` key plus dialect extras
# (``"schema"``, ``"fully_qualified"``). SQL drivers return the mapping form so
# callers that need the schema-qualified identifier don't have to re-derive it;
# callers that only want the bare name pass each item through ``table_ref_name``.
TableRef = str | Mapping[str, Any]


def table_ref_name(item: TableRef) -> str:
    """Extract the bare table name from a ``list_tables`` item.

    Accepts both contract forms: a bare ``str`` is returned unchanged; a
    mapping's ``"name"`` value is returned. This is the single place the
    ``"name"`` key is read, so a future shape change is one edit rather than a
    grep across every consumer. Anything unexpected stringifies defensively
    rather than letting a mapping leak into a query string or a UI render path.
    """
    if isinstance(item, str):
        return item
    if isinstance(item, Mapping):
        name = item.get("name")
        return name if isinstance(name, str) else str(name)
    return str(item)


@runtime_checkable
class DatabaseConnector(Protocol):
    """
    Required interface for all datalic-* database connectors.

    Every connector MUST implement these methods.
    """

    database_type: str

    # --- Connection (required) ---

    async def connect(self) -> None:
        """Establish database connection."""
        ...

    async def disconnect(self) -> None:
        """Close database connection."""
        ...

    async def test_connection(self) -> bool:
        """Test if connection is alive. Returns True if healthy."""
        ...

    # --- Schema (required) ---

    async def list_tables(self, schema: str | None = None) -> list[TableRef]:
        """List all tables/collections/indices.

        Each item is either a bare name (``str``) or a mapping with a ``"name"``
        key and optional dialect extras (``"schema"``, ``"fully_qualified"``) —
        see :data:`TableRef`. Callers that need only the bare name use
        :func:`table_ref_name`; do not assume the item is a string.
        """
        ...

    async def describe_table(self, table: str, schema: str | None = None) -> SchemaResponse:
        """Get schema info for a table/collection/index."""
        ...

    # --- Query (required) ---

    async def execute(
        self,
        query: str | dict | list,
        max_rows: int = 1000,
        timeout_seconds: int | None = None,
        order_by: str | None = None,
        order_dir: str = "asc",
        offset: int = 0,
        cursor: str | None = None,
    ) -> QueryResponse:
        """Execute a query in the native language and return normalized results.

        ``order_by`` / ``order_dir`` / ``offset`` let a caller page and sort a
        result server-side (a grid sorting by a column, or fetching the next
        page) without rewriting the query text. They are optional and default
        to the unsorted, first-page behavior, so existing callers are
        unaffected. A driver applies them in its own dialect — identifier
        quoting and the ``LIMIT/OFFSET`` vs ``OFFSET/FETCH`` spelling differ
        per database, and that composition stays in the driver, never in a
        cross-dialect caller. ``order_dir`` is
        ``"asc"`` or ``"desc"``.

        ``cursor`` is the alternative paging mode for stores that aren't
        offset-addressable — a Redis ``SCAN`` cursor, a DynamoDB
        ``LastEvaluatedKey``. A driver that pages this way ignores ``offset``
        and instead resumes from the opaque token returned as
        :attr:`QueryResponse.next_cursor` on the prior page. The token's
        contents are dialect-private; the caller only echoes it back. A driver
        that pages by ``offset`` ignores ``cursor`` entirely. Both default to
        the first page, so existing callers are unaffected.
        """
        ...

    # --- Metadata (required) ---

    async def get_version(self) -> str:
        """Get database version string."""
        ...

    async def get_database_stats(self) -> DatabaseStats:
        """Get database-level statistics (size, table count, connections)."""
        ...


# ---------------------------------------------------------------------------
# Optional capability interfaces
# ---------------------------------------------------------------------------

@runtime_checkable
class SupportsExplain(Protocol):
    """Connector supports EXPLAIN query plans."""

    async def explain(
        self,
        query: str | dict | list,
        analyze: bool = False,
    ) -> ExplainResult:
        """Get query execution plan. If analyze=True, actually runs the query."""
        ...


@runtime_checkable
class SupportsIndexes(Protocol):
    """Connector supports index inspection."""

    async def get_indexes(self, table: str, schema: str | None = None) -> list[IndexInfo]:
        """List all indexes on a table with columns, type, size, usage."""
        ...


@runtime_checkable
class SupportsConstraints(Protocol):
    """Connector supports table constraint inspection.

    Returns the primary-key / foreign-key / unique / check constraints on a
    table. Kept separate from :class:`SupportsIndexes` because a unique index
    and a unique *constraint* are not the same object in every dialect, and a
    driver may know one without the other. A connector that can't enumerate
    constraints simply doesn't implement this, and the UI hides the affordance
    via the ``isinstance`` gate.
    """

    async def get_constraints(
        self, table: str, schema: str | None = None
    ) -> list[ConstraintInfo]:
        """List PK/FK/unique/check constraints on a table.

        Each :class:`ConstraintInfo.kind` is one of
        :data:`datalic_db_core.models.CONSTRAINT_KINDS`. The dialect SQL that
        reads the catalog stays in the driver.
        """
        ...


@runtime_checkable
class SupportsTableStats(Protocol):
    """Connector supports per-table statistics."""

    async def get_table_stats(self, table: str, schema: str | None = None) -> TableStats:
        """Get row count, size, index size, last modified for a table."""
        ...


@runtime_checkable
class SupportsColumnStats(Protocol):
    """Connector supports per-column statistics (cardinality, nulls, distribution)."""

    async def get_column_stats(
        self, table: str, schema: str | None = None
    ) -> dict[str, ColumnStats]:
        """
        Get statistics for all columns in a table.

        Returns dict mapping column_name → ColumnStats.
        Includes: distinct_count, null_percentage, sample_values (top N for
        low-cardinality columns), min/max for numeric/date, avg/median.
        """
        ...


@runtime_checkable
class SupportsDDL(Protocol):
    """Connector supports schema DDL retrieval."""

    async def get_ddl(self, table: str, schema: str | None = None) -> str:
        """Get CREATE TABLE statement or equivalent schema definition."""
        ...


@runtime_checkable
class SupportsSlowQueries(Protocol):
    """Connector supports slow query log access."""

    async def get_slow_queries(self, limit: int = 10) -> list[SlowQuery]:
        """Get slowest queries from database query log."""
        ...


@runtime_checkable
class SupportsRunningQueries(Protocol):
    """Connector supports listing active queries."""

    async def get_running_queries(self) -> list[RunningQuery]:
        """Get currently executing queries with duration and state."""
        ...


@runtime_checkable
class SupportsLocks(Protocol):
    """Connector can enumerate current database locks.

    Powers the Monitor "Locks" panel. Returns the locks currently held or
    awaited, joined to the owning session where the dialect exposes that link
    (so a blocked session is visible). Kept separate from
    :class:`SupportsRunningQueries` because a driver may surface active queries
    without a lock catalog. The dialect SQL that reads the lock catalog stays in
    the driver; a connector that can't enumerate locks simply
    doesn't implement this and the UI hides the panel via the ``isinstance``
    gate.
    """

    async def get_locks(self) -> list[LockInfo]:
        """List locks currently held or awaited, with the owning session where known."""
        ...


@runtime_checkable
class SupportsKillQuery(Protocol):
    """Connector can stop a running session by its backend/session id.

    Powers the Monitor "Kill" action. Two modes (:data:`KILL_MODES`):
    ``cancel`` aborts the session's current statement but keeps the connection
    open; ``terminate`` kills the whole backend. A driver maps these to its
    dialect (Postgres ``pg_cancel_backend`` / ``pg_terminate_backend``). This is
    destructive — the engine endpoint gates it on the connection's access mode,
    and a read-only connection refuses it.
    """

    async def kill_query(self, pid: str, mode: str = KILL_MODE_TERMINATE) -> bool:
        """Stop the session identified by ``pid``; return ``True`` on success.

        ``mode`` is one of :data:`KILL_MODES`. An unknown mode is a programming
        error the driver rejects (``ValueError``) rather than silently
        defaulting.
        """
        ...


@runtime_checkable
class SupportsSample(Protocol):
    """Connector supports random data sampling."""

    async def sample(self, table: str, limit: int = 5) -> QueryResponse:
        """Get random sample rows from a table."""
        ...


#: Keyword parameters every ``analyze_column`` implementation accepts. The
#: SDK executor and the agent call it with all of them by name (``schema=``
#: included), so a driver missing one fails every column profile with a
#: ``TypeError``. Pinned by ``tests/test_analyze_column_protocol.py``.
ANALYZE_COLUMN_PARAMS: tuple[str, ...] = (
    "table", "column", "where_clause", "top_n", "schema",
)


@runtime_checkable
class SupportsAnalyzeColumn(Protocol):
    """Connector supports a rich single-column profile for the agent.

    A dialect with no schema level (document stores, search indices) still
    accepts ``schema`` and ignores it, so one call shape serves every driver.
    """

    async def analyze_column(
        self,
        table: str,
        column: str,
        where_clause: str | None = None,
        top_n: int = 10,
        schema: str | None = None,
    ) -> dict[str, Any]:
        """Return the column envelope (row/null/distinct counts, top values, stats)."""
        ...


@runtime_checkable
class SupportsRowRead(Protocol):
    """Connector supports a deterministic, faithful read of table rows.

    Distinct from :class:`SupportsSample`. ``sample`` is for "show me a few
    example rows" and a driver may implement it as a statistical sample
    (Trino ``TABLESAMPLE``), a time window (InfluxDB), or a capped page
    (Elasticsearch's result window) — none of which faithfully read the
    whole table. ``read_rows`` is the contract a consumer relies on when it
    needs the ACTUAL rows: it returns the first ``limit`` rows starting at
    ``offset`` in a stable order, and when ``limit`` >= the row count it
    returns *every* row. This is what data-diff / export need; a driver that
    can't honor it (e.g. a key-value store) simply doesn't implement it, and
    the consumer degrades or refuses rather than silently mis-reading.
    """

    async def read_rows(
        self,
        table: str,
        limit: int,
        offset: int = 0,
        order_by: str | None = None,
        order_dir: str = "asc",
    ) -> QueryResponse:
        """Read ``limit`` rows from ``table`` starting at ``offset``.

        ``order_by`` / ``order_dir`` let a table-browse grid sort by a column;
        when omitted the driver's own stable order is used. The column quoting
        and the sort clause are dialect-specific, so the driver composes them —
        not a cross-dialect caller. ``order_dir`` is
        ``"asc"`` or ``"desc"``.
        """
        ...


@runtime_checkable
class SupportsRowWrite(Protocol):
    """Connector can apply a single-row edit (update / insert / delete) by PK.

    Powers the editable grid. Two phases keep the user in control: ``preview``
    returns the exact parameterized statement (and bound params) that *would*
    run, for a confirm step; ``apply`` runs it inside a transaction and returns
    the affected-row count. The driver composes the dialect SQL and quoting and must refuse an update/delete whose :attr:`RowEdit.pk` is
    empty (never an unfiltered write). Access-mode/scoping is enforced by the
    caller (the engine endpoint gates on the connection's access_mode); a
    driver that can't write simply doesn't implement this protocol.
    """

    async def preview_row_edit(self, edit: RowEdit) -> RowWritePreview:
        """Return the parameterized statement the edit would run (no execution)."""
        ...

    async def apply_row_edit(self, edit: RowEdit) -> int:
        """Apply the edit in a transaction; return the number of rows affected."""
        ...


@runtime_checkable
class SupportsRowCount(Protocol):
    """Connector can report an exact row count for a table.

    Kept separate from :class:`SupportsRowRead` so adding it doesn't tighten
    that protocol's ``isinstance`` gate — data-diff / export only need
    ``read_rows`` and must keep matching ``SupportsRowRead`` even on a driver
    that has no cheap exact count. A table-browse grid uses this to show the
    full row total alongside the current page; a driver that can't count
    cheaply (or at all) simply doesn't implement it and the total is omitted.
    """

    async def count_rows(self, table: str, schema: str | None = None) -> int:
        """Return the exact number of rows in ``table``."""
        ...


@runtime_checkable
class SupportsQueryCount(Protocol):
    """Connector can report the exact row count of an arbitrary query result.

    Distinct from :class:`SupportsRowCount`, which counts a named *table*. This
    counts the result set of a free-form query the user ran — what a SQL console
    needs to turn a paged "50+ rows" footer into an exact total. Implemented by
    running a count over the same query (e.g. ``SELECT count(*) FROM (<q>) _c``
    for SQL, ``$count`` / ``count_documents`` for MongoDB) — the dialect-specific
    composition lives in the connector, never in the
    cross-dialect caller.

    Kept as its own protocol so a driver that can't cheaply count a query result
    simply doesn't implement it and the caller falls back to the paged estimate.
    An explicit ``LIMIT`` in the query is respected — the count reflects the
    rows the query would actually return.
    """

    async def count_query(self, query: str | dict | list) -> int:
        """Return the exact number of rows the given query would return."""
        ...


@runtime_checkable
class SupportsVectorSearch(Protocol):
    """Connector supports similarity search over embedding vectors.

    Implemented by vector stores (and vector-capable relational drivers such
    as Postgres with the pgvector extension). This is the typed convenience
    path next to free-form ``execute()``; consumers gate on ``isinstance``
    and the ``vector_search`` capability flag.

    The caller supplies a ready query vector — a driver never calls an
    embedding model, and the text→vector resolution happens above the driver
    (the agent tool layer / SDK). A query that reaches the driver with an
    unresolved ``embed_text`` is a harness bug the driver rejects with
    ``ValueError``.

    Result rows carry ``id``, ``score``, and flattened payload/metadata
    fields; raw embedding arrays are excluded unless explicitly requested.
    ``score`` semantics are dialect-native — the driver states which kind it
    returns via a ``score_kind`` entry (``"distance"``, ``"similarity"`` or
    ``"hybrid"``) in the result's native metadata, and consumers must not
    compare scores across connections or metrics.
    """

    async def vector_search(
        self,
        collection: str,
        vector: list[float],
        top_k: int = 10,
        filter: dict | None = None,
    ) -> QueryResponse:
        """Return the ``top_k`` nearest rows to ``vector`` in ``collection``.

        ``filter`` is the structured metadata-filter dict from the shared
        contract; the driver compiles it to its native filter form (all
        dialect composition stays in the driver). A filter shape
        the dialect cannot express raises rather than running unfiltered.
        """
        ...
