"""
Shared response models for all datalic-* database libraries.

Every connector returns data through these models, ensuring a consistent
format regardless of whether the source is PostgreSQL, MongoDB, or Redis.
"""

from __future__ import annotations

from dataclasses import dataclass, field
from typing import Any


@dataclass
class QueryResponse:
    """Universal query result — same format from any database."""

    columns: list[str] = field(default_factory=list)
    rows: list[dict[str, Any]] = field(default_factory=list)
    row_count: int = 0
    execution_time_ms: int = 0
    database_type: str = ""
    query: str | None = None
    query_type: str = "sql"
    truncated: bool = False
    total_row_count: int | None = None
    # Opaque continuation token for cursor-paged stores (a Redis SCAN cursor,
    # a DynamoDB LastEvaluatedKey) whose result isn't offset-addressable. The
    # driver fills it with a dialect-private string; a caller treats it as
    # opaque and echoes it back as ``execute(..., cursor=…)`` to fetch the next
    # page. ``None`` means there is no further page (or the driver pages by
    # ``offset`` instead, in which case ``truncated`` signals more rows).
    next_cursor: str | None = None


#: How a store's query language may use a column beyond returning it (``ColumnInfo.roles``):
#: ``searchable`` — free text is matched against it; ``filterable`` — a query may
#: restrict on its value; ``facetable`` — the store can count records per value of it.
COLUMN_ROLE_SEARCHABLE = "searchable"
COLUMN_ROLE_FILTERABLE = "filterable"
COLUMN_ROLE_FACETABLE = "facetable"
COLUMN_ROLES = (COLUMN_ROLE_SEARCHABLE, COLUMN_ROLE_FILTERABLE, COLUMN_ROLE_FACETABLE)


@dataclass
class ColumnInfo:
    """Universal column/field description."""

    name: str = ""
    data_type: str = "unknown"  # Normalized: string, integer, float, boolean, datetime, json, array, binary, unknown
    native_type: str = ""  # Original: varchar(255), int8, ObjectId, keyword
    nullable: bool = True
    primary_key: bool = False
    foreign_key: str | None = None  # "other_table.column"
    default_value: str | None = None
    description: str | None = None
    sample_values: list[Any] | None = None
    semantic_type: str | None = None  # currency, email, identifier, category, percentage, etc.
    # How the store's query language may use the column beyond returning it,
    # when the store restricts that per column (a search index declares which
    # attributes it matches text against and which it can filter or count on).
    # Tokens: COLUMN_ROLES. None = the store places no such restriction, or it
    # could not be read.
    roles: list[str] | None = None

    @property
    def type(self) -> str:
        """Alias for data_type — backward compat with old Column model."""
        return self.data_type


@dataclass
class SchemaResponse:
    """Universal schema info for a table/collection/index."""

    name: str = ""
    database_type: str = ""
    columns: list[ColumnInfo] = field(default_factory=list)
    row_count: int | None = None
    total_size: str | None = None  # Human-readable: "156 MB"
    total_size_bytes: int | None = None
    index_count: int | None = None
    table_type: str = "TABLE"  # TABLE, VIEW, COLLECTION, INDEX, LABEL


@dataclass
class DatabaseStats:
    """Universal database overview."""

    database_name: str = ""
    database_type: str = ""
    version: str = ""
    total_size: str | None = None  # "2.4 GB"
    total_size_bytes: int | None = None
    table_count: int = 0
    active_connections: int | None = None
    uptime: str | None = None
    extra: dict[str, Any] | None = None  # DB-specific additional info


@dataclass
class TableStats:
    """Universal table/collection statistics."""

    name: str = ""
    row_count: int | None = None
    total_size: str | None = None  # "156 MB"
    total_size_bytes: int | None = None
    index_size: str | None = None
    index_size_bytes: int | None = None
    last_modified: str | None = None  # ISO 8601
    extra: dict[str, Any] | None = None  # DB-specific (dead_tuples for PG, avgObjSize for Mongo)


@dataclass
class IndexInfo:
    """Universal index description."""

    name: str = ""
    table: str = ""
    columns: list[str] = field(default_factory=list)
    index_type: str = "btree"  # btree, hash, gin, gist, fulltext, hashed, 2dsphere, ...
    unique: bool = False
    primary: bool = False
    size: str | None = None  # "12 MB"
    size_bytes: int | None = None
    usage_count: int | None = None  # How many times scanned


# Constraint-kind tokens. Defined once here (the owning library) and imported
# by every consumer — the engine response, the per-DB drivers, and the UI all
# compare against these literals, never a hardcoded string in two places
#. A dialect that has a constraint kind outside this
# set widens this tuple here; it does not invent a token in its own repo.
CONSTRAINT_PRIMARY_KEY = "primary_key"
CONSTRAINT_FOREIGN_KEY = "foreign_key"
CONSTRAINT_UNIQUE = "unique"
CONSTRAINT_CHECK = "check"
CONSTRAINT_KINDS = (
    CONSTRAINT_PRIMARY_KEY,
    CONSTRAINT_FOREIGN_KEY,
    CONSTRAINT_UNIQUE,
    CONSTRAINT_CHECK,
)


@dataclass
class ConstraintInfo:
    """Universal table constraint description.

    Covers the four relational constraint kinds. Only the fields relevant to a
    kind are populated: a foreign key carries ``referenced_table`` /
    ``referenced_columns`` / ``on_update`` / ``on_delete``; a check carries
    ``check_clause``; primary-key and unique carry only ``columns``. ``kind`` is
    one of :data:`CONSTRAINT_KINDS` — the cross-process vocabulary the UI and
    drivers share.
    """

    name: str = ""
    kind: str = CONSTRAINT_PRIMARY_KEY  # one of CONSTRAINT_KINDS
    table: str = ""
    columns: list[str] = field(default_factory=list)
    # Foreign-key only:
    referenced_table: str | None = None
    referenced_columns: list[str] = field(default_factory=list)
    on_update: str | None = None  # NO ACTION / CASCADE / RESTRICT / SET NULL / SET DEFAULT
    on_delete: str | None = None
    # Check only:
    check_clause: str | None = None
    extra: dict[str, Any] | None = None  # dialect-specific (deferrable, validated, …)


# Row-write kind tokens — the cross-process vocabulary for an editable-grid
# edit. Defined once here and imported by the drivers, the engine endpoint, and
# the UI; a dialect never hardcodes the string in two places.
ROW_WRITE_UPDATE = "update"
ROW_WRITE_INSERT = "insert"
ROW_WRITE_DELETE = "delete"
ROW_WRITE_KINDS = (ROW_WRITE_UPDATE, ROW_WRITE_INSERT, ROW_WRITE_DELETE)


@dataclass
class RowEdit:
    """One editable-grid change to a single row.

    ``kind`` is one of :data:`ROW_WRITE_KINDS`. ``pk`` identifies the row for an
    update/delete (column→value of the primary key); ``values`` carries the new
    column values for an update/insert. An update/delete with an empty ``pk`` is
    a programming error the driver must refuse — never run an unfiltered
    UPDATE/DELETE.
    """

    table: str
    kind: str
    schema: str | None = None
    pk: dict[str, Any] = field(default_factory=dict)
    values: dict[str, Any] = field(default_factory=dict)


@dataclass
class RowWritePreview:
    """The statement an editable-grid commit will run, for confirmation.

    ``sql`` is the parameterized statement (placeholders, not interpolated
    values) and ``params`` are the bound values in order — so the UI can show
    exactly what will execute and the same shape runs verbatim on commit. No
    value is ever string-interpolated into ``sql`` (injection-safe).
    """

    sql: str
    params: list[Any] = field(default_factory=list)
    kind: str = ROW_WRITE_UPDATE
    table: str = ""


@dataclass
class ColumnStats:
    """Per-column statistics — cardinality, nulls, distribution, range."""

    distinct_count: int = 0
    null_count: int = 0
    null_percentage: float = 0.0  # 0.0 to 1.0
    total_count: int = 0
    sample_values: list[dict[str, Any]] | None = None  # [{"value": "active", "count": 3600, "pct": 72.0}, ...]
    min_value: Any = None
    max_value: Any = None
    avg_value: float | None = None
    median_value: Any = None
    is_unique: bool = False  # distinct_count == total_count (minus nulls)
    is_categorical: bool = False  # distinct_count <= 50


@dataclass
class ExplainResult:
    """Universal query execution plan."""

    plan_text: str = ""  # Human-readable plan
    plan_json: dict[str, Any] | None = None  # Structured plan (where available)
    estimated_cost: float | None = None
    estimated_rows: int | None = None
    actual_time_ms: float | None = None  # Only if ANALYZE was used
    warnings: list[str] | None = None  # Seq scans, missing indexes, etc.


@dataclass
class SlowQuery:
    """Universal slow query entry."""

    query: str = ""
    avg_time_ms: float = 0
    total_time_ms: float = 0
    calls: int = 0
    rows_examined: int | None = None
    rows_returned: int | None = None
    database: str | None = None
    user: str | None = None


@dataclass
class RunningQuery:
    """Universal active query."""

    pid: str = ""
    query: str = ""
    state: str = "active"  # active, idle, waiting, locked
    duration_ms: float = 0
    user: str | None = None
    database: str | None = None
    wait_event: str | None = None


@dataclass
class LockInfo:
    """Universal database lock entry.

    Describes one lock currently held or awaited, joined to the session that
    owns it where the dialect exposes that link. Only the fields a dialect can
    populate are set; the rest stay ``None``. The dialect SQL that reads the
    lock catalog stays in the driver.
    """

    pid: str = ""  # backend/session id holding or waiting on the lock
    lock_type: str = ""  # relation, transactionid, tuple, advisory, …
    mode: str = ""  # AccessShareLock, RowExclusiveLock, …
    granted: bool = True  # False when the session is blocked waiting on the lock
    relation: str | None = None  # the table/object the lock targets, if any
    database: str | None = None
    query: str | None = None  # the statement the owning session is running
    wait_event: str | None = None
    extra: dict[str, Any] | None = None  # dialect-specific


# Kill-session mode tokens — the cross-process vocabulary for how to stop a
# running session. ``cancel`` aborts the session's current statement but keeps
# the connection alive (Postgres ``pg_cancel_backend``); ``terminate`` kills the
# whole backend/connection (``pg_terminate_backend``). Defined once here and
# imported by the driver, the engine endpoint, and the UI; a dialect
# never hardcodes the string in two places.
KILL_MODE_CANCEL = "cancel"
KILL_MODE_TERMINATE = "terminate"
KILL_MODES = (KILL_MODE_CANCEL, KILL_MODE_TERMINATE)
