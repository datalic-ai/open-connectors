"""
Amazon Athena connector — speaks the native AWS Athena HTTPS API via aioboto3.

Athena has no wire protocol a SQL driver can dial into: a query is submitted
with ``StartQueryExecution``, its state is polled with ``GetQueryExecution``,
and the result set (staged to S3 by Athena) is read back with
``GetQueryResults``. Schema metadata comes from the AWS Glue Data Catalog.
The SQL dialect itself is Presto/Trino (Athena engine v3 is Trino-based).
"""

from __future__ import annotations

import json
import logging
import time
from datetime import date as _date, datetime as _datetime
from decimal import Decimal, InvalidOperation
from typing import Any

from datalic_db_core import (
    ColumnInfo,
    DatabaseStats,
    ExplainResult,
    KILL_MODES,
    KILL_MODE_TERMINATE,
    QueryResponse,
    RunningQuery,
    SchemaResponse,
    classify_result_columns_sql,
    normalize_type,
)
from datalic_db_core.security import quote_identifier, validate_identifier
from datalic_athena.read_guard import raise_if_not_read_only

from datalic_db_core.read_only import (
    READ_ONLY_ERROR_MSG,
    ReadOnlyViolationError,
    is_destructive_sql,
)

from datalic_athena.access_policy import AthenaAccessPolicyMixin
from datalic_athena.objects import (
    AthenaObjectDDLMixin,
    AthenaObjectListMixin,
    AthenaObjectSearchMixin,
)

logger = logging.getLogger(__name__)


# Query-execution states (GetQueryExecution → Status.State). The poll loop
# dispatches exhaustively over these; an unrecognized state raises rather
# than spinning forever.
_STATES_PENDING = frozenset({"QUEUED", "RUNNING"})
_STATE_SUCCEEDED = "SUCCEEDED"
_STATES_FAILED = frozenset({"FAILED", "CANCELLED"})

# GetQueryResults returns at most 1000 rows per API page.
_RESULTS_PAGE_SIZE = 1000

# Athena-specific write/DDL surfaces the shared SQL-family keyword guard
# does not spell out. CREATE TABLE ... AS (CTAS) and plain CREATE are
# already caught by ``is_destructive_sql`` (CREATE is in the shared keyword
# set), but they are repeated here as a second wall so a future loosening
# of the shared set can never silently re-open them. UNLOAD writes query
# results to S3 and MSCK REPAIR / VACUUM / OPTIMIZE mutate table metadata
# or data files — none of those are in the shared ANSI keyword set.
import re as _re  # noqa: E402

_ATHENA_DESTRUCTIVE_REGEX = _re.compile(
    r"(?:^|;)\s*(?:"
    r"UNLOAD\s*\(|UNLOAD\s+|"
    r"CREATE\s+TABLE\b|"
    r"INSERT\s+INTO|MERGE\s+|"
    r"MSCK\s+REPAIR|VACUUM\s+|OPTIMIZE\s+"
    r")",
    _re.IGNORECASE | _re.MULTILINE,
)


class AthenaConnector(
    AthenaObjectListMixin,
    AthenaObjectDDLMixin,
    AthenaObjectSearchMixin,
    AthenaAccessPolicyMixin,
):
    """Amazon Athena connector on the native start/poll/fetch API."""

    database_type = "athena"

    def __init__(self, config: dict[str, Any]) -> None:
        self.config = config
        self._session = None
        self._athena: Any | None = None
        self._glue: Any | None = None
        self._region = config.get("region", "us-east-1")
        self._workgroup = config.get("workgroup", "primary")
        # S3 staging URI for query results. Optional here because a
        # workgroup can enforce its own; StartQueryExecution fails with a
        # clear AWS error when neither side provides one.
        self._output_location = config.get("output_location")
        self._database = config.get("database", "default")
        self._catalog = config.get("catalog", "AwsDataCatalog")
        # Schema alias used by the SQL-family helpers; Athena's "schema"
        # is the Glue database.
        self._schema = self._database
        self._poll_interval = float(config.get("poll_interval_seconds", 0.5))

    # --- Connection ---

    async def connect(self) -> None:
        if self._athena is not None:
            return
        import aioboto3

        self._session = aioboto3.Session(
            region_name=self._region,
            aws_access_key_id=self.config.get("access_key")
            or self.config.get("aws_access_key_id"),
            aws_secret_access_key=self.config.get("secret_key")
            or self.config.get("aws_secret_access_key"),
            aws_session_token=self.config.get("session_token")
            or self.config.get("aws_session_token"),
        )
        endpoint = self.config.get("endpoint_url")
        kwargs = {"endpoint_url": endpoint} if endpoint else {}
        self._athena = await self._session.client("athena", **kwargs).__aenter__()
        self._glue = await self._session.client("glue", **kwargs).__aenter__()

    async def disconnect(self) -> None:
        if self._athena:
            await self._athena.__aexit__(None, None, None)
            self._athena = None
        if self._glue:
            await self._glue.__aexit__(None, None, None)
            self._glue = None

    async def test_connection(self) -> bool:
        try:
            if not self._athena:
                await self.connect()
            await self._athena.get_work_group(WorkGroup=self._workgroup)
            return True
        except Exception:
            return False

    # --- Schema ---

    async def list_tables(self, schema: str | None = None) -> list[dict[str, Any]]:
        """Return tables with the contract ``{name, schema, fully_qualified}``.

        Reads the Glue Data Catalog (``GetTables``) — one metadata API call
        instead of a paid Athena query execution. ``fully_qualified`` is the
        ANSI double-quoted two-part ``"database"."table"`` form, ready to
        drop into ``exec_athena`` SQL verbatim (the connection pins the
        catalog, so the two-part form resolves).

        Falls back to an ``information_schema`` query (a real Athena query
        execution, slower and billed) when Glue is not reachable — e.g. the
        connection's credentials lack ``glue:GetTables``.
        """
        db = schema or self._database
        await self.connect()
        try:
            names = [t["Name"] for t in await self._glue_tables(db)]
        except Exception as e:
            logger.warning(
                "[athena] Glue GetTables failed for database %s; falling back "
                "to information_schema query: %s",
                db, e, exc_info=True,
            )
            resp = await self.execute(
                "SELECT table_name FROM information_schema.tables "
                f"WHERE table_schema = '{_sql_literal(db)}'",
                max_rows=10_000,
            )
            names = [r["table_name"] for r in resp.rows]
        return [
            {
                "name": n,
                "schema": db,
                "fully_qualified": f'"{db}"."{n}"',
            }
            for n in sorted(names)
        ]

    async def list_schemas(self) -> list[str]:
        """Glue databases in the pinned catalog (Athena's schemas)."""
        await self.connect()
        names: list[str] = []
        kwargs: dict[str, Any] = {}
        while True:
            resp = await self._glue.get_databases(**kwargs)
            names.extend(d["Name"] for d in resp.get("DatabaseList", []))
            token = resp.get("NextToken")
            if not token:
                break
            kwargs["NextToken"] = token
        return sorted(names)

    async def describe_table(self, table: str, schema: str | None = None) -> SchemaResponse:
        """Columns from Glue ``GetTable`` (storage columns + partition keys).

        Partition keys are real, filterable columns in Athena SQL; they are
        appended after the data columns and marked in ``native_type``. Row
        count is not returned — counting would scan the table's S3 data and
        bill for it.

        Falls back to an ``information_schema.columns`` query when Glue is
        not reachable (logged, same rationale as :meth:`list_tables`).
        """
        validate_identifier(table, "table name")
        db = schema or self._database
        await self.connect()

        columns: list[ColumnInfo] = []
        table_type = "TABLE"
        try:
            resp = await self._glue.get_table(DatabaseName=db, Name=table)
            info = resp["Table"]
            if info.get("TableType") == "VIRTUAL_VIEW":
                table_type = "VIEW"
            for col in info.get("StorageDescriptor", {}).get("Columns", []):
                columns.append(ColumnInfo(
                    name=col["Name"],
                    data_type=normalize_type(col.get("Type", "")),
                    native_type=col.get("Type", ""),
                ))
            for col in info.get("PartitionKeys", []):
                columns.append(ColumnInfo(
                    name=col["Name"],
                    data_type=normalize_type(col.get("Type", "")),
                    native_type=f"{col.get('Type', '')} (partition key)",
                ))
        except Exception as e:
            logger.warning(
                "[athena] Glue GetTable failed for %s.%s; falling back to "
                "information_schema query: %s",
                db, table, e, exc_info=True,
            )
            resp = await self.execute(
                "SELECT column_name, data_type FROM information_schema.columns "
                f"WHERE table_schema = '{_sql_literal(db)}' "
                f"AND table_name = '{_sql_literal(table)}'",
                max_rows=10_000,
            )
            for r in resp.rows:
                columns.append(ColumnInfo(
                    name=r["column_name"],
                    data_type=normalize_type(r["data_type"]),
                    native_type=r["data_type"],
                ))

        return SchemaResponse(
            name=table, database_type="athena", columns=columns,
            row_count=None, table_type=table_type,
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
        """Run SQL through the native Athena flow: start → poll → fetch.

        ``StartQueryExecution`` submits the statement; ``GetQueryExecution``
        is polled until a terminal state; ``GetQueryResults`` pages the
        staged result (1000-row API pages) until ``max_rows`` is satisfied.
        ``timeout_seconds`` is honored by issuing ``StopQueryExecution`` and
        raising ``TimeoutError`` — the query stops billing instead of
        running on server-side. A FAILED query surfaces Athena's
        ``StateChangeReason`` as the error message.
        """
        if not isinstance(query, str):
            raise ValueError("Athena requires SQL query strings")

        self.enforce_read_only(query)

        direction = (order_dir or "asc").lower()
        if direction not in ("asc", "desc"):
            raise ValueError(
                f"unknown sort direction: {order_dir!r} (expected 'asc' or 'desc')"
            )

        run_query = query
        # Grid-driven sort/paging: subquery-wrap so a trailing ORDER BY /
        # OFFSET / LIMIT attaches cleanly. Athena engine v3 is Trino-based
        # and spells the tail `ORDER BY ... OFFSET m LIMIT n` with ANSI
        # double-quote column quoting. That dialect detail stays here, not
        # in the cross-dialect query router.
        # When no sort/offset is requested the original query passes
        # through byte-for-byte unchanged.
        if order_by or offset:
            clauses = ""
            if order_by:
                validate_identifier(order_by, "order_by column")
                clauses += f" ORDER BY {quote_identifier(order_by)} {direction.upper()}"
            if offset:
                clauses += f" OFFSET {int(offset)}"
            if max_rows:
                clauses += f" LIMIT {int(max_rows) + 1}"
            run_query = f"SELECT * FROM ({query.rstrip('; ')}){clauses}"

        await self.connect()
        start = time.perf_counter()
        query_id = await self._start_query(run_query)
        await self._wait_for_query(query_id, timeout_seconds)
        columns, raw_rows, truncated = await self._fetch_results(query_id, max_rows)
        elapsed = int((time.perf_counter() - start) * 1000)

        return QueryResponse(
            columns=columns, rows=raw_rows, row_count=len(raw_rows),
            execution_time_ms=elapsed, database_type="athena",
            query=query, truncated=truncated,
        )

    async def _start_query(self, sql: str) -> str:
        """Submit ``sql`` via StartQueryExecution; return the execution id."""
        kwargs: dict[str, Any] = {
            "QueryString": sql,
            "WorkGroup": self._workgroup,
            "QueryExecutionContext": {
                "Database": self._database,
                "Catalog": self._catalog,
            },
        }
        if self._output_location:
            kwargs["ResultConfiguration"] = {"OutputLocation": self._output_location}
        resp = await self._athena.start_query_execution(**kwargs)
        return resp["QueryExecutionId"]

    async def _wait_for_query(self, query_id: str, timeout_seconds: int | None) -> None:
        """Poll GetQueryExecution until SUCCEEDED; raise on FAILED/CANCELLED.

        ``timeout_seconds`` is wall-clock from the first poll; on expiry the
        query is stopped server-side (``StopQueryExecution``) before
        ``TimeoutError`` is raised, so an abandoned query never keeps
        scanning (and billing) in the background.
        """
        import asyncio

        deadline = (
            time.monotonic() + timeout_seconds if timeout_seconds else None
        )
        interval = self._poll_interval
        while True:
            resp = await self._athena.get_query_execution(QueryExecutionId=query_id)
            status = resp["QueryExecution"]["Status"]
            state = status["State"]
            if state == _STATE_SUCCEEDED:
                return
            if state in _STATES_FAILED:
                reason = status.get("StateChangeReason") or f"query {state}"
                raise RuntimeError(f"Athena query {state}: {reason}")
            if state not in _STATES_PENDING:
                raise ValueError(f"unknown Athena query state: {state}")
            if deadline is not None and time.monotonic() >= deadline:
                await self._athena.stop_query_execution(QueryExecutionId=query_id)
                raise TimeoutError(
                    f"Athena query exceeded timeout of {timeout_seconds}s; "
                    f"StopQueryExecution issued for {query_id}"
                )
            await asyncio.sleep(interval)
            # Gentle backoff toward 2s so long queries don't hammer the API.
            interval = min(interval * 1.5, 2.0)

    async def _fetch_results(
        self, query_id: str, max_rows: int
    ) -> tuple[list[str], list[dict[str, Any]], bool]:
        """Page GetQueryResults; return (columns, rows, truncated).

        Athena repeats the column headers as the first data row of the
        first page for SELECT-shaped statements (utility statements like
        SHOW don't). The first row is skipped when its values equal the
        column names from ResultSetMetadata. Values arrive as strings
        (``VarCharValue``) and are converted to Python types using the
        per-column Athena type.
        """
        columns: list[str] = []
        types: list[str] = []
        rows: list[dict[str, Any]] = []
        token: str | None = None
        first_page = True
        want = max_rows + 1  # one extra to detect truncation

        while len(rows) < want:
            kwargs: dict[str, Any] = {
                "QueryExecutionId": query_id,
                "MaxResults": _RESULTS_PAGE_SIZE,
            }
            if token:
                kwargs["NextToken"] = token
            resp = await self._athena.get_query_results(**kwargs)
            result_set = resp.get("ResultSet", {})

            if first_page:
                meta = result_set.get("ResultSetMetadata", {}).get("ColumnInfo", [])
                columns = [c["Name"] for c in meta]
                types = [c.get("Type", "") for c in meta]

            raw = result_set.get("Rows", [])
            if first_page and raw:
                header = [d.get("VarCharValue") for d in raw[0].get("Data", [])]
                if header == columns:
                    raw = raw[1:]
                first_page = False

            for r in raw:
                data = r.get("Data", [])
                rows.append({
                    col: _convert_value(
                        data[i].get("VarCharValue") if i < len(data) else None,
                        types[i] if i < len(types) else "",
                    )
                    for i, col in enumerate(columns)
                })
                if len(rows) >= want:
                    break

            token = resp.get("NextToken")
            if not token:
                break

        truncated = len(rows) > max_rows
        return columns, rows[:max_rows], truncated

    # --- Metadata ---

    async def get_version(self) -> str:
        """The workgroup's effective Athena engine version."""
        await self.connect()
        try:
            resp = await self._athena.get_work_group(WorkGroup=self._workgroup)
            engine = (
                resp.get("WorkGroup", {})
                .get("Configuration", {})
                .get("EngineVersion", {})
                .get("EffectiveEngineVersion")
            )
            if engine:
                return engine
        except Exception as e:
            logger.warning(
                "[athena] GetWorkGroup failed for %s: %s",
                self._workgroup, e, exc_info=True,
            )
        return "Amazon Athena (unknown engine version)"

    async def get_database_stats(self) -> DatabaseStats:
        """Table count from Glue; data sizes are not cheaply available.

        Athena stores data in S3 — total size would require summing S3
        object sizes per table location, which is slow and permission-
        heavy, so sizes stay ``None`` and the capability is off.
        """
        version = await self.get_version()
        table_count = 0
        try:
            table_count = len(await self._glue_tables(self._database))
        except Exception as e:
            logger.warning(
                "[athena] Glue GetTables failed for stats on %s: %s",
                self._database, e, exc_info=True,
            )
        return DatabaseStats(
            database_name=self._database,
            database_type="athena",
            version=version,
            table_count=table_count,
            extra={
                "catalog": self._catalog,
                "workgroup": self._workgroup,
                "output_location": self._output_location,
            },
        )

    # --- EXPLAIN ---

    async def explain(self, query: str | dict | list, analyze: bool = False) -> ExplainResult:
        """Athena EXPLAIN (a normal query execution; billed like one).

        ``analyze`` is ignored on purpose: EXPLAIN ANALYZE runs the query in
        full and scans (bills) all its data — never worth it for a plan view.
        """
        if not isinstance(query, str):
            raise ValueError("Athena requires SQL query strings for EXPLAIN")
        self.enforce_read_only(query)
        resp = await self.execute(f"EXPLAIN {query.rstrip('; ')}", max_rows=10_000)
        plan_text = "\n".join(
            str(next(iter(r.values()), "")) for r in resp.rows
        )
        return ExplainResult(plan_text=plan_text, plan_json=None)

    # --- Monitoring ---

    async def get_running_queries(self) -> list[RunningQuery]:
        """Queries currently QUEUED/RUNNING in the connection's workgroup."""
        await self.connect()
        resp = await self._athena.list_query_executions(
            WorkGroup=self._workgroup, MaxResults=50
        )
        ids = resp.get("QueryExecutionIds", [])
        if not ids:
            return []
        batch = await self._athena.batch_get_query_execution(QueryExecutionIds=ids)
        out: list[RunningQuery] = []
        for qe in batch.get("QueryExecutions", []):
            status = qe.get("Status", {})
            state = status.get("State", "")
            if state not in _STATES_PENDING:
                continue
            duration_ms = float(
                qe.get("Statistics", {}).get("TotalExecutionTimeInMillis", 0) or 0
            )
            if not duration_ms:
                submitted = status.get("SubmissionDateTime")
                if isinstance(submitted, _datetime):
                    now = _datetime.now(tz=submitted.tzinfo)
                    duration_ms = (now - submitted).total_seconds() * 1000
            out.append(RunningQuery(
                pid=qe.get("QueryExecutionId", ""),
                query=qe.get("Query", ""),
                state="active" if state == "RUNNING" else "waiting",
                duration_ms=duration_ms,
                database=qe.get("QueryExecutionContext", {}).get("Database"),
            ))
        return out

    async def kill_query(self, pid: str, mode: str = KILL_MODE_TERMINATE) -> bool:
        """Stop a query execution by id (``StopQueryExecution``).

        Athena has a single stop semantic — the execution is cancelled and
        stops billing. Both ``cancel`` and ``terminate`` map to it; an
        unknown mode raises instead of silently defaulting.
        """
        if mode not in KILL_MODES:
            raise ValueError(f"unknown kill mode: {mode}")
        await self.connect()
        await self._athena.stop_query_execution(QueryExecutionId=pid)
        return True

    # --- Sample ---

    async def sample(self, table: str, limit: int = 5) -> QueryResponse:
        """First ``limit`` rows. Plain LIMIT — Athena stops scanning early."""
        validate_identifier(table, "table name")
        query = f'SELECT * FROM "{self._database}"."{table}" LIMIT {int(limit)}'
        return await self.execute(query, max_rows=limit)

    # --- Read-only guard ---

    def enforce_read_only(self, query: str) -> None:
        """Shared SQL-family destructive check + Athena-specific surfaces.

        Runs the cross-dialect keyword guard (``is_destructive_sql``)
        first, then the Athena additions: UNLOAD
        (writes result files to S3), CTAS / INSERT / MERGE (write paths),
        and MSCK REPAIR / VACUUM / OPTIMIZE (mutate table metadata or data
        files). Every submission path goes through this before
        StartQueryExecution.
        """
        # Structural guard first: one parsed read statement, no write
        # or side-effecting function anywhere in the tree.
        raise_if_not_read_only(query)
        if is_destructive_sql(query, dialect="athena"):
            raise ReadOnlyViolationError(READ_ONLY_ERROR_MSG)
        if _ATHENA_DESTRUCTIVE_REGEX.search(query):
            raise ReadOnlyViolationError(READ_ONLY_ERROR_MSG)

    # --- Chart-axis classification ---
    # — dialect logic lives in the dialect's repo.
    # Athena result columns follow the SQL-family identifier/metric/axis
    # split; delegate to the shared default.

    def classify_result_columns(self, columns: list, rows: list):
        """Delegate to the SQL-family default."""
        return classify_result_columns_sql(columns, rows)

    # --- Internal helpers ---

    async def _glue_tables(self, database: str) -> list[dict[str, Any]]:
        """All Glue table records for ``database`` (paged)."""
        tables: list[dict[str, Any]] = []
        kwargs: dict[str, Any] = {"DatabaseName": database}
        while True:
            resp = await self._glue.get_tables(**kwargs)
            tables.extend(resp.get("TableList", []))
            token = resp.get("NextToken")
            if not token:
                break
            kwargs["NextToken"] = token
        return tables


def _sql_literal(value: str) -> str:
    """Escape a string for inlining as a single-quoted SQL literal."""
    return value.replace("'", "''")


def _convert_value(raw: str | None, athena_type: str) -> Any:
    """Convert a GetQueryResults VarCharValue to a Python value by type.

    Athena serializes every cell as a string; the column's declared type
    (from ResultSetMetadata) drives the conversion. Unknown or complex
    types (array, map, row) stay as their string rendering — Athena's
    array/map text form is not JSON, so parsing it would be guesswork.
    """
    if raw is None:
        return None
    t = athena_type.lower()
    try:
        if t in ("tinyint", "smallint", "int", "integer", "bigint"):
            return int(raw)
        if t in ("double", "float", "real"):
            return float(raw)
        if t.startswith("decimal"):
            return Decimal(raw)
        if t == "boolean":
            return raw.lower() == "true"
        if t == "json":
            return json.loads(raw)
        if t == "date":
            return _date.fromisoformat(raw)
        if t.startswith("timestamp"):
            return _datetime.fromisoformat(raw)
    except (ValueError, InvalidOperation, json.JSONDecodeError):
        # A value Athena rendered outside the type's canonical form —
        # surface the raw string rather than dropping the cell.
        logger.warning(
            "[athena] could not convert %r as %s; returning raw string",
            raw, athena_type,
        )
        return raw
    return raw
