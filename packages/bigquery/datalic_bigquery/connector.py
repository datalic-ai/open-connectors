"""
BigQuery connector — wraps google-cloud-bigquery with datalic-db-core interface.

Uses ThreadPoolExecutor to wrap the synchronous BigQuery client for async usage.
"""

from __future__ import annotations

import asyncio
import json
import logging
import time
from concurrent.futures import ThreadPoolExecutor
from typing import Any

from google.cloud import bigquery
from google.oauth2 import service_account

from datalic_db_core.row_cap import cap_rows
from datalic_db_core import (
    ColumnInfo,
    ColumnStats,
    DatabaseStats,
    QueryResponse,
    SchemaResponse,
    TableStats,
    classify_result_columns_sql,
    normalize_type,
)
from datalic_db_core.security import validate_identifier, quote_identifier
from datalic_bigquery.read_guard import enforce_bigquery_read_only
from datalic_db_core import BaseSQLColumnStatsMixin, BaseSQLCohortMixin

from datalic_bigquery.writeback import BigQueryWriteMixin

from datalic_bigquery.access_policy import BigQueryAccessPolicyMixin
from datalic_bigquery.prep import BigQueryPrepMixin
from datalic_bigquery.prep_native import BigQueryPrepNativeMixin
from datalic_bigquery.objects import (
    BigQueryObjectListMixin,
    BigQueryObjectDDLMixin,
    BigQueryObjectSearchMixin,
)
from datalic_bigquery.rowwrite import BigqueryRowWriteMixin
from datalic_bigquery.vector_search import BigQueryVectorSearchMixin


logger = logging.getLogger(__name__)

_executor = ThreadPoolExecutor(max_workers=4)


def _run_sync(fn, *args, **kwargs):
    """Run a sync function in the thread pool executor."""
    loop = asyncio.get_event_loop()
    return loop.run_in_executor(_executor, lambda: fn(*args, **kwargs))


class BigQueryConnector(
    BigQueryWriteMixin,
    BigQueryPrepMixin,
    BigQueryPrepNativeMixin,
    BigQueryObjectListMixin,
    BigQueryObjectDDLMixin,
    BigQueryObjectSearchMixin,
    BigqueryRowWriteMixin,
    BigQueryAccessPolicyMixin,
    BaseSQLColumnStatsMixin,
    BaseSQLCohortMixin,
    BigQueryVectorSearchMixin,
):
    """
    Full-featured BigQuery connector.

    Implements: DatabaseConnector, SupportsTableStats, SupportsSample
    """

    database_type = "bigquery"

    DEFAULT_TIMEOUT = 300.0

    def __init__(self, config: dict[str, Any]) -> None:
        self.config = config
        self._client: bigquery.Client | None = None
        self._project = config.get("project", "")
        self._dataset = config.get("dataset", "")
        self._location = config.get("location", "US")

    # --- Connection ---

    async def connect(self) -> None:
        if self._client is not None:
            return

        def _connect():
            credentials = None
            if self.config.get("credentials_json"):
                info = self.config["credentials_json"]
                if isinstance(info, str):
                    info = json.loads(info)
                credentials = service_account.Credentials.from_service_account_info(info)
            elif self.config.get("credentials_path"):
                credentials = service_account.Credentials.from_service_account_file(
                    self.config["credentials_path"]
                )
            elif self.config.get("access_token"):
                # "Sign in with Google": a user OAuth access token (scope bigquery or
                # cloud-platform). The host refreshes it; the connector only uses it.
                from google.oauth2.credentials import Credentials as OAuthCredentials

                credentials = OAuthCredentials(token=str(self.config["access_token"]).strip())
            return bigquery.Client(
                project=self._project or None,
                credentials=credentials,
                location=self._location,
            )

        self._client = await _run_sync(_connect)

    async def disconnect(self) -> None:
        if self._client:
            await _run_sync(self._client.close)
            self._client = None

    async def test_connection(self) -> bool:
        try:
            if not self._client:
                await self.connect()

            def _test():
                query_job = self._client.query("SELECT 1")
                list(query_job.result())
                return True

            return await _run_sync(_test)
        except Exception:
            return False

    # --- Schema ---

    async def list_tables(self, schema: str | None = None) -> list[dict[str, str]]:
        """Return tables with their dataset-qualified canonical form.

        BigQuery's "schema" concept is "dataset" — every table lives in
        a dataset, which lives in a project. The qualified form
        ``\\`<project>.<dataset>.<table>\\``` (backticks around the whole
        path) round-trips through every BigQuery SQL statement. We
        project-qualify when the connector has a project id available
        so cross-project queries Just Work; otherwise we dataset-qualify.

        `schema` (the parameter / field name) keeps the dataset value
        so the cross-driver agent tool reads it uniformly.
        """
        dataset = schema or self._dataset
        project = getattr(self, "_project", None) or getattr(self, "_project_id", None)

        def _list():
            dataset_ref = self._client.dataset(dataset)
            tables = self._client.list_tables(dataset_ref)
            names = sorted([t.table_id for t in tables])
            return names

        names = await _run_sync(_list)
        if project:
            return [
                {
                    "name": n,
                    "schema": dataset,
                    "fully_qualified": f"`{project}.{dataset}.{n}`",
                }
                for n in names
            ]
        return [
            {
                "name": n,
                "schema": dataset,
                "fully_qualified": f"`{dataset}.{n}`",
            }
            for n in names
        ]

    async def describe_table(self, table: str, schema: str | None = None) -> SchemaResponse:
        dataset = schema or self._dataset
        validate_identifier(table, "table name")
        validate_identifier(dataset, "schema name")

        def _describe():
            table_ref = self._client.dataset(dataset).table(table)
            tbl = self._client.get_table(table_ref)
            return tbl

        tbl = await _run_sync(_describe)

        columns = []
        for field in tbl.schema:
            native = field.field_type
            if field.mode == "REPEATED":
                native = f"ARRAY<{native}>"
            columns.append(ColumnInfo(
                name=field.name,
                data_type=normalize_type(native),
                native_type=native,
                nullable=field.mode == "NULLABLE",
                description=field.description or None,
            ))

        return SchemaResponse(
            name=table,
            database_type="bigquery",
            columns=columns,
            row_count=tbl.num_rows,
            total_size=_format_bytes(tbl.num_bytes) if tbl.num_bytes else None,
            total_size_bytes=tbl.num_bytes,
        )

    # --- Query ---

    async def execute_query(self, *args, **kwargs):
        """Legacy alias for :meth:`execute`, the db-core standard method name.

        Some callers use the older ``execute_query`` name; keep both so
        neither path breaks. Delegates verbatim — same args, same result.
        """
        return await self.execute(*args, **kwargs)

    async def execute(
        self,
        query: str | dict | list,
        max_rows: int = 1000,
        timeout_seconds: int | None = None,
        order_by: str | None = None,
        order_dir: str = "asc",
        offset: int = 0,
    ) -> QueryResponse:
        if not isinstance(query, str):
            raise ValueError("BigQuery requires SQL query string")
        direction = (order_dir or "asc").lower()
        if direction not in ("asc", "desc"):
            raise ValueError(
                f"unknown sort direction: {order_dir!r} (expected 'asc' or 'desc')"
            )
        enforce_bigquery_read_only(query)

        start = time.perf_counter()
        q = query
        q_upper = query.upper().strip()
        if order_by or offset:
            # Browse-grid sort/page path: wrap the user query in a subquery
            # and append BigQuery's ORDER BY / LIMIT / OFFSET. This branch is
            # only taken when the grid asks to sort or page; the default
            # no-sort/no-offset path below is left byte-for-byte unchanged.
            clauses = ""
            if order_by:
                validate_identifier(order_by, "order_by column")
                clauses += f" ORDER BY {quote_identifier(order_by, '`')} {direction.upper()}"
            if max_rows:
                clauses += f" LIMIT {int(max_rows) + 1}"
            if offset:
                clauses += f" OFFSET {int(offset)}"
            q = f"SELECT * FROM ({query}){clauses}"
        elif max_rows and "LIMIT" not in q_upper:
            q = cap_rows(query, max_rows + 1, "bigquery")

        def _execute():
            job_config = bigquery.QueryJobConfig()
            if self.config.get("max_bytes_billed"):
                job_config.maximum_bytes_billed = int(self.config["max_bytes_billed"])
            query_job = self._client.query(q, job_config=job_config)
            results = query_job.result(
                timeout=timeout_seconds or self.DEFAULT_TIMEOUT
            )
            rows = []
            columns = [field.name for field in results.schema] if results.schema else []
            for row in results:
                rows.append(dict(row))
            return rows, columns

        rows, columns = await _run_sync(_execute)
        elapsed = int((time.perf_counter() - start) * 1000)

        truncated = max_rows and len(rows) > max_rows
        if truncated:
            rows = rows[:max_rows]

        return QueryResponse(
            columns=columns,
            rows=rows,
            row_count=len(rows),
            execution_time_ms=elapsed,
            database_type="bigquery",
            query=query,
            truncated=bool(truncated),
        )

    # --- Metadata ---

    async def get_version(self) -> str:
        return "Google BigQuery"

    async def get_database_stats(self) -> DatabaseStats:
        def _stats():
            datasets = list(self._client.list_datasets())
            total_tables = 0
            for ds in datasets:
                tables = list(self._client.list_tables(ds.reference))
                total_tables += len(tables)
            return len(datasets), total_tables

        dataset_count, table_count = await _run_sync(_stats)

        return DatabaseStats(
            database_name=self._project,
            database_type="bigquery",
            version="Google BigQuery",
            table_count=table_count,
            extra={"dataset_count": dataset_count, "location": self._location},
        )

    # --- Table stats ---

    async def get_table_stats(self, table: str, schema: str | None = None) -> TableStats:
        dataset = schema or self._dataset
        validate_identifier(table, "table name")

        def _stats():
            table_ref = self._client.dataset(dataset).table(table)
            tbl = self._client.get_table(table_ref)
            return tbl

        tbl = await _run_sync(_stats)

        size_bytes = tbl.num_bytes or 0
        return TableStats(
            name=table,
            row_count=tbl.num_rows,
            total_size=_format_bytes(size_bytes),
            total_size_bytes=size_bytes,
            last_modified=str(tbl.modified) if tbl.modified else None,
            extra={
                "created": str(tbl.created) if tbl.created else None,
                "type": tbl.table_type,
                "partitioning": str(tbl.time_partitioning) if tbl.time_partitioning else None,
            },
        )

    # --- Sample ---

    async def sample(self, table: str, limit: int = 5) -> QueryResponse:
        validate_identifier(table, "table name")
        dataset = self._dataset
        return await self.execute(
            f"SELECT * FROM `{dataset}.{table}` LIMIT {int(limit)}",
            max_rows=limit,
        )

    async def read_rows(
        self,
        table: str,
        limit: int,
        offset: int = 0,
        order_by: str | None = None,
        order_dir: str = "asc",
    ) -> QueryResponse:
        """Deterministic offset read (datalic_db_core.SupportsRowRead).

        sample() with OFFSET so the data-preview grid can page through the
        whole table instead of re-showing the first page. An optional
        ``order_by`` gives the grid a stable, user-chosen sort.
        """
        validate_identifier(table, "table name")
        dataset = self._dataset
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
            f"SELECT * FROM `{dataset}.{table}`{order_clause} "
            f"LIMIT {int(limit)} OFFSET {int(offset)}",
            max_rows=limit,
        )

    async def count_rows(self, table: str, schema: str | None = None) -> int:
        """Exact row count (datalic_db_core.SupportsRowCount).

        The browse grid pairs this with read_rows to show the full total.
        COUNT(*) scans the table (billed bytes on BigQuery) but is exact —
        acceptable for the grid total, where "row X of N" must be right.
        """
        dataset = schema or self._dataset
        validate_identifier(table, "table name")
        validate_identifier(dataset, "schema name")
        resp = await self.execute(
            f"SELECT COUNT(*) FROM `{dataset}.{table}`",
            max_rows=0,
        )
        return int(list(resp.rows[0].values())[0])

    async def count_query(self, query: str | dict | list) -> int:
        """Exact row count for an arbitrary query result (SupportsQueryCount).

        Wraps the caller's query as a BigQuery Standard SQL subquery so that
        an explicit LIMIT inside the query is honored — the count reflects the
        rows the query would actually return, not the full table size.

        The COUNT(*) wrapper is composed here (not in the cross-dialect caller)
        because BigQuery uses backtick-free subquery aliases and Standard SQL
        syntax — dialect-specific composition stays in the connector.
        """
        if not isinstance(query, str):
            raise ValueError("BigQuery requires SQL query string")
        enforce_bigquery_read_only(query)
        inner = query.rstrip("; \n\t")

        count_sql = f"SELECT COUNT(*) FROM ({inner}) AS _c"

        def _count() -> int:
            job = self._client.query(count_sql)
            rows = list(job.result())
            return int(list(rows[0].values())[0])

        return await _run_sync(_count)

    # --- Column Stats (Semantic Layer) ---

    async def get_column_stats(
        self, table: str, schema: str | None = None
    ) -> dict[str, ColumnStats]:
        """Get per-column statistics for BigQuery using APPROX_COUNT_DISTINCT."""
        dataset = schema or self._dataset
        validate_identifier(table, "table name")
        validate_identifier(dataset, "dataset name")

        result: dict[str, ColumnStats] = {}
        fqn = f"`{dataset}.{table}`"

        def _stats():
            # Get table schema and row count
            table_ref = self._client.dataset(dataset).table(table)
            tbl = self._client.get_table(table_ref)
            total_rows = tbl.num_rows or 0

            stats_result = {}
            for field in tbl.schema:
                col_name = field.name
                col_type = field.field_type.lower()
                stats = ColumnStats(total_count=total_rows)

                if col_type in ("record", "struct"):
                    stats_result[col_name] = stats
                    continue

                try:
                    q = (
                        f"SELECT APPROX_COUNT_DISTINCT(`{col_name}`) AS dc, "
                        f"COUNTIF(`{col_name}` IS NULL) AS nc "
                        f"FROM {fqn}"
                    )
                    rows = list(self._client.query(q).result())
                    if rows:
                        stats.distinct_count = int(rows[0].dc or 0)
                        stats.null_count = int(rows[0].nc or 0)
                        stats.null_percentage = stats.null_count / total_rows if total_rows > 0 else 0
                        stats.is_unique = stats.distinct_count >= (total_rows - stats.null_count) * 0.99
                        stats.is_categorical = 0 < stats.distinct_count <= 50
                except Exception:
                    pass

                if col_type in ("integer", "int64", "float", "float64", "numeric", "bignumeric"):
                    try:
                        q = (
                            f"SELECT MIN(`{col_name}`), MAX(`{col_name}`), "
                            f"AVG(CAST(`{col_name}` AS FLOAT64)) "
                            f"FROM {fqn}"
                        )
                        rows = list(self._client.query(q).result())
                        if rows:
                            vals = list(rows[0].values())
                            if vals[0] is not None:
                                stats.min_value = vals[0]
                                stats.max_value = vals[1]
                                stats.avg_value = float(vals[2]) if vals[2] is not None else None
                    except Exception:
                        pass
                elif col_type in ("date", "datetime", "timestamp"):
                    try:
                        q = (
                            f"SELECT CAST(MIN(`{col_name}`) AS STRING), "
                            f"CAST(MAX(`{col_name}`) AS STRING) "
                            f"FROM {fqn}"
                        )
                        rows = list(self._client.query(q).result())
                        if rows:
                            vals = list(rows[0].values())
                            if vals[0] is not None:
                                stats.min_value = vals[0]
                                stats.max_value = vals[1]
                    except Exception:
                        pass

                if stats.is_categorical:
                    try:
                        q = (
                            f"SELECT CAST(`{col_name}` AS STRING) AS val, COUNT(*) AS cnt "
                            f"FROM {fqn} WHERE `{col_name}` IS NOT NULL "
                            f"GROUP BY `{col_name}` ORDER BY cnt DESC LIMIT 20"
                        )
                        rows = list(self._client.query(q).result())
                        if rows:
                            stats.sample_values = [
                                {"value": r.val, "count": int(r.cnt),
                                 "pct": round(int(r.cnt) / total_rows * 100, 1) if total_rows > 0 else 0}
                                for r in rows
                            ]
                    except Exception:
                        pass

                stats_result[col_name] = stats

            return stats_result

        return await _run_sync(_stats)

    # --- Introspection for the connection scope wizard ---
    #
    # Drives the "Scope & permissions" wizard pane
    # (`/connections/introspect` endpoint, populated from this method). The user
    # picks which BigQuery datasets the agent may see; the result is
    # persisted to `database_connections.allowed_databases` (Phase 2).
    # Phase 3 extends this method to per-dataset table lists; Phase 4
    # extends to the full IntrospectedObject taxonomy (views,
    # materialized views, external tables, UDFs, scheduled queries).
    #
    # BigQuery's "database" in our cross-dialect vocabulary maps to a
    # *dataset*. The GCP project is part of the connection setup
    # (entered in Step 1), not a selectable scope — there is one
    # project per BigQuery connection. ``schema_count`` is always 1
    # because BQ datasets have no sub-schemas; the field is kept in
    # the wire shape for cross-dialect symmetry with PostgreSQL.
    # Dialect-specific introspection lives
    # here and not in any cross-dialect tool layer; the Protocol method
    # raises `NotImplementedError` by default.

    async def introspect_scope(self) -> dict:
        """Return BigQuery dataset list for the connection-wizard scope picker.

        Step 2 of the connection wizard reads
        ``databases[]`` from this and renders a checkbox list. In
        BigQuery, "database" maps to a *dataset* (the project is fixed
        at connection-setup time). ``schema_count`` is always 1 because
        BQ datasets have no sub-schemas; the field is in the wire shape
        for cross-dialect symmetry with PostgreSQL.

        Filters out:
        - Datasets whose name begins with ``_`` (e.g.,
          ``_cloudaudit``, ``_session``) — internal datasets
          maintained by BigQuery itself.
        - Hidden datasets (the ``hidden`` label flag set by the
          BigQuery API on system-managed datasets).

        Returns:
            ``{"databases": [{"name": str, "schema_count": 1,
            "table_count": int}, ...]}``. Empty list if the credential
            has no visible datasets in the project.

        Raises:
            RuntimeError: if the BQ client isn't initialised
                (caller must ``await connect()`` first; this method
                handles that lazily).
        """
        if self._client is None:
            await self.connect()

        def _introspect() -> dict:
            databases: list[dict[str, Any]] = []
            # Per-DB IntrospectedObject taxonomy is built in the same
            # pass as the dataset scope. Doing so lets a single list_tables
            # call per dataset feed both the table_count and the object
            # taxonomy — a separate second pass re-listed every dataset's
            # tables (an extra GCP round trip each) and relied on the
            # deprecated Client.dataset() to rebuild a reference we already
            # hold as ds.reference.
            objects: list[dict[str, Any]] = []
            datasets = list(self._client.list_datasets(project=self._project or None))
            for ds in datasets:
                # ``ds`` here is a ``DatasetListItem``; its ``dataset_id``
                # is the short name (sans project prefix). BigQuery's
                # ``hidden`` flag is exposed via labels / a property
                # (varies by SDK version) — guard with getattr so a
                # missing attribute doesn't blow up the wizard.
                name = ds.dataset_id
                if _is_internal_dataset(name):
                    continue
                if getattr(ds, "hidden", False):
                    continue

                table_items = list(self._client.list_tables(ds.reference))
                databases.append({
                    "name": name,
                    "schema_count": 1,  # BQ: dataset has no sub-schemas
                    "table_count": len(table_items),
                })

                for tbl_list_item in table_items:
                    # Fetch full Table to access table_type + num_rows.
                    try:
                        tbl = self._client.get_table(tbl_list_item.reference)
                    except Exception as e:
                        logger.warning(
                            "[bigquery.introspect_scope] get_table failed for "
                            "%s.%s; excluding it from the object taxonomy: %s",
                            name,
                            getattr(tbl_list_item, "table_id", "?"),
                            e,
                            exc_info=True,
                        )
                        continue
                    tt = (tbl.table_type or "TABLE").upper()
                    if tt == "TABLE":
                        obj_type = "table"
                        is_writable = True
                        is_federation = False
                    elif tt == "VIEW":
                        obj_type = "view"
                        is_writable = False
                        is_federation = False
                    elif tt == "MATERIALIZED_VIEW":
                        obj_type = "materialized_view"
                        is_writable = False
                        is_federation = False
                    elif tt == "EXTERNAL":
                        obj_type = "external_table"
                        is_writable = False
                        is_federation = True   # GCS/Drive/etc. — federation
                    elif tt == "SNAPSHOT":
                        obj_type = "snapshot"
                        is_writable = False
                        is_federation = False
                    else:
                        continue
                    objects.append({
                        "database": name,
                        "schema": None,
                        "name": tbl_list_item.table_id,
                        "object_type": obj_type,
                        "is_writable_target": is_writable,
                        "is_federation_route": is_federation,
                        "row_count": int(tbl.num_rows) if tbl.num_rows else 0,
                    })

            return {"databases": databases, "objects": objects}

        return await _run_sync(_introspect)

    # --- Extra: cost estimation ---

    async def estimate_cost(self, query: str) -> dict:
        """Estimate query cost using dry_run."""

        def _estimate():
            job_config = bigquery.QueryJobConfig(dry_run=True, use_query_cache=False)
            query_job = self._client.query(query, job_config=job_config)
            bytes_processed = query_job.total_bytes_processed or 0
            # BigQuery pricing: $6.25 per TB (on-demand)
            cost_usd = (bytes_processed / (1024 ** 4)) * 6.25
            return {
                "bytes_processed": bytes_processed,
                "bytes_processed_pretty": _format_bytes(bytes_processed),
                "estimated_cost_usd": round(cost_usd, 6),
            }

        return await _run_sync(_estimate)

    async def list_jobs(self, limit: int = 10) -> list[dict]:
        """List recent BigQuery jobs."""

        def _jobs():
            jobs = self._client.list_jobs(max_results=limit)
            result = []
            for job in jobs:
                result.append({
                    "job_id": job.job_id,
                    "state": job.state,
                    "created": str(job.created) if job.created else None,
                    "started": str(job.started) if job.started else None,
                    "ended": str(job.ended) if job.ended else None,
                    "bytes_processed": job.total_bytes_processed,
                })
            return result

        return await _run_sync(_jobs)

    # ------------------------------------------------------------------
    # BaseSQLColumnStatsMixin plumbing (for analyze_column)
    # ------------------------------------------------------------------
    #
    # BigQuery dialect specifics vs. the mixin defaults:
    #   _quote            → backticks (BigQuery's required quote style;
    #                       double-quote is a string literal in BQ)
    #   _get_schema       → self._dataset (BQ "schema" == dataset)
    #   _stddev_expression → STDDEV(col) works (alias for STDDEV_SAMP
    #                        in BigQuery) — mixin default is correct
    #   _avg_expression   → AVG(col). BQ auto-casts numeric; no CAST AS
    #                       DOUBLE needed (and DOUBLE isn't a valid type
    #                       name in BQ anyway — would be FLOAT64)

    def _quote(self, identifier: str) -> str:
        # Escape backticks in identifiers by doubling (BQ docs).
        return "`" + identifier.replace("`", "``") + "`"

    def _avg_expression(self, col: str) -> str:
        return f"AVG({col})"

    def _get_schema(self) -> str:
        return self._dataset

    async def _get_columns(
        self, table: str, schema: str
    ) -> list[dict[str, str]]:
        """BigQuery INFORMATION_SCHEMA is per-dataset: <dataset>.INFORMATION_SCHEMA.COLUMNS."""
        query = (
            f"SELECT column_name, data_type "
            f"FROM `{self._project}.{schema}.INFORMATION_SCHEMA.COLUMNS` "
            f"WHERE table_name = '{table}' "
            f"ORDER BY ordinal_position"
        )
        return await self._execute_stats_query(query)

    async def _execute_stats_query(
        self, query: str, params: list | None = None
    ) -> list[dict[str, Any]]:
        """Execute a stats query via the BigQuery client; return list[dict]."""
        if self._client is None:
            await self.connect()

        def _run_query() -> list[dict[str, Any]]:
            # BigQuery Python client ignores positional params here; the
            # mixin builds parameter-less queries with pre-quoted
            # identifiers. If a future override needs named params, add
            # a QueryJobConfig with parameters.
            job = self._client.query(query)
            rows = list(job.result())
            return [dict(row) for row in rows]

        return await _run_sync(_run_query)

    # ------------------------------------------------------------------
    # Chart-axis classification. SQL family follows the
    # default verbatim; the method is exposed here so future
    # dialect-specific tweaks (system columns, synthetic scores, etc.)
    # are a single-file change that doesn't ripple into AskService.
    # ------------------------------------------------------------------

    def classify_result_columns(
        self,
        columns: list,
        rows: list,
    ):
        """Delegate to the SQL-family default."""
        return classify_result_columns_sql(columns, rows)


def _is_internal_dataset(name: str) -> bool:
    """Return ``True`` for BigQuery-internal datasets that must not
    appear in the wizard.

    BigQuery uses a leading underscore convention for system datasets
    (``_cloudaudit``, ``_session``, etc.). These are administrative
    and not meaningful as agent scopes. Module-level so tests can pin
    the rule independently of the connector lifecycle.
    """
    return name.startswith("_")


def _format_bytes(n: int) -> str:
    for unit in ("B", "KB", "MB", "GB", "TB"):
        if n < 1024:
            return f"{n:.1f} {unit}" if n != int(n) else f"{n} {unit}"
        n /= 1024
    return f"{n:.1f} PB"
