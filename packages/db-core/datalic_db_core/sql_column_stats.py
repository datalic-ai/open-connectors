"""
Base SQL column stats mixin — reusable across SQL connectors.

Any SQL connector with a connection pool can mix in this class to get
ColumnStats support with minimal effort. Override _execute_stats_query()
if your connector's query API differs from the default.

Pluggable methods for dialect differences (override as needed):
    _execute_stats_query(query, params)  — run a query, return list[dict]
    _get_schema()                        — default schema name
    _quote(identifier)                   — quoting style (default: double-quote)
    _get_columns(table, schema)          — column listing (default: information_schema)
    _limit_clause(n)                     — LIMIT syntax (default: LIMIT N)
    _avg_expression(col)                 — AVG cast (default: CAST(col AS DOUBLE))
    _distinct_count_expression(col)      — cardinality (default: COUNT(DISTINCT col))
    _cast_to_varchar(expr)               — varchar cast (default: CAST(expr AS VARCHAR))

Usage:
    class MySQLConnector(BaseSQLColumnStatsMixin):
        async def _execute_stats_query(self, query, params=None):
            return await self._pool.fetch(query, *params) if params else await self._pool.fetch(query)
"""

from __future__ import annotations

import logging
from typing import Any

from datalic_db_core.models import ColumnStats
from datalic_db_core.security import validate_identifier

logger = logging.getLogger(__name__)

# Numeric types that support min/max/avg
_NUMERIC_TYPES = {
    "integer", "bigint", "smallint", "tinyint", "int", "int2", "int4", "int8",
    "numeric", "decimal", "real", "float", "double", "double precision",
    "money", "number", "float4", "float8",
    # ClickHouse types
    "uint8", "uint16", "uint32", "uint64", "int16", "int32", "int64",
    "float32", "float64",
    # Snowflake/BigQuery
    "number", "bignumeric", "int64", "float64",
}

# Date/time types that support min/max
_DATE_TYPES = {
    "date", "timestamp", "datetime", "timestamp without time zone",
    "timestamp with time zone", "timestamptz", "datetime2", "smalldatetime",
    # ClickHouse
    "datetime64",
    # Snowflake
    "timestamp_ltz", "timestamp_ntz", "timestamp_tz",
}

# Boolean columns have no meaningful MIN/MAX — and PostgreSQL rejects
# ``MIN(boolean)`` outright ("function min(boolean) does not exist"). So the
# aggregation skips MIN/MAX for these types rather than emitting a query the
# database refuses.
_BOOLEAN_TYPES = {"boolean", "bool"}


class BaseSQLColumnStatsMixin:
    """Shared SQL column-stats helper for drivers that opt in.

    **This mixin is the one documented exception to the dialect-placement
    rule**. It is NOT a cross-dialect translator that assumes every
    SQL database is the same. It is a *thin structural template* that:

    1. Defines the **aggregation algorithm** in Python (which stats to
       compute, how to wrap ``where_clause``, when to short-circuit
       top-N, how to massage the row envelope) — things that genuinely
       do not vary by SQL dialect.
    2. Assembles the **SQL text** via an explicit override surface. Every
       token that differs across dialects has its own pluggable method.
       Drivers supply the one(s) they need; the mixin composes the
       final query.

    What the mixin *composes* with no dialect assumption:
        - ``SELECT … FROM … [WHERE (…)]`` — ANSI-standard, universal
        - ``COUNT(*)``, ``COUNT(col)``, ``MIN(col)``, ``MAX(col)``
        - ``GROUP BY col ORDER BY cnt DESC`` — ANSI-standard

    What each driver **overrides** in its own repo when its dialect
    differs:

    ================================ =========================== =================================================
    Override point                   Default                     Examples of driver overrides
    ================================ =========================== =================================================
    ``_quote(ident)``                ``"col"`` (ANSI / PG)       MySQL → ``\\`col\\``, SQL Server → ``[col]``,
                                                                 BigQuery → ``\\`col\\`` (REQUIRED, not optional)
    ``_stddev_expression(col)``      ``STDDEV(col)``             MySQL → ``STDDEV_SAMP(col)`` (bare STDDEV is
                                                                 POP in MySQL); SQL Server → ``STDEV(col)``;
                                                                 SQLite → ``NULL`` (no native stddev)
    ``_avg_expression(col)``         ``AVG(CAST(col AS DOUBLE))``  BigQuery → ``AVG(col)`` (DOUBLE isn't a BQ
                                                                 type); MySQL → ``AVG(col)``; Snowflake →
                                                                 ``AVG(col)``
    ``_distinct_count_expression``   ``COUNT(DISTINCT col)``     BigQuery → ``APPROX_COUNT_DISTINCT(col)`` for
                                                                 large tables
    ``_cast_to_varchar(expr)``       ``CAST(expr AS VARCHAR)``   Dialects with different string types
    ``_limit_clause(n)``             ``LIMIT n``                 SQL Server → ``TOP n`` (on the SELECT); Oracle
                                                                 → ``FETCH FIRST n ROWS ONLY``; DB2 → same
    ``_get_columns(table, schema)``  ``information_schema.columns``  SQLite → ``PRAGMA table_info``; BigQuery →
                                                                 ``\\`project.dataset.INFORMATION_SCHEMA.COLUMNS\\```;
                                                                 Oracle → ``ALL_TAB_COLUMNS``
    ``_get_schema()``                ``self._schema``            MySQL → ``self._database``; BigQuery →
                                                                 ``self._dataset``; SQLite → ``'main'``
    ``_execute_stats_query(q, p)``   NotImplementedError         **Always overridden per driver** — this is
                                                                 where each connector plugs in its own pool /
                                                                 cursor / async-wrap.
    ================================ =========================== =================================================

    **Full override escape hatch.** If a database's analysis shape
    doesn't fit this template at all (e.g., a dialect wants to use
    analytical window functions over a single scan rather than two
    separate GROUP BY queries), the connector is free to override
    ``analyze_column`` itself — Python MRO allows it, and the mixin
    carries no side effects that would break a full override.

    **Non-SQL connectors do not use this mixin.** MongoDB, Neo4j,
    ElasticSearch, InfluxDB, DynamoDB, Redis each implement
    ``analyze_column`` natively in their own repo using their dialect's
    own aggregation framework. Zero shared code with this file.

    **Rule of thumb for PR review:** if a driver's new override adds
    dialect text that another driver's override also needs (verbatim),
    that's a signal to promote it to a new shared method here. If
    a driver's override is genuinely unique to that dialect, it stays
    on the driver.
    """

    def _guard_stats_predicate(self, probe_sql: str) -> None:
        """Refuse a caller-supplied ``where_clause`` that is not a pure read.

        Uses the connector's own ``enforce_read_only`` when it has one (the
        same guard ``execute()`` applies, with the dialect's side-effecting
        function list); otherwise db-core's AST guard in the dialect named by
        ``database_type`` (generic SQL when sqlglot has no such dialect).
        """
        guard = getattr(self, "enforce_read_only", None)
        if callable(guard):
            guard(probe_sql)
            return
        from datalic_db_core.read_guard import enforce_read_only_sql, resolve_sql_dialect

        try:
            dialect = resolve_sql_dialect(str(getattr(self, "database_type", "") or ""))
        except ValueError:
            dialect = ""  # no sqlglot dialect of that name: the generic parser
        enforce_read_only_sql(probe_sql, dialect=dialect)

    async def _execute_stats_query(self, query: str, params: list | None = None) -> list[dict[str, Any]]:
        """Execute a stats query. Override in connector."""
        raise NotImplementedError("Connector must implement _execute_stats_query")

    def _get_schema(self) -> str:
        """Get default schema. Override in connector."""
        return getattr(self, "_schema", "public")

    def _quote(self, identifier: str) -> str:
        """Quote an identifier for this dialect. Override if not double-quote."""
        return f'"{identifier}"'

    def _unqualified_default_schema(self) -> bool:
        """True when the default schema has no name (``""``) and its tables are named bare.

        Default False: an empty schema is an error. A database whose default
        schema is nameless (Spanner GoogleSQL) overrides this to True.
        """
        return False

    def _qualified_table(self, table: str, schema: str) -> str:
        """``<schema>.<table>`` in this dialect's quoting; the bare table when the schema is nameless."""
        if not schema and self._unqualified_default_schema():
            return self._quote(table)
        return f"{self._quote(schema)}.{self._quote(table)}"

    async def _get_columns(self, table: str, schema: str) -> list[dict[str, str]]:
        """
        Get column list for a table. Returns list of dicts with 'column_name' and 'data_type'.
        Override for databases that don't use information_schema (SQLite, Oracle, etc.).
        """
        return await self._execute_stats_query(
            "SELECT column_name, data_type FROM information_schema.columns "
            f"WHERE table_schema = '{schema}' AND table_name = '{table}' "
            "ORDER BY ordinal_position"
        )

    def _limit_clause(self, n: int) -> str:
        """Return LIMIT clause for this dialect. Override for TOP/FETCH syntax."""
        return f"LIMIT {n}"

    def _avg_expression(self, col: str) -> str:
        """Return AVG expression for this dialect. Override for non-standard CAST.

        ``DOUBLE PRECISION`` is the ANSI-standard float type — PostgreSQL rejects
        a bare ``DOUBLE`` ("type double does not exist"), while MySQL, DuckDB,
        SQLite, Snowflake, etc. all accept ``DOUBLE PRECISION`` too.
        """
        return f"AVG(CAST({col} AS DOUBLE PRECISION))"

    def _stddev_expression(self, col: str) -> str:
        """Return sample-stddev expression for this dialect.

        Default: ``STDDEV(col)`` — works on PostgreSQL, MySQL, DuckDB,
        BigQuery, Snowflake, Redshift, Trino, Oracle, ClickHouse (all
        spell it the same). SQL Server is the odd one out and uses
        ``STDEV(col)`` — override there. Some dialects distinguish
        ``STDDEV_SAMP`` vs ``STDDEV_POP``; the default is sample stddev,
        which is what the envelope's ``stddev`` field documents.

        Used by :meth:`analyze_column`. Intentionally separate from
        :meth:`_avg_expression` because the STDDEV spelling varies
        independently of the AVG cast.
        """
        return f"STDDEV({col})"

    def _distinct_count_expression(self, col: str) -> str:
        """Return distinct count expression. Override for APPROX_COUNT_DISTINCT."""
        return f"COUNT(DISTINCT {col})"

    def _cast_to_varchar(self, expr: str) -> str:
        """Cast an expression to varchar/string. Override for dialect differences."""
        return f"CAST({expr} AS VARCHAR)"

    def _build_top_values_query(self, qc: str, qt: str, limit: int = 20) -> str:
        """Build query for top categorical values. Override for dialects without LIMIT."""
        return (
            f"SELECT {self._cast_to_varchar(qc)} AS val, COUNT(*) AS cnt "
            f"FROM {qt} WHERE {qc} IS NOT NULL "
            f"GROUP BY {qc} ORDER BY cnt DESC {self._limit_clause(limit)}"
        )

    async def get_column_stats(
        self, table: str, schema: str | None = None
    ) -> dict[str, ColumnStats]:
        """Get per-column statistics using standard SQL queries."""
        schema = schema or self._get_schema()
        validate_identifier(table, "table name")
        if schema or not self._unqualified_default_schema():
            validate_identifier(schema, "schema name")

        result: dict[str, ColumnStats] = {}
        qt = self._qualified_table(table, schema)

        # Get total rows
        try:
            rows = await self._execute_stats_query(f"SELECT COUNT(*) AS cnt FROM {qt}")
            total_rows = int(rows[0]["cnt"]) if rows else 0
        except Exception:
            total_rows = 0

        # Get column list (pluggable for different metadata systems)
        try:
            col_rows = await self._get_columns(table, schema)
        except Exception:
            return result

        for col_row in col_rows:
            col_name = col_row["column_name"]
            col_type = col_row["data_type"].lower()
            qc = self._quote(col_name)

            stats = ColumnStats(total_count=total_rows)

            # Cardinality + nulls
            try:
                dc_expr = self._distinct_count_expression(qc)
                rows = await self._execute_stats_query(
                    f"SELECT {dc_expr} AS dc, "
                    f"SUM(CASE WHEN {qc} IS NULL THEN 1 ELSE 0 END) AS nc "
                    f"FROM {qt}"
                )
                if rows:
                    stats.distinct_count = int(rows[0]["dc"] or 0)
                    stats.null_count = int(rows[0]["nc"] or 0)
                    stats.null_percentage = stats.null_count / total_rows if total_rows > 0 else 0
                    stats.is_unique = stats.distinct_count >= (total_rows - stats.null_count) * 0.99
                    stats.is_categorical = 0 < stats.distinct_count <= 50
            except Exception as e:
                logger.debug("Stats query failed for %s.%s: %s", table, col_name, e)

            # Min/max/avg for numeric
            if col_type in _NUMERIC_TYPES:
                try:
                    avg_expr = self._avg_expression(qc)
                    rows = await self._execute_stats_query(
                        f"SELECT MIN({qc}) AS mn, MAX({qc}) AS mx, {avg_expr} AS av FROM {qt}"
                    )
                    if rows and rows[0]["mn"] is not None:
                        stats.min_value = rows[0]["mn"]
                        stats.max_value = rows[0]["mx"]
                        stats.avg_value = float(rows[0]["av"]) if rows[0]["av"] is not None else None
                except Exception:
                    pass

            # Min/max for date
            elif col_type in _DATE_TYPES:
                try:
                    mn_expr = self._cast_to_varchar(f"MIN({qc})")
                    mx_expr = self._cast_to_varchar(f"MAX({qc})")
                    rows = await self._execute_stats_query(
                        f"SELECT {mn_expr} AS mn, {mx_expr} AS mx FROM {qt}"
                    )
                    if rows and rows[0]["mn"] is not None:
                        stats.min_value = rows[0]["mn"]
                        stats.max_value = rows[0]["mx"]
                except Exception:
                    pass

            # Top values for categorical
            if stats.is_categorical:
                try:
                    query = self._build_top_values_query(qc, qt)
                    rows = await self._execute_stats_query(query)
                    if rows:
                        stats.sample_values = [
                            {
                                "value": r["val"],
                                "count": int(r["cnt"]),
                                "pct": round(int(r["cnt"]) / total_rows * 100, 1) if total_rows > 0 else 0,
                            }
                            for r in rows
                        ]
                except Exception:
                    pass

            result[col_name] = stats

        return result

    # ------------------------------------------------------------------
    # analyze_column — single-column rich envelope
    # ------------------------------------------------------------------

    async def analyze_column(
        self,
        table: str,
        column: str,
        where_clause: str | None = None,
        top_n: int = 10,
        schema: str | None = None,
    ) -> dict[str, Any]:
        """Rich single-column metadata for the agent.

        Returns an envelope with:
        ``row_count``, ``non_null_count``, ``null_count``, ``null_rate``,
        ``distinct_count``, ``cardinality_ratio``, ``min``, ``max``,
        ``mean``, ``stddev``, ``top_values``, ``top_values_skipped_reason``,
        ``inferred_type``, ``schema_type``.

        Dialect differences are absorbed via the mixin's override points
        (``_quote``, ``_avg_expression``, ``_stddev_expression``,
        ``_distinct_count_expression``, ``_cast_to_varchar``,
        ``_limit_clause``). Callers pass the *canonical* ``table`` and
        ``column`` names the agent saw in ``list_tables`` / ``describe_schema``;
        each connector's ``_quote`` handles the final identifier spelling.

        ``where_clause`` — optional native SQL predicate (without the
        ``WHERE`` keyword). The agent authors it; the connector does not
        parse. It's wrapped as ``WHERE (<clause>)`` on both the core and
        top-N queries.

        ``top_n`` short-circuit: if ``distinct_count`` exceeds
        ``top_n * 10``, the tool skips the top-N query and populates
        ``top_values_skipped_reason`` — agents can re-call with a tighter
        ``where_clause`` if they want top-N on a filtered slice.
        """
        schema = schema or self._get_schema()
        validate_identifier(table, "table name")
        if schema or not self._unqualified_default_schema():
            validate_identifier(schema, "schema name")
        validate_identifier(column, "column name")
        if top_n < 1 or top_n > 100:
            raise ValueError(f"top_n must be in [1, 100]; got {top_n}")

        qt = self._qualified_table(table, schema)
        qc = self._quote(column)
        where_sql = f" WHERE ({where_clause})" if where_clause else ""
        if where_clause:
            # The predicate is caller-written SQL spliced into every stats
            # query below; ``1=1) UNION SELECT ... INTO`` or a side-effecting
            # function call would otherwise run unchecked on a read-only
            # connection. Guard it exactly like a query sent to execute().
            self._guard_stats_predicate(f"SELECT 1 FROM {qt}{where_sql}")

        # Discover the column's declared type so we know which numeric
        # aggregates to include. MIN/MAX/COUNT work everywhere; AVG and
        # STDDEV on a non-numeric column raise on most DBs.
        col_type_raw: str | None = None
        try:
            col_rows = await self._get_columns(table, schema)
            for row in col_rows:
                if row.get("column_name") == column:
                    col_type_raw = (row.get("data_type") or "").strip().lower()
                    break
        except Exception as e:
            logger.debug(
                "[analyze_column] _get_columns failed for %s.%s: %s",
                schema, table, e,
            )

        # Normalise parameterised types ("decimal(18,3)" → "decimal",
        # "varchar(100)" → "varchar", "timestamp(6)" → "timestamp") so
        # a dialect-reported "DECIMAL(18,3)" correctly matches the
        # `_NUMERIC_TYPES` set. Without this we'd silently treat every
        # parameterised numeric as non-numeric and skip AVG/STDDEV.
        col_type_base = (
            col_type_raw.split("(")[0].strip() if col_type_raw else None
        )
        is_numeric = bool(col_type_base and col_type_base in _NUMERIC_TYPES)
        is_date = bool(col_type_base and col_type_base in _DATE_TYPES)
        is_boolean = bool(col_type_base and col_type_base in _BOOLEAN_TYPES)

        # 1. Core aggregation — single row with all the stats.
        core_exprs = [
            "COUNT(*) AS row_count",
            f"COUNT({qc}) AS non_null_count",
            f"{self._distinct_count_expression(qc)} AS distinct_count",
        ]
        # MIN/MAX are meaningless for booleans, and PostgreSQL has no
        # ``min(boolean)`` — so skip them for boolean columns (min/max stay None).
        if not is_boolean:
            core_exprs.append(f"MIN({qc}) AS min_val")
            core_exprs.append(f"MAX({qc}) AS max_val")
        if is_numeric:
            core_exprs.append(f"{self._avg_expression(qc)} AS avg_val")
            core_exprs.append(f"{self._stddev_expression(qc)} AS stddev_val")

        core_query = (
            f"SELECT {', '.join(core_exprs)} FROM {qt}{where_sql}"
        )
        core_rows = await self._execute_stats_query(core_query)
        core = core_rows[0] if core_rows else {}

        row_count = int(core.get("row_count") or 0)
        non_null = int(core.get("non_null_count") or 0)
        distinct = int(core.get("distinct_count") or 0)
        null_count = max(row_count - non_null, 0)
        null_rate = (null_count / row_count) if row_count else 0.0
        cardinality_ratio = (distinct / row_count) if row_count else 0.0

        mean = core.get("avg_val") if is_numeric else None
        stddev = core.get("stddev_val") if is_numeric else None
        # Normalise Decimal → float for mean/stddev so the dict is JSON-safe.
        if mean is not None:
            try:
                mean = float(mean)
            except (TypeError, ValueError):
                pass
        if stddev is not None:
            try:
                stddev = float(stddev)
            except (TypeError, ValueError):
                pass

        inferred_type: str
        if is_numeric:
            inferred_type = "numeric"
        elif is_date:
            inferred_type = "datetime"
        elif col_type_raw:
            inferred_type = "string"
        else:
            inferred_type = "unknown"

        envelope: dict[str, Any] = {
            "row_count": row_count,
            "non_null_count": non_null,
            "null_count": null_count,
            "null_rate": null_rate,
            "distinct_count": distinct,
            "cardinality_ratio": cardinality_ratio,
            "min": core.get("min_val"),
            "max": core.get("max_val"),
            "mean": mean,
            "stddev": stddev,
            "top_values": None,
            "top_values_skipped_reason": None,
            "inferred_type": inferred_type,
            "schema_type": col_type_raw,
        }

        # 2. Top-N categorical values, with a short-circuit for high
        #    cardinality.  The agent gets a reason, not silence.
        card_threshold = top_n * 10
        if distinct == 0:
            envelope["top_values_skipped_reason"] = (
                "column has zero distinct values"
            )
        elif distinct > card_threshold:
            envelope["top_values_skipped_reason"] = (
                f"high cardinality ({distinct:,} distinct > threshold "
                f"{card_threshold:,}); top-N not informative — filter "
                f"with where_clause and re-run"
            )
        else:
            topn_query = (
                f"SELECT {self._cast_to_varchar(qc)} AS value, "
                f"COUNT(*) AS cnt FROM {qt}{where_sql} "
                f"GROUP BY {qc} ORDER BY cnt DESC "
                f"{self._limit_clause(top_n)}"
            )
            try:
                tn_rows = await self._execute_stats_query(topn_query)
                envelope["top_values"] = [
                    {"value": r.get("value"), "count": int(r.get("cnt") or 0)}
                    for r in tn_rows
                ]
            except Exception as e:  # noqa: BLE001
                # Keep the core envelope intact if top-N fails. Log with
                # enough context to find the call site; surface error
                # visibly in-band.
                logger.warning(
                    "[analyze_column] top-N failed for %s.%s.%s: %s",
                    schema, table, column, e,
                    exc_info=True,
                )
                envelope["top_values_skipped_reason"] = (
                    f"top-N query failed: {e.__class__.__name__}: {e}"
                )

        logger.debug(
            "[analyze_column] %s.%s.%s rows=%d null_rate=%.3f "
            "distinct=%d numeric=%s",
            schema, table, column, row_count, null_rate, distinct, is_numeric,
        )
        return envelope
