"""
Neo4j connector — wraps neo4j async driver with datalic-db-core unified interface.

Query language: Cypher (not SQL).
"""

from __future__ import annotations

import logging
import re
import time
from datetime import datetime, date, timedelta
from typing import Any

import neo4j
from neo4j import AsyncGraphDatabase

from datalic_db_core import (
    ColumnInfo,
    ColumnStats,
    DatabaseStats,
    ExplainResult,
    IndexInfo,
    QueryResponse,
    RunningQuery,
    SchemaResponse,
    classify_result_columns_sql,
    normalize_type,
)

from datalic_db_core.read_only import (
    READ_ONLY_ERROR_MSG,
    ReadOnlyViolationError,
)

from datalic_neo4j.read_guard import enforce_cypher_read_only
from datalic_neo4j.writeback import Neo4jWriteMixin

from datalic_neo4j.access_policy import Neo4jAccessPolicyMixin
from datalic_neo4j.vector_search import Neo4jVectorSearchMixin
from datalic_neo4j.prep import Neo4jPrepMixin
from datalic_neo4j.rowwrite import Neo4jRowWriteMixin
from datalic_neo4j.objects import (
    Neo4jObjectDDLMixin,
    Neo4jObjectListMixin,
    Neo4jObjectSearchMixin,
)


logger = logging.getLogger(__name__)

# Regex for safe Neo4j labels: alphanumeric + underscore only
_LABEL_RE = re.compile(r"^[A-Za-z_][A-Za-z0-9_]*$")


class Neo4jConnector(
    Neo4jWriteMixin,
    Neo4jRowWriteMixin,
    Neo4jPrepMixin,
    Neo4jObjectListMixin,
    Neo4jObjectDDLMixin,
    Neo4jObjectSearchMixin,
    Neo4jVectorSearchMixin,
    Neo4jAccessPolicyMixin,
):
    """Neo4j graph database connector with Cypher, explain, indexes, and constraints."""

    database_type = "neo4j"
    # The Cypher read guard db-core dispatches to for this dialect
    # (datalic_db_core.enforce_read_only_native); the vocabulary is this package's.
    read_only_guard = staticmethod(enforce_cypher_read_only)

    def __init__(self, config: dict[str, Any]) -> None:
        self.config = config
        self._driver: neo4j.AsyncDriver | None = None
        self._uri = config.get("uri", "bolt://localhost:7687")
        self._username = config.get("username", "neo4j")
        self._password = config.get("password", "")
        self._database = config.get("database", "neo4j")
        self._encrypted = config.get("encrypted")

    # --- Connection ---

    async def connect(self) -> None:
        if self._driver is not None:
            return
        kwargs: dict[str, Any] = {}
        if self._encrypted is not None:
            kwargs["encrypted"] = self._encrypted
        self._driver = AsyncGraphDatabase.driver(
            self._uri, auth=(self._username, self._password), **kwargs,
        )
        # Verify connectivity
        await self._driver.verify_connectivity()

    async def disconnect(self) -> None:
        if self._driver:
            await self._driver.close()
            self._driver = None

    async def test_connection(self) -> bool:
        try:
            if not self._driver:
                await self.connect()
            await self._driver.verify_connectivity()
            return True
        except Exception:
            return False

    # --- Internal helpers ---

    def _read_session(self, database: str | None = None) -> Any:
        """Open a session in the driver's READ access mode.

        Every read path uses this. On a cluster the driver routes it to a
        reader; a server that enforces access modes refuses a write the
        Cypher guard missed. Writes (row edits, write-back) open their own
        sessions and never come through here.
        """
        return self._driver.session(
            database=self._database if database is None else database,
            default_access_mode=neo4j.READ_ACCESS,
        )

    async def _run_query(self, cypher: str, **params: Any) -> list[dict]:
        """Run ``cypher`` in a read session; return each record as a dict.

        Values are returned as the driver produced them — a node stays a
        ``neo4j.graph.Node``, a relationship a ``Relationship`` — rather than
        through ``Result.data()``, which flattens graph values to bare property
        maps and drops their element ids, labels, types and endpoints. Callers
        that present rows run them through :meth:`_serialize_value`, which keeps
        that identity (``_id`` / ``_labels`` / ``_type`` / ``_start`` / ``_end``)
        so graph views can draw the nodes and edges they came from.
        """
        async with self._read_session() as session:
            result = await session.run(cypher, **params)
            return [dict(record.items()) async for record in result]

    def _guard_read(self, query: str) -> None:
        """Refuse ``query`` unless it is a provable read for this engine.

        The Bolt family's Cypher guard (any write clause or writing procedure
        anywhere in the query, fail closed). Memgraph overrides it with the
        guard that also knows Memgraph's own statements.
        """
        enforce_cypher_read_only(query)

    @staticmethod
    def _validate_label(label: str) -> str:
        if not _LABEL_RE.match(label):
            raise ValueError(f"Invalid label name: {label!r}")
        return label

    @staticmethod
    def _serialize_value(value: Any) -> Any:
        if value is None:
            return None
        if isinstance(value, neo4j.graph.Node):
            props = dict(value)
            props["_id"] = value.element_id
            props["_labels"] = sorted(value.labels)
            return {k: Neo4jConnector._serialize_value(v) for k, v in props.items()}
        if isinstance(value, neo4j.graph.Relationship):
            props = dict(value)
            props["_id"] = value.element_id
            props["_type"] = value.type
            props["_start"] = value.start_node.element_id if value.start_node else None
            props["_end"] = value.end_node.element_id if value.end_node else None
            return {k: Neo4jConnector._serialize_value(v) for k, v in props.items()}
        if isinstance(value, neo4j.graph.Path):
            return {
                "_nodes": [Neo4jConnector._serialize_value(n) for n in value.nodes],
                "_relationships": [Neo4jConnector._serialize_value(r) for r in value.relationships],
            }
        if isinstance(value, (datetime, date)):
            return value.isoformat()
        if isinstance(value, timedelta):
            return str(value)
        if isinstance(value, neo4j.time.Duration):
            return str(value)
        if isinstance(value, (neo4j.time.Date, neo4j.time.DateTime, neo4j.time.Time)):
            return value.isoformat()
        if isinstance(value, dict):
            return {k: Neo4jConnector._serialize_value(v) for k, v in value.items()}
        if isinstance(value, list):
            return [Neo4jConnector._serialize_value(v) for v in value]
        return value

    # --- Schema ---

    async def list_tables(self, schema: str | None = None) -> list[dict[str, Any]]:
        """List node labels with the contract ``{name, schema, fully_qualified}``.

        Neo4j has no logical schema — labels are top-level identifiers.
        ``schema`` is therefore None and ``fully_qualified`` equals ``name``,
        matching the contract for connectors without a logical scope.

        The string is ready to drop into a Cypher ``MATCH (n:`<label>`)``
        fragment — labels with reserved characters need backtick
        quoting in Cypher, but the contract surface stays bare since
        most labels are simple identifiers and Cypher's lexer handles
        bare names cleanly.
        """
        records = await self._run_query("CALL db.labels()")
        labels = sorted(r.get("label", r.get("name", "")) for r in records)
        return [
            {"name": label, "schema": None, "fully_qualified": label}
            for label in labels
        ]

    async def get_relationship_types(self) -> list[str]:
        records = await self._run_query("CALL db.relationshipTypes()")
        return sorted(r.get("relationshipType", r.get("name", "")) for r in records)

    async def describe_table(self, table: str, schema: str | None = None) -> SchemaResponse:
        """Sample nodes with the given label and extract property names/types."""
        label = self._validate_label(table)
        cypher = f"MATCH (n:`{label}`) RETURN n LIMIT 100"
        records = await self._run_query(cypher)

        field_info: dict[str, str] = {}
        for record in records:
            node = record.get("n", {})
            if isinstance(node, neo4j.graph.Node):
                node = dict(node)
            for key, value in node.items():
                if key.startswith("_"):
                    continue
                field_info[key] = _infer_type(value)

        columns = [
            ColumnInfo(
                name=name, data_type=normalize_type(native_type), native_type=native_type,
            )
            for name, native_type in sorted(field_info.items())
        ]

        # Get approximate count
        count = None
        try:
            count_records = await self._run_query(
                f"MATCH (n:`{label}`) RETURN count(n) AS cnt"
            )
            if count_records:
                count = count_records[0].get("cnt")
        except Exception:
            pass

        return SchemaResponse(
            name=table, database_type=self.database_type, columns=columns,
            row_count=count, table_type="LABEL",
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
            raise ValueError("Neo4j requires Cypher query strings")

        self._guard_read(query)

        # Page the result grid through the whole result, not just the first
        # page. Neo4j has no numeric OFFSET, but Cypher's SKIP is offset-
        # equivalent and cheap enough for a console. When a page is requested
        # the user's read query is wrapped in a CALL subquery and SKIP/LIMIT
        # (and an optional ORDER BY on a returned column) are applied to its
        # rows — composed here, not by a cross-dialect caller. The
        # default (no sort, first page) runs the query verbatim, byte-for-byte
        # as before.
        paged = bool(order_by) or int(offset) > 0
        to_run = (
            await self._paged_cypher(query, max_rows, order_by, order_dir, offset)
            if paged else query
        )

        start = time.perf_counter()
        records = await self._run_query(to_run)
        elapsed = int((time.perf_counter() - start) * 1000)

        rows = []
        for record in records[:max_rows]:
            rows.append({k: self._serialize_value(v) for k, v in record.items()})

        columns = list(rows[0].keys()) if rows else []

        return QueryResponse(
            columns=columns, rows=rows, row_count=len(rows),
            execution_time_ms=elapsed, database_type=self.database_type,
            query=query, query_type="cypher",
            truncated=len(records) > max_rows,
        )

    async def _paged_cypher(
        self, query: str, max_rows: int, order_by: str | None, order_dir: str, offset: int
    ) -> str:
        """The Cypher that runs for a paged / sorted read of ``query``.

        An async seam over :meth:`_compose_paged_cypher` so an engine that must
        ask the server something first (Memgraph needs the result's column
        names) can do so; Neo4j composes directly.
        """
        return self._compose_paged_cypher(query, max_rows, order_by, order_dir, offset)

    def _compose_paged_cypher(
        self, query: str, max_rows: int, order_by: str | None, order_dir: str, offset: int
    ) -> str:
        """Wrap a read query so SKIP/LIMIT (and an optional ORDER BY) page its
        rows. ``CALL {{ <q> }} RETURN *`` re-exports the inner query's returned
        columns, then the outer ``ORDER BY``/``SKIP``/``LIMIT`` pages them. The
        sort column is one of those returned column names; it is whitelisted via
        the same identifier check as a label and backtick-quoted. ``order_dir``
        is ``"asc"`` or ``"desc"``. One extra row is fetched beyond ``max_rows``
        so the caller can tell whether a further page exists (the ``truncated``
        flag), exactly as the unpaged path detects it by over-reading.
        """
        inner = query.strip().rstrip(";").strip()
        order_clause = ""
        if order_by:
            direction = (order_dir or "asc").lower()
            if direction not in ("asc", "desc"):
                raise ValueError(
                    f"unknown sort direction: {order_dir!r} (expected 'asc' or 'desc')"
                )
            col = self._validate_label(order_by)
            order_clause = f"ORDER BY `{col}` {direction.upper()} "
        fetch = int(max_rows) + 1
        return (
            f"CALL {{\n{inner}\n}}\n"
            f"RETURN *\n"
            f"{order_clause}SKIP {int(offset)} LIMIT {fetch}"
        )

    async def count_query(self, query: str | dict | list) -> int:
        """Exact row count of a query result (datalic_db_core.SupportsQueryCount).

        Turns the grid's paged "50+ rows" footer into an exact total. The user's
        read query is wrapped in a CALL subquery and counted with ``count(*)`` —
        composed here, not by a cross-dialect caller. An explicit
        ``LIMIT`` inside the query is respected (it bounds the subquery's rows).
        """
        if not isinstance(query, str):
            raise ValueError("Neo4j requires Cypher query strings")
        self._guard_read(query)
        inner = query.strip().rstrip(";").strip()
        records = await self._run_query(f"CALL {{\n{inner}\n}}\nRETURN count(*) AS c")
        return int(records[0]["c"]) if records else 0

    # --- Metadata ---

    async def get_version(self) -> str:
        records = await self._run_query(
            "CALL dbms.components() YIELD name, versions RETURN name, versions"
        )
        if records:
            name = records[0].get("name", "Neo4j")
            versions = records[0].get("versions", [])
            ver = versions[0] if versions else "unknown"
            return f"{name} {ver}"
        return "Neo4j (unknown version)"

    async def get_database_stats(self) -> DatabaseStats:
        version = await self.get_version()

        labels = await self.list_tables()

        extra: dict[str, Any] = {}
        try:
            rel_types = await self.get_relationship_types()
            extra["relationship_types"] = rel_types
        except Exception:
            pass

        try:
            count_records = await self._run_query(
                "MATCH (n) RETURN count(n) AS total_nodes"
            )
            if count_records:
                extra["total_nodes"] = count_records[0].get("total_nodes")
        except Exception:
            pass

        try:
            rel_count = await self._run_query(
                "MATCH ()-[r]->() RETURN count(r) AS total_rels"
            )
            if rel_count:
                extra["total_relationships"] = rel_count[0].get("total_rels")
        except Exception:
            pass

        return DatabaseStats(
            database_name=self._database,
            database_type=self.database_type,
            version=version,
            table_count=len(labels),
            extra=extra,
        )

    # --- EXPLAIN ---

    async def explain(self, query: str | dict | list, analyze: bool = False) -> ExplainResult:
        if not isinstance(query, str):
            raise ValueError("Neo4j requires Cypher query strings for EXPLAIN")

        # Security: validate query is read-only before passing to EXPLAIN/PROFILE
        # (PROFILE executes the query).
        self._guard_read(query)

        prefix = "PROFILE" if analyze else "EXPLAIN"
        cypher = f"{prefix} {query}"

        async with self._read_session() as session:
            result = await session.run(cypher)
            summary = await result.consume()

        plan = summary.plan if not analyze else summary.profile
        plan_text = _format_plan(plan) if plan else ""
        plan_dict = _plan_to_dict(plan) if plan else None

        return ExplainResult(
            plan_text=plan_text,
            plan_json=plan_dict,
        )

    # --- Indexes ---

    async def get_indexes(self, table: str, schema: str | None = None) -> list[IndexInfo]:
        records = await self._run_query("SHOW INDEXES")
        result = []
        for rec in records:
            labels = rec.get("labelsOrTypes", []) or []
            if table not in labels and labels:
                continue
            result.append(IndexInfo(
                name=rec.get("name", ""),
                table=table,
                columns=rec.get("properties", []) or [],
                index_type=rec.get("type", "BTREE").lower(),
                unique=rec.get("uniqueness", "NONUNIQUE") == "UNIQUE",
            ))
        return result

    # --- Constraints ---

    async def get_constraints(self, table: str | None = None) -> list[dict]:
        records = await self._run_query("SHOW CONSTRAINTS")
        result = []
        for rec in records:
            labels = rec.get("labelsOrTypes", []) or []
            if table and table not in labels:
                continue
            result.append({
                "name": rec.get("name", ""),
                "type": rec.get("type", ""),
                "entity_type": rec.get("entityType", ""),
                "labels": labels,
                "properties": rec.get("properties", []) or [],
            })
        return result

    # --- Running Queries ---

    async def get_running_queries(self) -> list[RunningQuery]:
        try:
            records = await self._run_query("SHOW TRANSACTIONS")
        except Exception:
            try:
                records = await self._run_query("CALL dbms.listQueries()")
            except Exception:
                return []

        result = []
        for rec in records:
            q = rec.get("currentQuery", rec.get("query", ""))
            if not q:
                continue
            elapsed = rec.get("elapsedTime", rec.get("elapsedTimeMillis"))
            if isinstance(elapsed, str):
                elapsed = 0
            result.append(RunningQuery(
                pid=str(rec.get("transactionId", rec.get("queryId", ""))),
                query=q,
                state=rec.get("status", "running"),
                duration_ms=elapsed or 0,
                user=rec.get("username", ""),
                database=rec.get("database", self._database),
            ))
        return result

    # --- Column Stats (Semantic Layer) ---

    async def get_column_stats(
        self, table: str, schema: str | None = None
    ) -> dict[str, ColumnStats]:
        """Get per-property statistics for a Neo4j label using Cypher queries."""
        label = self._validate_label(table)
        result: dict[str, ColumnStats] = {}

        # Total node count for this label
        try:
            count_records = await self._run_query(
                f"MATCH (n:`{label}`) RETURN count(n) AS cnt"
            )
            total_rows = count_records[0]["cnt"] if count_records else 0
        except Exception:
            return result

        if total_rows == 0:
            return result

        # Discover properties from a sample
        try:
            sample_records = await self._run_query(
                f"MATCH (n:`{label}`) WITH n LIMIT 200 "
                f"UNWIND keys(n) AS key RETURN DISTINCT key ORDER BY key"
            )
            properties = [r["key"] for r in sample_records]
        except Exception:
            return result

        for prop in properties:
            stats = ColumnStats(total_count=total_rows)

            try:
                # Distinct count, null count
                records = await self._run_query(
                    f"MATCH (n:`{label}`) "
                    f"WITH count(DISTINCT n.`{prop}`) AS dc, "
                    f"sum(CASE WHEN n.`{prop}` IS NULL THEN 1 ELSE 0 END) AS nc "
                    f"RETURN dc, nc"
                )
                if records:
                    stats.distinct_count = int(records[0]["dc"] or 0)
                    stats.null_count = int(records[0]["nc"] or 0)
                    stats.null_percentage = stats.null_count / total_rows if total_rows > 0 else 0
                    stats.is_unique = stats.distinct_count >= (total_rows - stats.null_count) * 0.99
                    stats.is_categorical = 0 < stats.distinct_count <= 50
            except Exception:
                pass

            # Min/max/avg for numeric properties
            try:
                records = await self._run_query(
                    f"MATCH (n:`{label}`) WHERE n.`{prop}` IS NOT NULL "
                    f"AND (n.`{prop}` IS :: INTEGER OR n.`{prop}` IS :: FLOAT) "
                    f"RETURN min(n.`{prop}`) AS mn, max(n.`{prop}`) AS mx, "
                    f"avg(toFloat(n.`{prop}`)) AS av"
                )
                if records and records[0]["mn"] is not None:
                    stats.min_value = records[0]["mn"]
                    stats.max_value = records[0]["mx"]
                    stats.avg_value = float(records[0]["av"]) if records[0]["av"] is not None else None
            except Exception:
                # Fallback without type check (older Neo4j)
                try:
                    records = await self._run_query(
                        f"MATCH (n:`{label}`) WHERE n.`{prop}` IS NOT NULL "
                        f"WITH n.`{prop}` AS val WHERE toFloat(val) IS NOT NULL "
                        f"RETURN min(val) AS mn, max(val) AS mx, avg(toFloat(val)) AS av"
                    )
                    if records and records[0]["mn"] is not None:
                        stats.min_value = self._serialize_value(records[0]["mn"])
                        stats.max_value = self._serialize_value(records[0]["mx"])
                        stats.avg_value = float(records[0]["av"]) if records[0]["av"] is not None else None
                except Exception:
                    pass

            # Top values for categorical
            if stats.is_categorical:
                try:
                    records = await self._run_query(
                        f"MATCH (n:`{label}`) WHERE n.`{prop}` IS NOT NULL "
                        f"RETURN toString(n.`{prop}`) AS val, count(*) AS cnt "
                        f"ORDER BY cnt DESC LIMIT 20"
                    )
                    if records:
                        stats.sample_values = [
                            {"value": r["val"], "count": int(r["cnt"]),
                             "pct": round(int(r["cnt"]) / total_rows * 100, 1) if total_rows > 0 else 0}
                            for r in records
                        ]
                except Exception:
                    pass

            result[prop] = stats

        return result

    # ------------------------------------------------------------------
    # analyze_column — single-property rich envelope
    # ------------------------------------------------------------------

    async def analyze_column(
        self,
        table: str,
        column: str,
        where_clause: str | None = None,
        top_n: int = 10,
        schema: str | None = None,
    ) -> dict[str, Any]:
        """Rich single-property metadata for the agent.

        ``table`` is the node label, ``column`` is the property name. The
        ``where_clause`` is a Cypher predicate (without WHERE) referencing
        the bound variable ``n``, e.g. ``n.status = 'active'``. The
        connector composes ``MATCH (n:Label) WHERE (<clause>) ...``.

        Returns the same envelope shape as the SQL implementation in
        ``datalic_db_core.sql_column_stats.BaseSQLColumnStatsMixin``.
        """
        label = self._validate_label(table)
        # Property names allow more characters than labels — the backtick
        # quoting on the Cypher side keeps us safe.
        if not isinstance(column, str) or not column or "`" in column:
            raise ValueError(f"invalid property name: {column!r}")
        if top_n < 1 or top_n > 100:
            raise ValueError(f"top_n must be in [1, 100]; got {top_n}")

        await self.connect()
        where_extra = f" AND ({where_clause})" if where_clause else ""
        match_clause = f"MATCH (n:`{label}`)"
        if where_clause:
            # Caller-written Cypher spliced into every profile query: a
            # predicate like ``true) CREATE (x) WITH n WHERE (true`` would add
            # a write clause. The read session alone is not enough — Memgraph
            # does not enforce Bolt's read access mode.
            self._guard_read(f"{match_clause} WHERE 1=1{where_extra} RETURN count(n)")

        # 1. Core aggregates: total, non-null, distinct, min, max, plus
        #    numeric-typed avg/stddev (separate query since `toFloat`
        #    on non-numeric values returns null and avg ignores nulls).
        try:
            core_records = await self._run_query(
                f"{match_clause} "
                f"WHERE 1=1{where_extra} "
                f"RETURN count(n) AS row_count, "
                f"count(n.`{column}`) AS non_null_count, "
                f"count(DISTINCT n.`{column}`) AS distinct_count, "
                f"min(n.`{column}`) AS min_val, "
                f"max(n.`{column}`) AS max_val"
            )
        except Exception as e:  # noqa: BLE001
            logger.warning(
                "[analyze_column] core query failed for %s.%s: %s",
                label, column, e, exc_info=True,
            )
            return {
                "row_count": 0, "non_null_count": 0, "null_count": 0,
                "null_rate": 0.0, "distinct_count": 0, "cardinality_ratio": 0.0,
                "min": None, "max": None, "mean": None, "stddev": None,
                "top_values": None,
                "top_values_skipped_reason": f"core query failed: {e}",
                "inferred_type": "unknown", "schema_type": None,
            }

        rec = core_records[0] if core_records else {}
        row_count = int(rec.get("row_count") or 0)
        non_null = int(rec.get("non_null_count") or 0)
        distinct = int(rec.get("distinct_count") or 0)
        null_count = max(row_count - non_null, 0)
        null_rate = (null_count / row_count) if row_count else 0.0
        cardinality_ratio = (distinct / row_count) if row_count else 0.0
        min_val = self._serialize_value(rec.get("min_val"))
        max_val = self._serialize_value(rec.get("max_val"))

        # 2. Numeric stats (best-effort — toFloat returns null for
        #    non-numeric values and aggregates skip nulls).
        mean: float | None = None
        stddev: float | None = None
        is_numeric = False
        try:
            num_records = await self._run_query(
                f"{match_clause} "
                f"WHERE n.`{column}` IS NOT NULL{where_extra} "
                f"WITH toFloat(n.`{column}`) AS v "
                f"WHERE v IS NOT NULL "
                f"RETURN avg(v) AS mean_val, stDev(v) AS stddev_val, "
                f"count(v) AS numeric_count"
            )
            if num_records:
                nrec = num_records[0]
                numeric_count = int(nrec.get("numeric_count") or 0)
                # Treat the property as numeric when ≥80% of non-null
                # values cast cleanly. Below that the column is mixed
                # and avg/stddev would be misleading.
                if non_null > 0 and numeric_count >= 0.8 * non_null:
                    is_numeric = True
                    mv = nrec.get("mean_val")
                    sv = nrec.get("stddev_val")
                    mean = float(mv) if mv is not None else None
                    stddev = float(sv) if sv is not None else None
        except Exception as e:  # noqa: BLE001
            logger.debug(
                "[analyze_column] numeric query failed for %s.%s: %s",
                label, column, e,
            )

        if is_numeric:
            inferred_type = "numeric"
        elif isinstance(min_val, str) or isinstance(max_val, str):
            inferred_type = "string"
        elif min_val is None and max_val is None:
            inferred_type = "unknown"
        else:
            inferred_type = "mixed"

        envelope: dict[str, Any] = {
            "row_count": row_count,
            "non_null_count": non_null,
            "null_count": null_count,
            "null_rate": null_rate,
            "distinct_count": distinct,
            "cardinality_ratio": cardinality_ratio,
            "min": min_val,
            "max": max_val,
            "mean": mean,
            "stddev": stddev,
            "top_values": None,
            "top_values_skipped_reason": None,
            "inferred_type": inferred_type,
            "schema_type": None,
        }

        # 3. Top-N — same threshold rule as the SQL mixin.
        card_threshold = top_n * 10
        if distinct == 0:
            envelope["top_values_skipped_reason"] = (
                "property has zero distinct non-null values"
            )
        elif distinct > card_threshold:
            envelope["top_values_skipped_reason"] = (
                f"high cardinality ({distinct:,} distinct > threshold "
                f"{card_threshold:,}); top-N not informative — filter "
                f"with where_clause and re-run"
            )
        else:
            try:
                top_records = await self._run_query(
                    f"{match_clause} "
                    f"WHERE n.`{column}` IS NOT NULL{where_extra} "
                    f"RETURN toString(n.`{column}`) AS value, "
                    f"count(*) AS cnt "
                    f"ORDER BY cnt DESC LIMIT {int(top_n)}"
                )
                envelope["top_values"] = [
                    {"value": r.get("value"), "count": int(r.get("cnt") or 0)}
                    for r in top_records
                ]
            except Exception as e:  # noqa: BLE001
                logger.warning(
                    "[analyze_column] top-N failed for %s.%s: %s",
                    label, column, e, exc_info=True,
                )
                envelope["top_values_skipped_reason"] = (
                    f"top-N query failed: {e.__class__.__name__}: {e}"
                )

        logger.debug(
            "[analyze_column] neo4j %s.%s rows=%d null_rate=%.3f "
            "distinct=%d numeric=%s",
            label, column, row_count, null_rate, distinct, is_numeric,
        )
        return envelope

    # --- Sample ---

    async def sample(self, table: str, limit: int = 5) -> QueryResponse:
        label = self._validate_label(table)
        cypher = f"MATCH (n:`{label}`) RETURN n LIMIT {int(limit)}"
        return await self.execute(cypher, max_rows=limit)

    async def read_rows(
        self, table: str, limit: int, offset: int = 0,
        order_by: str | None = None, order_dir: str = "asc",
    ) -> QueryResponse:
        """Deterministic offset read (datalic_db_core.SupportsRowRead).

        sample() with SKIP so the data-preview grid can page through all nodes
        of the label instead of re-showing the first page. The label is
        whitelisted via _validate_label; limit/offset are int-cast literals.

        When ``order_by`` is given the grid sorts by that node property; the
        ORDER BY clause is composed here (not by a cross-dialect caller)
        and inserted before SKIP. The property name is whitelisted via
        the same _validate_label check as the label and backtick-quoted as
        ``n.`prop``` so Cypher reads it as a property access. ``order_dir`` is
        ``"asc"`` or ``"desc"``.
        """
        label = self._validate_label(table)
        order_clause = ""
        if order_by:
            direction = (order_dir or "asc").lower()
            if direction not in ("asc", "desc"):
                raise ValueError(
                    f"unknown sort direction: {order_dir!r} (expected 'asc' or 'desc')"
                )
            prop = self._validate_label(order_by)
            order_clause = f"ORDER BY n.`{prop}` {direction.upper()} "
        cypher = (
            f"MATCH (n:`{label}`) RETURN n "
            f"{order_clause}SKIP {int(offset)} LIMIT {int(limit)}"
        )
        return await self.execute(cypher, max_rows=limit)

    async def count_rows(self, table: str, schema: str | None = None) -> int:
        """Exact node count for a label (datalic_db_core.SupportsRowCount).

        Pairs with read_rows so the browse grid shows the full label total
        alongside the current page. The label is whitelisted via _validate_label.
        """
        label = self._validate_label(table)
        records = await self._run_query(
            f"MATCH (n:`{label}`) RETURN count(n) AS c"
        )
        return int(records[0]["c"]) if records else 0

    # ------------------------------------------------------------------
    # cohort_first_seen / repeat_purchase
    # ------------------------------------------------------------------

    async def cohort_first_seen(
        self,
        table: str,
        id_column: str,
        time_column: str,
    ) -> list[dict[str, Any]]:
        label = self._validate_label(table)
        if not isinstance(id_column, str) or "`" in id_column:
            raise ValueError(f"invalid id_column: {id_column!r}")
        if not isinstance(time_column, str) or "`" in time_column:
            raise ValueError(f"invalid time_column: {time_column!r}")
        await self.connect()
        records = await self._run_query(
            f"MATCH (n:`{label}`) "
            f"WHERE n.`{id_column}` IS NOT NULL "
            f"AND n.`{time_column}` IS NOT NULL "
            f"WITH n.`{id_column}` AS id, "
            f"min(n.`{time_column}`) AS first_seen "
            f"RETURN id, first_seen"
        )
        return [
            {
                "id": self._serialize_value(r.get("id")),
                "first_seen": self._serialize_value(r.get("first_seen")),
            }
            for r in records
        ]

    async def repeat_purchase(
        self,
        table: str,
        id_column: str,
        time_column: str,
    ) -> dict[str, Any]:
        label = self._validate_label(table)
        if not isinstance(id_column, str) or "`" in id_column:
            raise ValueError(f"invalid id_column: {id_column!r}")
        if not isinstance(time_column, str) or "`" in time_column:
            raise ValueError(f"invalid time_column: {time_column!r}")
        await self.connect()

        # Pull per-id (min, max). Bucket in Python — Cypher's date
        # arithmetic varies across Neo4j versions.
        records = await self._run_query(
            f"MATCH (n:`{label}`) "
            f"WHERE n.`{id_column}` IS NOT NULL "
            f"AND n.`{time_column}` IS NOT NULL "
            f"WITH n.`{id_column}` AS id, "
            f"min(n.`{time_column}`) AS mn, "
            f"max(n.`{time_column}`) AS mx "
            f"RETURN id, mn, mx"
        )
        if not records:
            return {
                "cohort_periods": [],
                "cohort_sizes": {},
                "repeat_rate_by_period": {},
            }
        from datetime import date as _date, datetime as _dt

        def _to_dt(v: Any) -> Any:
            v = self._serialize_value(v)
            if isinstance(v, str):
                try:
                    return _dt.fromisoformat(v.replace("Z", "+00:00"))
                except Exception:
                    return v
            return v

        mins = [_to_dt(r.get("mn")) for r in records]
        valid = [m for m in mins if isinstance(m, (_dt, _date))]
        period = "quarter"
        if valid:
            try:
                span = (max(valid) - min(valid)).days
                if span <= 31 * 6:
                    period = "month"
                elif span >= 365 * 4:
                    period = "year"
            except Exception:
                pass

        def _label(t: Any) -> str:
            if t is None:
                return "(unknown)"
            if isinstance(t, (_dt, _date)):
                if period == "year":
                    return f"{t.year}"
                if period == "month":
                    return f"{t.year}-{t.month:02d}"
                q = (t.month - 1) // 3 + 1
                return f"{t.year}-Q{q}"
            return str(t)

        cohort_sizes: dict[str, int] = {}
        cohort_returned: dict[str, int] = {}
        for r in records:
            mn = _to_dt(r.get("mn"))
            mx = _to_dt(r.get("mx"))
            label_str = _label(mn)
            cohort_sizes[label_str] = cohort_sizes.get(label_str, 0) + 1
            try:
                if mn is not None and mx is not None and mx > mn:
                    cohort_returned[label_str] = (
                        cohort_returned.get(label_str, 0) + 1
                    )
            except TypeError:
                pass

        cohort_periods = sorted(cohort_sizes.keys())
        rate_by_period = {
            l: (
                cohort_returned.get(l, 0) / cohort_sizes[l]
                if cohort_sizes[l] else 0.0
            )
            for l in cohort_periods
        }
        return {
            "cohort_periods": cohort_periods,
            "cohort_sizes": cohort_sizes,
            "repeat_rate_by_period": rate_by_period,
            "period": period,
        }

    # ------------------------------------------------------------------
    # Chart-axis classification. This
    # backend has no `_id`-style group-key convention that diverges
    # from SQL — Cypher / DynamoDB / Redis / InfluxDB result columns
    # follow the same identifier/metric/axis split. Delegate to the
    # SQL default; override later if a dialect-specific case appears.
    # ------------------------------------------------------------------

    def classify_result_columns(
        self,
        columns: list,
        rows: list,
    ):
        """Delegate to the SQL-family default."""
        return classify_result_columns_sql(columns, rows)

    def enforce_read_only(self, query: str) -> None:
        """Block destructive Cypher on read-only.

        Cypher mutation keywords: CREATE, DELETE, DETACH DELETE, SET,
        REMOVE, MERGE, LOAD CSV. Plus APOC mutating procedures
        (apoc.create.*, apoc.refactor.*, apoc.cypher.doIt, periodic
        iterate with mutations) and DBMS admin procedures.
        """
        if _NEO4J_DESTRUCTIVE_REGEX.search(query):
            raise ReadOnlyViolationError(READ_ONLY_ERROR_MSG)
        if _NEO4J_APOC_MUTATING_REGEX.search(query):
            raise ReadOnlyViolationError(READ_ONLY_ERROR_MSG)
        if _NEO4J_DBMS_REGEX.search(query):
            raise ReadOnlyViolationError(READ_ONLY_ERROR_MSG)
        # The keyword lists above are kept verbatim; the family guard adds
        # FOREACH / DROP, writing procedures and the fail-closed shapes.
        self._guard_read(query)

    async def introspect_scope(self) -> dict:
        """Returns Neo4j databases (multi-database since 4.x).

        Filters system DB. Returns labels as the cross-dialect "table"
        analog — they're the typed nodes a user queries.
        """
        await self.connect()
        databases: list[dict[str, Any]] = []
        objects: list[dict[str, Any]] = []
        try:
            async with self._read_session(database="system") as session:
                result = await session.run("SHOW DATABASES")
                async for record in result:
                    db_name = record.get("name", "")
                    if not db_name or db_name == "system":
                        continue
                    databases.append({
                        "name": db_name,
                        "schema_count": 1,
                        "table_count": 0,
                    })
        except Exception as e:
            logger.warning("introspect_scope failed: %s", e, exc_info=True)
        return {"databases": databases, "objects": objects}


import re as _re  # noqa: E402

_NEO4J_DESTRUCTIVE_REGEX = _re.compile(
    r"\b(?:CREATE|DELETE|DETACH\s+DELETE|SET|REMOVE|MERGE|LOAD\s+CSV)\b",
    _re.IGNORECASE,
)
_NEO4J_APOC_MUTATING_REGEX = _re.compile(
    r"\bapoc\.(?:create|refactor|merge|periodic\.iterate|cypher\.doIt|cypher\.runWrite|nodes\.delete|relationships\.delete)\b",
    _re.IGNORECASE,
)
_NEO4J_DBMS_REGEX = _re.compile(
    r"\b(?:CREATE\s+(?:USER|ROLE)|GRANT\s+ROLE|DROP\s+(?:USER|ROLE)|dbms\.security)\b",
    _re.IGNORECASE,
)


# --- Helpers ---

def _infer_type(value: Any) -> str:
    if isinstance(value, bool):
        return "boolean"
    if isinstance(value, int):
        return "integer"
    if isinstance(value, float):
        return "double"
    if isinstance(value, str):
        return "string"
    if isinstance(value, (datetime, date)):
        return "datetime"
    if isinstance(value, list):
        return "array"
    if isinstance(value, dict):
        return "object"
    return "unknown"


def _format_plan(plan: Any, indent: int = 0) -> str:
    if plan is None:
        return ""
    prefix = "  " * indent
    lines = [f"{prefix}{plan.operator_type}"]
    args = getattr(plan, "arguments", {}) or {}
    for k, v in args.items():
        lines.append(f"{prefix}  {k}: {v}")
    for child in getattr(plan, "children", []) or []:
        lines.append(_format_plan(child, indent + 1))
    return "\n".join(lines)


def _plan_to_dict(plan: Any) -> dict:
    if plan is None:
        return {}
    result: dict[str, Any] = {
        "operator": plan.operator_type,
        "arguments": dict(getattr(plan, "arguments", {}) or {}),
    }
    children = getattr(plan, "children", []) or []
    if children:
        result["children"] = [_plan_to_dict(c) for c in children]
    return result
