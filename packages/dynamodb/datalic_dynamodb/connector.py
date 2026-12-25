"""
DynamoDB connector — wraps aioboto3 with datalic-db-core interface.


Enhanced with: awslabs/mcp (dynamodb-mcp-server)
"""

from __future__ import annotations

import json
import logging
import time
from decimal import Decimal
from typing import Any

from datalic_db_core import (
    ColumnInfo,
    ColumnStats,
    DatabaseStats,
    IndexInfo,
    QueryResponse,
    SchemaResponse,
    TableStats,
    classify_result_columns_sql,
    normalize_type,
)
from datalic_db_core.security import validate_identifier, enforce_read_only

from datalic_db_core.read_only import (
    READ_ONLY_ERROR_MSG,
    ReadOnlyViolationError,
    is_destructive_sql,
)

from datalic_dynamodb.writeback import DynamoDbWriteMixin

from datalic_dynamodb.authoring import AUTHORING_GUIDANCE
from datalic_dynamodb.access_policy import DynamoDbAccessPolicyMixin
from datalic_dynamodb.prep import DynamoDbPrepMixin
from datalic_dynamodb.objects import DynamoDBObjectDDLMixin, DynamoDBObjectListMixin
from datalic_dynamodb.rowwrite import DynamodbRowWriteMixin


logger = logging.getLogger(__name__)

DYNAMODB_TYPE_MAP = {
    "S": "string", "N": "number", "B": "binary", "BOOL": "boolean",
    "NULL": "null", "L": "array", "M": "json", "SS": "array",
    "NS": "array", "BS": "array",
}


#: How many service pages one ``execute()`` call may read to fill ``max_rows``.
#: DynamoDB ends a page at 1 MB of data read, and a filtered Scan / PartiQL
#: statement can return a page with few (or no) matches yet more to read — so
#: one call often held far fewer than ``max_rows`` items while more matched.
#: A result computed from such a page (a count, a breakdown) silently counted
#: only its first items. The loop is bounded by the caller's ``max_rows`` and by
#: this page budget; past either, ``next_cursor`` still says more rows remain.
MAX_FILL_PAGES = 20


#: DynamoDB ``KeySchema`` key types → the role ``describe_table`` reports.
_DDB_KEY_ROLE: dict[str, str] = {"HASH": "partition key", "RANGE": "sort key"}


#: The most items ``read_rows`` scans to sort a table (DynamoDB cannot sort a Scan itself).
SORT_SCAN_MAX = 10_000


def _sort_key(v: Any) -> tuple[int, Any]:
    """A key that orders mixed DynamoDB values without comparing unlike types (numbers, then text, then the rest)."""
    if isinstance(v, bool):
        return (2, str(v))
    if isinstance(v, (int, float)) or type(v).__name__ == "Decimal":
        return (0, v)
    if isinstance(v, str):
        return (1, v)
    return (2, str(v))


class DynamoDBConnector(
    DynamoDbWriteMixin,
    DynamoDbPrepMixin,
    DynamoDBObjectListMixin,
    DynamoDBObjectDDLMixin,
    DynamodbRowWriteMixin,
    DynamoDbAccessPolicyMixin,
):
    """Amazon DynamoDB connector with scan, query, and PartiQL."""

    database_type = "dynamodb"
    # Query-writing note db-core hands the query author for this dialect
    # (datalic_db_core.authoring_guidance); the text is this connector's.
    authoring_guidance = AUTHORING_GUIDANCE
    # PartiQL for DynamoDB has no GROUP BY, COUNT, SUM or AVG: a query can only
    # list items. db-core's query_aggregates() reads this so the engine fetches
    # the listing and computes a count / total / breakdown itself, instead of
    # showing the raw items as the answer to "how many … per …".
    query_aggregates = False
    # A DynamoDB object is a single table name — no database, no schema. The
    # access policy keys a grant on the object name alone and rejects a grant
    # authored with a schema.
    OBJECT_REF_LEVELS = 1

    def __init__(self, config: dict[str, Any]) -> None:
        self.config = config
        self._session = None
        self._client = None
        self._resource = None
        self._region = config.get("region", "us-east-1")

    async def connect(self) -> None:
        if self._client is not None:
            return
        import aioboto3
        self._session = aioboto3.Session(
            region_name=self._region,
            aws_access_key_id=self.config.get("access_key") or self.config.get("aws_access_key_id"),
            aws_secret_access_key=self.config.get("secret_key") or self.config.get("aws_secret_access_key"),
        )
        endpoint = self.config.get("endpoint_url")
        kwargs = {"endpoint_url": endpoint} if endpoint else {}
        self._client = await self._session.client("dynamodb", **kwargs).__aenter__()
        self._resource = await self._session.resource("dynamodb", **kwargs).__aenter__()

    async def disconnect(self) -> None:
        if self._client:
            await self._client.__aexit__(None, None, None)
            self._client = None
        if self._resource:
            await self._resource.__aexit__(None, None, None)
            self._resource = None

    async def test_connection(self) -> bool:
        try:
            if not self._client:
                await self.connect()
            await self._client.list_tables(Limit=1)
            return True
        except Exception:
            return False

    async def list_tables(
        self, schema: str | None = None,
    ) -> list[dict[str, Any]]:
        """List tables with the contract ``{name, schema, fully_qualified}``.

        DynamoDB has no logical schema — tables are top-level
        identifiers scoped by AWS account / region (not by a logical
        schema). ``schema`` is None and ``fully_qualified`` equals
        ``name``, matching the contract for connectors without a
        logical scope.
        """
        names: list[str] = []
        last_key = None
        while True:
            kwargs = {}
            if last_key:
                kwargs["ExclusiveStartTableName"] = last_key
            resp = await self._client.list_tables(**kwargs)
            names.extend(resp.get("TableNames", []))
            last_key = resp.get("LastEvaluatedTableName")
            if not last_key:
                break
        return [
            {"name": n, "schema": None, "fully_qualified": n}
            for n in sorted(names)
        ]

    async def describe_table(self, table: str, schema: str | None = None) -> SchemaResponse:
        validate_identifier(table, "table name")
        resp = await self._client.describe_table(TableName=table)
        info = resp["Table"]

        columns = []
        # Key schema. A DynamoDB primary key is a partition (HASH) key plus an
        # optional sort (RANGE) key; reads need to know which is which (a Query
        # must pin the partition key and may range over the sort key), so each
        # key attribute says its role and the key attributes come first,
        # partition before sort.
        attr_types = {a["AttributeName"]: a["AttributeType"] for a in info.get("AttributeDefinitions", [])}
        key_roles = {
            k["AttributeName"]: _DDB_KEY_ROLE.get(k.get("KeyType", ""), "key")
            for k in info.get("KeySchema", [])
        }
        role_rank = {"partition key": 0, "sort key": 1}

        ordered = sorted(
            attr_types.items(),
            key=lambda kv: (role_rank.get(key_roles.get(kv[0], ""), 2), list(attr_types).index(kv[0])),
        )
        for attr_name, attr_type in ordered:
            role = key_roles.get(attr_name)
            columns.append(ColumnInfo(
                name=attr_name,
                data_type=normalize_type(DYNAMODB_TYPE_MAP.get(attr_type, "unknown")),
                native_type=attr_type,
                primary_key=role is not None,
                nullable=role is None,
                description=role,
            ))

        # Infer additional columns from a sample scan
        try:
            scan = await self._client.scan(TableName=table, Limit=10)
            for item in scan.get("Items", []):
                for key, val in item.items():
                    if not any(c.name == key for c in columns):
                        type_key = list(val.keys())[0] if val else "S"
                        columns.append(ColumnInfo(
                            name=key,
                            data_type=normalize_type(DYNAMODB_TYPE_MAP.get(type_key, "unknown")),
                            native_type=type_key,
                        ))
        except Exception as e:  # noqa: BLE001 — the key columns are still returned
            logger.warning(
                "[describe_table] sample scan of %s failed: %s", table, e, exc_info=True,
            )

        return SchemaResponse(
            name=table, database_type="dynamodb", columns=columns,
            row_count=info.get("ItemCount"), table_type="TABLE",
        )

    async def execute_query(self, *args, **kwargs):
        """Legacy alias for :meth:`execute`, the db-core standard method name.

        Some callers use the older ``execute_query`` name; keep both so
        neither path breaks. Delegates verbatim — same args, same result.
        """
        return await self.execute(*args, **kwargs)

    async def execute(
        self, query: str | dict | list, max_rows: int = 1000, timeout_seconds: int | None = None,
        cursor: str | None = None,
    ) -> QueryResponse:
        """Run a PartiQL statement or a Scan/Query dict and return one page.

        ``cursor`` pages the result. DynamoDB has no numeric offset — a Scan
        hands back a ``LastEvaluatedKey`` and PartiQL a ``NextToken`` — so the
        grid threads that opaque token: the returned
        :attr:`QueryResponse.next_cursor` is fed back here as ``cursor`` to fetch
        the next page. The first page passes no token. A present next_cursor
        (not the page being full) is the accurate "more rows" signal, since a
        filtered Scan can return fewer items than the Limit yet still continue.
        """
        start = time.perf_counter()

        if isinstance(query, str):
            # PartiQL
            enforce_read_only(query)
            rows, next_cursor = await self._execute_partiql(query, max_rows, cursor)
        elif isinstance(query, dict):
            # Scan or Query
            rows, next_cursor = await self._execute_scan(query, max_rows, cursor)
        else:
            raise ValueError("DynamoDB requires PartiQL string or scan/query dict")

        elapsed = int((time.perf_counter() - start) * 1000)
        data = [_deserialize_item(r) for r in rows]
        columns = list(data[0].keys()) if data else []

        return QueryResponse(
            columns=columns, rows=data, row_count=len(data),
            execution_time_ms=elapsed, database_type="dynamodb",
            query=str(query), truncated=next_cursor is not None,
            next_cursor=next_cursor,
        )

    async def _execute_partiql(
        self, statement: str, max_rows: int, cursor: str | None = None
    ) -> tuple[list[dict], str | None]:
        items: list[dict] = []
        token = cursor
        for _ in range(MAX_FILL_PAGES):
            kwargs: dict[str, Any] = {"Statement": statement, "Limit": max_rows - len(items)}
            if token:
                kwargs["NextToken"] = token
            resp = await self._client.execute_statement(**kwargs)
            items.extend(resp.get("Items", []))
            # PartiQL's NextToken is already an opaque string — pass it through.
            token = resp.get("NextToken")
            if not token or len(items) >= max_rows:
                break
        return items, token

    async def _execute_scan(
        self, params: dict, max_rows: int, cursor: str | None = None
    ) -> tuple[list[dict], str | None]:
        # Reject empty / missing TableName explicitly. boto3 raises on
        # an empty TableName, but its message is generic — the agent
        # gets a clearer recovery path from this error instead.
        table_name = params.get("TableName") or params.get("table")
        if not table_name or not str(table_name).strip():
            raise ValueError(
                "DynamoDB queries must specify a table. Pass it as "
                '`TableName` in the query dict: '
                '{"TableName": "orders", "FilterExpression": "...", '
                '"ExpressionAttributeValues": {...}}.'
            )
        filter_expr = params.get("FilterExpression")
        kwargs: dict[str, Any] = {"TableName": table_name, "Limit": max_rows}
        if filter_expr:
            kwargs["FilterExpression"] = filter_expr
            if "ExpressionAttributeValues" in params:
                kwargs["ExpressionAttributeValues"] = params["ExpressionAttributeValues"]
        # LastEvaluatedKey is a typed-attribute dict; we ship it to the grid
        # as a JSON string and decode it back into ExclusiveStartKey here.
        start_key = json.loads(cursor) if cursor else None
        items: list[dict] = []
        for _ in range(MAX_FILL_PAGES):
            kwargs["Limit"] = max_rows - len(items)
            if start_key:
                kwargs["ExclusiveStartKey"] = start_key
            resp = await self._client.scan(**kwargs)
            items.extend(resp.get("Items", []))
            start_key = resp.get("LastEvaluatedKey")
            if not start_key or len(items) >= max_rows:
                break
        next_cursor = json.dumps(start_key) if start_key else None
        return items, next_cursor

    async def get_version(self) -> str:
        return "Amazon DynamoDB"

    async def get_database_stats(self) -> DatabaseStats:
        tables = await self.list_tables()
        total_size = 0
        for t in tables[:50]:  # Limit to avoid too many API calls
            try:
                resp = await self._client.describe_table(TableName=t["name"])
                total_size += resp["Table"].get("TableSizeBytes", 0)
            except Exception:
                pass

        return DatabaseStats(
            database_name=self._region, database_type="dynamodb",
            version="Amazon DynamoDB",
            total_size=_fmt(total_size), total_size_bytes=total_size,
            table_count=len(tables),
        )

    async def get_indexes(self, table: str, schema: str | None = None) -> list[IndexInfo]:
        validate_identifier(table, "table name")
        resp = await self._client.describe_table(TableName=table)
        info = resp["Table"]
        result = []

        # Global Secondary Indexes
        for gsi in info.get("GlobalSecondaryIndexes", []):
            cols = [k["AttributeName"] for k in gsi.get("KeySchema", [])]
            result.append(IndexInfo(
                name=gsi["IndexName"], table=table, columns=cols,
                index_type="gsi", unique=False,
            ))

        # Local Secondary Indexes
        for lsi in info.get("LocalSecondaryIndexes", []):
            cols = [k["AttributeName"] for k in lsi.get("KeySchema", [])]
            result.append(IndexInfo(
                name=lsi["IndexName"], table=table, columns=cols,
                index_type="lsi", unique=False,
            ))

        return result

    async def get_table_stats(self, table: str, schema: str | None = None) -> TableStats:
        validate_identifier(table, "table name")
        resp = await self._client.describe_table(TableName=table)
        info = resp["Table"]
        size = info.get("TableSizeBytes", 0)
        return TableStats(
            name=table, row_count=info.get("ItemCount"),
            total_size=_fmt(size), total_size_bytes=size,
            extra={
                "billing_mode": info.get("BillingModeSummary", {}).get("BillingMode", "PAY_PER_REQUEST"),
                "status": info.get("TableStatus"),
                "gsi_count": len(info.get("GlobalSecondaryIndexes", [])),
            },
        )

    async def sample(self, table: str, limit: int = 5) -> QueryResponse:
        return await self.execute({"TableName": table}, max_rows=limit)

    async def read_rows(self, table: str, limit: int, offset: int = 0, order_by: str | None = None,
                        order_dir: str = "asc") -> QueryResponse:
        """Deterministic read (datalic_db_core.SupportsRowRead).

        Pages the table with ``LastEvaluatedKey`` until it has
        ``offset + limit`` items, then returns the requested slice — so a
        data diff reads every item of a small table instead of a single Scan
        page. The loop is bounded by the caller's ``limit``; a full-table
        Scan still costs RCU, so this is a deliberate, caller-requested read.

        A Scan has no order, so ``order_by`` (a Data-grid column sort) reads
        the whole table, up to :data:`SORT_SCAN_MAX` items, and sorts it here
        (items without the attribute last). A larger table is refused with a
        message rather than sorted partially.
        """
        validate_identifier(table, "table name")
        await self.connect()
        want = max(0, int(offset)) + max(1, int(limit))
        cap = SORT_SCAN_MAX if order_by else want
        raw_items: list[dict[str, Any]] = []
        kwargs: dict[str, Any] = {"TableName": table, "Limit": min(cap, 1000)}
        more = False
        while len(raw_items) < cap:
            resp = await self._client.scan(**kwargs)
            raw_items.extend(resp.get("Items", []))
            lek = resp.get("LastEvaluatedKey")
            more = bool(lek)
            if not lek:
                break
            kwargs["ExclusiveStartKey"] = lek
        items = [_deserialize_item(it) for it in raw_items]
        if order_by:
            if more or len(items) > SORT_SCAN_MAX:
                raise ValueError(f"DynamoDB cannot sort a table this large (over {SORT_SCAN_MAX} items); "
                                 "query it with a key condition instead")
            present = [it for it in items if it.get(order_by) is not None]
            missing = [it for it in items if it.get(order_by) is None]
            present.sort(key=lambda it: _sort_key(it[order_by]), reverse=(order_dir or "asc").lower() == "desc")
            items = present + missing
        page = items[int(offset):int(offset) + int(limit)]
        columns = list(page[0].keys()) if page else []
        return QueryResponse(
            columns=columns, rows=page, row_count=len(page),
            database_type="dynamodb",
        )

    async def count_rows(self, table: str, schema: str | None = None) -> int:
        """Exact row count (datalic_db_core.SupportsRowCount).

        Pairs with read_rows so the browse grid shows the full table total.
        Runs a paginated Scan with ``Select="COUNT"``, following
        ``LastEvaluatedKey`` and summing each page's ``Count``. This is an
        exact count, deliberately preferred over DescribeTable's ``ItemCount``
        estimate (which DynamoDB only refreshes roughly every six hours and so
        lags behind recent writes). A full Scan costs RCU, so this is a
        deliberate, caller-requested read.
        """
        validate_identifier(table, "table name")
        await self.connect()
        total = 0
        kwargs: dict[str, Any] = {"TableName": table, "Select": "COUNT"}
        while True:
            resp = await self._client.scan(**kwargs)
            total += int(resp.get("Count", 0))
            lek = resp.get("LastEvaluatedKey")
            if not lek:
                break
            kwargs["ExclusiveStartKey"] = lek
        return total

    async def count_query(self, query: str | dict | list) -> int:
        """Exact row count of a query result (datalic_db_core.SupportsQueryCount).

        Turns the grid's paged footer into an exact total. A Scan/Query dict is
        counted with ``Select="COUNT"`` and the same FilterExpression, paging
        ``LastEvaluatedKey`` and summing each page's ``Count`` (mirrors
        count_rows). A PartiQL statement has no aggregate form, so its result is
        counted by paging ``NextToken`` and summing each page's item count. Both
        are full reads that cost RCU — a deliberate, caller-requested count.
        """
        await self.connect()
        if isinstance(query, dict):
            table_name = query.get("TableName") or query.get("table")
            if not table_name or not str(table_name).strip():
                raise ValueError(
                    "DynamoDB count needs a table — pass `TableName` in the query dict."
                )
            kwargs: dict[str, Any] = {"TableName": table_name, "Select": "COUNT"}
            filter_expr = query.get("FilterExpression")
            if filter_expr:
                kwargs["FilterExpression"] = filter_expr
                if "ExpressionAttributeValues" in query:
                    kwargs["ExpressionAttributeValues"] = query["ExpressionAttributeValues"]
            total = 0
            while True:
                resp = await self._client.scan(**kwargs)
                total += int(resp.get("Count", 0))
                lek = resp.get("LastEvaluatedKey")
                if not lek:
                    break
                kwargs["ExclusiveStartKey"] = lek
            return total
        if isinstance(query, str):
            enforce_read_only(query)
            total = 0
            stmt_kwargs: dict[str, Any] = {"Statement": query}
            while True:
                resp = await self._client.execute_statement(**stmt_kwargs)
                total += len(resp.get("Items", []))
                tok = resp.get("NextToken")
                if not tok:
                    break
                stmt_kwargs["NextToken"] = tok
            return total
        raise ValueError("DynamoDB requires PartiQL string or scan/query dict")

    # --- Column Stats (Semantic Layer) ---

    async def get_column_stats(
        self, table: str, schema: str | None = None
    ) -> dict[str, ColumnStats]:
        """Get per-column statistics for DynamoDB via sampling."""
        validate_identifier(table, "table name")
        result: dict[str, ColumnStats] = {}

        # Get total item count from table description
        resp = await self._client.describe_table(TableName=table)
        total_rows = resp["Table"].get("ItemCount", 0)
        if total_rows == 0:
            return result

        # Sample up to 500 items for stats
        sample_size = min(total_rows, 500)
        items = []
        scan_resp = await self._client.scan(TableName=table, Limit=sample_size)
        items.extend(scan_resp.get("Items", []))

        if not items:
            return result

        # Deserialize all items
        deserialized = [_deserialize_item(item) for item in items]
        sample_count = len(deserialized)

        # Collect all field names
        all_fields: dict[str, list] = {}
        for item in deserialized:
            for key, value in item.items():
                if key not in all_fields:
                    all_fields[key] = []
                all_fields[key].append(value)

        for col_name, values in all_fields.items():
            stats = ColumnStats(total_count=total_rows)
            non_null = [v for v in values if v is not None]
            null_in_sample = sample_count - len(non_null)

            # Scale nulls to total
            stats.null_count = int(null_in_sample / sample_count * total_rows) if sample_count > 0 else 0
            stats.null_percentage = stats.null_count / total_rows if total_rows > 0 else 0

            # Distinct count from sample
            try:
                distinct = set()
                for v in non_null:
                    if isinstance(v, (dict, list)):
                        distinct.add(str(v))
                    else:
                        distinct.add(v)
                stats.distinct_count = len(distinct)
                # Estimate uniqueness
                stats.is_unique = stats.distinct_count >= len(non_null) * 0.99
                stats.is_categorical = 0 < stats.distinct_count <= 50
            except Exception:
                pass

            # Numeric stats
            numeric_vals = [v for v in non_null if isinstance(v, (int, float))]
            if numeric_vals:
                stats.min_value = min(numeric_vals)
                stats.max_value = max(numeric_vals)
                stats.avg_value = sum(numeric_vals) / len(numeric_vals)

            # String date stats
            if not numeric_vals:
                str_vals = [v for v in non_null if isinstance(v, str)]
                if str_vals:
                    stats.min_value = min(str_vals)
                    stats.max_value = max(str_vals)

            # Top values for categorical
            if stats.is_categorical and non_null:
                from collections import Counter
                counts = Counter(str(v) for v in non_null)
                top = counts.most_common(20)
                stats.sample_values = [
                    {"value": val, "count": int(cnt / sample_count * total_rows),
                     "pct": round(cnt / sample_count * 100, 1)}
                    for val, cnt in top
                ]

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

        DynamoDB has no native COUNT(DISTINCT) / AVG / STDDEV — this samples
        up to 500 items via Scan and aggregates in Python. ``where_clause``
        is treated as a PartiQL ``WHERE`` predicate (without keyword) and
        applied via ExecuteStatement when present; otherwise a plain Scan
        runs against the table.

        Returns the same envelope shape as the SQL implementation in
        ``datalic_db_core.sql_column_stats.BaseSQLColumnStatsMixin``.
        """
        validate_identifier(table, "table name")
        validate_identifier(column, "column name")
        if top_n < 1 or top_n > 100:
            raise ValueError(f"top_n must be in [1, 100]; got {top_n}")

        await self.connect()

        # Total row count from table description (authoritative).
        try:
            desc = await self._client.describe_table(TableName=table)
            total_rows = int(desc["Table"].get("ItemCount", 0) or 0)
        except Exception as e:  # noqa: BLE001
            logger.debug("[analyze_column] describe_table %s: %s", table, e)
            total_rows = 0

        # Sample items.  When the agent supplied a WHERE, evaluate via
        # PartiQL so the predicate runs server-side.  Without a WHERE, a
        # plain Scan is enough.
        sample_size = 500
        items: list[dict[str, Any]] = []
        if where_clause:
            try:
                stmt = (
                    f'SELECT * FROM "{table}" WHERE {where_clause}'
                )
                resp = await self._client.execute_statement(
                    Statement=stmt, Limit=sample_size
                )
                items = resp.get("Items", [])
            except Exception as e:  # noqa: BLE001
                logger.warning(
                    "[analyze_column] PartiQL with WHERE failed for %s "
                    "(falling back to unfiltered Scan): %s",
                    table, e, exc_info=True,
                )
        if not items:
            scan_resp = await self._client.scan(
                TableName=table, Limit=sample_size
            )
            items = scan_resp.get("Items", [])

        sample_count = len(items)
        if sample_count == 0:
            return {
                "row_count": total_rows,
                "non_null_count": 0,
                "null_count": total_rows,
                "null_rate": 1.0 if total_rows else 0.0,
                "distinct_count": 0,
                "cardinality_ratio": 0.0,
                "min": None, "max": None, "mean": None, "stddev": None,
                "top_values": None,
                "top_values_skipped_reason": "no items in scan sample",
                "inferred_type": "unknown",
                "schema_type": None,
            }

        # Deserialize and project just the column we care about.
        deserialized = [_deserialize_item(item) for item in items]
        values: list[Any] = [row.get(column) for row in deserialized]
        non_null = [v for v in values if v is not None]
        null_in_sample = sample_count - len(non_null)

        # Scale nulls back to the table population.
        scale = (total_rows / sample_count) if sample_count else 0
        null_count = int(null_in_sample * scale) if total_rows else null_in_sample
        non_null_count = max(total_rows - null_count, 0) if total_rows else len(non_null)
        null_rate = (null_count / total_rows) if total_rows else 0.0

        # Hashable values for distinct/top-N (dicts/lists -> str).
        def _hkey(v: Any) -> Any:
            if isinstance(v, (dict, list)):
                return json.dumps(v, sort_keys=True, default=str)
            if isinstance(v, Decimal):
                return float(v)
            return v

        distinct_keys = {_hkey(v) for v in non_null}
        distinct_count_sample = len(distinct_keys)
        # Distinct in sample is a lower bound on population distinct;
        # we surface the sample number with a note so the agent isn't
        # misled by a perfect-cardinality sample.
        distinct_count = distinct_count_sample
        cardinality_ratio = (
            distinct_count / total_rows if total_rows else 0.0
        )

        # Numeric stats (handle Decimal).
        numeric_vals: list[float] = []
        for v in non_null:
            if isinstance(v, bool):
                continue
            if isinstance(v, (int, float)):
                numeric_vals.append(float(v))
            elif isinstance(v, Decimal):
                try:
                    numeric_vals.append(float(v))
                except Exception:
                    pass

        is_numeric = bool(numeric_vals) and len(numeric_vals) >= max(
            1, int(0.8 * len(non_null))
        )

        min_val: Any = None
        max_val: Any = None
        mean: float | None = None
        stddev: float | None = None
        if is_numeric:
            min_val = min(numeric_vals)
            max_val = max(numeric_vals)
            n = len(numeric_vals)
            mean = sum(numeric_vals) / n
            if n > 1:
                var = sum((x - mean) ** 2 for x in numeric_vals) / (n - 1)
                stddev = var ** 0.5
        else:
            try:
                min_val = min(non_null) if non_null else None
                max_val = max(non_null) if non_null else None
            except TypeError:
                # Mixed types — skip min/max rather than raise.
                min_val = None
                max_val = None

        # Inferred type — DynamoDB is heterogenous per-attribute, so we
        # infer from the sampled values rather than a declared type.
        if is_numeric:
            inferred_type = "numeric"
            schema_type = "number"
        elif non_null and all(isinstance(v, bool) for v in non_null):
            inferred_type = "boolean"
            schema_type = "boolean"
        elif non_null and all(isinstance(v, str) for v in non_null):
            inferred_type = "string"
            schema_type = "string"
        elif non_null and all(isinstance(v, (dict, list)) for v in non_null):
            inferred_type = "json"
            schema_type = "json"
        else:
            inferred_type = "mixed"
            schema_type = None

        envelope: dict[str, Any] = {
            "row_count": total_rows or sample_count,
            "non_null_count": non_null_count if total_rows else len(non_null),
            "null_count": null_count,
            "null_rate": null_rate,
            "distinct_count": distinct_count,
            "cardinality_ratio": cardinality_ratio,
            "min": min_val,
            "max": max_val,
            "mean": mean,
            "stddev": stddev,
            "top_values": None,
            "top_values_skipped_reason": None,
            "inferred_type": inferred_type,
            "schema_type": schema_type,
        }

        # Top-N from sample.  Same short-circuit semantics as the SQL
        # mixin: skip when distinct exceeds top_n*10 with a reason the
        # agent can act on.
        card_threshold = top_n * 10
        if distinct_count == 0:
            envelope["top_values_skipped_reason"] = (
                "column has zero distinct values in sample"
            )
        elif distinct_count > card_threshold:
            envelope["top_values_skipped_reason"] = (
                f"high cardinality ({distinct_count:,} distinct in "
                f"{sample_count:,}-row sample > threshold {card_threshold:,})"
                "; top-N not informative — filter with where_clause and re-run"
            )
        else:
            from collections import Counter
            counter: Counter = Counter(_hkey(v) for v in non_null)
            top = counter.most_common(top_n)
            # Scale counts to the population estimate.
            envelope["top_values"] = [
                {
                    "value": val,
                    "count": int(cnt * scale) if total_rows else int(cnt),
                }
                for val, cnt in top
            ]

        # Sample-only caveat (scaled-from-sample is not the same as full-pass).
        envelope["sampled"] = True
        envelope["sample_size"] = sample_count

        logger.debug(
            "[analyze_column] dynamodb %s.%s rows~%d sample=%d distinct=%d numeric=%s",
            table, column, total_rows, sample_count, distinct_count, is_numeric,
        )
        return envelope

    # ------------------------------------------------------------------
    # cohort_first_seen / repeat_purchase — DynamoDB has
    # no native GROUP BY on a partition key. Best effort via Scan +
    # Python aggregation; sample-based and clearly flagged.
    # ------------------------------------------------------------------

    async def cohort_first_seen(
        self,
        table: str,
        id_column: str,
        time_column: str,
    ) -> list[dict[str, Any]]:
        validate_identifier(table, "table name")
        validate_identifier(id_column, "id column")
        validate_identifier(time_column, "time column")
        await self.connect()
        # Scan with projection to keep payload small. Cap at 5,000
        # items — beyond that the scan cost is unreasonable; the agent
        # should switch to exec_dynamodb with a Query.
        items: list[dict[str, Any]] = []
        kwargs: dict[str, Any] = {
            "TableName": table,
            "ProjectionExpression": "#i, #t",
            "ExpressionAttributeNames": {
                "#i": id_column, "#t": time_column,
            },
            "Limit": 1000,
        }
        while len(items) < 5000:
            resp = await self._client.scan(**kwargs)
            items.extend(resp.get("Items", []))
            lek = resp.get("LastEvaluatedKey")
            if not lek:
                break
            kwargs["ExclusiveStartKey"] = lek

        deserialized = [_deserialize_item(it) for it in items]
        per_id: dict[Any, Any] = {}
        for r in deserialized:
            i = r.get(id_column)
            t = r.get(time_column)
            if i is None or t is None:
                continue
            cur = per_id.get(i)
            if cur is None or t < cur:
                per_id[i] = t
        return [{"id": k, "first_seen": v} for k, v in per_id.items()]

    async def repeat_purchase(
        self,
        table: str,
        id_column: str,
        time_column: str,
    ) -> dict[str, Any]:
        validate_identifier(table, "table name")
        validate_identifier(id_column, "id column")
        validate_identifier(time_column, "time column")
        await self.connect()
        items: list[dict[str, Any]] = []
        kwargs: dict[str, Any] = {
            "TableName": table,
            "ProjectionExpression": "#i, #t",
            "ExpressionAttributeNames": {
                "#i": id_column, "#t": time_column,
            },
            "Limit": 1000,
        }
        while len(items) < 5000:
            resp = await self._client.scan(**kwargs)
            items.extend(resp.get("Items", []))
            lek = resp.get("LastEvaluatedKey")
            if not lek:
                break
            kwargs["ExclusiveStartKey"] = lek

        deserialized = [_deserialize_item(it) for it in items]
        per_id_min: dict[Any, Any] = {}
        per_id_max: dict[Any, Any] = {}
        for r in deserialized:
            i = r.get(id_column)
            t = r.get(time_column)
            if i is None or t is None:
                continue
            cur_mn = per_id_min.get(i)
            cur_mx = per_id_max.get(i)
            if cur_mn is None or t < cur_mn:
                per_id_min[i] = t
            if cur_mx is None or t > cur_mx:
                per_id_max[i] = t
        if not per_id_min:
            return {
                "cohort_periods": [],
                "cohort_sizes": {},
                "repeat_rate_by_period": {},
                "sampled": True,
            }

        from datetime import date as _date, datetime as _dt

        def _to_dt(v: Any) -> Any:
            if isinstance(v, str):
                try:
                    return _dt.fromisoformat(v.replace("Z", "+00:00"))
                except Exception:
                    return v
            return v

        valid = [
            _to_dt(v) for v in per_id_min.values()
        ]
        valid_dts = [v for v in valid if isinstance(v, (_dt, _date))]
        period = "quarter"
        if valid_dts:
            try:
                span = (max(valid_dts) - min(valid_dts)).days
                if span <= 31 * 6:
                    period = "month"
                elif span >= 365 * 4:
                    period = "year"
            except Exception:
                pass

        def _label(t: Any) -> str:
            t = _to_dt(t)
            if isinstance(t, (_dt, _date)):
                if period == "year":
                    return f"{t.year}"
                if period == "month":
                    return f"{t.year}-{t.month:02d}"
                q = (t.month - 1) // 3 + 1
                return f"{t.year}-Q{q}"
            return str(t) if t is not None else "(unknown)"

        cohort_sizes: dict[str, int] = {}
        cohort_returned: dict[str, int] = {}
        for i, mn in per_id_min.items():
            label_str = _label(mn)
            cohort_sizes[label_str] = cohort_sizes.get(label_str, 0) + 1
            mx = per_id_max.get(i)
            if mx is not None and mn is not None and mx > mn:
                cohort_returned[label_str] = (
                    cohort_returned.get(label_str, 0) + 1
                )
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
            "sampled": True,
            "sample_size": len(deserialized),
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

    def enforce_read_only(self, query: Any) -> None:
        """Block destructive DynamoDB API methods on read-only.

        ``query`` shapes:
          - dict {"method": "PutItem", "args": {...}} — block by method name
          - dict {"statement": "INSERT INTO ..."} — PartiQL: inspect SQL
          - string — PartiQL statement directly

        Read-only methods (allowed): GetItem, BatchGetItem, Query, Scan,
        DescribeTable, ListTables, etc.
        Write methods (blocked): PutItem, UpdateItem, DeleteItem,
        BatchWriteItem, TransactWriteItems.
        Admin DDL (always blocked): CreateTable, DeleteTable,
        UpdateTable, UpdateTimeToLive, UpdateContinuousBackups.
        """
        if isinstance(query, str):
            if is_destructive_sql(query):
                raise ReadOnlyViolationError(READ_ONLY_ERROR_MSG)
            return
        if isinstance(query, dict):
            method = query.get("method") or query.get("operation")
            if isinstance(method, str) and method in _DDB_DESTRUCTIVE_METHODS:
                raise ReadOnlyViolationError(READ_ONLY_ERROR_MSG)
            stmt = query.get("statement") or query.get("Statement")
            if isinstance(stmt, str) and is_destructive_sql(stmt):
                raise ReadOnlyViolationError(READ_ONLY_ERROR_MSG)

    async def introspect_scope(self) -> dict:
        """DDB-2: returns DynamoDB tables (no DB concept — single region/account).

        Cross-dialect "database" maps to AWS region.
        """
        await self.connect()
        databases: list[dict[str, Any]] = []
        objects: list[dict[str, Any]] = []
        try:
            region = self.config.get("region", "us-east-1")
            tables: list[str] = []
            async for page in self._paginate_list_tables():
                tables.extend(page)
            for t in tables:
                objects.append({
                    "database": region,
                    "schema": None,
                    "name": t,
                    "object_type": "table",
                    "is_writable_target": True,
                    "is_federation_route": False,
                })
            databases.append({
                "name": region,
                "schema_count": 1,
                "table_count": len(tables),
            })
        except Exception as e:
            logger.warning("introspect_scope failed: %s", e, exc_info=True)
        return {"databases": databases, "objects": objects}

    async def _paginate_list_tables(self):
        """Yield pages of table names from list_tables."""
        last = None
        while True:
            kwargs = {}
            if last:
                kwargs["ExclusiveStartTableName"] = last
            resp = await self._client.list_tables(**kwargs)
            yield resp.get("TableNames", [])
            last = resp.get("LastEvaluatedTableName")
            if not last:
                break


_DDB_DESTRUCTIVE_METHODS = frozenset({
    "PutItem", "UpdateItem", "DeleteItem",
    "BatchWriteItem", "TransactWriteItems",
    "CreateTable", "DeleteTable", "UpdateTable",
    "RestoreTableFromBackup", "RestoreTableToPointInTime",
    "UpdateTimeToLive", "UpdateContinuousBackups",
    "TagResource", "UntagResource",
})


def _deserialize_item(item: dict) -> dict:
    """Convert DynamoDB typed item to plain dict."""
    result = {}
    for key, val in item.items():
        if "S" in val:
            result[key] = val["S"]
        elif "N" in val:
            n = Decimal(val["N"])
            result[key] = int(n) if n == int(n) else float(n)
        elif "BOOL" in val:
            result[key] = val["BOOL"]
        elif "NULL" in val:
            result[key] = None
        elif "L" in val:
            result[key] = [_deserialize_item({"_": v}).get("_") for v in val["L"]]
        elif "M" in val:
            result[key] = _deserialize_item(val["M"])
        elif "SS" in val:
            result[key] = list(val["SS"])
        elif "NS" in val:
            result[key] = [float(n) for n in val["NS"]]
        elif "B" in val:
            result[key] = f"<binary:{len(val['B'])}bytes>"
        else:
            result[key] = str(val)
    return result


def _fmt(n: int) -> str:
    for u in ("B", "KB", "MB", "GB", "TB"):
        if n < 1024:
            return f"{n:.1f} {u}" if n != int(n) else f"{n} {u}"
        n /= 1024
    return f"{n:.1f} PB"
