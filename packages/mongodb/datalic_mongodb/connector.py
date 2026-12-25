"""
MongoDB connector — wraps motor with datalic-db-core unified interface.


Enhanced with queries from: mongodb-js/mongodb-mcp-server (official)
"""

from __future__ import annotations

import json
import logging
import time
from decimal import Decimal
from typing import Any, Mapping
from datetime import datetime
from bson import ObjectId

import motor.motor_asyncio

from datalic_mongodb.authoring import AUTHORING_GUIDANCE
from datalic_db_core import (
    ColumnInfo, ColumnRole, ColumnStats, DatabaseStats, ExplainResult, IndexInfo,
    QueryResponse, RunningQuery, SchemaResponse, TableStats, normalize_type,
    classify_result_columns_sql,
)
from datalic_db_core.security import validate_identifier
from datalic_mongodb.access_control import enforce_mongo_read_query, find_read_only_violation

from datalic_db_core.read_only import (
    READ_ONLY_ERROR_MSG,
    ReadOnlyViolationError,
)

from datalic_mongodb.writeback import MongoWriteMixin
from datalic_mongodb.rowwrite import MongoRowWriteMixin
from datalic_mongodb.prep import MongoPrepMixin
from datalic_mongodb.prep_native import MongoPrepNativeMixin
from datalic_mongodb.objects import (
    MongoObjectListMixin,
    MongoObjectDDLMixin,
    MongoObjectSearchMixin,
)
from datalic_mongodb.access_policy import MongoAccessPolicyMixin
from datalic_mongodb.metrics import MongoMetricCompilerMixin
from datalic_mongodb.vector_search import MongoVectorSearchMixin


logger = logging.getLogger(__name__)


class MongoDBConnector(
    MongoWriteMixin,
    MongoRowWriteMixin,
    MongoPrepMixin,
    MongoPrepNativeMixin,
    MongoObjectListMixin,
    MongoObjectDDLMixin,
    MongoObjectSearchMixin,
    MongoVectorSearchMixin,
    MongoAccessPolicyMixin,
    MongoMetricCompilerMixin,
):
    """Full-featured MongoDB connector with aggregation and admin stats."""

    database_type = "mongodb"
    # Query-writing note db-core hands the query author for this dialect
    # (datalic_db_core.authoring_guidance); the text is this connector's.
    authoring_guidance = AUTHORING_GUIDANCE
    # A MongoDB object is identified by database.collection — there is no
    # schema level. The access policy drops the schema from an object key and
    # rejects a grant authored with one.
    OBJECT_REF_LEVELS = 2

    def __init__(self, config: dict[str, Any]) -> None:
        self.config = config
        self._client: motor.motor_asyncio.AsyncIOMotorClient | None = None
        self._db_name = config.get("database", "test")
        self._sample_size = config.get("sample_size", 100)

    # --- Connection ---

    async def connect(self) -> None:
        if self._client is not None:
            return
        uri = self.config.get("uri")
        if not uri:
            host = self.config.get("host", "localhost")
            port = self.config.get("port", 27017)
            user = self.config.get("user") or self.config.get("username", "")
            password = (self.config.get("password") or "").strip()
            auth_src = self.config.get("auth_source", "admin")
            if user and password:
                from urllib.parse import quote_plus
                uri = f"mongodb://{quote_plus(user)}:{quote_plus(password)}@{host}:{port}/{self._db_name}?authSource={auth_src}"
            else:
                uri = f"mongodb://{host}:{port}/{self._db_name}"

        self._client = motor.motor_asyncio.AsyncIOMotorClient(uri, **self._client_kwargs())
        # Verify connection
        await self._client.admin.command("ping")

    def _client_kwargs(self) -> dict[str, Any]:
        """Extra keyword arguments for the motor client.

        Plain MongoDB needs none — the URI carries everything. Subclasses
        for MongoDB-compatible services (Amazon DocumentDB) override this
        to inject their connection preset (TLS, retryWrites, ...).
        """
        return {}

    async def disconnect(self) -> None:
        if self._client:
            self._client.close()
            self._client = None

    async def test_connection(self) -> bool:
        try:
            if not self._client:
                await self.connect()
            await self._client.admin.command("ping")
            return True
        except Exception:
            return False

    @property
    def _db(self):
        return self._client[self._db_name]

    def _coll(self, name: str):
        """Resolve a collection reference, accepting the qualified form.

        ``list_tables`` advertises ``<database>.<collection>`` as the
        canonical, drop-verbatim form, and the agent echoes it back into
        ``exec_mongo`` calls. Motor treats the whole string as a literal
        collection name, so ``demo.tickets`` silently targeted an empty
        collection literally named "demo.tickets" and every query
        returned zero documents. Strip exactly one leading
        ``<current database>.`` qualifier; names that don't carry it
        (including genuinely dotted collection names, which list_tables
        advertises with a double prefix) pass through unchanged.
        """
        prefix = f"{self._db_name}."
        if name.startswith(prefix):
            name = name[len(prefix):]
        return self._db[name]

    # --- Schema ---

    async def list_tables(self, schema: str | None = None) -> list[dict[str, str]]:
        """Return collections with their database-qualified canonical form.

        MongoDB's "schema" concept is "database" — collections live in
        a database. The qualified form ``<database>.<collection>`` is
        the form Mongo client APIs accept for cross-db ``$lookup``,
        aggregation pipelines targeting other DBs, and admin commands.

        ``schema`` (the parameter / field name) carries the database name
        so the cross-driver agent tool reads it uniformly. The string
        is ready to drop verbatim into an ``exec_mongo`` call.
        """
        db_name = self._db.name
        names = await self._db.list_collection_names()
        filtered = sorted(n for n in names if not n.startswith("system."))
        return [
            {
                "name": n,
                "schema": db_name,
                "fully_qualified": f"{db_name}.{n}",
            }
            for n in filtered
        ]

    async def describe_table(self, table: str, schema: str | None = None) -> SchemaResponse:
        validate_identifier(table, "collection name")
        coll = self._coll(table)
        sample = await coll.find().limit(self._sample_size).to_list(self._sample_size)

        # Infer schema from sample documents
        field_info: dict[str, dict] = {}
        for doc in sample:
            self._extract_fields(doc, field_info)

        columns = [
            ColumnInfo(
                name=name, data_type=normalize_type(info["type"]),
                native_type=info["type"],
                nullable=info["null_count"] > 0,
            )
            for name, info in sorted(field_info.items())
            if name != "_id"
        ]
        # Every MongoDB document is keyed by ``_id`` — it is the collection's
        # primary key. ``_extract_fields`` skips the ObjectId ``_id`` (it's not a
        # user field), so emit a single canonical ``_id`` primary-key column
        # first. Without primary_key=True the editable grid can't identify a row
        # and disables editing with "no primary key". A non-ObjectId ``_id``
        # (string/int) may have landed in field_info; we excluded it above so it
        # isn't duplicated, reusing its inferred type when present.
        id_native = field_info.get("_id", {}).get("type") or "objectId"
        columns.insert(0, ColumnInfo(
            name="_id", data_type=normalize_type(id_native),
            native_type=id_native, nullable=False, primary_key=True,
        ))

        count = await coll.estimated_document_count()
        return SchemaResponse(
            name=table, database_type=self.database_type, columns=columns,
            row_count=count, table_type="COLLECTION",
        )

    def _extract_fields(self, doc: dict, fields: dict, prefix: str = "") -> None:
        for key, value in doc.items():
            if key == "_id" and isinstance(value, ObjectId):
                continue
            full_key = f"{prefix}{key}" if not prefix else f"{prefix}.{key}"
            if full_key not in fields:
                fields[full_key] = {"type": "unknown", "null_count": 0, "count": 0}
            fields[full_key]["count"] += 1
            if value is None:
                fields[full_key]["null_count"] += 1
            else:
                fields[full_key]["type"] = _infer_type(value)
            # Nested documents (1 level deep)
            if isinstance(value, dict) and not prefix:
                self._extract_fields(value, fields, full_key)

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
        start = time.perf_counter()

        # Grid-driven sort/paging. MongoDB's native equivalents: a $sort on the
        # field for order_by and $skip for offset (a find gets .sort()/.skip()).
        # The composition is Mongo-dialect and lives here, not in the
        # cross-dialect router.
        direction = (order_dir or "asc").lower()
        if direction not in ("asc", "desc"):
            raise ValueError(
                f"unknown sort direction: {order_dir!r} (expected 'asc' or 'desc')"
            )
        sort_dir = 1 if direction == "asc" else -1
        # Forward sort/skip to the dispatch helpers only when requested, so the
        # default path calls them with their original signature unchanged.
        page_kwargs: dict = {}
        if order_by:
            page_kwargs["order_by"] = order_by
            page_kwargs["sort_dir"] = sort_dir
        if offset:
            page_kwargs["offset"] = offset

        if isinstance(query, list):
            # Bare aggregation pipeline — caller forgot to specify a
            # collection. Reject explicitly: a silent fallback to
            # ``list_tables()[0]`` was running aggregations against the
            # wrong collection and returning all-zero results
            # (regression: bug #1, agent ran $sum:$total_usd against
            # ``customers`` because that's alphabetically first).
            raise ValueError(_MONGO_COLLECTION_REQUIRED_MSG)
        elif isinstance(query, dict):
            # Wrapping shape {collection, pipeline} for aggregations,
            # or {collection, filter, projection, sort, limit} for
            # find. Both go through the same dispatch — split here
            # rather than buried in a helper.
            pipeline = query.get("pipeline")
            if pipeline is not None:
                if not isinstance(pipeline, list):
                    raise ValueError(
                        f"'pipeline' must be a list of aggregation stages; "
                        f"got {type(pipeline).__name__}"
                    )
                collection = query.get("collection")
                if not collection:
                    raise ValueError(_MONGO_COLLECTION_REQUIRED_MSG)
                enforce_mongo_read_query(pipeline)
                rows = await self._execute_aggregation(
                    pipeline, max_rows, collection, **page_kwargs,
                )
            else:
                # Find query: the filter, projection and sort are checked
                # at every depth ($where can hide inside $and / $or / $expr).
                enforce_mongo_read_query(query)
                rows = await self._execute_find(query, max_rows, **page_kwargs)
        elif isinstance(query, str):
            # Legacy string-encoded path. The agent-facing tool schema
            # forces object shape (datalic_mongodb/exec.py:query_schema)
            # so a string only arrives via direct programmatic callers.
            # Try JSON, then a Python literal (single-quoted dicts).
            import json, ast
            try:
                parsed = json.loads(query)
            except json.JSONDecodeError:
                try:
                    parsed = ast.literal_eval(query)
                except (SyntaxError, ValueError) as e:
                    # Log the full payload so we can debug encoding
                    # issues (the agent's tool_result preview truncates
                    # this for UI display).
                    logger.warning(
                        "[mongo.execute] string-encoded query failed to "
                        "parse as JSON or Python literal: %s. Length=%d, "
                        "first 500 chars=%r",
                        e, len(query), query[:500],
                    )
                    raise ValueError(
                        "MongoDB `query` must be a JSON object (a real "
                        "dict), not a string. Pass it as: "
                        "{\"collection\": \"orders\", \"pipeline\": "
                        "[{\"$group\": {...}}]}. The string you sent "
                        "could not be parsed: " + str(e)
                    ) from e
            if isinstance(parsed, list):
                # Same rule as the list branch above — bare pipeline
                # without a collection is rejected.
                raise ValueError(_MONGO_COLLECTION_REQUIRED_MSG)
            else:
                # Recurse through the dict branch so the wrapping-shape
                # / find dispatch logic is single-source.
                return await self.execute(
                    parsed, max_rows=max_rows, timeout_seconds=timeout_seconds,
                    order_by=order_by, order_dir=order_dir, offset=offset,
                )
        else:
            raise ValueError("MongoDB requires dict (find or {collection, pipeline}) or JSON-encoded equivalent")

        elapsed = int((time.perf_counter() - start) * 1000)
        # Serialize values
        data = [_serialize_doc(r) for r in rows]
        columns = list(data[0].keys()) if data else []

        return QueryResponse(
            columns=columns, rows=data, row_count=len(data),
            execution_time_ms=elapsed, database_type=self.database_type,
            query=str(query), truncated=len(rows) >= max_rows,
        )

    async def _execute_aggregation(
        self, pipeline: list, max_rows: int, collection: str,
        order_by: str | None = None, sort_dir: int = 1, offset: int = 0,
    ) -> list[dict]:
        # ``collection`` is now passed in by the dispatcher (``execute``)
        # — required, not derived. The previous fallback to
        # ``list_tables()[0]`` ran every collectionless pipeline against
        # whichever collection was alphabetically first, silently
        # returning the wrong rows; see ``_MONGO_COLLECTION_REQUIRED_MSG``.
        validate_identifier(collection, "collection name")
        enforce_mongo_read_query(pipeline)

        coll = self._coll(collection)
        pipeline = list(pipeline)
        # Grid sort/paging stages, appended in SQL-equivalent order
        # (sort → skip → limit).
        if order_by:
            pipeline.append({"$sort": {order_by: sort_dir}})
        if offset:
            pipeline.append({"$skip": int(offset)})
        # Add limit if not present
        if not any("$limit" in stage for stage in pipeline):
            pipeline.append({"$limit": max_rows})

        return await coll.aggregate(pipeline).to_list(max_rows)

    async def _execute_find(
        self, query: dict, max_rows: int,
        order_by: str | None = None, sort_dir: int = 1, offset: int = 0,
    ) -> list[dict]:
        # Find queries always carry the collection inline. Reject
        # ambiguous calls — historically we fell back to
        # ``list_tables()[0]`` here, which masked agent bugs.
        collection_name = query.pop("collection", None) or self.config.get("collection")
        if not collection_name:
            raise ValueError(_MONGO_COLLECTION_REQUIRED_MSG)
        validate_identifier(collection_name, "collection name")

        coll = self._coll(collection_name)
        filt = query.get("filter", query)
        projection = query.get("projection")
        sort = query.get("sort")

        cursor = coll.find(filt, projection)
        # An explicit grid sort (order_by) wins over any inline sort in the
        # query; offset becomes a skip.
        if order_by:
            cursor = cursor.sort(order_by, sort_dir)
        elif sort:
            cursor = cursor.sort(list(sort.items()))
        if offset:
            cursor = cursor.skip(int(offset))
        # The query's own limit ("the top one") is part of the answer; the
        # row cap only bounds it. Ignoring it returned every document sorted.
        limit = _find_limit(query.get("limit"), max_rows)
        return await cursor.limit(limit).to_list(limit)

    # --- Policy-scoped execution (SupportsScopedExecute seam) ---

    async def execute_scoped(
        self,
        query: str | dict | list,
        scopes: Mapping[str, list[dict[str, Any]]],
        *,
        max_rows: int = 1000,
    ) -> QueryResponse:
        """Execute ``query`` with every read of a scoped collection resolved
        through its policy-scoped source.

        ``scopes`` maps a collection's listed name (as returned by
        :meth:`list_tables` — the qualified ``<database>.<collection>`` form
        or the bare collection name) to the scope pipeline composed by
        :meth:`apply_access_policy` (optional ``$match`` row filter followed
        by an inclusion ``$project`` column mask). When the payload's target
        collection is scoped, the scope pipeline is PREPENDED to the user's
        stages, so the mask and filter apply before any user stage runs — a
        masked field never leaves the driver and every row filter applies.

        Accepted payload shapes mirror :meth:`execute`:

        - ``{"collection": ..., "pipeline": [...]}`` — aggregation. The
          composed pipeline is ``scope + pipeline``. An empty user pipeline
          still runs the scope pipeline.
        - ``{"collection": ..., "filter": ..., "projection": ..., "sort": ...,
          "limit": ...}`` — find shape, converted to an aggregation with the
          scope stages first, then ``$match`` / ``$sort`` / ``$limit`` /
          ``$project`` equivalents of the find arguments.
        - a JSON / Python-literal string encoding either of the above.

        Fail-closed refusals (``ValueError``):

        - the payload references a scoped collection anywhere other than as
          the main target — ``$lookup.from``, ``$graphLookup.from``,
          ``$unionWith``, ``$out``, ``$merge``. Sub-pipeline reads are not
          rewritten; running them against the raw collection would leak
          masked fields and skip row filters, so they are refused.
        - a bare aggregation list (no collection — same rule as execute()).
        - a payload shape that cannot be classified.
        """
        if isinstance(query, str):
            import ast
            try:
                parsed = json.loads(query)
            except json.JSONDecodeError:
                try:
                    parsed = ast.literal_eval(query)
                except (SyntaxError, ValueError) as e:
                    raise ValueError(
                        "MongoDB `query` must be a JSON object (a real dict), "
                        "not a string. The string you sent could not be "
                        "parsed: " + str(e)
                    ) from e
            return await self.execute_scoped(parsed, scopes, max_rows=max_rows)

        if isinstance(query, list):
            # Bare pipeline carries no collection — same rejection as
            # execute(); running it against a guessed collection would
            # bypass the scope entirely.
            raise ValueError(_MONGO_COLLECTION_REQUIRED_MSG)
        if not isinstance(query, dict):
            raise ValueError(
                "MongoDB requires dict (find or {collection, pipeline}) "
                "or JSON-encoded equivalent"
            )

        # Refuse any scoped collection referenced outside the main target
        # BEFORE composing — a $lookup / $unionWith sub-read runs against
        # the raw collection, which the scope cannot reach.
        scoped_names: set[str] = set()
        for name in scopes:
            scoped_names.add(name)
            scoped_names.add(name.split(".")[-1])
        _refuse_scoped_subreferences(query, scoped_names)

        collection = query.get("collection")
        if not collection:
            raise ValueError(_MONGO_COLLECTION_REQUIRED_MSG)

        scope_pipeline = _scope_pipeline_for(str(collection), scopes)
        if scope_pipeline is None:
            # Target collection is not constrained — the scoped read would
            # equal a plain read (sub-reads were already checked above).
            return await self.execute(query, max_rows=max_rows)

        pipeline = query.get("pipeline")
        if pipeline is not None:
            if not isinstance(pipeline, list):
                raise ValueError(
                    f"'pipeline' must be a list of aggregation stages; "
                    f"got {type(pipeline).__name__}"
                )
            composed = [*scope_pipeline, *pipeline]
        else:
            enforce_mongo_read_query(query)
            composed = [*scope_pipeline, *_find_shape_stages(query)]

        return await self.execute(
            {"collection": collection, "pipeline": composed},
            max_rows=max_rows,
        )

    # --- Column Stats (Semantic Layer) ---

    async def get_column_stats(
        self, table: str, schema: str | None = None
    ) -> dict[str, ColumnStats]:
        """Get per-field statistics for a MongoDB collection via aggregation."""
        collection = self._coll(table)
        result: dict[str, ColumnStats] = {}

        # Get total count
        total = await collection.estimated_document_count()
        if total == 0:
            return result

        # Sample documents to get field names
        sample_docs = await collection.find().limit(200).to_list(length=200)
        if not sample_docs:
            return result

        # Extract all field names (top-level only)
        field_names: set[str] = set()
        for doc in sample_docs:
            field_names.update(k for k in doc.keys() if k != "_id")

        for field_name in sorted(field_names):
            stats = ColumnStats(total_count=total)

            try:
                # Cardinality + nulls via aggregation
                pipeline = [
                    {"$group": {
                        "_id": None,
                        "distinct": {"$addToSet": f"${field_name}"},
                        "null_count": {"$sum": {"$cond": [{"$eq": [f"${field_name}", None]}, 1, 0]}},
                        "missing_count": {"$sum": {"$cond": [{"$not": [f"${field_name}"]}, 1, 0]}},
                    }},
                    {"$project": {
                        "dc": {"$size": "$distinct"},
                        "nc": {"$add": ["$null_count", "$missing_count"]},
                    }},
                ]
                agg = await collection.aggregate(pipeline).to_list(length=1)
                if agg:
                    stats.distinct_count = agg[0].get("dc", 0)
                    stats.null_count = agg[0].get("nc", 0)
                    stats.null_percentage = stats.null_count / total if total > 0 else 0
                    stats.is_unique = stats.distinct_count >= (total - stats.null_count) * 0.99
                    stats.is_categorical = 0 < stats.distinct_count <= 50

                # Top values for categorical fields
                if stats.is_categorical:
                    top_pipeline = [
                        {"$match": {field_name: {"$ne": None}}},
                        {"$sortByCount": f"${field_name}"},
                        {"$limit": 20},
                    ]
                    top_vals = await collection.aggregate(top_pipeline).to_list(length=20)
                    if top_vals:
                        stats.sample_values = [
                            {"value": str(v["_id"]), "count": v["count"],
                             "pct": round(v["count"] / total * 100, 1) if total > 0 else 0}
                            for v in top_vals
                        ]
            except Exception:
                pass

            result[field_name] = stats

        return result

    # --- Metadata ---

    async def get_version(self) -> str:
        info = await self._client.server_info()
        return f"MongoDB {info.get('version', 'unknown')}"

    async def get_database_stats(self) -> DatabaseStats:
        stats = await self._db.command("dbStats")
        server = await self._client.admin.command("serverStatus")
        info = await self._client.server_info()

        return DatabaseStats(
            database_name=self._db_name, database_type=self.database_type,
            version=f"MongoDB {info.get('version', '')}",
            total_size=_format_bytes(stats.get("dataSize", 0)),
            total_size_bytes=stats.get("dataSize"),
            table_count=stats.get("collections", 0),
            active_connections=server.get("connections", {}).get("current"),
            extra={
                "objects": stats.get("objects"),
                "avgObjSize": stats.get("avgObjSize"),
                "indexes": stats.get("indexes"),
                "indexSize": stats.get("indexSize"),
            },
        )

    # --- EXPLAIN ---

    async def explain(self, query: str | dict | list, analyze: bool = False) -> ExplainResult:
        import json as _json
        if isinstance(query, str):
            query = _json.loads(query)

        # Security: validate query is read-only before passing to explain
        if isinstance(query, list):
            enforce_mongo_read_query(query)
        elif isinstance(query, dict):
            enforce_mongo_read_query(query)

        if isinstance(query, list):
            # Aggregation explain
            tables = await self.list_tables()
            coll_name = self.config.get("collection") or (tables[0]["name"] if tables else "test")
            result = await self._db.command(
                "aggregate", coll_name, pipeline=query, explain=True
            )
        else:
            coll_name = query.pop("collection", None) or self.config.get("collection")
            if not coll_name:
                tables = await self.list_tables()
                coll_name = tables[0]["name"] if tables else "test"
            result = await self._coll(coll_name).find(query).explain()

        return ExplainResult(
            plan_text=_json.dumps(result, indent=2, default=str),
            plan_json=result,
        )

    # --- Indexes ---

    async def get_indexes(self, table: str, schema: str | None = None) -> list[IndexInfo]:
        validate_identifier(table, "collection name")
        coll = self._coll(table)
        indexes = await coll.index_information()

        result = []
        for name, info in indexes.items():
            cols = [k for k, _ in info.get("key", [])]
            idx_type = "hashed" if any(v == "hashed" for _, v in info.get("key", [])) else "btree"
            if any(v == "2dsphere" for _, v in info.get("key", [])):
                idx_type = "2dsphere"

            result.append(IndexInfo(
                name=name, table=table, columns=cols,
                index_type=idx_type,
                unique=info.get("unique", False),
                primary=name == "_id_",
            ))
        return result

    # --- Table stats (collStats) ---

    async def get_table_stats(self, table: str, schema: str | None = None) -> TableStats:
        validate_identifier(table, "collection name")
        stats = await self._db.command("collStats", table)
        return TableStats(
            name=table, row_count=stats.get("count"),
            total_size=_format_bytes(stats.get("size", 0)),
            total_size_bytes=stats.get("size"),
            index_size=_format_bytes(stats.get("totalIndexSize", 0)),
            index_size_bytes=stats.get("totalIndexSize"),
            extra={
                "avgObjSize": stats.get("avgObjSize"),
                "storageSize": stats.get("storageSize"),
                "nindexes": stats.get("nindexes"),
            },
        )

    # --- Running queries (currentOp) ---

    async def get_running_queries(self) -> list[RunningQuery]:
        result = await self._db.admin.command({"currentOp": 1, "active": True})
        ops = result.get("inprog", [])

        return [
            RunningQuery(
                pid=str(op.get("opid", "")),
                query=str(op.get("command", op.get("query", ""))),
                state=op.get("op", "unknown"),
                duration_ms=(op.get("secs_running", 0) or 0) * 1000,
                user=op.get("client", ""),
                database=op.get("ns", ""),
            )
            for op in ops
            if op.get("op") != "none"
        ]

    # --- Sample ---

    async def sample(self, table: str, limit: int = 5) -> QueryResponse:
        validate_identifier(table, "collection name")
        coll = self._coll(table)
        docs = await coll.aggregate([{"$sample": {"size": limit}}]).to_list(limit)
        data = [_serialize_doc(d) for d in docs]
        columns = list(data[0].keys()) if data else []
        return QueryResponse(
            columns=columns, rows=data, row_count=len(data), database_type=self.database_type,
        )

    async def read_rows(
        self, table: str, limit: int, offset: int = 0,
        order_by: str | None = None, order_dir: str = "asc",
    ) -> QueryResponse:
        """Deterministic offset read (datalic_db_core.SupportsRowRead).

        Unlike sample() — which uses ``$sample`` (random) — this reads documents
        in a stable order (``_id`` by default, or ``order_by`` when the grid
        sorts) with skip/limit, so the data-preview grid can page through the
        whole collection instead of re-showing the first page on every Next click.
        """
        validate_identifier(table, "collection name")
        direction = (order_dir or "asc").lower()
        if direction not in ("asc", "desc"):
            raise ValueError(
                f"unknown sort direction: {order_dir!r} (expected 'asc' or 'desc')"
            )
        sort_field = order_by or "_id"
        mongo_dir = 1 if direction == "asc" else -1
        coll = self._coll(table)
        cursor = coll.find({}).sort(sort_field, mongo_dir).skip(int(offset)).limit(int(limit))
        docs = await cursor.to_list(int(limit))
        data = [_serialize_doc(d) for d in docs]
        columns = list(data[0].keys()) if data else []
        return QueryResponse(
            columns=columns, rows=data, row_count=len(data), database_type=self.database_type,
        )

    async def count_rows(self, table: str, schema: str | None = None) -> int:
        """Exact document count (datalic_db_core.SupportsRowCount).

        Pairs with read_rows so the browse grid shows the full collection total.
        Uses count_documents({}) — an exact count, not estimated_document_count's
        metadata estimate — since a paging UI's total must be right.
        """
        validate_identifier(table, "collection name")
        return int(await self._coll(table).count_documents({}))

    async def count_query(self, query: str | dict | list) -> int:
        """Exact row count of a query result (datalic_db_core.SupportsQueryCount).

        Lets a console show an exact total instead of "50+". Counts in Mongo's
        native shape, mirroring execute()'s dispatch: an appended ``$count``
        stage for an aggregation pipeline, ``count_documents(filter)`` for a
        find. An explicit ``$limit`` in the pipeline is honored — the count
        reflects the rows the query would actually return.
        """
        import ast

        if isinstance(query, str):
            try:
                query = json.loads(query)
            except json.JSONDecodeError:
                query = ast.literal_eval(query)
        if not isinstance(query, dict):
            # A bare pipeline (list) has no collection — same rule as execute().
            raise ValueError(_MONGO_COLLECTION_REQUIRED_MSG)

        collection = query.get("collection")
        if not collection:
            raise ValueError(_MONGO_COLLECTION_REQUIRED_MSG)
        validate_identifier(collection, "collection name")
        coll = self._coll(collection)

        pipeline = query.get("pipeline")
        if pipeline is not None:
            if not isinstance(pipeline, list):
                raise ValueError(
                    f"'pipeline' must be a list of aggregation stages; "
                    f"got {type(pipeline).__name__}"
                )
            enforce_mongo_read_query(pipeline)
            result = await coll.aggregate([*pipeline, {"$count": "_n"}]).to_list(1)
            return int(result[0]["_n"]) if result else 0

        # Find shape: count the documents the filter matches. The filter can
        # carry $where / $function as deep as any find filter.
        enforce_mongo_read_query(query)
        return int(await coll.count_documents(query.get("filter", {})))

    # ------------------------------------------------------------------
    # analyze_column — native aggregation pipeline
    # ------------------------------------------------------------------
    #
    # Non-SQL connector: does NOT use BaseSQLColumnStatsMixin. Implements
    # the analyze_column contract directly in MongoDB's
    # aggregation framework.
    #
    # Canonical agent vocabulary:
    #   table  → collection name
    #   column → field path (dot-notation for nested, e.g. "address.city")
    #   where_clause → JSON-serialised $match stage (agent-authored)

    async def analyze_column(
        self,
        table: str,
        column: str,
        where_clause: str | None = None,
        top_n: int = 10,
        schema: str | None = None,
    ) -> dict[str, Any]:
        """Rich single-column envelope for MongoDB — $facet pipeline.

        Terminology translation: ``table`` is a collection name,
        ``column`` is a field path (dot-delimited for nested documents),
        ``where_clause`` is a JSON string describing a $match stage.
        ``schema`` is accepted for the shared ``analyze_column`` protocol
        and ignored: a collection lives in the connection's one database.
        """
        # Validate at edges — collection names may contain dots, dollar
        # signs etc. Mongo allows much more than SQL identifiers; we use
        # a looser check than validate_identifier (which is SQL-shaped).
        if not isinstance(table, str) or not table or table.startswith("system."):
            raise ValueError(f"invalid collection name: {table!r}")
        if not isinstance(column, str) or not column:
            raise ValueError(f"invalid field path: {column!r}")
        if top_n < 1 or top_n > 100:
            raise ValueError(f"top_n must be in [1, 100]; got {top_n}")

        match_stage: dict[str, Any] = {}
        if where_clause:
            try:
                parsed = json.loads(where_clause)
            except json.JSONDecodeError as e:
                raise ValueError(
                    f"where_clause must be valid JSON for a MongoDB $match "
                    f"stage (got {e.msg} at column {e.colno}). Example: "
                    f'\'{{"status": "active"}}\''
                ) from e
            if not isinstance(parsed, dict):
                raise ValueError(
                    "where_clause must decode to a JSON object (a $match "
                    "stage), not an array or primitive"
                )
            match_stage = parsed

        coll = self._coll(table)
        field_ref = f"${column}"

        # Infer the field's type by sampling one non-null document.
        # Mongo schemas are heterogeneous — a field may be int in some
        # docs and string in others. We report the type of the first
        # sampled value; the envelope's `inferred_type` tells the agent
        # what to expect, and cardinality/top_values exposes the drift.
        inferred_type = "unknown"
        schema_type: str | None = None
        sample_query: dict[str, Any] = dict(match_stage)
        sample_query[column] = {"$exists": True, "$ne": None}
        sample_doc = await coll.find_one(sample_query, {column: 1})
        if sample_doc is not None:
            value = _nested_get(sample_doc, column)
            schema_type = _bson_type_name(value)
            if isinstance(value, bool):
                inferred_type = "boolean"
            elif isinstance(value, (int, float, Decimal)):
                inferred_type = "numeric"
            elif isinstance(value, (datetime,)):
                inferred_type = "datetime"
            elif isinstance(value, str):
                inferred_type = "string"
            else:
                inferred_type = "other"

        is_numeric = inferred_type == "numeric"

        # Build the $facet pipeline. $match first so all facets see the
        # filtered population. Core facet computes stats; distinct facet
        # counts unique values; topN facet ranks by frequency.
        pipeline: list[dict[str, Any]] = []
        if match_stage:
            pipeline.append({"$match": match_stage})

        core_group: dict[str, Any] = {
            "_id": None,
            "row_count": {"$sum": 1},
            "non_null_count": {
                "$sum": {
                    "$cond": [
                        {"$and": [
                            {"$ne": [field_ref, None]},
                            {"$ne": [{"$type": field_ref}, "missing"]},
                        ]},
                        1, 0,
                    ],
                },
            },
            "min_val": {"$min": field_ref},
            "max_val": {"$max": field_ref},
        }
        if is_numeric:
            core_group["avg_val"] = {"$avg": field_ref}
            core_group["stddev_val"] = {"$stdDevSamp": field_ref}

        facet_stage: dict[str, Any] = {
            "core": [{"$group": core_group}],
            "distinct": [
                {"$group": {"_id": field_ref}},
                {"$group": {"_id": None, "distinct_count": {"$sum": 1}}},
            ],
        }

        # Top-N is a separate facet. Mongo doesn't pre-know distinct
        # count here, so we always run it; the application layer
        # short-circuits after reading distinct_count if cardinality is
        # too high, and issues a second query without the topN facet.
        # Simpler: always run topN with the $limit cap.
        facet_stage["topN"] = [
            {"$match": {column: {"$ne": None, "$exists": True}}},
            {"$sortByCount": field_ref},
            {"$limit": top_n},
        ]

        pipeline.append({"$facet": facet_stage})

        result = await coll.aggregate(pipeline).to_list(1)
        if not result:
            # Empty pipeline — collection may not exist or all filtered
            row_count = non_null = distinct = 0
            min_v = max_v = mean = stddev = None
            top_values: list[dict[str, Any]] | None = []
        else:
            facets = result[0]
            core_list = facets.get("core") or []
            core = core_list[0] if core_list else {}
            row_count = int(core.get("row_count") or 0)
            non_null = int(core.get("non_null_count") or 0)
            min_v = core.get("min_val")
            max_v = core.get("max_val")
            mean = core.get("avg_val")
            stddev = core.get("stddev_val")

            distinct_list = facets.get("distinct") or []
            distinct = int(
                distinct_list[0].get("distinct_count") or 0
            ) if distinct_list else 0

            top_list = facets.get("topN") or []
            top_values = [
                {"value": _serialize_value(r.get("_id")),
                 "count": int(r.get("count") or 0)}
                for r in top_list
            ]

        null_count = max(row_count - non_null, 0)
        null_rate = (null_count / row_count) if row_count else 0.0
        cardinality_ratio = (distinct / row_count) if row_count else 0.0

        envelope: dict[str, Any] = {
            "row_count": row_count,
            "non_null_count": non_null,
            "null_count": null_count,
            "null_rate": null_rate,
            "distinct_count": distinct,
            "cardinality_ratio": cardinality_ratio,
            "min": _serialize_value(min_v),
            "max": _serialize_value(max_v),
            "mean": float(mean) if mean is not None else None,
            "stddev": float(stddev) if stddev is not None else None,
            "top_values": top_values,
            "top_values_skipped_reason": None,
            "inferred_type": inferred_type,
            "schema_type": schema_type,
        }

        # Short-circuit reporting: if distinct > top_n*10, the top-N
        # result is not informative — flag it to match the SQL mixin's
        # behavior even though we already ran the aggregation (cheap
        # because $sortByCount + $limit caps the work).
        if distinct > top_n * 10:
            envelope["top_values_skipped_reason"] = (
                f"high cardinality ({distinct:,} distinct > threshold "
                f"{top_n * 10:,}); top-N sample is not representative — "
                "filter with where_clause and re-run"
            )
        elif distinct == 0:
            envelope["top_values"] = None
            envelope["top_values_skipped_reason"] = (
                "field has zero distinct values"
            )

        logger.debug(
            "[analyze_column:mongo] %s.%s rows=%d null_rate=%.3f "
            "distinct=%d inferred_type=%s",
            table, column, row_count, null_rate, distinct, inferred_type,
        )
        return envelope

    # ------------------------------------------------------------------
    # cohort_first_seen / repeat_purchase
    # ------------------------------------------------------------------

    async def cohort_first_seen(
        self,
        table: str,
        id_column: str,
        time_column: str,
    ) -> list[dict[str, Any]]:
        """Return one row per id with the minimum time_column value.

        Mongo translation: ``$group: {_id: <id_column>, first_seen:
        {$min: <time_column>}}`` then ``$project`` to flatten.
        """
        validate_identifier(table, "collection name")
        if not isinstance(id_column, str) or not id_column:
            raise ValueError(f"invalid id_column: {id_column!r}")
        if not isinstance(time_column, str) or not time_column:
            raise ValueError(f"invalid time_column: {time_column!r}")

        await self.connect()
        coll = self._coll(table)
        pipeline = [
            {
                "$match": {
                    id_column: {"$ne": None},
                    time_column: {"$ne": None},
                }
            },
            {
                "$group": {
                    "_id": f"${id_column}",
                    "first_seen": {"$min": f"${time_column}"},
                }
            },
            {"$project": {"_id": 0, "id": "$_id", "first_seen": 1}},
        ]
        cursor = coll.aggregate(pipeline)
        result: list[dict[str, Any]] = []
        async for doc in cursor:
            result.append(
                {
                    "id": doc.get("id"),
                    "first_seen": doc.get("first_seen"),
                }
            )
        return result

    async def repeat_purchase(
        self,
        table: str,
        id_column: str,
        time_column: str,
    ) -> dict[str, Any]:
        """Repeat-rate by cohort period for a Mongo collection.

        Pipeline: per-id MIN/MAX, then bucket the MIN into a cohort
        label, then group by cohort to compute size + returned count.
        """
        validate_identifier(table, "collection name")
        if not isinstance(id_column, str) or not id_column:
            raise ValueError(f"invalid id_column: {id_column!r}")
        if not isinstance(time_column, str) or not time_column:
            raise ValueError(f"invalid time_column: {time_column!r}")

        await self.connect()
        coll = self._coll(table)

        # 1. Get min/max time across the collection to choose granularity.
        bound_cursor = coll.aggregate(
            [
                {"$match": {time_column: {"$ne": None}}},
                {
                    "$group": {
                        "_id": None,
                        "mn": {"$min": f"${time_column}"},
                        "mx": {"$max": f"${time_column}"},
                    }
                },
            ]
        )
        bounds = await bound_cursor.to_list(length=1)
        if not bounds:
            return {
                "cohort_periods": [],
                "cohort_sizes": {},
                "repeat_rate_by_period": {},
            }
        mn, mx = bounds[0].get("mn"), bounds[0].get("mx")
        period = self._pick_cohort_period(mn, mx)

        # 2. Per-id min + max, then bucket into a cohort label, then
        #    group by cohort. We let Mongo do the date arithmetic.
        if period == "year":
            cohort_expr = {
                "$dateToString": {
                    "date": "$mn",
                    "format": "%Y",
                }
            }
        elif period == "month":
            cohort_expr = {
                "$dateToString": {
                    "date": "$mn",
                    "format": "%Y-%m",
                }
            }
        else:  # quarter
            cohort_expr = {
                "$let": {
                    "vars": {
                        "y": {"$year": "$mn"},
                        "q": {
                            "$ceil": {
                                "$divide": [{"$month": "$mn"}, 3]
                            }
                        },
                    },
                    "in": {
                        "$concat": [
                            {"$toString": "$$y"},
                            "-Q",
                            {"$toString": {"$toInt": "$$q"}},
                        ]
                    },
                }
            }

        pipeline = [
            {
                "$match": {
                    id_column: {"$ne": None},
                    time_column: {"$ne": None},
                }
            },
            {
                "$group": {
                    "_id": f"${id_column}",
                    "mn": {"$min": f"${time_column}"},
                    "mx": {"$max": f"${time_column}"},
                }
            },
            {
                "$project": {
                    "cohort": cohort_expr,
                    "returned": {
                        "$cond": [{"$gt": ["$mx", "$mn"]}, 1, 0]
                    },
                }
            },
            {
                "$group": {
                    "_id": "$cohort",
                    "cohort_size": {"$sum": 1},
                    "returned_count": {"$sum": "$returned"},
                }
            },
            {"$sort": {"_id": 1}},
        ]
        cursor = coll.aggregate(pipeline)
        cohort_periods: list[str] = []
        cohort_sizes: dict[str, int] = {}
        rate_by_period: dict[str, float] = {}
        async for doc in cursor:
            label = doc.get("_id") or "(unknown)"
            label = str(label)
            size = int(doc.get("cohort_size") or 0)
            returned = int(doc.get("returned_count") or 0)
            cohort_periods.append(label)
            cohort_sizes[label] = size
            rate_by_period[label] = (
                returned / size if size else 0.0
            )
        return {
            "cohort_periods": cohort_periods,
            "cohort_sizes": cohort_sizes,
            "repeat_rate_by_period": rate_by_period,
            "period": period,
        }

    @staticmethod
    def _pick_cohort_period(mn: Any, mx: Any) -> str:
        """Choose monthly / quarterly / yearly bucketing based on span."""
        from datetime import date, datetime
        if not isinstance(mn, (datetime, date)) or not isinstance(
            mx, (datetime, date)
        ):
            return "quarter"
        try:
            span_days = (mx - mn).days if mx > mn else 0
        except Exception:
            return "quarter"
        if span_days <= 31 * 6:
            return "month"
        if span_days >= 365 * 4:
            return "year"
        return "quarter"

    # ------------------------------------------------------------------
    # Chart-axis classification.
    # ------------------------------------------------------------------

    def classify_result_columns(
        self,
        columns: list[Any],
        rows: list[list[Any]],
    ) -> list[ColumnRole]:
        """Classify result columns for chart-axis selection.

        Starts from the SQL default (``id`` / ``*_id`` → IDENTIFIER,
        numeric → METRIC, else AXIS) then applies one Mongo-specific
        override:

        **``$group`` group-key promotion.** Mongo's ``$group`` stage
        emits the group key in a column literally named ``_id``. For
        "Total Revenue by Status", that's ``[{_id: "completed",
        total_revenue: 50000}, …]`` — ``_id`` is the categorical
        x-axis, not an identifier. If the SQL default left no AXIS
        column AND a column named exactly ``_id`` is currently
        IDENTIFIER, promote that one ``_id`` to AXIS. Other ID
        columns (``customer_id``, ``order_id``) stay IDENTIFIER —
        SQL ``GROUP BY`` outputs the original column name, so a
        non-``_id`` ID column is never a Mongo group output either.

        Non-grouped Mongo finds (where ``_id`` is high-cardinality
        ObjectId per row) are still safe: the chart-detection layer
        keeps ``cat_cols`` to ``≤ 20`` unique values, so
        ObjectId-per-row columns are filtered there.
        """
        roles = list(classify_result_columns_sql(columns, rows))

        has_axis = any(r is ColumnRole.AXIS for r in roles)
        if has_axis:
            return roles

        # Find an exact-match `_id` column classified as IDENTIFIER and
        # promote it. Only the literal `_id`, not `customer_id` etc.
        for idx, col in enumerate(columns):
            name = (
                col.get("name") if isinstance(col, dict)
                else getattr(col, "name", "")
            ) or ""
            if name.strip().lower() == "_id" and roles[idx] is ColumnRole.IDENTIFIER:
                roles[idx] = ColumnRole.AXIS
                break

        return roles

    # ------------------------------------------------------------------
    # Connection access control.
    # MongoDB queries are pipelines (lists)
    # or method invocations (dicts) — not strings. Detection works on
    # the structure: forbidden aggregation stages ($out, $merge) and
    # forbidden method names (deleteMany, dropCollection, etc.).
    # ------------------------------------------------------------------

    def enforce_read_only(self, query: Any) -> None:
        """Block destructive MongoDB operations on read-only.

        Accepts query in three shapes:
          - **Aggregation pipeline** (list of stage dicts) — checks for
            ``$out`` and ``$merge`` stages (write-back to a collection).
          - **Method invocation** (dict with ``method`` + args) — checks
            the method name against the destructive method set.
          - **String** — Mongo shell-style command; checks for
            destructive method-name tokens.

        Destructive methods ():
          insertOne, insertMany, updateOne, updateMany, replaceOne,
          deleteOne, deleteMany, findOneAndUpdate, findOneAndDelete,
          findOneAndReplace, bulkWrite, drop, dropDatabase,
          dropCollection, createIndex, createIndexes, dropIndex,
          dropIndexes, renameCollection.

        Admin DDL (always blocked):
          createUser, dropUser, grantRolesToUser, revokeRolesFromUser,
          createRole, dropRole, addShard, removeShard.

        Stored functions (``db.system.js``) writes — blocked under
        the destructive-method set above (insertOne / updateOne).

        Raises:
            ReadOnlyViolationError: when the operation mutates state.
        """
        # Pipeline (list of stage dicts).
        if isinstance(query, list):
            # Any depth: $out / $merge inside $lookup.pipeline / $facet /
            # $unionWith, and server-side JavaScript ($where / $function /
            # $accumulator) anywhere.
            if find_read_only_violation(query):
                raise ReadOnlyViolationError(READ_ONLY_ERROR_MSG)
            return

        # Method invocation (dict with 'method' or shell-style nested).
        if isinstance(query, dict):
            method = query.get("method") or query.get("operation")
            if isinstance(method, str) and method in _MONGO_DESTRUCTIVE_METHODS:
                raise ReadOnlyViolationError(READ_ONLY_ERROR_MSG)
            # $out / $merge / JavaScript operators at any depth of the
            # payload (find filter, wrapped pipeline, command body).
            if find_read_only_violation(query):
                raise ReadOnlyViolationError(READ_ONLY_ERROR_MSG)
            return

        # String — Mongo shell command. Detect destructive method names
        # as whole-word tokens (e.g., "db.users.deleteMany({...})").
        if isinstance(query, str):
            if _MONGO_DESTRUCTIVE_METHOD_REGEX.search(query):
                raise ReadOnlyViolationError(READ_ONLY_ERROR_MSG)
            if _MONGO_AGG_OUT_MERGE_REGEX.search(query):
                raise ReadOnlyViolationError(READ_ONLY_ERROR_MSG)
            return

    async def introspect_scope(self) -> dict:
        """Introspect MongoDB databases + collections.

        Returns the IntrospectedObject taxonomy for the wizard.

        MongoDB is naturally two-level (database → collection). The
        cross-dialect "database" maps to a Mongo database name;
        ``schema`` is None (Mongo has no schema layer); collections
        are leaf objects.

        Filters system DBs: ``admin``, ``local``, ``config``.
        Views are tagged ``object_type=view``, ``is_writable_target=False``.
        GridFS buckets (``<name>.files``, ``<name>.chunks``) are surfaced
        as ``object_type=gridfs_bucket``.
        """
        if self._client is None:
            await self._ensure_client()
        assert self._client is not None  # type checker

        databases: list[dict[str, Any]] = []
        objects: list[dict[str, Any]] = []

        db_names = await self._client.list_database_names()
        for db_name in db_names:
            if db_name in _MONGO_SYSTEM_DBS:
                continue
            db = self._client[db_name]
            try:
                collection_infos = await db.list_collections()
            except Exception as e:
                logger.warning(
                    "introspect_scope: list_collections failed on %r: %s",
                    db_name, e, exc_info=True,
                )
                continue

            coll_count = 0
            async for info in collection_infos:
                name = info.get("name", "")
                ctype = info.get("type", "collection")
                if not name or name.startswith("system."):
                    continue
                # Detect GridFS buckets by suffix convention.
                if name.endswith(".files") or name.endswith(".chunks"):
                    obj_type = "gridfs_bucket"
                    is_writable = False
                elif ctype == "view":
                    obj_type = "view"
                    is_writable = False
                else:
                    obj_type = "collection"
                    is_writable = True
                    coll_count += 1
                objects.append({
                    "database": db_name,
                    "schema": None,
                    "name": name,
                    "object_type": obj_type,
                    "is_writable_target": is_writable,
                    "is_federation_route": False,
                })

            databases.append({
                "name": db_name,
                "schema_count": 1,  # Mongo has no schemas
                "table_count": coll_count,
            })

        return {"databases": databases, "objects": objects}

    async def _ensure_client(self) -> None:
        """Initialize the motor client if not already connected.

        ``introspect_scope`` may be called before the agent's normal
        connect path; this helper handles both lifecycles.
        """
        if self._client is None:
            host = self.config.get("host", "localhost")
            port = self.config.get("port", 27017)
            self._client = motor.motor_asyncio.AsyncIOMotorClient(host, port)


# ── Dialect-specific destructive-surface constants ──────────
import re as _re  # noqa: E402

_MONGO_SYSTEM_DBS = frozenset({"admin", "local", "config"})

_MONGO_DESTRUCTIVE_METHODS = frozenset({
    "insertOne", "insertMany",
    "updateOne", "updateMany", "replaceOne",
    "deleteOne", "deleteMany",
    "findOneAndUpdate", "findOneAndDelete", "findOneAndReplace",
    "bulkWrite",
    "drop", "dropDatabase", "dropCollection",
    "createIndex", "createIndexes", "dropIndex", "dropIndexes",
    "renameCollection",
    # Admin DDL — always blocked
    "createUser", "dropUser", "grantRolesToUser", "revokeRolesFromUser",
    "createRole", "dropRole", "addShard", "removeShard",
})

_MONGO_DESTRUCTIVE_METHOD_REGEX = _re.compile(
    r"\.(?:" + "|".join(_re.escape(m) for m in _MONGO_DESTRUCTIVE_METHODS) + r")\s*\(",
)

_MONGO_AGG_OUT_MERGE_REGEX = _re.compile(
    r'\$(?:out|merge)\s*[:=]',
    _re.IGNORECASE,
)


# Surfaced as the ValueError message when an aggregation pipeline or
# find query reaches the connector without a collection. The wording is
# load-bearing — agents reading the error should know exactly which
# wrapping shapes are accepted.
_MONGO_COLLECTION_REQUIRED_MSG = (
    "MongoDB queries must specify a collection. Accepted shapes:\n"
    "  Find:      {\"collection\": \"orders\", \"filter\": {...}, "
    "\"projection\": {...}, \"sort\": {...}, \"limit\": N}\n"
    "  Aggregate: {\"collection\": \"orders\", \"pipeline\": "
    "[{\"$match\": {...}}, {\"$group\": {...}}]}\n"
    "Bare aggregation lists like [{\"$group\": ...}] are rejected — "
    "they previously ran against an arbitrary default collection and "
    "returned wrong results silently."
)


# ── Policy-scoped execution helpers (execute_scoped) ─────────────────

# Aggregation operators that read from (or write to) a collection other
# than the pipeline's main target. A scope pipeline prepended to the main
# target cannot reach these sources, so a scoped collection appearing in
# any of them is refused rather than run unscoped.
_MONGO_SUBREFERENCE_OPERATORS = frozenset({
    "$lookup", "$graphLookup", "$unionWith", "$out", "$merge",
})


def _scope_pipeline_for(
    collection: str, scopes: Mapping[str, list[dict[str, Any]]]
) -> list[dict[str, Any]] | None:
    """Return the scope pipeline for ``collection``, or None if unscoped.

    Scope keys are listed names — either the bare collection name or the
    ``<database>.<collection>`` qualified form — so both the exact key and
    the leaf name are matched.
    """
    if collection in scopes:
        return list(scopes[collection])
    leaf = collection.split(".")[-1]
    for name, stages in scopes.items():
        if name.split(".")[-1] == leaf:
            return list(stages)
    return None


def _refuse_scoped_subreferences(node: Any, scoped_names: set[str]) -> None:
    """Walk the payload structure; raise if a collection-referencing
    operator ($lookup, $graphLookup, $unionWith, $out, $merge) names a
    scoped collection.

    Structural walk over dicts/lists — never a regex over serialized text.
    Covers nested pipelines ($facet, $lookup.pipeline, $unionWith.pipeline)
    because the recursion descends into every value.
    """
    if isinstance(node, dict):
        for key, value in node.items():
            if key in _MONGO_SUBREFERENCE_OPERATORS:
                for ref in _operator_collection_refs(key, value):
                    if ref in scoped_names or ref.split(".")[-1] in scoped_names:
                        raise ValueError(
                            f"{key} references {ref!r}, a collection the "
                            f"access policy constrains. Sub-pipeline reads "
                            f"cannot be scoped, so running this would bypass "
                            f"the column mask / row filter — refusing "
                            f"(fail closed). Query the scoped collection "
                            f"only as the main target."
                        )
            _refuse_scoped_subreferences(value, scoped_names)
    elif isinstance(node, list):
        for item in node:
            _refuse_scoped_subreferences(item, scoped_names)


def _operator_collection_refs(operator: str, value: Any) -> list[str]:
    """Collection names an operator's argument references.

    Handles every argument shape Mongo accepts: ``$lookup`` /
    ``$graphLookup`` take ``from`` (string, or ``{db, coll}`` for
    cross-database lookups); ``$unionWith`` and ``$out`` take a bare
    string or a document (``coll`` / ``{db, coll}``); ``$merge`` takes a
    bare string or ``{into: <string | {db, coll}>}``.
    """
    if operator in ("$lookup", "$graphLookup"):
        target = value.get("from") if isinstance(value, dict) else None
    elif operator == "$merge":
        target = value.get("into") if isinstance(value, dict) else value
    else:  # $unionWith, $out
        target = value.get("coll") if isinstance(value, dict) else value
        if isinstance(value, dict) and isinstance(target, str):
            db = value.get("db")
            if isinstance(db, str):
                return [target, f"{db}.{target}"]

    if isinstance(target, str):
        return [target]
    if isinstance(target, dict):
        coll = target.get("coll")
        if isinstance(coll, str):
            db = target.get("db")
            return [coll, f"{db}.{coll}"] if isinstance(db, str) else [coll]
    return []


def _find_limit(limit: Any, max_rows: int) -> int:
    """The rows a find returns: its own positive ``limit``, capped by ``max_rows``."""
    if isinstance(limit, bool):
        return max_rows
    try:
        n = int(limit)
    except (TypeError, ValueError):
        return max_rows
    return min(n, max_rows) if n > 0 else max_rows


def _find_shape_stages(query: dict[str, Any]) -> list[dict[str, Any]]:
    """Aggregation-stage equivalents of a find-shaped payload.

    Mirrors the find path's argument handling: ``filter`` (or, when the
    ``filter`` key is absent, the leftover non-reserved keys — the find
    path treats the document itself as the filter), then ``sort``,
    ``limit``, and ``projection`` in find's evaluation order. Emitted
    stages follow the caller's prepended scope pipeline, so the user's
    ``$project`` can only narrow the already-masked fields, never widen.
    """
    reserved = ("collection", "filter", "projection", "sort", "limit")
    filt = query.get("filter")
    if filt is None:
        filt = {k: v for k, v in query.items() if k not in reserved}
    stages: list[dict[str, Any]] = []
    if filt:
        stages.append({"$match": filt})
    sort = query.get("sort")
    if sort:
        stages.append({"$sort": dict(sort)})
    limit = query.get("limit")
    if limit:
        stages.append({"$limit": int(limit)})
    projection = query.get("projection")
    if projection:
        stages.append({"$project": projection})
    return stages


def _nested_get(doc: dict[str, Any], path: str) -> Any:
    """Walk a dot-delimited field path into a document. Returns None if
    any segment is missing."""
    current: Any = doc
    for part in path.split("."):
        if not isinstance(current, dict) or part not in current:
            return None
        current = current[part]
    return current


def _bson_type_name(value: Any) -> str:
    """Human-readable BSON type name for schema_type reporting."""
    if value is None:
        return "null"
    if isinstance(value, bool):
        return "bool"
    if isinstance(value, int):
        return "int"
    if isinstance(value, float):
        return "double"
    if isinstance(value, Decimal):
        return "decimal"
    if isinstance(value, str):
        return "string"
    if isinstance(value, datetime):
        return "date"
    if isinstance(value, ObjectId):
        return "objectId"
    if isinstance(value, dict):
        return "object"
    if isinstance(value, list):
        return "array"
    return type(value).__name__


def _serialize_value(value: Any) -> Any:
    """BSON-safe serialisation for a single envelope scalar — ObjectId
    and datetime become strings; other primitives pass through."""
    if isinstance(value, ObjectId):
        return str(value)
    if isinstance(value, datetime):
        return value.isoformat()
    if isinstance(value, Decimal):
        return float(value)
    return value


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
    if isinstance(value, datetime):
        return "datetime"
    if isinstance(value, ObjectId):
        return "ObjectId"
    if isinstance(value, list):
        return "array"
    if isinstance(value, dict):
        return "object"
    return "unknown"


def _serialize_doc(doc: dict) -> dict:
    result = {}
    for k, v in doc.items():
        if isinstance(v, ObjectId):
            result[k] = str(v)
        elif isinstance(v, datetime):
            result[k] = v.isoformat()
        elif isinstance(v, dict):
            result[k] = _serialize_doc(v)
        elif isinstance(v, list):
            result[k] = [_serialize_doc(i) if isinstance(i, dict) else str(i) if isinstance(i, ObjectId) else i for i in v]
        else:
            result[k] = v
    return result


def _format_bytes(n: int) -> str:
    for unit in ("B", "KB", "MB", "GB", "TB"):
        if n < 1024:
            return f"{n:.1f} {unit}" if n != int(n) else f"{n} {unit}"
        n /= 1024
    return f"{n:.1f} PB"


# ── Amazon DocumentDB (MongoDB-compatible) ────────────────────────────

# The MongoDB-compatibility version this connector targets. The
# UNSUPPORTED_STAGES set below is the DocumentDB 5.0 column of the AWS
# "Supported MongoDB APIs, operations, and data types" table. When AWS
# ships broader stage support (DocumentDB 8.0 adds $bucket, $merge,
# $set, $unset, $replaceWith, $vectorSearch), revisit both together.
DOCUMENTDB_COMPAT_VERSION = "5.0"

# Aggregation pipeline STAGES Amazon DocumentDB 5.0 rejects (5.0 column
# says "No" in the AWS supported-operations table). Deliberately
# conservative: only stages the table explicitly marks unsupported are
# listed. A stage missing here that DocumentDB rejects still fails
# loudly at the server; a supported stage wrongly listed here would
# block valid queries, which is worse. Stage names only — expression
# operators (e.g. the $count accumulator, $mergeObjects) never appear
# as pipeline stage keys, so there is no collision.
UNSUPPORTED_STAGES: frozenset[str] = frozenset({
    "$bucket",
    "$bucketAuto",
    "$facet",
    "$graphLookup",
    "$listLocalSessions",
    "$listSessions",
    "$merge",
    "$planCacheStats",
    "$replaceWith",
    "$set",
    "$setWindowFields",
    "$sortByCount",
    "$unionWith",
    "$unset",
    "$vectorSearch",
})


def _refuse_unsupported_documentdb_stages(pipeline: list) -> None:
    """Raise ValueError if any pipeline stage is unsupported on DocumentDB.

    Scans top-level stage keys and recurses into ``$lookup`` sub-pipelines
    (the one nested-pipeline carrier whose parent stage DocumentDB 5.0
    supports — ``$facet`` and ``$unionWith`` are refused at their own
    key before their sub-pipelines matter). Refusing here, before the
    driver sends anything, turns an opaque server error into a message
    that names the stage and the version so the caller can rewrite.
    """
    for stage in pipeline:
        if not isinstance(stage, dict):
            continue
        for key, value in stage.items():
            if key in UNSUPPORTED_STAGES:
                raise ValueError(
                    f"Aggregation stage {key!r} is not supported by Amazon "
                    f"DocumentDB {DOCUMENTDB_COMPAT_VERSION} (AWS "
                    f"supported-operations table). Rewrite the pipeline "
                    f"without this stage — for example, split a $facet "
                    f"into separate aggregations, or replace $sortByCount "
                    f"with $group + $sort."
                )
            if key == "$lookup" and isinstance(value, dict):
                sub = value.get("pipeline")
                if isinstance(sub, list):
                    _refuse_unsupported_documentdb_stages(sub)


class DocumentDBConnector(MongoDBConnector):
    """Amazon DocumentDB connector — MongoDB wire protocol with deltas.

    DocumentDB speaks the MongoDB wire protocol, so everything rides on
    :class:`MongoDBConnector`. The deltas:

    - **TLS preset** (:meth:`_client_kwargs`): DocumentDB clusters
      enforce TLS by default and require the AWS CA bundle
      (``global-bundle.pem``). Config keys: ``tls`` (default ``True``),
      ``tls_ca_file`` (path to the bundle), ``direct_connection``
      (forwarded as ``directConnection`` only when present — useful when
      tunneling to a single instance endpoint). ``retryWrites`` is
      always ``False``: DocumentDB does not support retryable writes and
      rejects connections that request them.
    - **Stage guard**: pipelines are scanned against
      :data:`UNSUPPORTED_STAGES` before execution, so an unsupported
      stage fails with a message naming the stage and version instead
      of an opaque server error.
    - **Version string** (:meth:`get_version`): DocumentDB's
      ``buildInfo`` reports the MongoDB-compatibility version, not a
      MongoDB build — surfaced as
      ``DocumentDB <major.minor> (MongoDB <full> compatible)``.

    DocumentDB is VPC-only; the connector is expected to run inside the
    customer network (or over an SSH tunnel / VPN into it).
    """

    database_type = "documentdb"

    def _client_kwargs(self) -> dict[str, Any]:
        kwargs: dict[str, Any] = {
            "tls": self.config.get("tls", True),
            "retryWrites": False,
        }
        ca_file = self.config.get("tls_ca_file")
        if ca_file:
            kwargs["tlsCAFile"] = ca_file
        if "direct_connection" in self.config:
            kwargs["directConnection"] = bool(self.config["direct_connection"])
        return kwargs

    async def get_version(self) -> str:
        info = await self._client.admin.command("buildInfo")
        mongo_version = str(info.get("version") or "").strip()
        if not mongo_version:
            return "DocumentDB (unknown compatibility version)"
        family = ".".join(mongo_version.split(".")[:2])
        return f"DocumentDB {family} (MongoDB {mongo_version} compatible)"

    async def _execute_aggregation(
        self, pipeline: list, max_rows: int, collection: str,
        order_by: str | None = None, sort_dir: int = 1, offset: int = 0,
    ) -> list[dict]:
        # Guard before the base class touches the driver. The stages the
        # base appends afterwards ($sort / $skip / $limit) are all
        # supported, so scanning the incoming pipeline is sufficient.
        _refuse_unsupported_documentdb_stages(pipeline)
        return await super()._execute_aggregation(
            pipeline, max_rows, collection,
            order_by=order_by, sort_dir=sort_dir, offset=offset,
        )

    async def count_query(self, query: str | dict | list) -> int:
        # count_query executes the user pipeline too (with an appended
        # $count, which is supported) — same guard, same loud refusal.
        import ast
        parsed = query
        if isinstance(parsed, str):
            try:
                parsed = json.loads(parsed)
            except json.JSONDecodeError:
                try:
                    parsed = ast.literal_eval(parsed)
                except (SyntaxError, ValueError):
                    # Unparseable strings get the base class's error.
                    parsed = None
        if isinstance(parsed, dict):
            pipeline = parsed.get("pipeline")
            if isinstance(pipeline, list):
                _refuse_unsupported_documentdb_stages(pipeline)
        return await super().count_query(query)
