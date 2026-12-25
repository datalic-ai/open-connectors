"""
OpenSearch connector — wraps opensearch-py with datalic-db-core unified interface.

Very similar to Elasticsearch but uses opensearchpy.AsyncOpenSearch.
Supports AWS managed OpenSearch via AWSV4SignerAuth.
"""

from __future__ import annotations

import fnmatch
import json
import logging
import time
from typing import Any, Dict, Mapping

from opensearchpy import AsyncOpenSearch

from datalic_opensearch.aggregations import aggregation_rows, aggregations_truncated, columns_of
from datalic_opensearch.authoring import AUTHORING_GUIDANCE
from datalic_db_core import (
    ColumnInfo,
    ColumnRole,
    ColumnStats,
    DatabaseStats,
    QueryResponse,
    SchemaResponse,
    TableStats,
    classify_result_columns_sql,
    normalize_type,
)
from datalic_db_core.security import validate_identifier

from datalic_db_core.read_only import (
    READ_ONLY_ERROR_MSG,
    ReadOnlyViolationError,
)

from datalic_opensearch.writeback import OpenSearchWriteMixin

from datalic_opensearch.access_policy import OpenSearchAccessPolicyMixin
from datalic_opensearch.prep import OpenSearchPrepMixin
from datalic_opensearch.vector_search import OpenSearchVectorSearchMixin
from datalic_opensearch.hybrid_search import OpenSearchHybridSearchMixin
from datalic_opensearch.objects import (
    OpenSearchObjectDDLMixin,
    OpenSearchObjectListMixin,
    OpenSearchObjectSearchMixin,
)
from datalic_opensearch.rowwrite import OpensearchRowWriteMixin


logger = logging.getLogger(__name__)


class OpenSearchConnector(
    OpenSearchWriteMixin,
    OpensearchRowWriteMixin,
    OpenSearchPrepMixin,
    OpenSearchObjectListMixin,
    OpenSearchObjectDDLMixin,
    OpenSearchObjectSearchMixin,
    OpenSearchVectorSearchMixin,
    OpenSearchHybridSearchMixin,
    OpenSearchAccessPolicyMixin,
):
    """OpenSearch connector with search, aggregations, and cluster management."""

    database_type = "opensearch"
    # Query-writing note db-core hands the query author for this dialect
    # (datalic_db_core.authoring_guidance); the text is this connector's.
    authoring_guidance = AUTHORING_GUIDANCE
    # An OpenSearch object is a single index name — no database, no schema.
    # The access policy keys a grant on the object name alone and rejects a
    # grant authored with a schema.
    OBJECT_REF_LEVELS = 1

    def __init__(self, config: dict[str, Any]) -> None:
        self.config = config
        self._client: AsyncOpenSearch | None = None

    # --- Connection ---

    async def connect(self) -> None:
        if self._client is not None:
            return

        host = self.config.get("host", "localhost")
        port = self.config.get("port", 9200)
        use_ssl = self.config.get("use_ssl", False)
        verify_certs = self.config.get("verify_certs", True)
        scheme = "https" if use_ssl else "http"

        params: dict[str, Any] = {
            "hosts": [{"host": host, "port": port}],
            "use_ssl": use_ssl,
            "verify_certs": verify_certs,
            "ssl_show_warn": False,
            "scheme": scheme,
        }

        # AWS auth
        aws_region = self.config.get("aws_region")
        if aws_region:
            params["http_auth"] = self._build_aws_auth(aws_region)
        else:
            username = self.config.get("username") or self.config.get("user")
            password = self.config.get("password")
            if username and password:
                params["http_auth"] = (username, password)

        params["timeout"] = self.config.get("timeout", 120)

        self._client = AsyncOpenSearch(**params)
        await self._client.ping()

    def _build_aws_auth(self, region: str) -> Any:
        """Build AWS V4 signer auth for managed OpenSearch."""
        try:
            import boto3
            from requests_aws4auth import AWS4Auth
            service = self.config.get("aws_service", "es")  # "es" or "aoss" for serverless
            credentials = boto3.Session().get_credentials()
            return AWS4Auth(
                credentials.access_key, credentials.secret_key,
                region, service, session_token=credentials.token,
            )
        except ImportError:
            raise ImportError(
                "AWS auth requires boto3 and requests-aws4auth. "
                "Install with: pip install datalic-opensearch[aws]"
            )

    async def disconnect(self) -> None:
        if self._client:
            await self._client.close()
            self._client = None

    async def test_connection(self) -> bool:
        try:
            if not self._client:
                await self.connect()
            return await self._client.ping()
        except Exception:
            return False

    # --- Schema ---

    async def list_tables(self, schema: str | None = None) -> list[dict[str, Any]]:
        """List indices with the contract ``{name, schema, fully_qualified}``.

        OpenSearch has no logical schema — indexes are top-level
        identifiers. ``schema`` is None and ``fully_qualified`` equals
        ``name``, matching the contract for connectors without a logical
        scope.

        The string is ready to drop into a ``_search`` URL path or a
        cross-index ``_search`` body.
        """
        try:
            indices = await self._client.cat.indices(format="json", h="index")
            names = sorted(
                idx["index"] for idx in indices
                if not idx["index"].startswith(".")
            )
        except Exception:
            result = await self._client.indices.get(index="*")
            names = sorted(k for k in result.keys() if not k.startswith("."))
        return [
            {"name": n, "schema": None, "fully_qualified": n}
            for n in names
        ]

    async def describe_table(self, table: str, schema: str | None = None) -> SchemaResponse:
        """Get index mappings as columns."""
        validate_identifier(table, "index name")
        mapping = await self._client.indices.get_mapping(index=table)
        properties = mapping[table]["mappings"].get("properties", {})

        columns: list[ColumnInfo] = []
        self._extract_mapping_fields(properties, columns, "")

        # Every OpenSearch document is addressed by its meta `_id`, which is not
        # part of the index mapping properties. read_rows already injects it into
        # each row; surface it as the primary-key column (first) so the editable
        # grid can identify a document to update/delete. Without primary_key the
        # grid disables editing with "no primary key".
        columns = [c for c in columns if c.name != "_id"]
        columns.insert(0, ColumnInfo(
            name="_id", data_type=normalize_type("keyword"), native_type="_id",
            nullable=False, primary_key=True,
        ))

        # Get doc count
        count_result = await self._client.count(index=table)
        doc_count = count_result.get("count", 0)

        return SchemaResponse(
            name=table, database_type="opensearch", columns=columns,
            row_count=doc_count, table_type="INDEX",
        )

    def _extract_mapping_fields(
        self, properties: dict, columns: list, prefix: str
    ) -> None:
        for name, info in properties.items():
            full_name = f"{prefix}{name}" if not prefix else f"{prefix}.{name}"
            os_type = info.get("type", "object")
            columns.append(ColumnInfo(
                name=full_name, data_type=normalize_type(os_type), native_type=os_type,
            ))
            if "properties" in info and not prefix:
                self._extract_mapping_fields(info["properties"], columns, full_name)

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
        # Grid-browse paging/sort applied natively to the search body. The
        # field name and sort clause are OpenSearch-specific so the driver
        # composes them, never a cross-dialect caller.
        # When neither order_by nor offset is set the request body is built
        # exactly as before — the default path is byte-for-byte unchanged.
        direction = (order_dir or "asc").lower()
        if direction not in ("asc", "desc"):
            raise ValueError(
                f"unknown sort direction: {order_dir!r} (expected 'asc' or 'desc')"
            )
        if isinstance(query, str):
            query = json.loads(query)
        if not isinstance(query, dict):
            raise ValueError("OpenSearch requires Query DSL (dict)")

        # Require an explicit index. Historically this defaulted to
        # "*" (cross-index wildcard search) — same bug shape as Mongo's
        # ``names[0]`` fallback. Loud error instead so the agent
        # doesn't silently search every index.
        index = query.pop("index", query.pop("_index", None))
        if not index or (isinstance(index, str) and not index.strip()):
            raise ValueError(_OS_INDEX_REQUIRED_MSG)
        if isinstance(index, str) and index.startswith("."):
            raise ValueError("Access to system indices blocked")
        if isinstance(index, str) and index.strip() in ("*", "_all"):
            raise ValueError(
                "Cross-index wildcard search ('*' / '_all') is rejected "
                "— specify a single index name. If you really want to "
                "search across multiple indices, list them explicitly: "
                '"index": "orders,customers"'
            )
        body = query
        if "size" not in body:
            body["size"] = max_rows
        if order_by:
            body["sort"] = [{order_by: {"order": direction}}]
        if offset:
            body["from"] = int(offset)

        start = time.perf_counter()
        result = await self._client.search(index=index, body=body)
        elapsed = int((time.perf_counter() - start) * 1000)

        hits = result.get("hits", {}).get("hits", [])
        rows = []
        for hit in hits:
            row = hit.get("_source", {})
            row["_id"] = hit.get("_id", "")
            row["_index"] = hit.get("_index", "")
            row["_score"] = hit.get("_score")
            # A ``highlight`` request returns the matched fragments beside
            # ``_source``, not inside it; keep them so a search result can
            # show why a document matched.
            if hit.get("highlight"):
                row["_highlight"] = hit["highlight"]
            rows.append(row)

        total = result.get("hits", {}).get("total", {})
        total_count = total.get("value") if isinstance(total, dict) else total
        # Hits were cut short only when the request asked for documents
        # (``size: 0`` + ``aggs`` asks for none, so no hit is "missing").
        hits_truncated = bool(body.get("size")) and len(rows) < (total_count or 0)

        # Counts / group-bys / metrics come back under ``aggregations``, not
        # ``hits``; callers only read rows, so flatten them into rows (one
        # per leaf bucket) ahead of any hit rows. Without this an
        # aggregation request answered with zero rows.
        aggregations = result.get("aggregations")
        if aggregations:
            agg_rows = aggregation_rows(aggregations)
            rows = agg_rows + rows
            columns = columns_of(rows)
            truncated = hits_truncated or aggregations_truncated(aggregations)
        elif body.get("size") == 0 and total_count is not None:
            # ``size: 0`` without aggregations asks only "how many match":
            # the answer is the hit total, so return it as the one row
            # (``count``), like ``_count``. Without this a count request
            # answered with zero rows and the caller saw no result at all.
            rows = [{"count": total_count}]
            columns = ["count"]
            truncated = False
        else:
            columns = list(rows[0].keys()) if rows else []
            truncated = len(rows) < (total_count or 0)

        return QueryResponse(
            columns=columns, rows=rows, row_count=len(rows),
            execution_time_ms=elapsed, database_type="opensearch",
            query=json.dumps(body), truncated=truncated,
            total_row_count=total_count,
        )

    # --- Metadata ---

    async def get_version(self) -> str:
        info = await self._client.info()
        return f"OpenSearch {info['version']['number']}"

    async def get_database_stats(self) -> DatabaseStats:
        info = await self._client.info()
        health = await self._client.cluster.health()
        stats = await self._client.cluster.stats()

        indices = stats.get("indices", {})
        return DatabaseStats(
            database_name=health.get("cluster_name", ""),
            database_type="opensearch",
            version=f"OpenSearch {info['version']['number']}",
            total_size=indices.get("store", {}).get("size", "0b"),
            total_size_bytes=indices.get("store", {}).get("size_in_bytes"),
            table_count=indices.get("count", 0),
            active_connections=stats.get("nodes", {}).get("count", {}).get("total"),
            extra={
                "cluster_status": health.get("status"),
                "number_of_nodes": health.get("number_of_nodes"),
                "active_shards": health.get("active_shards"),
                "docs_count": indices.get("docs", {}).get("count"),
            },
        )

    # --- Table Stats (index stats) ---

    async def get_table_stats(self, table: str, schema: str | None = None) -> TableStats:
        stats = await self._client.indices.stats(index=table)
        total = stats.get("_all", {}).get("total", {})
        docs = total.get("docs", {})
        store = total.get("store", {})

        return TableStats(
            name=table, row_count=docs.get("count"),
            total_size=store.get("size", "0b"),
            total_size_bytes=store.get("size_in_bytes"),
            extra={
                "docs_deleted": docs.get("deleted"),
                "segments_count": total.get("segments", {}).get("count"),
            },
        )

    # --- Column Stats (Semantic Layer) ---

    async def get_column_stats(
        self, table: str, schema: str | None = None
    ) -> dict[str, ColumnStats]:
        """Get per-field statistics using OpenSearch aggregations."""
        result: dict[str, ColumnStats] = {}

        count_resp = await self._client.count(index=table)
        total = count_resp.get("count", 0)
        if total == 0:
            return result

        mapping = await self._client.indices.get_mapping(index=table)
        index_name = list(mapping.keys())[0] if mapping else table
        properties = mapping.get(index_name, {}).get("mappings", {}).get("properties", {})

        for field_name, field_info in properties.items():
            field_type = field_info.get("type", "object")
            if field_type in ("object", "nested"):
                continue

            stats = ColumnStats(total_count=total)

            try:
                aggs: dict[str, Any] = {
                    "card": {"cardinality": {"field": field_name}},
                    "missing": {"missing": {"field": field_name}},
                }
                if field_type in ("long", "integer", "short", "byte", "double", "float", "half_float", "scaled_float"):
                    aggs["stats"] = {"stats": {"field": field_name}}

                resp = await self._client.search(index=table, size=0, body={"aggs": aggs})
                agg_result = resp.get("aggregations", {})

                stats.distinct_count = agg_result.get("card", {}).get("value", 0)
                stats.null_count = agg_result.get("missing", {}).get("doc_count", 0)
                stats.null_percentage = stats.null_count / total if total > 0 else 0
                stats.is_unique = stats.distinct_count >= (total - stats.null_count) * 0.99
                stats.is_categorical = 0 < stats.distinct_count <= 50

                if "stats" in agg_result:
                    s = agg_result["stats"]
                    stats.min_value = s.get("min")
                    stats.max_value = s.get("max")
                    stats.avg_value = s.get("avg")

                if stats.is_categorical and field_type in ("keyword", "boolean"):
                    terms_resp = await self._client.search(
                        index=table, size=0,
                        body={"aggs": {"top": {"terms": {"field": field_name, "size": 20}}}},
                    )
                    buckets = terms_resp.get("aggregations", {}).get("top", {}).get("buckets", [])
                    if buckets:
                        stats.sample_values = [
                            {"value": str(b["key"]), "count": b["doc_count"],
                             "pct": round(b["doc_count"] / total * 100, 1) if total > 0 else 0}
                            for b in buckets
                        ]

            except Exception:
                pass

            result[field_name] = stats

        return result

    # ------------------------------------------------------------------
    # analyze_column — single-column rich envelope
    # ------------------------------------------------------------------
    #
    # Identical contract to ``datalic_elasticsearch.ElasticsearchConnector
    # .analyze_column`` — OpenSearch is wire-compatible with Elasticsearch
    # 7.x, and the ES SDK methods used here all exist on ``opensearchpy``
    # too. Returns the same ``analyze_column`` envelope shape that the
    # SQL mixin and Mongo connector both produce, so the agent's
    # analyze_column tool + the engine's env_snapshot pre-injection
    # (via describe_dataset) work transparently across all dialects.

    async def analyze_column(
        self,
        table: str,
        column: str,
        where_clause: str | None = None,
        top_n: int = 10,
        schema: str | None = None,
    ) -> dict[str, Any]:
        """Rich single-column envelope for an OpenSearch index.

        ``schema`` is accepted for the shared ``analyze_column`` protocol and
        ignored: indices have no schema level.
        """
        if not isinstance(table, str) or not table or table.startswith("."):
            raise ValueError(f"invalid index name: {table!r}")
        if not isinstance(column, str) or not column:
            raise ValueError(f"invalid field path: {column!r}")
        if top_n < 1 or top_n > 100:
            raise ValueError(f"top_n must be in [1, 100]; got {top_n}")

        try:
            mapping = await self._client.indices.get_mapping(index=table)
        except Exception as e:  # noqa: BLE001
            raise ValueError(
                f"could not read mapping for index {table!r}: {e}"
            ) from e
        index_name = list(mapping.keys())[0] if mapping else table
        props = (
            mapping.get(index_name, {})
            .get("mappings", {})
            .get("properties", {})
        )
        field_info: Dict[str, Any] = {}
        cursor = props
        for part in column.split("."):
            if not isinstance(cursor, dict):
                cursor = {}
                break
            entry = cursor.get(part) or {}
            field_info = entry
            cursor = entry.get("properties") or {}
        field_type = (field_info or {}).get("type") or "unknown"

        is_numeric = field_type in (
            "long", "integer", "short", "byte",
            "double", "float", "half_float", "scaled_float",
        )
        is_date = field_type in ("date", "date_nanos")
        is_categorical_kind = field_type in ("keyword", "boolean", "ip")

        body: Dict[str, Any] = {"size": 0}
        if where_clause:
            try:
                body["query"] = json.loads(where_clause)
            except json.JSONDecodeError as e:
                raise ValueError(
                    f"where_clause must be valid JSON: {e.msg}"
                ) from e

        aggs: Dict[str, Any] = {
            "card": {"cardinality": {"field": column}},
            "missing": {"missing": {"field": column}},
        }
        if is_numeric:
            aggs["stats"] = {"extended_stats": {"field": column}}
        if is_date:
            aggs["stats"] = {"stats": {"field": column}}

        try:
            resp = await self._client.search(index=table, body=body, aggs=aggs)
        except Exception as e:  # noqa: BLE001
            raise ValueError(
                f"analyze_column failed for {table}.{column}: {e}"
            ) from e

        total_block = (resp.get("hits") or {}).get("total") or {}
        if isinstance(total_block, dict):
            row_count = int(total_block.get("value") or 0)
        else:
            row_count = int(total_block or 0)
        if row_count == 0:
            try:
                count_resp = await self._client.count(index=table)
                row_count = int(count_resp.get("count") or 0)
            except Exception:  # noqa: BLE001
                pass

        agg_result = resp.get("aggregations") or {}
        distinct = int((agg_result.get("card") or {}).get("value") or 0)
        null_count = int((agg_result.get("missing") or {}).get("doc_count") or 0)
        non_null = max(row_count - null_count, 0)
        null_rate = (null_count / row_count) if row_count else 0.0
        cardinality_ratio = (distinct / row_count) if row_count else 0.0

        stats_block = agg_result.get("stats") or {}
        min_v = stats_block.get("min")
        max_v = stats_block.get("max")
        mean = stats_block.get("avg")
        stddev = stats_block.get("std_deviation")

        envelope: Dict[str, Any] = {
            "row_count": row_count,
            "non_null_count": non_null,
            "null_count": null_count,
            "null_rate": null_rate,
            "distinct_count": distinct,
            "cardinality_ratio": cardinality_ratio,
            "min": min_v,
            "max": max_v,
            "mean": float(mean) if mean is not None else None,
            "stddev": float(stddev) if stddev is not None else None,
            "top_values": None,
            "top_values_skipped_reason": None,
            "inferred_type": (
                "numeric" if is_numeric
                else "datetime" if is_date
                else "boolean" if field_type == "boolean"
                else "string" if is_categorical_kind or field_type in ("text",)
                else "other"
            ),
            "schema_type": field_type,
        }

        if distinct == 0:
            envelope["top_values_skipped_reason"] = (
                "field has zero distinct values"
            )
        elif distinct > top_n * 10:
            envelope["top_values_skipped_reason"] = (
                f"high cardinality ({distinct:,} distinct > threshold "
                f"{top_n * 10:,}); top-N sample is not representative — "
                "filter with where_clause and re-run"
            )
        elif is_categorical_kind:
            try:
                terms_body: Dict[str, Any] = {"size": 0}
                if "query" in body:
                    terms_body["query"] = body["query"]
                terms_resp = await self._client.search(
                    index=table,
                    body=terms_body,
                    aggs={"top": {"terms": {"field": column, "size": top_n}}},
                )
                buckets = (
                    (terms_resp.get("aggregations") or {})
                    .get("top", {})
                    .get("buckets", [])
                )
                if buckets:
                    envelope["top_values"] = [
                        {"value": b.get("key"), "count": int(b.get("doc_count") or 0)}
                        for b in buckets
                    ]
            except Exception as e:  # noqa: BLE001
                envelope["top_values_skipped_reason"] = (
                    f"terms aggregation failed: {e}"
                )

        return envelope

    # --- Sample ---

    async def sample(self, table: str, limit: int = 5) -> QueryResponse:
        return await self.execute(
            {"index": table, "size": limit, "query": {"match_all": {}}},
            max_rows=limit,
        )

    async def read_rows(
        self, table: str, limit: int, offset: int = 0,
        order_by: str | None = None, order_dir: str = "asc",
    ) -> QueryResponse:
        """Deterministic read (datalic_db_core.SupportsRowRead).

        A plain search can't faithfully read a large index — the result
        window caps ``size``/``from`` (10k by default). This pages the whole
        index with a scroll cursor, gathers ``offset + limit`` docs, then
        returns the slice — so a data diff sees every doc of a small index.

        Default sort is ``_doc`` (fastest scroll order). When ``order_by`` is
        given the grid sorts by that field with ``_doc`` as a stable tiebreak.
        """
        direction = (order_dir or "asc").lower()
        if direction not in ("asc", "desc"):
            raise ValueError(
                f"unknown sort direction: {order_dir!r} (expected 'asc' or 'desc')"
            )
        validate_identifier(table, "index name")
        want = max(0, int(offset)) + max(1, int(limit))
        rows: list[dict[str, Any]] = []
        sort: list[Any] = (
            [{order_by: {"order": direction}}, "_doc"] if order_by else ["_doc"]
        )
        body = {"query": {"match_all": {}}, "sort": sort, "size": min(want, 10000)}
        resp = await self._client.search(index=table, body=body, scroll="1m")
        scroll_id = resp.get("_scroll_id")
        try:
            while True:
                hits = resp.get("hits", {}).get("hits", [])
                if not hits:
                    break
                for hit in hits:
                    row = dict(hit.get("_source", {}))
                    row["_id"] = hit.get("_id", "")
                    rows.append(row)
                if len(rows) >= want:
                    break
                resp = await self._client.scroll(scroll_id=scroll_id, scroll="1m")
                scroll_id = resp.get("_scroll_id")
        finally:
            if scroll_id:
                try:
                    await self._client.clear_scroll(scroll_id=scroll_id)
                except Exception:
                    logger.debug("[opensearch.read_rows] clear_scroll failed", exc_info=True)
        page = rows[int(offset):int(offset) + int(limit)]
        columns = list(page[0].keys()) if page else []
        return QueryResponse(
            columns=columns, rows=page, row_count=len(page),
            database_type="opensearch",
        )

    async def count_rows(self, table: str, schema: str | None = None) -> int:
        """Exact doc count (datalic_db_core.SupportsRowCount).

        Pairs with read_rows so the browse grid shows the full index total.
        Uses the count API — exact, not the cat-indices metadata estimate —
        since a paging UI's total must be right.
        """
        validate_identifier(table, "index name")
        resp = await self._client.count(index=table)
        return int(resp["count"])

    async def count_query(self, query: str | dict) -> int:
        """Exact hit count of a query result (SupportsQueryCount).

        Uses the OpenSearch _count API on the same index and query body that
        execute() runs, so the console result footer can show an exact total
        instead of "50+". Accepts the same query shape as execute() — a dict
        (or JSON string) with a top-level "index" key and an optional "query"
        sub-key. The "size" field is irrelevant to _count: the API always
        returns the full match count regardless of any pagination parameters,
        which is exactly the semantics needed for an accurate footer total.
        Native OpenSearch DSL — not SQL — per the dialect-lives-in-the-connector
        rule.
        """
        if isinstance(query, str):
            query = json.loads(query)
        if not isinstance(query, dict):
            raise ValueError("OpenSearch requires Query DSL (dict)")

        # enforce_read_only checks method/endpoint keys; a plain DSL dict has
        # neither, so the call is always a no-op here, but we include it so
        # the contract is identical to execute() for any caller that passes a
        # full request envelope.
        self.enforce_read_only(query)

        # Extract the index using the same key precedence as execute().
        # Use a copy so the caller's dict is not mutated.
        query = dict(query)
        index = query.pop("index", query.pop("_index", None))
        if not index or (isinstance(index, str) and not index.strip()):
            raise ValueError(_OS_INDEX_REQUIRED_MSG)
        if isinstance(index, str) and index.startswith("."):
            raise ValueError("Access to system indices blocked")
        if isinstance(index, str) and index.strip() in ("*", "_all"):
            raise ValueError(
                "Cross-index wildcard search ('*' / '_all') is rejected "
                "— specify a single index name. If you really want to "
                "search across multiple indices, list them explicitly: "
                '"index": "orders,customers"'
            )

        # Pull the "query" sub-key if present; _count body takes {"query": ...}.
        query_body = query.get("query")
        count_body: dict = {}
        if query_body is not None:
            count_body["query"] = query_body

        resp = await self._client.count(index=index, body=count_body)
        return int(resp["count"])

    # --- Policy-scoped execution (SupportsScopedExecute seam) ---

    async def execute_scoped(
        self,
        query: str | dict,
        scopes: Mapping[str, dict[str, Any]],
        *,
        max_rows: int = 1000,
    ) -> QueryResponse:
        """Execute ``query`` with the target index's access-policy scope
        folded into the search body.

        ``scopes`` maps an index's listed name (as returned by
        :meth:`list_tables` — the bare index name) to the scope composed by
        :meth:`apply_access_policy`::

            {"filter": [<Query DSL clause>, ...], "source_includes": [<field>, ...]}

        When the payload's target index is scoped, the user's query is
        WRAPPED — never parsed or rewritten::

            {"bool": {"must": [<user query or match_all>], "filter": [<clauses>]}}

        and ``_source`` is FORCED to ``{"includes": <visible fields>}``,
        overriding any user-supplied ``_source`` — so every row filter
        applies before anything else sees a document, and a masked field
        never leaves the cluster. A payload with no ``query`` key is valid:
        it becomes ``match_all`` inside the same ``bool.filter`` wrapper
        (presence-checked explicitly — an empty-but-present query is not
        confused with an absent one). Aggregations pass through and inherit
        the filtered context, exactly like a filtered search. ``size`` is
        capped at ``max_rows``. The composed body runs through the ordinary
        :meth:`execute` path (same index validation, same read-only
        contract as :meth:`count_query`, same response shape).

        Fail-closed refusals (``ValueError``):

        - a multi-index, wildcard, or ``_all`` target that could touch a
          scoped index — a single wrapped body cannot apply per-index scopes;
        - a ``terms`` lookup clause that reads values from a scoped index
          anywhere in the body — that sub-read runs against the raw index,
          which the scope cannot reach (found by a structural walk over the
          parsed body, never a regex over serialized text);
        - body features that return field values outside the ``_source``
          mask or bypass the wrapped query: ``script_fields``,
          ``stored_fields``, ``fields``, ``docvalue_fields``, ``highlight``,
          ``pit``;
        - a payload shape that cannot be classified (not a dict / not valid
          JSON, or a malformed scope entry).
        """
        if isinstance(query, str):
            try:
                parsed = json.loads(query)
            except json.JSONDecodeError as e:
                raise ValueError(
                    "OpenSearch `query` must be a Query DSL object (a real "
                    "dict) or its JSON encoding. The string you sent could "
                    "not be parsed: " + str(e)
                ) from e
            return await self.execute_scoped(parsed, scopes, max_rows=max_rows)
        if not isinstance(query, dict):
            raise ValueError("OpenSearch requires Query DSL (dict)")

        # enforce_read_only checks method/endpoint keys; a plain DSL dict has
        # neither, so the call is always a no-op here, but we include it so
        # the contract is identical to execute() / count_query() for any
        # caller that passes a full request envelope.
        self.enforce_read_only(query)

        # Work on a copy — execute() pops keys, and the caller's dict must
        # not be mutated by a refused attempt.
        body = dict(query)
        index = body.pop("index", body.pop("_index", None))
        if index is None or (isinstance(index, str) and not index.strip()):
            raise ValueError(_OS_INDEX_REQUIRED_MSG)

        # Refuse terms-lookup sub-reads of a scoped index BEFORE composing —
        # a lookup fetches values from another index's document, a read the
        # wrapped scope cannot reach.
        _refuse_scoped_terms_lookups(body, set(scopes))

        scope = _scope_for_target(index, scopes)
        if scope is None:
            # Target index is not constrained — the scoped read would equal
            # a plain read (lookup sub-reads were already checked above).
            return await self.execute({**body, "index": index}, max_rows=max_rows)

        filters, includes = _validate_scope_shape(index, scope)

        for feature in _OS_MASK_BYPASSING_BODY_KEYS:
            if feature in body:
                raise ValueError(
                    f"{feature!r} is rejected on a policy-scoped index: it "
                    f"returns field values outside the _source mask (or "
                    f"bypasses the scoped query), so it could leak a masked "
                    f"field — refusing (fail closed). Request fields through "
                    f"_source; the scope already constrains it."
                )

        # Presence check, not truthiness: an absent query means match_all,
        # but a present-and-empty one is forwarded as the user wrote it.
        user_query = body.pop("query") if "query" in body else {"match_all": {}}
        body.pop("_source", None)  # the mask overrides any user _source
        body["query"] = {"bool": {"must": [user_query], "filter": list(filters)}}
        body["_source"] = {"includes": list(includes)}
        if "size" in body and int(body["size"]) > max_rows:
            body["size"] = max_rows

        return await self.execute({**body, "index": index}, max_rows=max_rows)

    # ------------------------------------------------------------------
    # cohort_first_seen / repeat_purchase — same shape
    # as the Elasticsearch driver; OpenSearch's _search/composite-agg
    # API is wire-compatible.
    # ------------------------------------------------------------------

    async def cohort_first_seen(
        self,
        table: str,
        id_column: str,
        time_column: str,
    ) -> list[dict[str, Any]]:
        if not isinstance(id_column, str) or not id_column:
            raise ValueError(f"invalid id_column: {id_column!r}")
        if not isinstance(time_column, str) or not time_column:
            raise ValueError(f"invalid time_column: {time_column!r}")
        await self.connect()
        result: list[dict[str, Any]] = []
        after: dict[str, Any] | None = None
        while True:
            agg_body: dict[str, Any] = {
                "ids": {
                    "composite": {
                        "size": 10000,
                        "sources": [
                            {"id": {"terms": {"field": id_column}}}
                        ],
                    },
                    "aggs": {
                        "first_seen": {"min": {"field": time_column}}
                    },
                }
            }
            if after:
                agg_body["ids"]["composite"]["after"] = after
            resp = await self._client.search(
                index=table,
                body={
                    "size": 0,
                    "aggs": agg_body,
                    "query": {"bool": {"must": [
                        {"exists": {"field": id_column}},
                        {"exists": {"field": time_column}},
                    ]}},
                },
            )
            agg = resp.get("aggregations", {}).get("ids", {})
            buckets = agg.get("buckets", [])
            for b in buckets:
                key = b.get("key") or {}
                fs = b.get("first_seen", {})
                ts = fs.get("value_as_string") or fs.get("value")
                result.append(
                    {"id": key.get("id"), "first_seen": ts}
                )
            after = agg.get("after_key")
            if not after or not buckets:
                break
        return result

    async def repeat_purchase(
        self,
        table: str,
        id_column: str,
        time_column: str,
    ) -> dict[str, Any]:
        firsts = await self.cohort_first_seen(table, id_column, time_column)
        if not firsts:
            return {
                "cohort_periods": [],
                "cohort_sizes": {},
                "repeat_rate_by_period": {},
            }
        await self.connect()
        max_pairs: dict[Any, Any] = {}
        after: dict[str, Any] | None = None
        while True:
            agg_body: dict[str, Any] = {
                "ids": {
                    "composite": {
                        "size": 10000,
                        "sources": [
                            {"id": {"terms": {"field": id_column}}}
                        ],
                    },
                    "aggs": {
                        "last_seen": {"max": {"field": time_column}}
                    },
                }
            }
            if after:
                agg_body["ids"]["composite"]["after"] = after
            resp = await self._client.search(
                index=table,
                body={"size": 0, "aggs": agg_body},
            )
            agg = resp.get("aggregations", {}).get("ids", {})
            buckets = agg.get("buckets", [])
            for b in buckets:
                key = (b.get("key") or {}).get("id")
                ls = b.get("last_seen", {})
                max_pairs[key] = (
                    ls.get("value_as_string") or ls.get("value")
                )
            after = agg.get("after_key")
            if not after or not buckets:
                break
        from datetime import datetime as _dt
        all_first = [r["first_seen"] for r in firsts if r.get("first_seen")]
        period = "quarter"
        if all_first:
            try:
                dts = [
                    _dt.fromisoformat(str(t).replace("Z", "+00:00"))
                    if isinstance(t, str)
                    else t
                    for t in all_first
                ]
                span_days = (max(dts) - min(dts)).days
                if span_days <= 31 * 6:
                    period = "month"
                elif span_days >= 365 * 4:
                    period = "year"
            except Exception:
                pass

        def _label(t: Any) -> str:
            if t is None:
                return "(unknown)"
            try:
                d = (
                    _dt.fromisoformat(str(t).replace("Z", "+00:00"))
                    if isinstance(t, str)
                    else t
                )
                if period == "year":
                    return f"{d.year}"
                if period == "month":
                    return f"{d.year}-{d.month:02d}"
                q = (d.month - 1) // 3 + 1
                return f"{d.year}-Q{q}"
            except Exception:
                return str(t)

        cohort_sizes: dict[str, int] = {}
        cohort_returned: dict[str, int] = {}
        for r in firsts:
            label = _label(r.get("first_seen"))
            cohort_sizes[label] = cohort_sizes.get(label, 0) + 1
            mn = r.get("first_seen")
            mx = max_pairs.get(r.get("id"))
            if mn is not None and mx is not None and str(mx) > str(mn):
                cohort_returned[label] = (
                    cohort_returned.get(label, 0) + 1
                )
        cohort_periods = sorted(cohort_sizes.keys())
        rate_by_period = {
            label: (
                cohort_returned.get(label, 0) / cohort_sizes[label]
                if cohort_sizes[label] else 0.0
            )
            for label in cohort_periods
        }
        return {
            "cohort_periods": cohort_periods,
            "cohort_sizes": cohort_sizes,
            "repeat_rate_by_period": rate_by_period,
            "period": period,
        }

    # ------------------------------------------------------------------
    # Chart-axis classification.
    # Elasticsearch / OpenSearch results expose synthetic metadata
    # alongside `_source.*` fields. Demote them so chart detection
    # never picks them as axes:
    #   - `_score`  — relevance rank, numeric but never a metric.
    #   - `_index`  — index name, categorical but row-uniform.
    #   - `_type`   — deprecated mapping type, categorical, row-uniform.
    # `_id` is already IDENTIFIER via the SQL default.
    # ------------------------------------------------------------------

    _SYNTHETIC_METADATA_COLUMNS = frozenset({"_score", "_index", "_type"})

    def classify_result_columns(
        self,
        columns: list,
        rows: list,
    ):
        roles = list(classify_result_columns_sql(columns, rows))
        for idx, col in enumerate(columns):
            name = (
                col.get("name") if isinstance(col, dict)
                else getattr(col, "name", "")
            ) or ""
            if name.strip().lower() in self._SYNTHETIC_METADATA_COLUMNS:
                roles[idx] = ColumnRole.IDENTIFIER
        return roles

    # OpenSearch is wire-compatible with Elasticsearch + has additional
    # OpenSearch-specific plugins (_plugins/_security, _plugins/_alerting,
    # _plugins/_anomaly_detection, _plugins/_ml, _plugins/_ism).

    def enforce_read_only(self, query: Any) -> None:
        """Block destructive OpenSearch operations on read-only.

        Same shape as Elasticsearch plus OpenSearch-specific
        plugin admin endpoints.
        """
        if not isinstance(query, dict):
            return
        method = (query.get("method") or "GET").upper()
        endpoint = query.get("endpoint") or query.get("path") or ""
        body = query.get("body") or {}

        if _OS_DESTRUCTIVE_ENDPOINT_REGEX.search(endpoint):
            raise ReadOnlyViolationError(READ_ONLY_ERROR_MSG)
        if _OS_PLUGIN_ADMIN_REGEX.search(endpoint):
            raise ReadOnlyViolationError(READ_ONLY_ERROR_MSG)
        if method in ("PUT", "DELETE", "POST") and _OS_INDEX_DDL_REGEX.search(endpoint):
            if not endpoint.endswith("/_search") and not endpoint.endswith("/_count"):
                raise ReadOnlyViolationError(READ_ONLY_ERROR_MSG)
        if isinstance(body, dict):
            script = body.get("script", {})
            if isinstance(script, dict):
                src = script.get("source", "")
                if isinstance(src, str) and _OS_PAINLESS_WRITE_REGEX.search(src):
                    raise ReadOnlyViolationError(READ_ONLY_ERROR_MSG)

    async def introspect_scope(self) -> dict:
        """OS-2: returns OpenSearch indices (filters system + plugin internals)."""
        await self.connect()
        databases: list[dict[str, Any]] = []
        objects: list[dict[str, Any]] = []
        try:
            cluster_info = await self._client.info()
            cluster_name = cluster_info.get("cluster_name", "opensearch")
            cat = await self._client.cat.indices(format="json", expand_wildcards="all")
            user = []
            for idx in cat:
                name = idx.get("index", "")
                if not name or any(name.startswith(p) for p in _OS_SYSTEM_INDEX_PREFIXES):
                    continue
                user.append(name)
                objects.append({
                    "database": cluster_name,
                    "schema": None,
                    "name": name,
                    "object_type": "index",
                    "is_writable_target": True,
                    "is_federation_route": False,
                })
            databases.append({
                "name": cluster_name,
                "schema_count": 1,
                "table_count": len(user),
            })
        except Exception as e:
            logger.warning("introspect_scope failed: %s", e, exc_info=True)
        return {"databases": databases, "objects": objects}


import re as _re  # noqa: E402

_OS_SYSTEM_INDEX_PREFIXES = (
    ".opendistro", ".opensearch", ".plugins", ".kibana", ".security-",
    ".fleet", ".async-search", ".monitoring", ".tasks", ".transform",
    ".geoip", ".watches", ".triggered", ".ml-",
)

_OS_DESTRUCTIVE_ENDPOINT_REGEX = _re.compile(
    r"_delete_by_query|_update_by_query|_update|"
    r"_close|_open|_aliases|"
    r"_ingest/pipeline|"
    r"_snapshot|_security|"
    r"_cluster/settings"
)
_OS_PLUGIN_ADMIN_REGEX = _re.compile(
    r"_plugins/_(?:security|alerting|anomaly_detection|ml|ism)/"
)
_OS_INDEX_DDL_REGEX = _re.compile(r"^/[^/_]+(?:/_doc(?:/[^/]+)?)?/?$")
_OS_PAINLESS_WRITE_REGEX = _re.compile(
    r"\bctx\._?source\b\s*[\.\[][^=]*=", _re.IGNORECASE,
)


# ── Policy-scoped execution helpers (execute_scoped) ─────────────────

# Search-body options that return field values outside the ``_source``
# mask, or read documents outside the wrapped query, on a policy-scoped
# index. Each is refused (fail closed) rather than filtered:
#   - script_fields / stored_fields / fields / docvalue_fields — fetch
#     field values through channels _source filtering does not touch.
#   - highlight — echoes fragments of field CONTENT in the response,
#     regardless of the _source mask.
#   - pit — a point-in-time search carries its own index binding and
#     ignores the request's index target, bypassing scope resolution.
_OS_MASK_BYPASSING_BODY_KEYS = (
    "script_fields",
    "stored_fields",
    "fields",
    "docvalue_fields",
    "highlight",
    "pit",
)


def _scope_for_target(
    index: Any, scopes: Mapping[str, dict[str, Any]]
) -> dict[str, Any] | None:
    """Return the scope for the payload's target index, or None if unscoped.

    Scope keys are listed names — for OpenSearch, the bare index name
    (list_tables' ``fully_qualified`` equals ``name``). A target that can
    reach MORE than one index (a list, a comma list, a wildcard pattern,
    ``_all``) is refused whenever it could touch a scoped index: one wrapped
    body cannot apply per-index scopes, and running the scoped index through
    it would leak (fail closed). A multi-index target that provably touches
    no scoped index passes through unscoped — execute() applies its own
    wildcard rules to it.
    """
    if isinstance(index, (list, tuple)):
        for part in index:
            if _touches_scoped(str(part), scopes):
                raise ValueError(_OS_SCOPED_MULTI_TARGET_MSG)
        return None
    if not isinstance(index, str):
        raise ValueError(
            f"unclassifiable index target of type {type(index).__name__} — "
            f"cannot prove it avoids the policy-scoped indices, refusing "
            f"(fail closed)"
        )
    target = index.strip()
    if target in ("*", "_all"):
        # execute() rejects these outright too; refuse here with the scope
        # rationale so the caller sees why the scoped path stopped it.
        raise ValueError(_OS_SCOPED_MULTI_TARGET_MSG)
    if "," in target:
        parts = [p.strip() for p in target.split(",") if p.strip()]
        for part in parts:
            if _touches_scoped(part, scopes):
                raise ValueError(_OS_SCOPED_MULTI_TARGET_MSG)
        return None
    if _is_wildcard(target):
        if _touches_scoped(target, scopes):
            raise ValueError(_OS_SCOPED_MULTI_TARGET_MSG)
        return None
    return scopes.get(target)


def _is_wildcard(name: str) -> bool:
    """True when an index target is a pattern rather than a literal name."""
    return "*" in name or "?" in name


def _touches_scoped(part: str, scopes: Mapping[str, dict[str, Any]]) -> bool:
    """True when one element of a multi-index target reaches a scoped index."""
    if part in ("*", "_all"):
        return bool(scopes)
    if _is_wildcard(part):
        return any(fnmatch.fnmatchcase(name, part) for name in scopes)
    return part in scopes


def _validate_scope_shape(
    index: str, scope: Any
) -> tuple[list[dict[str, Any]], list[str]]:
    """Return ``(filters, source_includes)`` from a scope entry, or raise.

    The scope shape is composed by ``apply_access_policy`` (see
    ``datalic_opensearch.access_policy``); anything else is unclassifiable
    and refused — running the query without the scope would drop the policy
    (fail closed).
    """
    if (
        isinstance(scope, dict)
        and isinstance(scope.get("filter"), list)
        and isinstance(scope.get("source_includes"), list)
    ):
        return scope["filter"], scope["source_includes"]
    raise ValueError(
        f"the scope registered for index {index!r} is not the "
        f"{{'filter': [...], 'source_includes': [...]}} shape "
        f"apply_access_policy composes — refusing to run the query without "
        f"an enforceable scope (fail closed)"
    )


def _refuse_scoped_terms_lookups(node: Any, scoped_names: set[str]) -> None:
    """Walk the search body; raise if a ``terms`` lookup reads a scoped index.

    A terms lookup — ``{"terms": {"<field>": {"index": ..., "id": ...,
    "path": ...}}}`` — fetches its value list from another index's document.
    That sub-read runs against the raw index; the wrapped scope cannot reach
    it, so a scoped index appearing there is refused rather than run
    unscoped. Structural walk over dicts/lists — never a regex over
    serialized text — so nested occurrences (bool clauses, function_score,
    aggs filters) are all covered.
    """
    if isinstance(node, dict):
        for key, value in node.items():
            if key == "terms" and isinstance(value, dict):
                for clause in value.values():
                    if not isinstance(clause, dict):
                        continue
                    ref = clause.get("index")
                    if isinstance(ref, str) and ref in scoped_names:
                        raise ValueError(
                            f"terms lookup reads from {ref!r}, an index the "
                            f"access policy constrains. Lookup sub-reads "
                            f"cannot be scoped, so running this would bypass "
                            f"the column mask / row filter — refusing (fail "
                            f"closed). Query the scoped index only as the "
                            f"main search target."
                        )
            _refuse_scoped_terms_lookups(value, scoped_names)
    elif isinstance(node, list):
        for item in node:
            _refuse_scoped_terms_lookups(item, scoped_names)


# Refusal message for any multi-index / wildcard / _all target that could
# reach a policy-scoped index.
_OS_SCOPED_MULTI_TARGET_MSG = (
    "multi-index, wildcard, and '_all' search targets are rejected when "
    "they could touch a policy-scoped index: one wrapped search body cannot "
    "apply per-index scopes, so the scoped index would be read without its "
    "row filter / column mask — refusing (fail closed). Search the scoped "
    "index on its own."
)


# Surfaced when the agent omits ``index`` from the Query DSL dict.
# Mirrors the Mongo and Elasticsearch required-target messages.
_OS_INDEX_REQUIRED_MSG = (
    "OpenSearch queries must specify an index. Pass it as a top-level "
    'key in the query dict: {"index": "orders", "query": {...}, "size": N}.\n'
    "Cross-index wildcard ('*' / '_all') is rejected — list explicit "
    'indices instead: {"index": "orders,customers", ...}.'
)
