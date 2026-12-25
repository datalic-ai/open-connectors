"""
Elasticsearch connector — wraps elasticsearch-py with datalic-db-core unified interface.


Enhanced with queries from: elastic/mcp-server-elasticsearch (official)
"""

from __future__ import annotations

import fnmatch
import json
import logging
import time
from typing import Any, Dict, Mapping

from elasticsearch import AsyncElasticsearch

from datalic_elasticsearch.aggregations import aggregation_rows, aggregations_truncated, columns_of
from datalic_elasticsearch.authoring import AUTHORING_GUIDANCE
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

from datalic_elasticsearch.access_control import _walk_for_painless_mutations
from datalic_elasticsearch.writeback import ElasticsearchWriteMixin

from datalic_elasticsearch.access_policy import ElasticsearchAccessPolicyMixin
from datalic_elasticsearch.prep import ElasticsearchPrepMixin
from datalic_elasticsearch.vector_search import ElasticsearchVectorSearchMixin
from datalic_elasticsearch.hybrid_search import ElasticsearchHybridSearchMixin
from datalic_elasticsearch.rowwrite import ElasticsearchRowWriteMixin
from datalic_elasticsearch.objects import (
    ElasticsearchObjectDDLMixin,
    ElasticsearchObjectListMixin,
    ElasticsearchObjectSearchMixin,
)


logger = logging.getLogger(__name__)


class ElasticsearchConnector(
    ElasticsearchWriteMixin,
    ElasticsearchRowWriteMixin,
    ElasticsearchPrepMixin,
    ElasticsearchObjectListMixin,
    ElasticsearchObjectDDLMixin,
    ElasticsearchObjectSearchMixin,
    ElasticsearchVectorSearchMixin,
    ElasticsearchHybridSearchMixin,
    ElasticsearchAccessPolicyMixin,
):
    """Full-featured Elasticsearch connector with search, aggregations, and cluster management."""

    database_type = "elasticsearch"
    # Query-writing note db-core hands the query author for this dialect
    # (datalic_db_core.authoring_guidance); the text is this connector's.
    authoring_guidance = AUTHORING_GUIDANCE
    # An Elasticsearch object is a single index name — no database, no schema.
    # The access policy keys a grant on the object name alone (dropping both
    # the database and schema levels from the key, though the grant's database
    # field still routes it to this connection) and rejects a grant authored
    # with a schema.
    OBJECT_REF_LEVELS = 1

    def __init__(self, config: dict[str, Any]) -> None:
        self.config = config
        self._client: AsyncElasticsearch | None = None

    # --- Connection ---

    async def connect(self) -> None:
        if self._client is not None:
            return

        params: dict[str, Any] = {}
        cloud_id = self.config.get("cloud_id")
        if cloud_id:
            params["cloud_id"] = cloud_id
        else:
            host = self.config.get("host", "localhost")
            port = self.config.get("port", 9200)
            scheme = self.config.get("scheme", "http")
            params["hosts"] = [f"{scheme}://{host}:{port}"]

        api_key = self.config.get("api_key")
        if api_key:
            params["api_key"] = api_key
        else:
            user = self.config.get("username") or self.config.get("user")
            password = self.config.get("password")
            if user and password:
                params["basic_auth"] = (user, password)

        params["verify_certs"] = self.config.get("verify_certs", True)
        params["request_timeout"] = self.config.get("timeout", 120)

        self._client = AsyncElasticsearch(**params)
        await self._client.ping()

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

        Elasticsearch has no logical schema — indexes are top-level
        identifiers (an index IS the namespace). ``schema`` is ``None``
        and ``fully_qualified`` equals ``name``, matching the contract
        for connectors without a logical scope.

        The string is ready to drop into a ``_search`` URL path or a
        cross-index ``_search`` body.

        System indices (names starting with ``.``) are excluded.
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

        columns = []
        self._extract_mapping_fields(properties, columns, "")

        # Every Elasticsearch document is addressed by its meta `_id`, which is
        # not part of the index mapping properties. read_rows already injects it
        # into each row; surface it as the primary-key column (first) so the
        # editable grid can identify a document to update/delete. Without
        # primary_key the grid disables editing with "no primary key".
        columns = [c for c in columns if c.name != "_id"]
        columns.insert(0, ColumnInfo(
            name="_id", data_type=normalize_type("keyword"), native_type="_id",
            nullable=False, primary_key=True,
        ))

        # Get doc count
        count = await self._client.count(index=table)
        doc_count = count.get("count", 0)

        return SchemaResponse(
            name=table, database_type="elasticsearch", columns=columns,
            row_count=doc_count, table_type="INDEX",
        )

    def _extract_mapping_fields(
        self, properties: dict, columns: list, prefix: str
    ) -> None:
        for name, info in properties.items():
            full_name = f"{prefix}{name}" if not prefix else f"{prefix}.{name}"
            es_type = info.get("type", "object")
            columns.append(ColumnInfo(
                name=full_name, data_type=normalize_type(es_type), native_type=es_type,
            ))
            # Nested properties (1 level)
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
        if isinstance(query, str):
            query = json.loads(query)
        if not isinstance(query, dict):
            raise ValueError("Elasticsearch requires Query DSL (dict)")

        # Require an explicit index. Historically this defaulted to
        # "*" (cross-index wildcard search) which is the same bug
        # shape Mongo had with ``names[0]`` — the agent forgets to
        # specify the target and the connector silently picks one,
        # producing wrong-but-plausible results. Loud error instead.
        index = query.pop("index", query.pop("_index", None))
        if not index or (isinstance(index, str) and not index.strip()):
            raise ValueError(_ES_INDEX_REQUIRED_MSG)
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

        # Grid sort/page (datalic_db_core.SupportsRowRead grid contract).
        # Only touch the body when the grid actually requests a sort/page, so
        # the default path (no order_by / offset=0) is byte-for-byte unchanged.
        direction = (order_dir or "asc").lower()
        if direction not in ("asc", "desc"):
            raise ValueError(
                f"unknown sort direction: {order_dir!r} (expected 'asc' or 'desc')"
            )
        if order_by:
            # A grid sort overrides any inline sort in the request body.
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
            execution_time_ms=elapsed, database_type="elasticsearch",
            query=json.dumps(body), truncated=truncated,
            total_row_count=total_count,
        )

    # --- Policy-scoped execution (SupportsScopedExecute seam) ---

    async def execute_scoped(
        self,
        query: str | dict | list,
        scopes: Mapping[str, dict[str, Any]],
        *,
        max_rows: int = 1000,
    ) -> QueryResponse:
        """Execute ``query`` with every read of a scoped index resolved
        through its policy scope — wrap, don't parse.

        ``scopes`` maps an index's listed name (as returned by
        :meth:`list_tables` — Elasticsearch names are unqualified, so the
        bare index name) to the scope composed by :meth:`apply_access_policy`
        (``{"filter": [clauses...], "source_includes": [fields...]}``). When
        the payload's target index is scoped, the user's query is WRAPPED:

        .. code-block:: python

            {"bool": {"must": [<user query or match_all>],
                      "filter": [<scope filter clauses>]}}

        and ``_source`` is FORCED to ``{"includes": <scope
        source_includes>}`` — overriding, never merging, any caller-provided
        ``_source`` — so the row filters apply to everything the search
        touches (aggregations included: they inherit the filtered query
        context) and a masked field never leaves the driver. The composed
        request runs through :meth:`execute`, so the index guards and
        ``max_rows`` sizing behave exactly like an unscoped read.

        Accepted payload shapes mirror :meth:`execute`: a Query DSL dict
        with a top-level ``"index"`` (or ``"_index"``) key, or a JSON string
        encoding one. An absent/empty user ``query`` is valid — it becomes
        ``match_all``, still wrapped with the scope filters.

        Fail-closed refusals (``ValueError``):

        - a multi-index target (comma list, wildcard pattern, ``_all``,
          list-of-names) that touches a scoped index, unless every matched
          name IS the single scoped target. A scope wraps exactly one
          index; a broader target would read the scoped index unwrapped.
        - body features that return field values outside ``_source`` (which
          the ``_source`` mask cannot cover) or bypass the wrapped search:
          ``script_fields``, ``stored_fields``, ``fields``,
          ``docvalue_fields``, ``runtime_mappings``, ``pit``, ``scroll``.
        - any other top-level body key not on the known-search-shape
          allow-list — an unclassifiable payload is refused, not guessed at.
        - a nested sub-search reference (terms-lookup style ``index`` /
          ``indices`` keys anywhere in the body) naming a scoped index —
          those reads happen outside the wrapped query, so they cannot be
          scoped. Refused even when the main target is unscoped.
        """
        if isinstance(query, str):
            try:
                parsed = json.loads(query)
            except json.JSONDecodeError as e:
                raise ValueError(
                    "Elasticsearch `query` must be a Query DSL object (a "
                    "real dict) or JSON encoding one. The string you sent "
                    "could not be parsed: " + str(e)
                ) from e
            return await self.execute_scoped(parsed, scopes, max_rows=max_rows)
        if not isinstance(query, dict):
            raise ValueError("Elasticsearch requires Query DSL (dict)")

        body = dict(query)  # shallow copy — never mutate the caller's dict
        index = body.pop("index", body.pop("_index", None))
        if not index or (isinstance(index, str) and not index.strip()):
            raise ValueError(_ES_INDEX_REQUIRED_MSG)

        scoped_names = set(scopes)

        # Refuse any scoped index referenced from INSIDE the body (terms
        # lookup and friends) BEFORE composing — those sub-reads run outside
        # the wrapped query, which the scope cannot reach.
        _refuse_scoped_subreferences(body, scoped_names)

        target = _single_scoped_target(index, scoped_names)
        if target is None:
            # Target does not touch any scoped index — the scoped read
            # would equal a plain read (sub-references already checked).
            return await self.execute(query, max_rows=max_rows)

        scope = scopes[target]
        filters = scope.get("filter")
        includes = scope.get("source_includes")
        if not isinstance(filters, list) or not isinstance(includes, list):
            raise ValueError(
                f"malformed scope for index {target!r}: expected "
                '{"filter": [...], "source_includes": [...]} as composed by '
                "apply_access_policy"
            )

        leaky = _ES_SCOPED_FORBIDDEN_KEYS.intersection(body)
        if leaky:
            raise ValueError(
                f"body features {sorted(leaky)} are refused on scoped index "
                f"{target!r}: they return field values outside _source (or "
                f"bypass the wrapped search), which the access policy's "
                f"column mask cannot cover — fail closed"
            )
        unknown = set(body) - _ES_SCOPED_ALLOWED_KEYS
        if unknown:
            raise ValueError(
                f"unclassifiable body keys {sorted(unknown)} on scoped index "
                f"{target!r}: only plain search shapes "
                f"({sorted(_ES_SCOPED_ALLOWED_KEYS)}) can be policy-wrapped "
                f"— fail closed"
            )

        # Absent or empty user query is valid — match_all, still filtered.
        # Explicit presence checks; no `or`-on-payload shortcuts that would
        # also swallow legitimate falsy values.
        user_query = body.get("query")
        if user_query is None or user_query == {}:
            user_query = {"match_all": {}}

        body["query"] = {
            "bool": {"must": [user_query], "filter": list(filters)}
        }
        # Force the mask: override, never merge, any caller _source.
        body["_source"] = {"includes": list(includes)}

        # Same belt-and-braces destructive-op check count_query applies.
        self.enforce_read_only({"body": body})

        return await self.execute({"index": target, **body}, max_rows=max_rows)

    # --- Column Stats (Semantic Layer) ---

    async def get_column_stats(
        self, table: str, schema: str | None = None
    ) -> dict[str, ColumnStats]:
        """Get per-field statistics for an Elasticsearch index."""
        result: dict[str, ColumnStats] = {}

        # Get total doc count
        count_resp = await self._client.count(index=table)
        total = count_resp.get("count", 0)
        if total == 0:
            return result

        # Get mappings to discover fields
        mapping = await self._client.indices.get_mapping(index=table)
        index_name = list(mapping.keys())[0] if mapping else table
        properties = mapping.get(index_name, {}).get("mappings", {}).get("properties", {})

        for field_name, field_info in properties.items():
            field_type = field_info.get("type", "object")
            if field_type == "object" or field_type == "nested":
                continue  # Skip complex types

            stats = ColumnStats(total_count=total)

            try:
                # Use cardinality + missing + stats aggregations
                aggs: dict[str, Any] = {
                    "card": {"cardinality": {"field": field_name}},
                    "missing": {"missing": {"field": field_name}},
                }
                if field_type in ("long", "integer", "short", "byte", "double", "float", "half_float", "scaled_float"):
                    aggs["stats"] = {"stats": {"field": field_name}}

                resp = await self._client.search(
                    index=table, size=0, aggs=aggs,
                )
                agg_result = resp.get("aggregations", {})

                stats.distinct_count = agg_result.get("card", {}).get("value", 0)
                stats.null_count = agg_result.get("missing", {}).get("doc_count", 0)
                stats.null_percentage = stats.null_count / total if total > 0 else 0
                stats.is_unique = stats.distinct_count >= (total - stats.null_count) * 0.99
                stats.is_categorical = 0 < stats.distinct_count <= 50

                # Numeric stats
                if "stats" in agg_result:
                    s = agg_result["stats"]
                    stats.min_value = s.get("min")
                    stats.max_value = s.get("max")
                    stats.avg_value = s.get("avg")

                # Top values for categorical (keyword fields)
                if stats.is_categorical and field_type in ("keyword", "boolean"):
                    terms_resp = await self._client.search(
                        index=table, size=0,
                        aggs={"top": {"terms": {"field": field_name, "size": 20}}},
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
    # Per agent's ConnectionManagerProtocol.analyze_column. Composes
    # the same response shape Mongo's analyze_column does (and the
    # SQL mixin does for relational drivers): row_count, null_count,
    # distinct_count, min/max/mean/stddev for numeric fields, top-N
    # values for low-cardinality fields. Used by:
    #
    #   - The agent's analyze_column tool (direct call).
    #   - describe_dataset → _describe_one_table → analyze_column
    #     (table-wide profile).
    #   - The engine's env_snapshot pre-injection (which uses
    #     describe_dataset under the hood) so distinct values for
    #     status/channel/tier-shaped fields land in the prompt
    #     before turn 0.
    #
    # ES-native primitives used:
    #   - cardinality       → distinct_count (HLL approximation; the
    #                         envelope notes the approximation in
    #                         top_values_skipped_reason when above
    #                         the threshold).
    #   - missing           → null_count.
    #   - stats             → min/max/mean/stddev for numeric.
    #   - terms aggregation → top-N for categorical.
    #
    # Field-type detection: read the index's mapping to pick numeric
    # vs categorical aggregations. Object/nested fields raise (they
    # don't have meaningful single-field aggregations); the agent
    # gets a clear error and the env_snapshot pre-injection logs +
    # degrades.

    async def analyze_column(
        self,
        table: str,
        column: str,
        where_clause: str | None = None,
        top_n: int = 10,
        schema: str | None = None,
    ) -> dict[str, Any]:
        """Rich single-column envelope for an Elasticsearch index.

        ``table``  → index name.
        ``column`` → field path (dot-delimited for nested paths;
                      ES accepts these natively in aggregations).
        ``where_clause`` → JSON-encoded ``query`` clause filter
                           applied before aggregation; passed
                           through to the search request unchanged.
        ``schema`` → accepted for the shared ``analyze_column`` protocol
                     and ignored: indices have no schema level.
        """
        if not isinstance(table, str) or not table or table.startswith("."):
            raise ValueError(f"invalid index name: {table!r}")
        if not isinstance(column, str) or not column:
            raise ValueError(f"invalid field path: {column!r}")
        if top_n < 1 or top_n > 100:
            raise ValueError(f"top_n must be in [1, 100]; got {top_n}")

        # Mapping lookup → field type.
        try:
            mapping = await self._client.indices.get_mapping(index=table)
        except Exception as e:  # noqa: BLE001 — surface as ValueError
            raise ValueError(
                f"could not read mapping for index {table!r}: {e}"
            ) from e
        index_name = list(mapping.keys())[0] if mapping else table
        props = (
            mapping.get(index_name, {})
            .get("mappings", {})
            .get("properties", {})
        )
        # Walk dot-delimited path through nested ``properties`` blocks.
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
            "doc_count": {"value_count": {"field": field_info.get("type") and column}},
            "card": {"cardinality": {"field": column}},
            "missing": {"missing": {"field": column}},
        }
        if is_numeric:
            aggs["stats"] = {"extended_stats": {"field": column}}
        if is_date:
            aggs["stats"] = {"stats": {"field": column}}

        try:
            resp = await self._client.search(index=table, body=body, aggs=aggs)
        except Exception as e:  # noqa: BLE001 — surface up
            raise ValueError(
                f"analyze_column failed for {table}.{column}: {e}"
            ) from e

        # Total doc count (post-where_clause): hits.total.value when
        # where_clause filters; else cluster count.
        total_block = (resp.get("hits") or {}).get("total") or {}
        if isinstance(total_block, dict):
            row_count = int(total_block.get("value") or 0)
        else:
            row_count = int(total_block or 0)
        if row_count == 0:
            try:
                count_resp = await self._client.count(index=table)
                row_count = int(count_resp.get("count") or 0)
            except Exception:  # noqa: BLE001 — best-effort fallback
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

        # Top-N only when low-cardinality (HLL approx is fine here):
        # short-circuit when distinct > top_n*10 since the top-N
        # sample wouldn't be representative anyway. ES rejects terms
        # aggregations on ``text`` fields (no fielddata); guard.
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
            except Exception as e:  # noqa: BLE001 — degrade
                envelope["top_values_skipped_reason"] = (
                    f"terms aggregation failed: {e}"
                )

        return envelope

    # --- Metadata ---

    async def get_version(self) -> str:
        info = await self._client.info()
        return f"Elasticsearch {info['version']['number']}"

    async def get_database_stats(self) -> DatabaseStats:
        info = await self._client.info()
        health = await self._client.cluster.health()
        stats = await self._client.cluster.stats()

        indices = stats.get("indices", {})
        return DatabaseStats(
            database_name=health.get("cluster_name", ""),
            database_type="elasticsearch",
            version=f"Elasticsearch {info['version']['number']}",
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

    # --- Table stats (index stats) ---

    async def get_table_stats(self, table: str, schema: str | None = None) -> TableStats:
        validate_identifier(table, "index name")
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

    # --- Sample ---

    async def sample(self, table: str, limit: int = 5) -> QueryResponse:
        validate_identifier(table, "index name")
        return await self.execute(
            {"index": table, "size": limit, "query": {"match_all": {}}},
            max_rows=limit,
        )

    async def read_rows(
        self, table: str, limit: int, offset: int = 0,
        order_by: str | None = None, order_dir: str = "asc",
    ) -> QueryResponse:
        """Deterministic read (datalic_db_core.SupportsRowRead).

        A plain search can't faithfully read a large index — ES caps
        ``size``/``from`` at the result window (10k by default). This pages
        the whole index with a scroll cursor (sorted by ``_doc``), gathers
        ``offset + limit`` docs, then returns the slice — so a data diff sees
        every doc of a small index.

        When the grid asks for a sort, sort by ``order_by`` first and keep
        ``_doc`` as a stable tiebreak; otherwise sort by ``_doc`` alone (the
        default path, unchanged).
        """
        validate_identifier(table, "index name")
        direction = (order_dir or "asc").lower()
        if direction not in ("asc", "desc"):
            raise ValueError(
                f"unknown sort direction: {order_dir!r} (expected 'asc' or 'desc')"
            )
        sort: list[Any]
        if order_by:
            sort = [{order_by: {"order": direction}}, "_doc"]
        else:
            sort = ["_doc"]
        want = max(0, int(offset)) + max(1, int(limit))
        rows: list[dict[str, Any]] = []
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
                    logger.debug("[es.read_rows] clear_scroll failed", exc_info=True)
        page = rows[int(offset):int(offset) + int(limit)]
        columns = list(page[0].keys()) if page else []
        return QueryResponse(
            columns=columns, rows=page, row_count=len(page),
            database_type="elasticsearch",
        )

    async def count_rows(self, table: str, schema: str | None = None) -> int:
        """Exact document count (datalic_db_core.SupportsRowCount).

        Pairs with read_rows so the browse grid shows the full index total.
        Uses the ES count API, which returns an exact count for the index.
        """
        validate_identifier(table, "index name")
        resp = await self._client.count(index=table)
        return int(resp["count"])

    async def count_query(self, query: str | dict) -> int:
        """Exact hit count for an arbitrary query (SupportsQueryCount).

        The console result footer calls this to show "X of N total" instead
        of "50+" when the result is truncated. Parses the same query shape
        that execute() accepts — a Query DSL dict (or JSON string) with a
        top-level "index" key — then calls the ES _count API on the same
        index and query body, returning the integer total.

        The _count API ignores any "size" or "from" in the body and counts
        all matching documents, which is the correct semantics: even when the
        caller's query carries a size limit (selecting only a page of results),
        the total count is the full number of documents that match the query
        filter — not just the page size.

        System-index access and destructive operations are blocked via
        enforce_read_only, mirroring execute()'s safety checks.
        """
        if isinstance(query, str):
            query = json.loads(query)
        if not isinstance(query, dict):
            raise ValueError("Elasticsearch requires Query DSL (dict)")

        # Pop index the same way execute() does — consume both "index" and
        # "_index" so count_query accepts the same input shapes execute does.
        q = dict(query)  # shallow copy so we don't mutate the caller's dict
        index = q.pop("index", q.pop("_index", None))
        if not index or (isinstance(index, str) and not index.strip()):
            raise ValueError(_ES_INDEX_REQUIRED_MSG)
        if isinstance(index, str) and index.startswith("."):
            raise ValueError("Access to system indices blocked")
        if isinstance(index, str) and index.strip() in ("*", "_all"):
            raise ValueError(
                "Cross-index wildcard search ('*' / '_all') is rejected "
                "— specify a single index name. If you really want to "
                "search across multiple indices, list them explicitly: "
                '"index": "orders,customers"'
            )

        self.enforce_read_only(q)

        # Pass only the query body (not size/from/sort — _count ignores them
        # but keeping them out keeps the call clean and avoids future surprises
        # if ES changes its handling of extra keys in the count body).
        query_body = q.get("query")
        resp = await self._client.count(
            index=index,
            query=query_body,
        )
        return int(resp["count"])

    # ------------------------------------------------------------------
    # cohort_first_seen / repeat_purchase
    # ------------------------------------------------------------------

    async def cohort_first_seen(
        self,
        table: str,
        id_column: str,
        time_column: str,
    ) -> list[dict[str, Any]]:
        """Per-id minimum time, via terms agg + min sub-agg."""
        validate_identifier(table, "index name")
        if not isinstance(id_column, str) or not id_column:
            raise ValueError(f"invalid id_column: {id_column!r}")
        if not isinstance(time_column, str) or not time_column:
            raise ValueError(f"invalid time_column: {time_column!r}")
        await self.connect()
        # Composite agg lets us paginate across all unique ids.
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
                size=0,
                aggs=agg_body,
                query={"bool": {"must": [
                    {"exists": {"field": id_column}},
                    {"exists": {"field": time_column}},
                ]}},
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
        """Cohort repeat-rate. Uses cohort_first_seen + a per-id
        max-time pass to detect 'returned'."""
        # Pull all (id, first_seen) pairs.
        firsts = await self.cohort_first_seen(table, id_column, time_column)
        if not firsts:
            return {
                "cohort_periods": [],
                "cohort_sizes": {},
                "repeat_rate_by_period": {},
            }
        # Fetch per-id max time too.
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
                index=table, size=0, aggs=agg_body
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
        # Pick bucketing granularity from the time range.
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

    def enforce_read_only(self, query: Any) -> None:
        """Block destructive Elasticsearch operations on read-only.

        ``query`` is typically a dict shaped like
        ``{"method": "POST", "endpoint": "/index/_search", "body": {...}}``
        or a dict containing a ``query`` body. We detect destructive
        endpoints by URL path and method.

        Blocked endpoints:
          - _delete_by_query, _update_by_query, _update
          - _doc/<id> with PUT/DELETE
          - PUT/DELETE on /<index> (index DDL)
          - _close, _open, _aliases (write)
          - _ingest/pipeline (PUT/DELETE)
          - _watcher/watch (PUT/DELETE)
          - _ml/anomaly_detectors (PUT/DELETE)
          - _snapshot/* (always blocked)
          - _security/* (always blocked)
          - _cluster/settings PUT (always blocked)
          - Painless scripts with mutating ctx.* (best-effort)
        """
        if not isinstance(query, dict):
            return
        method = (query.get("method") or "GET").upper()
        endpoint = query.get("endpoint") or query.get("path") or ""
        body = query.get("body") or {}

        # Method + endpoint check
        if _ES_DESTRUCTIVE_ENDPOINT_REGEX.search(endpoint):
            raise ReadOnlyViolationError(READ_ONLY_ERROR_MSG)
        if method in ("PUT", "DELETE", "POST") and _ES_INDEX_DDL_REGEX.search(endpoint):
            # POST /<index>/_doc creates documents — block
            if not endpoint.endswith("/_search") and not endpoint.endswith("/_count"):
                raise ReadOnlyViolationError(READ_ONLY_ERROR_MSG)

        # Painless script with ctx.* writes (best-effort), at any depth of
        # the body — script_fields, scripted_metric aggs, script queries and
        # script_score all nest their script below the top level.
        if _walk_for_painless_mutations(body):
            raise ReadOnlyViolationError(READ_ONLY_ERROR_MSG)

    async def introspect_scope(self) -> dict:
        """Returns ES indices (the analog of "tables").

        Filters system indices (``.kibana*``, ``.security*``, etc.).
        ES has no DB concept — single cluster; return one entry mapping
        to the cluster name.
        """
        await self.connect()
        databases: list[dict[str, Any]] = []
        objects: list[dict[str, Any]] = []
        try:
            cluster_info = await self._client.info()
            cluster_name = cluster_info.get("cluster_name", "elasticsearch")

            # All indices (including hidden ones — we filter manually)
            cat = await self._client.cat.indices(format="json", expand_wildcards="all")
            user_indices = []
            for idx in cat:
                name = idx.get("index", "")
                if not name or any(name.startswith(p) for p in _ES_SYSTEM_INDEX_PREFIXES):
                    continue
                user_indices.append(name)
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
                "table_count": len(user_indices),
            })
        except Exception as e:
            logger.warning("introspect_scope failed: %s", e, exc_info=True)
        return {"databases": databases, "objects": objects}


import re as _re  # noqa: E402

_ES_SYSTEM_INDEX_PREFIXES = (
    ".kibana", ".security", ".fleet", ".async-search", ".monitoring",
    ".tasks", ".transform", ".geoip", ".watches", ".triggered",
    ".ml-", ".apm-", ".logs-",
)

_ES_DESTRUCTIVE_ENDPOINT_REGEX = _re.compile(
    r"_delete_by_query|_update_by_query|_update|"
    r"_close|_open|_aliases|"
    r"_ingest/pipeline|"
    r"_watcher|_ml/anomaly_detectors|"
    r"_snapshot|_security|_xpack/security|"
    r"_cluster/settings"
)
_ES_INDEX_DDL_REGEX = _re.compile(
    r"^/[^/_]+(?:/_doc(?:/[^/]+)?)?/?$"  # /<index> or /<index>/_doc/<id>
)


# ── Policy-scoped execution helpers (execute_scoped) ─────────────────

# Body features refused on a scoped index. Each returns field values
# through a channel other than _source (script_fields / stored_fields /
# fields / docvalue_fields / runtime_mappings land in hit["fields"] or
# replace _source entirely) or detaches the read from the wrapped search
# request (pit, scroll) — none of which the _source inclusion mask covers.
_ES_SCOPED_FORBIDDEN_KEYS = frozenset({
    "script_fields", "stored_fields", "fields", "docvalue_fields",
    "runtime_mappings", "pit", "scroll",
})

# The plain-search body shape execute_scoped knows how to wrap. Anything
# outside this set (and not explicitly forbidden above) is unclassifiable
# and refused — guessing at an unknown feature's leak surface would be a
# silent widening.
_ES_SCOPED_ALLOWED_KEYS = frozenset({
    "query", "size", "from", "sort", "aggs", "aggregations",
    "_source", "track_total_hits", "search_after",
})

# Body keys whose value names another index a sub-search reads from —
# terms lookup ({"terms": {"field": {"index": ..., "id": ..., "path":
# ...}}}) being the canonical case. Checked structurally at any depth.
_ES_SUBREFERENCE_KEYS = frozenset({"index", "indices"})


def _name_matches_scoped(name: str, scoped_names: set[str]) -> bool:
    """True when ``name`` (a concrete index name or a wildcard pattern /
    ``_all``) matches any scoped index name."""
    if name == "_all":
        return bool(scoped_names)
    if any(ch in name for ch in "*?"):
        return any(fnmatch.fnmatchcase(s, name) for s in scoped_names)
    return name in scoped_names


def _single_scoped_target(
    index: Any, scoped_names: set[str]
) -> str | None:
    """Resolve the search target against the scoped index names.

    Returns the single scoped index name the target reads, or ``None``
    when the target touches no scoped index (the caller then delegates to
    the plain execute path). Raises ``ValueError`` (fail closed) when the
    target is a multi-index form — comma list, list of names, wildcard
    pattern, ``_all`` — that touches a scoped index without being exactly
    that one index: the scope wraps one index, and a broader target would
    read it unwrapped.
    """
    if isinstance(index, (list, tuple)):
        parts = [str(p).strip() for p in index if str(p).strip()]
    else:
        parts = [p.strip() for p in str(index).split(",") if p.strip()]

    touching = [p for p in parts if _name_matches_scoped(p, scoped_names)]
    if not touching:
        return None

    unique = set(parts)
    if unique == {touching[0]} and touching[0] in scoped_names:
        # Every listed name IS the single scoped target (concrete name,
        # possibly repeated) — safe to wrap as that one index.
        return touching[0]
    raise ValueError(
        f"target {index!r} spans multiple indices (or a wildcard / '_all' "
        f"pattern) and touches access-policy-scoped "
        f"{sorted(set(touching))} — a scope wraps exactly one index, so a "
        f"broader target would read it unfiltered. Query the scoped index "
        f"on its own (fail closed)."
    )


def _refuse_scoped_subreferences(node: Any, scoped_names: set[str]) -> None:
    """Walk the body structure; raise if a sub-search reference (an
    ``index`` / ``indices`` key at any depth — terms lookup and friends)
    names or wildcard-matches a scoped index.

    Structural walk over dicts/lists — never a regex over serialized
    text. Sub-search reads happen outside the wrapped query, so a scoped
    index appearing in one is refused rather than run unscoped. A field
    that merely SHARES the key name trips this too — that false positive
    is the fail-closed direction, and the error says which key fired.
    """
    if isinstance(node, dict):
        for key, value in node.items():
            if key in _ES_SUBREFERENCE_KEYS:
                refs = value if isinstance(value, (list, tuple)) else [value]
                for ref in refs:
                    if isinstance(ref, str) and _name_matches_scoped(
                        ref, scoped_names
                    ):
                        raise ValueError(
                            f"body key {key!r} references {ref!r}, an index "
                            f"the access policy constrains. Sub-search "
                            f"reads (terms lookup etc.) cannot be scoped, "
                            f"so running this would bypass the column mask "
                            f"/ row filter — refusing (fail closed). Query "
                            f"the scoped index only as the main target."
                        )
            _refuse_scoped_subreferences(value, scoped_names)
    elif isinstance(node, (list, tuple)):
        for item in node:
            _refuse_scoped_subreferences(item, scoped_names)


# Surfaced when the agent omits ``index`` from the Query DSL dict.
# Mirrors the Mongo collection-required message — the wording is part
# of the contract that lets the agent recover.
_ES_INDEX_REQUIRED_MSG = (
    "Elasticsearch queries must specify an index. Pass it as a top-level "
    'key in the query dict: {"index": "orders", "query": {...}, "size": N}.\n'
    "Cross-index wildcard ('*' / '_all') is rejected — list explicit "
    'indices instead: {"index": "orders,customers", ...}.'
)
