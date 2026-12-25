"""LanceDB connector — read-only access to a LanceDB database (embedded or Cloud).

LanceDB stores Arrow tables (often with fixed-size-list vector columns) in a
directory, object store or LanceDB Cloud. Mapping onto the universal
``DatabaseConnector`` contract:

- ``list_tables``    -> table names
- ``describe_table`` -> the Arrow schema; fixed-size-list float columns show
                        as ``vector(<dims>)``
- ``execute``        -> one JSON object (``scan`` / ``count`` / ``fts`` /
                        ``search``) validated by :mod:`read_guard`
- ``vector_search``  -> nearest neighbours with a pre-filter
- ``analyze_column`` -> a column profile computed with ``pyarrow.compute``

The connector only ever calls LanceDB's query methods (``query``,
``count_rows``, ``schema``, ``list_indices``); no table mutation and no
free-SQL entry point is reachable from here.
"""

from __future__ import annotations

import json
import logging
import time
from typing import Any

import pyarrow as pa
import pyarrow.compute as pc

from datalic_lancedb.read_guard import validate_query as _read_only_guard
from datalic_db_core import ColumnInfo, DatabaseStats, QueryResponse, SchemaResponse, TableStats
from datalic_db_core import normalize_type

from datalic_lancedb.authoring import AUTHORING_GUIDANCE
from datalic_lancedb.filters import compile_filter
from datalic_lancedb.read_guard import check_column, check_table_name, check_where, validate_query

logger = logging.getLogger(__name__)

_EMBED_TEXT_MSG = (
    "query contains an unresolved 'embed_text' key. The driver never calls "
    "an embedding model — text-to-vector resolution happens above the driver."
)

#: Rows ``analyze_column`` reads at most (the profile says when it was capped).
ANALYZE_MAX_ROWS = 1_000_000


def _connect_async(**kwargs: Any) -> Any:
    import lancedb  # deferred: no import-time side effects, light unit-test import

    return lancedb.connect_async(**kwargs)


class LanceDBConnector:
    """Read-only LanceDB connector: scans, counts, full-text and vector search."""

    database_type = "lancedb"
    #: This dialect's read guard, for db-core's ``enforce_read_only_native`` (the app and the SDK
    #: governance check query text with it before it reaches the connection).
    read_only_guard = staticmethod(_read_only_guard)
    authoring_guidance = AUTHORING_GUIDANCE
    # An object is a bare table name — no database, no schema.
    OBJECT_REF_LEVELS = 1

    def __init__(self, config: dict[str, Any], *, db: Any = None) -> None:
        self.config = config
        self._db = db

    # --- Connection ---

    async def connect(self) -> None:
        """Open the database (a local path, object-store URI or ``db://`` Cloud URI)."""
        if self._db is not None:
            return
        uri = self.config.get("uri")
        if not uri:
            raise ValueError("LanceDB connection needs uri (a path, s3://..., or db://...)")
        kwargs: dict[str, Any] = {"uri": uri}
        for key in ("api_key", "region", "host_override", "storage_options"):
            if self.config.get(key):
                kwargs[key] = self.config[key]
        self._db = await _connect_async(**kwargs)
        await self._names()

    async def disconnect(self) -> None:
        """Release the database handle."""
        if self._db is not None:
            close = getattr(self._db, "close", None)
            if close is not None:
                result = close()
                if hasattr(result, "__await__"):
                    await result
            self._db = None

    async def test_connection(self) -> bool:
        """True when the table list can be read."""
        try:
            await self.connect()
            await self._names()
            return True
        except Exception as e:
            logger.warning("[lancedb.test_connection] failed: %s", e, exc_info=True)
            return False

    async def _names(self) -> list[str]:
        listing = await self._db.list_tables()
        names = list(getattr(listing, "tables", listing))
        return sorted(str(n) for n in names)

    async def _table(self, name: str) -> Any:
        if self._db is None:
            await self.connect()
        return await self._db.open_table(check_table_name(name))

    # --- Schema ---

    async def list_tables(self, schema: str | None = None) -> list[dict[str, Any]]:
        """Table names as ``{name, schema: None, fully_qualified}``."""
        if self._db is None:
            await self.connect()
        return [{"name": n, "schema": None, "fully_qualified": n} for n in await self._names()]

    async def describe_table(self, table: str, schema: str | None = None) -> SchemaResponse:
        """Columns from the Arrow schema; vector columns labeled with their dims."""
        tbl = await self._table(table)
        arrow_schema = await tbl.schema()
        indexed = await self._indexed_columns(tbl)
        columns = []
        for field in arrow_schema:
            native, data_type = arrow_type(field.type)
            notes = []
            if is_vector_type(field.type):
                notes.append("vector: search with vector_search")
            if field.name in indexed:
                notes.append(f"index: {indexed[field.name]}")
            columns.append(ColumnInfo(name=field.name, data_type=data_type, native_type=native,
                                      nullable=field.nullable, description=", ".join(notes) or None))
        return SchemaResponse(name=table, database_type="lancedb", columns=columns,
                              row_count=await tbl.count_rows(), table_type="TABLE")

    async def _indexed_columns(self, tbl: Any) -> dict[str, str]:
        try:
            indices = await tbl.list_indices()
        except Exception as e:
            logger.warning("[lancedb.describe_table] list_indices failed: %s", e, exc_info=True)
            return {}
        out = {}
        for idx in indices or []:
            for col in getattr(idx, "columns", []) or []:
                out[col] = str(getattr(idx, "index_type", "index"))
        return out

    # --- Query ---

    async def execute_query(self, *args: Any, **kwargs: Any) -> QueryResponse:
        """Legacy alias for :meth:`execute`."""
        return await self.execute(*args, **kwargs)

    async def execute(
        self, query: str | dict | list, max_rows: int = 1000,
        timeout_seconds: int | None = None, order_by: str | None = None,
        order_dir: str = "asc", offset: int = 0, cursor: str | None = None,
    ) -> QueryResponse:
        """Run one read op (see :mod:`read_guard` for the accepted shapes).

        ``order_by`` is refused: LanceDB queries have no general ORDER BY
        (search results are ordered by distance / score).
        """
        if isinstance(query, dict) and "embed_text" in query:
            raise ValueError(_EMBED_TEXT_MSG)
        request = validate_query(query)
        if order_by:
            raise ValueError("LanceDB scans have no ORDER BY; search ops order by distance")
        p = dict(request.params)
        tbl = await self._table(request.table)
        start = time.perf_counter()
        total: int | None = None
        if request.op == "count":
            n = await tbl.count_rows(p.get("where"))
            rows, total = [{"count": n}], n
        else:
            limit = int(p.get("limit") or max_rows)
            if request.op == "scan":
                q = tbl.query()
            elif request.op == "fts":
                q = tbl.query().nearest_to_text(p["text"], columns=p.get("columns"))
            elif request.op == "search":
                _validate_vector(p["vector"])
                q = tbl.query().nearest_to(p["vector"])
                if p.get("column"):
                    q = q.column(p["column"])
                if p.get("metric"):
                    q = q.distance_type(p["metric"])
                if p.get("nprobes"):
                    q = q.nprobes(int(p["nprobes"]))
                if p.get("refine_factor"):
                    q = q.refine_factor(int(p["refine_factor"]))
                if p.get("prefilter") is False:
                    q = q.postfilter()
            else:  # pragma: no cover — validate_query restricted op
                raise ValueError(f"unknown op: {request.op!r}")
            if p.get("where"):
                q = q.where(p["where"])
            if p.get("select"):
                q = q.select(list(p["select"]))
            q = q.limit(limit)
            skip = int(p.get("offset") or 0) + int(offset or 0)
            if skip:
                q = q.offset(skip)
            arrow = await q.to_arrow()
            rows = _arrow_rows(arrow, with_vectors=bool(p.get("with_vectors")),
                               scored=request.op == "search")
            if request.op == "scan":
                total = await tbl.count_rows(p.get("where"))
        elapsed = int((time.perf_counter() - start) * 1000)
        first = int(p.get("offset") or 0) + int(offset or 0)
        truncated = total is not None and request.op == "scan" and first + len(rows) < total
        return QueryResponse(
            columns=_columns_of(rows), rows=rows, row_count=len(rows), execution_time_ms=elapsed,
            database_type="lancedb",
            query=json.dumps({"op": request.op, "table": request.table,
                              **{k: v for k, v in p.items() if k != "vector"}}, default=str),
            query_type="vector_query" if request.op == "search" else "scan",
            truncated=truncated, total_row_count=total,
        )

    # --- Vector search ---

    async def vector_search(
        self, collection: str, vector: list[float], top_k: int = 10,
        filter: dict | None = None,
    ) -> QueryResponse:
        """``top_k`` nearest rows; ``filter`` compiles to a pre-filter predicate.

        Rows carry ``_score`` = LanceDB's ``_distance`` with
        ``score_kind = "distance"`` (lower is closer) for every metric.
        """
        query: dict[str, Any] = {"op": "search", "table": collection, "vector": vector,
                                 "limit": int(top_k)}
        if self.config.get("vector_column"):
            query["column"] = self.config["vector_column"]
        if self.config.get("metric"):
            query["metric"] = self.config["metric"]
        where = compile_filter(filter)
        if where:
            query["where"] = where
        return await self.execute(query, max_rows=top_k)

    # --- Column profile ---

    async def analyze_column(
        self, table: str, column: str, where_clause: str | None = None,
        top_n: int = 10, schema: str | None = None,
    ) -> dict[str, Any]:
        """Profile one column with ``pyarrow.compute`` over (at most) ``ANALYZE_MAX_ROWS`` rows.

        ``where_clause`` is a LanceDB predicate (checked by the read guard);
        ``schema`` is accepted for the shared protocol and ignored.
        """
        check_column(column)
        if top_n < 1 or top_n > 100:
            raise ValueError(f"top_n must be in [1, 100]; got {top_n}")
        tbl = await self._table(table)
        arrow_schema = await tbl.schema()
        if column not in arrow_schema.names:
            raise ValueError(f"table {table!r} has no column {column!r}")
        ftype = arrow_schema.field(column).type
        if is_vector_type(ftype):
            raise ValueError(f"column {column!r} is a vector column; it has no value profile")
        q = tbl.query().select([column])
        if where_clause:
            q = q.where(check_where(where_clause))
        arr = (await q.limit(ANALYZE_MAX_ROWS).to_arrow()).column(column)
        total = await tbl.count_rows(where_clause or None)
        return profile_array(arr, ftype, top_n=top_n, total=total)

    # --- Metadata ---

    async def get_version(self) -> str:
        """``"LanceDB <library version>"``."""
        import lancedb

        return f"LanceDB {lancedb.__version__}"

    async def get_database_stats(self) -> DatabaseStats:
        """Table count and row total."""
        names = [t["name"] for t in await self.list_tables()]
        total = 0
        for n in names:
            total += await (await self._table(n)).count_rows()
        return DatabaseStats(database_name=str(self.config.get("uri", "")), database_type="lancedb",
                             version=await self.get_version(), table_count=len(names),
                             extra={"rows": total})

    async def get_table_stats(self, table: str, schema: str | None = None) -> TableStats:
        """Row count and dataset version of one table."""
        tbl = await self._table(table)
        return TableStats(name=table, row_count=await tbl.count_rows(),
                          extra={"version": await tbl.version()})

    async def count_rows(self, table: str, schema: str | None = None) -> int:
        """Exact row count."""
        return int(await (await self._table(table)).count_rows())

    async def sample(self, table: str, limit: int = 5) -> QueryResponse:
        """First ``limit`` rows (vector columns left out)."""
        return await self.execute({"op": "scan", "table": table, "limit": int(limit)},
                                  max_rows=limit)


# --- Pure helpers ---------------------------------------------------------------


def is_vector_type(t: pa.DataType) -> bool:
    """True for fixed-size lists of floats (how LanceDB stores embeddings)."""
    return pa.types.is_fixed_size_list(t) and (
        pa.types.is_floating(t.value_type) or pa.types.is_integer(t.value_type))


def arrow_type(t: pa.DataType) -> tuple[str, str]:
    """(native label, normalized db-core token) for an Arrow type."""
    if is_vector_type(t):
        return f"vector({t.list_size}, {t.value_type})", "array"
    if pa.types.is_list(t) or pa.types.is_large_list(t) or pa.types.is_fixed_size_list(t):
        return str(t), "array"
    if pa.types.is_struct(t) or pa.types.is_map(t):
        return str(t), "json"
    if pa.types.is_boolean(t):
        return str(t), "boolean"
    if pa.types.is_integer(t):
        return str(t), "integer"
    if pa.types.is_floating(t) or pa.types.is_decimal(t):
        return str(t), "float"
    if pa.types.is_string(t) or pa.types.is_large_string(t):
        return str(t), "string"
    if pa.types.is_timestamp(t):
        return str(t), "datetime"
    if pa.types.is_date(t):
        return str(t), "date"
    if pa.types.is_binary(t) or pa.types.is_large_binary(t):
        return str(t), "binary"
    return str(t), normalize_type(str(t))


def profile_array(arr: Any, ftype: pa.DataType, *, top_n: int, total: int) -> dict[str, Any]:
    """The analyze_column envelope for one Arrow column (pure)."""
    n = len(arr)
    nulls = int(arr.null_count)
    is_list = pa.types.is_list(ftype) or pa.types.is_large_list(ftype)
    values = pc.list_flatten(arr) if is_list else arr
    is_numeric = (pa.types.is_integer(ftype) or pa.types.is_floating(ftype)) and not \
        pa.types.is_boolean(ftype)
    is_temporal = pa.types.is_timestamp(ftype) or pa.types.is_date(ftype)
    distinct = int(pc.count_distinct(values).as_py())
    out: dict[str, Any] = {
        "row_count": total,
        "rows_profiled": n,
        "profile_capped": n < total,
        "non_null_count": n - nulls,
        "null_count": nulls,
        "null_rate": (nulls / n) if n else 0.0,
        "distinct_count": distinct,
        "cardinality_ratio": (distinct / n) if n else 0.0,
        "min": None, "max": None, "mean": None, "stddev": None,
        "top_values": None, "top_values_skipped_reason": None,
        "inferred_type": ("numeric" if is_numeric else "datetime" if is_temporal
                          else "boolean" if pa.types.is_boolean(ftype) else "string"),
        "schema_type": str(ftype),
    }
    if (is_numeric or is_temporal) and n - nulls:
        mm = pc.min_max(values).as_py()
        out["min"], out["max"] = _plain(mm["min"]), _plain(mm["max"])
    if is_numeric and n - nulls:
        out["mean"] = float(pc.mean(values).as_py())
        out["stddev"] = float(pc.stddev(values, ddof=1).as_py() or 0.0) if n - nulls > 1 else None
    if distinct == 0:
        out["top_values_skipped_reason"] = "column has zero distinct values"
    elif distinct > top_n * 10 and not is_list:
        out["top_values_skipped_reason"] = (
            f"high cardinality ({distinct:,} distinct > threshold {top_n * 10:,}); "
            "top-N sample is not representative — filter with where_clause and re-run")
    else:
        counts = pc.value_counts(pc.drop_null(values)).to_pylist()
        counts.sort(key=lambda d: (-d["counts"], str(d["values"])))
        out["top_values"] = [{"value": _plain(d["values"]), "count": int(d["counts"])}
                             for d in counts[:top_n]]
    return out


def _plain(value: Any) -> Any:
    """Make dates / timestamps JSON-friendly."""
    if hasattr(value, "isoformat"):
        return value.isoformat()
    return value


def _arrow_rows(table: pa.Table, *, with_vectors: bool, scored: bool) -> list[dict[str, Any]]:
    """Arrow table -> row dicts; vector columns dropped unless asked; distance labeled."""
    keep = [f.name for f in table.schema if with_vectors or not is_vector_type(f.type)]
    rows = table.select(keep).to_pylist()
    for row in rows:
        for key, value in list(row.items()):
            row[key] = _plain(value)
        if scored and "_distance" in row:
            row["_score"] = row.pop("_distance")
            row["score_kind"] = "distance"
    return rows


def _columns_of(rows: list[dict[str, Any]]) -> list[str]:
    seen: dict[str, None] = {}
    for row in rows:
        for key in row:
            seen.setdefault(key, None)
    return list(seen)


def _validate_vector(vector: Any) -> None:
    """Require a non-empty list of numbers (bool is refused before int)."""
    if not isinstance(vector, list) or not vector:
        raise ValueError("vector must be a non-empty list of numbers")
    for v in vector:
        if isinstance(v, bool) or not isinstance(v, (int, float)):
            raise ValueError(f"vector elements must be numbers, got {type(v).__name__}")
