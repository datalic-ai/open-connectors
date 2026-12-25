"""
InfluxDB connector — wraps influxdb-client with datalic-db-core interface.


"""

from __future__ import annotations

import asyncio
import logging
import time
from collections.abc import Mapping
from datetime import datetime
from typing import Any

from datalic_db_core import (
    ColumnInfo,
    ColumnStats,
    DatabaseStats,
    QueryResponse,
    SchemaResponse,
    TableStats,
    classify_result_columns_sql,
)
from datalic_db_core.security import validate_identifier, enforce_read_only
from datalic_influxdb.read_guard import FluxReadOnlyError, enforce_read_only_influx

from datalic_db_core.read_only import (
    READ_ONLY_ERROR_MSG,
    ReadOnlyViolationError,
)

from datalic_influxdb.writeback import InfluxDbWriteMixin

from datalic_influxdb.authoring import AUTHORING_GUIDANCE
from datalic_influxdb.access_policy import InfluxAccessPolicyMixin
from datalic_influxdb.prep import InfluxDbPrepMixin
from datalic_influxdb.objects import (
    InfluxDBObjectListMixin,
    InfluxDBObjectDDLMixin,
    InfluxDBObjectSearchMixin,
)


logger = logging.getLogger(__name__)


class InfluxDBConnector(
    InfluxDbWriteMixin,
    InfluxAccessPolicyMixin,
    InfluxDbPrepMixin,
    InfluxDBObjectListMixin,
    InfluxDBObjectDDLMixin,
    InfluxDBObjectSearchMixin,
):
    """InfluxDB connector with Flux query language support."""

    database_type = "influxdb"
    # Query-writing note db-core hands the query author for this dialect
    # (datalic_db_core.authoring_guidance); the text is this connector's.
    authoring_guidance = AUTHORING_GUIDANCE
    # The Flux / InfluxQL read guard db-core dispatches to for this dialect
    # (datalic_db_core.enforce_read_only_native); the vocabulary is this package's.
    read_only_guard = staticmethod(enforce_read_only_influx)

    def __init__(self, config: dict[str, Any]) -> None:
        self.config = config
        self._client = None
        self._org = config.get("org", "")
        self._bucket = config.get("bucket", "")

    async def connect(self) -> None:
        if self._client is not None:
            return
        from influxdb_client import InfluxDBClient
        self._client = InfluxDBClient(
            url=self.config.get("url", "http://localhost:8086"),
            token=self.config.get("token", ""),
            org=self._org,
            timeout=self.config.get("timeout", 30000),
        )

    async def disconnect(self) -> None:
        if self._client:
            self._client.close()
            self._client = None

    async def test_connection(self) -> bool:
        try:
            if not self._client:
                await self.connect()
            health = self._client.health()
            return health.status == "pass"
        except Exception:
            return False

    async def list_tables(
        self, schema: str | None = None,
    ) -> list[dict[str, Any]]:
        """List measurements with the contract ``{name, schema, fully_qualified}``.

        InfluxDB v2 organises measurements inside buckets. When the
        connector tracks a bucket, the qualified form is
        ``<bucket>.<measurement>``; ``schema`` carries the bucket
        name so the cross-driver agent tool reads it uniformly. When
        no bucket is tracked, ``schema=None`` and
        ``fully_qualified=name``.

        Flux query syntax accepts bare measurement names inside
        ``from(bucket: "...") |> filter(...)``, so no quoting is
        needed.
        """
        bucket = schema or self._bucket
        validate_identifier(bucket, "bucket name")
        flux = (
            f'import "influxdata/influxdb/schema"\n'
            f'schema.measurements(bucket: "{bucket}")'
        )
        tables = self._client.query_api().query(flux, org=self._org)
        names: list[str] = []
        for table in tables:
            for record in table.records:
                names.append(record.get_value())
        names.sort()
        if bucket:
            return [
                {
                    "name": n,
                    "schema": bucket,
                    "fully_qualified": f"{bucket}.{n}",
                }
                for n in names
            ]
        return [
            {"name": n, "schema": None, "fully_qualified": n}
            for n in names
        ]

    async def describe_table(self, table: str, schema: str | None = None) -> SchemaResponse:
        """Get field and tag keys for a measurement."""
        validate_identifier(table, "measurement name")
        bucket = schema or self._bucket
        columns = [
            ColumnInfo(name="_time", data_type="datetime", native_type="dateTime:RFC3339"),
            ColumnInfo(name="_value", data_type="float", native_type="double"),
            ColumnInfo(name="_measurement", data_type="string", native_type="string"),
        ]

        # Field keys
        flux = (
            f'import "influxdata/influxdb/schema"\n'
            f'schema.measurementFieldKeys(bucket: "{bucket}", measurement: "{table}")'
        )
        try:
            tables = self._client.query_api().query(flux, org=self._org)
            for t in tables:
                for r in t.records:
                    columns.append(ColumnInfo(
                        name=r.get_value(), data_type="float", native_type="field",
                    ))
        except Exception as e:  # noqa: BLE001 — describe still returns the fixed columns
            logger.warning(
                "[describe_table] field keys of %s.%s failed: %s", bucket, table, e,
                exc_info=True,
            )

        # Tag keys
        flux = (
            f'import "influxdata/influxdb/schema"\n'
            f'schema.measurementTagKeys(bucket: "{bucket}", measurement: "{table}")'
        )
        try:
            tables = self._client.query_api().query(flux, org=self._org)
            for t in tables:
                for r in t.records:
                    val = r.get_value()
                    if val and not val.startswith("_"):
                        columns.append(ColumnInfo(
                            name=val, data_type="string", native_type="tag",
                        ))
        except Exception as e:  # noqa: BLE001 — describe still returns the fields
            logger.warning(
                "[describe_table] tag keys of %s.%s failed: %s", bucket, table, e,
                exc_info=True,
            )

        return SchemaResponse(
            name=table, database_type="influxdb", columns=columns,
            table_type="MEASUREMENT",
        )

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
        """Execute a Flux query.

        Grid-driven sort/paging append native Flux pipeline stages to the
        user-authored query: ``order_by`` becomes a ``|> sort(...)`` step and
        ``offset`` a ``|> limit(n, offset)`` step. Flux is pipe-forward, so the
        stages are appended after the query verbatim. The composition is
        Flux-dialect and lives here, not in the cross-dialect router.
        When neither ``order_by`` nor ``offset`` is set the query runs verbatim.
        """
        if not isinstance(query, str):
            raise ValueError("InfluxDB requires Flux query string")

        enforce_read_only(query, query_type="flux")
        # The keyword layer above only looks at the first word; the
        # connector's guard finds to() / experimental.to() / http.post() /
        # sql.to() and side-effecting imports at any depth.
        self.enforce_read_only(query)

        direction = (order_dir or "asc").lower()
        if direction not in ("asc", "desc"):
            raise ValueError(
                f"unknown sort direction: {order_dir!r} (expected 'asc' or 'desc')"
            )

        run_query = query
        if order_by or offset:
            if order_by:
                validate_identifier(order_by, "sort column")
                desc = "true" if direction == "desc" else "false"
                run_query += f'\n  |> sort(columns: ["{order_by}"], desc: {desc})'
            if offset:
                # Match the connector's truncation handling: read one extra row
                # past max_rows so the caller can detect truncation. When
                # max_rows is falsy fall back to a generous cap.
                n = int(max_rows) + 1 if max_rows else 100001
                run_query += f'\n  |> limit(n: {n}, offset: {int(offset)})'

        start = time.perf_counter()
        tables = self._client.query_api().query(run_query, org=self._org)
        elapsed = int((time.perf_counter() - start) * 1000)

        rows = []
        for table in tables:
            for record in table.records:
                row = {}
                for k, v in record.values.items():
                    if k.startswith("_") and k not in ("_time", "_value", "_measurement", "_field"):
                        continue
                    if k in FLUX_ANNOTATION_COLUMNS:
                        continue
                    row[k] = _serialize(v)
                rows.append(row)
                if max_rows and len(rows) >= max_rows:
                    break
            if max_rows and len(rows) >= max_rows:
                break

        columns = list(rows[0].keys()) if rows else []
        return QueryResponse(
            columns=columns, rows=rows, row_count=len(rows),
            execution_time_ms=elapsed, database_type="influxdb",
            query=query, query_type="flux",
            truncated=max_rows and len(rows) >= max_rows,
        )

    # --- Policy-scoped execution (SupportsScopedExecute seam) ---

    async def execute_scoped(
        self,
        query: str | dict | list,
        scopes: Mapping[str, dict[str, Any]],
        *,
        max_rows: int = 1000,
    ) -> QueryResponse:
        """Execute a Flux pipeline with the scoped measurement's policy
        enforced — prepend, don't parse.

        ``scopes`` maps a measurement's listed name (as returned by
        :meth:`list_tables` — ``<bucket>.<measurement>`` or the bare name)
        to the scope composed by ``apply_access_policy``
        (``{"measurement": ..., "filters": [...], "keep": [...]}``). The
        scope stages are injected IMMEDIATELY AFTER the pipeline source
        (``from(bucket: "...") |> range(...)``), before any user stage runs:

        .. code-block:: text

            from(bucket: "...") |> range(...)
              |> filter(fn: (r) => r._measurement == "<scoped>")   # pin
              |> filter(fn: (r) => (<scope predicates AND-ed>))
              |> keep(columns: [<visible + structural columns>])
              <user stages, verbatim>

        The measurement pin confines the whole downstream stream to the one
        scoped measurement, which is what makes the (stream-wide) row
        filters and ``keep`` mask exact: a ``from(bucket:...)`` source reads
        every measurement in the bucket, and without the pin the mask would
        apply to (and the filters would leak) rows of other measurements. A
        governed read is therefore always confined to its scoped
        measurement; combining it with other measurements in one pipeline
        is not supported and is refused where detectable. Empty/missing
        user stages after the source are valid. The composed pipeline runs
        through :meth:`execute`, so the read-only guard and ``max_rows``
        behave exactly like an unscoped read.

        Which scope applies is resolved structurally, without parsing Flux:
        the query text is scanned for the scoped names (whole-token match).
        When no scoped name is mentioned and exactly one scope was given,
        that scope is applied (the pin keeps it sound); with several scopes
        the target would be ambiguous, so the read is refused.

        Fail-closed refusals (``ValueError`` unless noted):

        - a non-string payload — InfluxDB executes Flux strings only;
        - a write/DDL payload (``to()``, bucket/task DDL, destructive
          InfluxQL) — ``ReadOnlyViolationError`` via the same guard
          :meth:`execute` applies, checked before composing;
        - the query mentions two or more scoped measurements — one Flux
          stream cannot carry two different masks;
        - no scoped measurement is mentioned and more than one scope was
          given (ambiguous target);
        - the query does not start with ``from(bucket: "...") |>
          range(...)``, or contains more than one ``from(`` source
          (joins/unions and multi-statement scripts cannot be scoped with
          structural means — unclassifiable payloads are refused, not
          guessed at);
        - any ``_measurement`` reference that is not a plain
          ``== "<the scoped measurement>"`` comparison (``!=`` / ``=~`` /
          another name / non-comparison uses) — the driver cannot prove
          such a pipeline stays inside the scoped measurement;
        - a malformed scope (anything not shaped as composed by
          ``apply_access_policy``).
        """
        if not isinstance(query, str):
            raise ValueError("InfluxDB requires Flux query string")

        # Same guard execute() applies, but before composition, so a write
        # payload is refused up front rather than after scope injection.
        self.enforce_read_only(query)

        touched: dict[str, dict[str, Any]] = {}
        for listed_name, scope in scopes.items():
            measurement = _validate_scope(listed_name, scope)
            mentions = {listed_name, listed_name.split(".")[-1], measurement}
            if any(_flux_mentions_name(query, n) for n in mentions):
                touched[measurement] = scope

        if len(touched) > 1:
            raise ValueError(
                f"query mentions multiple scoped measurements "
                f"{sorted(touched)} — a single Flux stream cannot enforce "
                f"two different scopes, so the read is refused (fail closed)"
            )
        if not touched:
            if len(scopes) != 1:
                raise ValueError(
                    "none of the scoped measurements is mentioned in the "
                    "Flux query and more than one scope was given — the "
                    "target is ambiguous, so the read is refused (fail "
                    "closed)"
                )
            # A single scope with no mention: the pin below confines the
            # bucket-wide stream to that one measurement, so applying it is
            # sound (and a bare `from |> range` read stays governed).
            only = next(iter(scopes))
            touched[scopes[only]["measurement"]] = scopes[only]

        measurement, scope = next(iter(touched.items()))

        if len(_FLUX_FROM_RE.findall(query)) != 1:
            raise ValueError(
                "scoped Flux queries must read from exactly one "
                'from(bucket: "...") source — joins, unions, and '
                "multi-source scripts cannot be scoped with structural "
                "(non-parsing) means, so the read is refused (fail closed)"
            )
        source = _FLUX_SOURCE_PREFIX_RE.match(query)
        if source is None:
            raise ValueError(
                "unclassifiable Flux payload: a scoped query must start "
                'with from(bucket: "...") |> range(...) so the scope '
                "stages can be injected right after the source — refusing "
                "rather than guessing an injection point (fail closed)"
            )

        comparisons = _FLUX_MEASUREMENT_EQ_RE.findall(query)
        if len(comparisons) != query.count("_measurement"):
            raise ValueError(
                "every _measurement reference in a scoped Flux query must "
                'be a plain r._measurement == "<name>" (or '
                'r["_measurement"] == "<name>") comparison — other forms '
                "(!=, =~, projections, computed uses) cannot be proven to "
                "stay inside the scoped measurement, so the read is "
                "refused (fail closed)"
            )
        for compared in comparisons:
            if compared != measurement:
                raise ValueError(
                    f"query filters on measurement {compared!r} but the "
                    f"scope covers {measurement!r} — a governed read is "
                    f"confined to its scoped measurement, so the read is "
                    f"refused (fail closed)"
                )

        predicate = " and ".join(f"({p})" for p in scope["filters"])
        stages = f'\n  |> filter(fn: (r) => r._measurement == "{measurement}")'
        if predicate:
            stages += f"\n  |> filter(fn: (r) => {predicate})"
        keep_list = ", ".join(f'"{c}"' for c in scope["keep"])
        stages += f"\n  |> keep(columns: [{keep_list}])"

        composed = query[: source.end()] + stages + query[source.end():]
        return await self.execute(composed, max_rows=max_rows)

    async def get_version(self) -> str:
        try:
            health = self._client.health()
            return f"InfluxDB {health.version}"
        except Exception:
            return "InfluxDB"

    async def get_database_stats(self) -> DatabaseStats:
        version = await self.get_version()
        buckets = self._client.buckets_api().find_buckets()
        user_buckets = [b for b in buckets.buckets if not b.name.startswith("_")]

        return DatabaseStats(
            database_name=self._org, database_type="influxdb", version=version,
            table_count=len(user_buckets),
            extra={"buckets": [b.name for b in user_buckets]},
        )

    async def get_table_stats(self, table: str, schema: str | None = None) -> TableStats:
        """Get approximate point count for a measurement (last 30 days)."""
        validate_identifier(table, "measurement name")
        bucket = schema or self._bucket
        flux = (
            f'from(bucket: "{bucket}") '
            f'|> range(start: -30d) '
            f'|> filter(fn: (r) => r._measurement == "{table}") '
            f'|> count()'
        )
        try:
            tables = self._client.query_api().query(flux, org=self._org)
            total = sum(r.get_value() or 0 for t in tables for r in t.records)
            return TableStats(name=table, row_count=total)
        except Exception:
            return TableStats(name=table)

    async def sample(self, table: str, limit: int = 5) -> QueryResponse:
        validate_identifier(table, "measurement name")
        bucket = self._bucket
        flux = (
            f'from(bucket: "{bucket}") '
            f'|> range(start: -30d) '
            f'|> filter(fn: (r) => r._measurement == "{table}") '
            f'|> limit(n: {limit})'
        )
        return await self.execute(flux, max_rows=limit)

    async def read_rows(
        self, table: str, limit: int, offset: int = 0,
        order_by: str | None = None, order_dir: str = "asc",
    ) -> QueryResponse:
        """Deterministic read (datalic_db_core.SupportsRowRead).

        Unlike :meth:`sample` (which only scans the last 30 days), this reads
        from the start of time with Flux's native ``limit(n, offset)`` so a
        data diff sees every point of a small measurement. Note: Flux applies
        ``limit`` per series, so a multi-series measurement returns up to
        ``limit`` rows per series.

        ``order_by`` / ``order_dir`` let a table-browse grid sort by a column:
        a native ``|> sort(...)`` stage is inserted before the ``|> limit(...)``
        page. When ``order_by`` is omitted the all-time read uses Flux's own
        stable order.
        """
        validate_identifier(table, "measurement name")
        direction = (order_dir or "asc").lower()
        if direction not in ("asc", "desc"):
            raise ValueError(
                f"unknown sort direction: {order_dir!r} (expected 'asc' or 'desc')"
            )
        bucket = self._bucket
        flux = (
            f'from(bucket: "{bucket}") '
            f'|> range(start: 0) '
            f'|> filter(fn: (r) => r._measurement == "{table}") '
        )
        if order_by:
            validate_identifier(order_by, "sort column")
            desc = "true" if direction == "desc" else "false"
            flux += f'|> sort(columns: ["{order_by}"], desc: {desc}) '
        flux += f'|> limit(n: {int(limit)}, offset: {int(offset)})'
        return await self.execute(flux, max_rows=limit)

    async def count_rows(self, table: str, schema: str | None = None) -> int:
        """Exact point count for a measurement (datalic_db_core.SupportsRowCount).

        Flux ``count()`` is per-series, so the query emits one ``_value`` per
        series for the measurement; we sum those across series in Python to get
        the measurement total. Reads from the start of time so the count covers
        every point, not just a recent window.
        """
        validate_identifier(table, "measurement name")
        bucket = schema or self._bucket
        flux = (
            f'from(bucket: "{bucket}") '
            f'|> range(start: 0) '
            f'|> filter(fn: (r) => r._measurement == "{table}") '
            f'|> count()'
        )
        tables = self._client.query_api().query(flux, org=self._org)
        return int(sum(r.get_value() or 0 for t in tables for r in t.records))

    async def count_query(self, query: str | dict | list) -> int:
        """Exact point count of an arbitrary Flux query (SupportsQueryCount).

        Flux count() emits one _value per series, so this sums across all
        series to get the total point count — mirroring count_rows. Appends
        ``|> count()`` to the user's Flux pipeline and sums the per-series
        _value results. Lets the console result footer show an exact total
        instead of "50+". Native Flux — dialect code lives in this repo per
        the dialect-in-connector rule.
        """
        if not isinstance(query, str):
            raise ValueError("InfluxDB requires a Flux query string")
        enforce_read_only(query, query_type="flux")
        self.enforce_read_only(query)
        counted = query.rstrip("; \n\t") + "\n  |> count()"
        tables = self._client.query_api().query(counted, org=self._org)
        return int(sum(r.get_value() or 0 for t in tables for r in t.records))

    # --- Column Stats (Semantic Layer) ---

    async def get_column_stats(
        self, table: str, schema: str | None = None
    ) -> dict[str, ColumnStats]:
        """Get per-field/tag statistics for an InfluxDB measurement using Flux."""
        validate_identifier(table, "measurement name")
        bucket = schema or self._bucket
        result: dict[str, ColumnStats] = {}

        # Get total point count (last 30d)
        try:
            flux = (
                f'from(bucket: "{bucket}") '
                f'|> range(start: -30d) '
                f'|> filter(fn: (r) => r._measurement == "{table}") '
                f'|> count()'
            )
            tables = self._client.query_api().query(flux, org=self._org)
            total_rows = sum(r.get_value() or 0 for t in tables for r in t.records)
        except Exception:
            return result

        if total_rows == 0:
            return result

        # Get field keys with stats (min, max, mean)
        try:
            flux = (
                f'from(bucket: "{bucket}") '
                f'|> range(start: -30d) '
                f'|> filter(fn: (r) => r._measurement == "{table}") '
                f'|> group(columns: ["_field"]) '
                f'|> reduce(fn: (r, accumulator) => ({{ '
                f'  count: accumulator.count + 1, '
                f'  sum: accumulator.sum + r._value, '
                f'  mn: if accumulator.mn < r._value then accumulator.mn else r._value, '
                f'  mx: if accumulator.mx > r._value then accumulator.mx else r._value '
                f'}}), identity: {{count: 0, sum: 0.0, mn: 999999999999.0, mx: -999999999999.0}})'
            )
            tables = self._client.query_api().query(flux, org=self._org)
            for t in tables:
                for r in t.records:
                    field_name = r.values.get("_field", "")
                    if not field_name:
                        continue
                    stats = ColumnStats(total_count=total_rows)
                    count = r.values.get("count", 0)
                    stats.null_count = total_rows - count
                    stats.null_percentage = stats.null_count / total_rows if total_rows > 0 else 0
                    stats.distinct_count = count  # Approximate
                    stats.min_value = r.values.get("mn")
                    stats.max_value = r.values.get("mx")
                    if count > 0:
                        stats.avg_value = r.values.get("sum", 0) / count
                    result[field_name] = stats
        except Exception:
            # Simpler fallback: just get field keys
            try:
                flux = (
                    f'import "influxdata/influxdb/schema"\n'
                    f'schema.measurementFieldKeys(bucket: "{bucket}", measurement: "{table}")'
                )
                tables = self._client.query_api().query(flux, org=self._org)
                for t in tables:
                    for r in t.records:
                        field_name = r.get_value()
                        if field_name and field_name not in result:
                            result[field_name] = ColumnStats(total_count=total_rows)
            except Exception:
                pass

        # Tag key stats (all tags are categorical strings)
        try:
            flux = (
                f'import "influxdata/influxdb/schema"\n'
                f'schema.measurementTagKeys(bucket: "{bucket}", measurement: "{table}")'
            )
            tables = self._client.query_api().query(flux, org=self._org)
            for t in tables:
                for r in t.records:
                    tag_name = r.get_value()
                    if not tag_name or tag_name.startswith("_"):
                        continue

                    stats = ColumnStats(total_count=total_rows, is_categorical=True)

                    # Get tag values
                    try:
                        flux_vals = (
                            f'import "influxdata/influxdb/schema"\n'
                            f'schema.measurementTagValues(bucket: "{bucket}", tag: "{tag_name}", '
                            f'measurement: "{table}")'
                        )
                        val_tables = self._client.query_api().query(flux_vals, org=self._org)
                        tag_values = [r.get_value() for t in val_tables for r in t.records]
                        stats.distinct_count = len(tag_values)
                        stats.is_categorical = stats.distinct_count <= 50
                        if stats.is_categorical and tag_values:
                            stats.sample_values = [
                                {"value": v, "count": 0, "pct": 0}
                                for v in tag_values[:20]
                            ]
                    except Exception:
                        pass

                    result[tag_name] = stats
        except Exception:
            pass

        return result

    # ------------------------------------------------------------------
    # analyze_column — single-field/tag rich envelope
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

        ``table`` is the InfluxDB measurement, ``column`` is either a
        field key (numeric/string value) or a tag key (always string).
        ``where_clause`` is a Flux filter predicate (without the
        ``filter(fn: (r) =>`` wrapper) referencing record ``r``, e.g.
        ``r.region == "us-east"``. The connector wraps it as a
        ``|> filter(fn: (r) => <clause>)`` step.

        Returns the same envelope shape as the SQL implementation.
        """
        validate_identifier(table, "measurement name")
        if not isinstance(column, str) or not column:
            raise ValueError(f"invalid column name: {column!r}")
        if top_n < 1 or top_n > 100:
            raise ValueError(f"top_n must be in [1, 100]; got {top_n}")

        await self.connect()
        bucket = schema or self._bucket
        extra_filter = (
            f' |> filter(fn: (r) => {where_clause})' if where_clause else ''
        )
        if where_clause:
            # The predicate is caller text spliced into the pipeline; a
            # ``true) |> to(bucket: "x") |> filter(fn: (r) => true`` predicate
            # would append a write stage. Guard it like any user query.
            self.enforce_read_only(extra_filter)
        base = (
            f'from(bucket: "{bucket}") '
            f'|> range(start: -30d) '
            f'|> filter(fn: (r) => r._measurement == "{table}")'
            f'{extra_filter}'
        )

        # Detect field vs tag — fields appear in _field, tags as columns.
        is_field = False
        is_tag = False
        try:
            field_keys = self._client.query_api().query(
                f'import "influxdata/influxdb/schema"\n'
                f'schema.measurementFieldKeys(bucket: "{bucket}", measurement: "{table}")',
                org=self._org,
            )
            field_set = {r.get_value() for t in field_keys for r in t.records}
            if column in field_set:
                is_field = True
        except Exception as e:  # noqa: BLE001
            logger.debug("[analyze_column] fieldKeys probe failed: %s", e)

        if not is_field:
            try:
                tag_keys = self._client.query_api().query(
                    f'import "influxdata/influxdb/schema"\n'
                    f'schema.measurementTagKeys(bucket: "{bucket}", measurement: "{table}")',
                    org=self._org,
                )
                tag_set = {r.get_value() for t in tag_keys for r in t.records}
                if column in tag_set:
                    is_tag = True
            except Exception as e:  # noqa: BLE001
                logger.debug("[analyze_column] tagKeys probe failed: %s", e)

        if not (is_field or is_tag):
            return {
                "row_count": 0, "non_null_count": 0, "null_count": 0,
                "null_rate": 0.0, "distinct_count": 0, "cardinality_ratio": 0.0,
                "min": None, "max": None, "mean": None, "stddev": None,
                "top_values": None,
                "top_values_skipped_reason": (
                    f"column '{column}' is neither a field nor a tag of "
                    f"measurement '{table}' (over the last 30d)"
                ),
                "inferred_type": "unknown", "schema_type": None,
            }

        # Total measurement points in window — used as the population.
        try:
            cnt_tables = self._client.query_api().query(
                base + " |> count()", org=self._org
            )
            row_count = sum(
                int(r.get_value() or 0)
                for t in cnt_tables for r in t.records
            )
        except Exception as e:  # noqa: BLE001
            logger.warning("[analyze_column] count failed: %s", e, exc_info=True)
            row_count = 0

        envelope: dict[str, Any] = {
            "row_count": row_count,
            "non_null_count": 0,
            "null_count": 0,
            "null_rate": 0.0,
            "distinct_count": 0,
            "cardinality_ratio": 0.0,
            "min": None, "max": None, "mean": None, "stddev": None,
            "top_values": None,
            "top_values_skipped_reason": None,
            "inferred_type": "unknown",
            "schema_type": None,
        }

        if is_field:
            envelope["schema_type"] = "field"
            field_filter = (
                base + f' |> filter(fn: (r) => r._field == "{column}")'
            )
            try:
                stat_tables = self._client.query_api().query(
                    field_filter
                    + ' |> reduce(fn: (r, accumulator) => ({'
                    + '  count: accumulator.count + 1, '
                    + '  sum: accumulator.sum + (float(v: r._value)), '
                    + '  sumsq: accumulator.sumsq + (float(v: r._value) * float(v: r._value)), '
                    + '  mn: if accumulator.count == 0 or float(v: r._value) < accumulator.mn then float(v: r._value) else accumulator.mn, '
                    + '  mx: if accumulator.count == 0 or float(v: r._value) > accumulator.mx then float(v: r._value) else accumulator.mx '
                    + '}), identity: {count: 0, sum: 0.0, sumsq: 0.0, mn: 0.0, mx: 0.0})',
                    org=self._org,
                )
                for t in stat_tables:
                    for r in t.records:
                        n = int(r.values.get("count") or 0)
                        if n == 0:
                            continue
                        envelope["non_null_count"] = n
                        envelope["null_count"] = max(row_count - n, 0)
                        if row_count:
                            envelope["null_rate"] = envelope["null_count"] / row_count
                        envelope["min"] = r.values.get("mn")
                        envelope["max"] = r.values.get("mx")
                        s = float(r.values.get("sum") or 0.0)
                        ssq = float(r.values.get("sumsq") or 0.0)
                        envelope["mean"] = s / n if n else None
                        if n > 1 and envelope["mean"] is not None:
                            var = max((ssq - n * envelope["mean"] ** 2) / (n - 1), 0.0)
                            envelope["stddev"] = var ** 0.5
                        envelope["inferred_type"] = "numeric"
                        break
            except Exception as e:  # noqa: BLE001
                logger.warning(
                    "[analyze_column] field stats failed for %s.%s: %s",
                    table, column, e, exc_info=True,
                )

            # Field distinct + top-N: numeric fields are usually
            # high-cardinality, but the agent may have filtered. Use
            # `count(column: "_value")` style via group+count.
            try:
                dc_tables = self._client.query_api().query(
                    field_filter
                    + ' |> keep(columns: ["_value"]) '
                    + ' |> group(columns: ["_value"]) '
                    + ' |> count()',
                    org=self._org,
                )
                buckets: list[tuple[Any, int]] = []
                for t in dc_tables:
                    for r in t.records:
                        buckets.append(
                            (r.values.get("_value"), int(r.get_value() or 0))
                        )
                envelope["distinct_count"] = len(buckets)
                if row_count:
                    envelope["cardinality_ratio"] = (
                        envelope["distinct_count"] / row_count
                    )
                card_threshold = top_n * 10
                if envelope["distinct_count"] == 0:
                    envelope["top_values_skipped_reason"] = "no values in window"
                elif envelope["distinct_count"] > card_threshold:
                    envelope["top_values_skipped_reason"] = (
                        f"high cardinality ({envelope['distinct_count']:,} "
                        f"distinct > threshold {card_threshold:,})"
                    )
                else:
                    buckets.sort(key=lambda kv: kv[1], reverse=True)
                    envelope["top_values"] = [
                        {"value": v, "count": c}
                        for v, c in buckets[:top_n]
                    ]
            except Exception as e:  # noqa: BLE001
                logger.debug(
                    "[analyze_column] field distinct failed for %s.%s: %s",
                    table, column, e,
                )

        else:  # is_tag
            envelope["schema_type"] = "tag"
            envelope["inferred_type"] = "string"
            try:
                tv_tables = self._client.query_api().query(
                    f'import "influxdata/influxdb/schema"\n'
                    f'schema.measurementTagValues(bucket: "{bucket}", '
                    f'tag: "{column}", measurement: "{table}")',
                    org=self._org,
                )
                tag_values = [
                    r.get_value() for t in tv_tables for r in t.records
                ]
                envelope["distinct_count"] = len(tag_values)
                if row_count:
                    envelope["cardinality_ratio"] = (
                        envelope["distinct_count"] / row_count
                    )
                if tag_values:
                    envelope["min"] = min(tag_values)
                    envelope["max"] = max(tag_values)
            except Exception as e:  # noqa: BLE001
                logger.warning(
                    "[analyze_column] tagValues failed for %s.%s: %s",
                    table, column, e, exc_info=True,
                )

            # Tag top-N: count points per tag value.
            card_threshold = top_n * 10
            if envelope["distinct_count"] == 0:
                envelope["top_values_skipped_reason"] = (
                    "tag has no values in window"
                )
            elif envelope["distinct_count"] > card_threshold:
                envelope["top_values_skipped_reason"] = (
                    f"high cardinality ({envelope['distinct_count']:,} "
                    f"distinct > threshold {card_threshold:,})"
                )
            else:
                try:
                    tn_tables = self._client.query_api().query(
                        base
                        + f' |> group(columns: ["{column}"]) '
                        + ' |> count() '
                        + f' |> keep(columns: ["{column}", "_value"])',
                        org=self._org,
                    )
                    pairs: list[dict[str, Any]] = []
                    for t in tn_tables:
                        for r in t.records:
                            pairs.append(
                                {
                                    "value": r.values.get(column),
                                    "count": int(r.get_value() or 0),
                                }
                            )
                    pairs.sort(key=lambda p: p["count"], reverse=True)
                    envelope["top_values"] = pairs[:top_n]
                    if pairs:
                        envelope["non_null_count"] = sum(
                            p["count"] for p in pairs
                        )
                        envelope["null_count"] = max(
                            row_count - envelope["non_null_count"], 0
                        )
                        if row_count:
                            envelope["null_rate"] = (
                                envelope["null_count"] / row_count
                            )
                except Exception as e:  # noqa: BLE001
                    logger.warning(
                        "[analyze_column] tag top-N failed for %s.%s: %s",
                        table, column, e, exc_info=True,
                    )
                    envelope["top_values_skipped_reason"] = (
                        f"top-N query failed: {e.__class__.__name__}: {e}"
                    )

        envelope["sampled"] = False
        envelope["window"] = "30d"

        logger.debug(
            "[analyze_column] influxdb %s.%s field=%s tag=%s rows=%d distinct=%d",
            table, column, is_field, is_tag,
            envelope["row_count"], envelope["distinct_count"],
        )
        return envelope

    # ------------------------------------------------------------------
    # cohort_first_seen / repeat_purchase — InfluxDB
    # treats the time column as ``_time`` natively, but we still
    # accept a generic ``time_column`` arg for protocol parity.
    # ``id_column`` should be a tag on the measurement.
    # ------------------------------------------------------------------

    async def cohort_first_seen(
        self,
        table: str,
        id_column: str,
        time_column: str,
    ) -> list[dict[str, Any]]:
        validate_identifier(table, "measurement name")
        if not isinstance(id_column, str) or not id_column:
            raise ValueError(f"invalid id_column: {id_column!r}")
        await self.connect()
        # Group by tag, take first record per group, project _time.
        flux = (
            f'from(bucket: "{self._bucket}") '
            f'|> range(start: -10y) '
            f'|> filter(fn: (r) => r._measurement == "{table}") '
            f'|> group(columns: ["{id_column}"]) '
            f'|> first() '
            f'|> keep(columns: ["{id_column}", "_time"])'
        )
        try:
            tables = self._client.query_api().query(flux, org=self._org)
        except Exception as e:  # noqa: BLE001
            logger.warning(
                "[cohort_first_seen] influxdb query failed: %s", e,
            )
            return []
        result: list[dict[str, Any]] = []
        for t in tables:
            for r in t.records:
                result.append(
                    {
                        "id": r.values.get(id_column),
                        "first_seen": r.values.get("_time"),
                    }
                )
        return result

    async def repeat_purchase(
        self,
        table: str,
        id_column: str,
        time_column: str,
    ) -> dict[str, Any]:
        validate_identifier(table, "measurement name")
        if not isinstance(id_column, str) or not id_column:
            raise ValueError(f"invalid id_column: {id_column!r}")
        await self.connect()
        # Per-id first/last by grouping, with first()/last() in one
        # multi-output Flux query.
        flux = (
            f'data = from(bucket: "{self._bucket}") '
            f'|> range(start: -10y) '
            f'|> filter(fn: (r) => r._measurement == "{table}") '
            f'|> group(columns: ["{id_column}"])\n'
            f'first_t = data |> first() |> keep(columns: ["{id_column}", "_time"]) |> set(key: "kind", value: "mn")\n'
            f'last_t = data |> last() |> keep(columns: ["{id_column}", "_time"]) |> set(key: "kind", value: "mx")\n'
            f'union(tables: [first_t, last_t])'
        )
        try:
            tables = self._client.query_api().query(flux, org=self._org)
        except Exception as e:  # noqa: BLE001
            logger.warning(
                "[repeat_purchase] influxdb query failed: %s", e,
            )
            return {
                "cohort_periods": [],
                "cohort_sizes": {},
                "repeat_rate_by_period": {},
            }

        per_id_min: dict[Any, Any] = {}
        per_id_max: dict[Any, Any] = {}
        for t in tables:
            for r in t.records:
                i = r.values.get(id_column)
                ts = r.values.get("_time")
                kind = r.values.get("kind")
                if i is None or ts is None:
                    continue
                if kind == "mn":
                    per_id_min[i] = ts
                else:
                    per_id_max[i] = ts

        from datetime import date as _date, datetime as _dt
        valid = [v for v in per_id_min.values() if isinstance(v, (_dt, _date))]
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
            if mn is not None and mx is not None and mx > mn:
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
        """Block destructive Flux/InfluxQL on read-only.

        Flux mutations: ``to(...)`` sink, ``experimental.to(...)`` —
        write to a bucket.
        Bucket DDL: createBucket, deleteBucket, updateBucket.
        Task DDL: createTask, deleteTask, updateTask.
        Authorization DDL: createAuthorization, deleteAuthorization.
        InfluxQL: INSERT INTO, DROP MEASUREMENT, DROP SERIES, DROP/CREATE
        DATABASE, CREATE/ALTER RETENTION POLICY.
        """
        try:
            enforce_read_only_influx(query)
        except FluxReadOnlyError as e:
            raise ReadOnlyViolationError(READ_ONLY_ERROR_MSG) from e
        if _INFLUX_FLUX_WRITE_REGEX.search(query):
            raise ReadOnlyViolationError(READ_ONLY_ERROR_MSG)
        if _INFLUX_INFLUXQL_DESTRUCTIVE_REGEX.search(query):
            raise ReadOnlyViolationError(READ_ONLY_ERROR_MSG)
        if _INFLUX_ADMIN_REGEX.search(query):
            raise ReadOnlyViolationError(READ_ONLY_ERROR_MSG)

    async def introspect_scope(self) -> dict:
        """INFLUX-2: returns InfluxDB buckets (filters _monitoring/_tasks)."""
        await self.connect()
        databases: list[dict[str, Any]] = []
        objects: list[dict[str, Any]] = []
        try:
            buckets_api = self._client.buckets_api()
            buckets = await asyncio.to_thread(buckets_api.find_buckets)
            for b in (buckets.buckets if hasattr(buckets, "buckets") else []):
                if b.name in _INFLUX_SYSTEM_BUCKETS:
                    continue
                databases.append({
                    "name": b.name,
                    "schema_count": 1,
                    "table_count": 0,
                })
        except Exception as e:
            logger.warning("introspect_scope failed: %s", e, exc_info=True)
        return {"databases": databases, "objects": objects}


import re as _re  # noqa: E402

_INFLUX_SYSTEM_BUCKETS = frozenset({"_monitoring", "_tasks"})

_INFLUX_FLUX_WRITE_REGEX = _re.compile(
    # |> to(...) or to(...) or experimental.to(...)
    r"(?:\|>\s*)?(?:experimental\.)?to\s*\(",
    _re.IGNORECASE,
)
_INFLUX_INFLUXQL_DESTRUCTIVE_REGEX = _re.compile(
    r"(?:^|;)\s*(?:"
    r"INSERT\s+INTO|"
    r"DROP\s+(?:MEASUREMENT|SERIES|DATABASE|RETENTION\s+POLICY|USER)|"
    r"CREATE\s+(?:DATABASE|RETENTION\s+POLICY|USER)|"
    r"ALTER\s+RETENTION\s+POLICY|"
    r"DELETE\s+FROM|"
    r"GRANT\s+|REVOKE\s+"
    r")",
    _re.IGNORECASE | _re.MULTILINE,
)
_INFLUX_ADMIN_REGEX = _re.compile(
    # API method names: createBucket, deleteBucket, etc.
    r"\b(?:createBucket|deleteBucket|updateBucket|"
    r"createTask|deleteTask|updateTask|"
    r"createAuthorization|deleteAuthorization)\s*\(",
    _re.IGNORECASE,
)

# ── execute_scoped structural helpers (no Flux parsing) ────────────────

# Every Flux source call — a scoped query must have exactly one.
_FLUX_FROM_RE = _re.compile(r"\bfrom\s*\(")

# The canonical pipeline source: from(bucket: "...") |> range(...). The
# range() arguments may nest one level of parentheses (e.g. `stop: now()`);
# deeper nesting fails the match and the query is refused (fail closed).
_FLUX_SOURCE_PREFIX_RE = _re.compile(
    r'\A\s*from\s*\(\s*bucket\s*:\s*"[^"]*"\s*\)\s*'
    r"\|>\s*range\s*\((?:[^()]|\([^()]*\))*\)"
)

# A plain equality comparison of the record's measurement to a literal —
# the only _measurement use a scoped query may contain.
_FLUX_MEASUREMENT_EQ_RE = _re.compile(
    r'r(?:\._measurement|\[\s*"_measurement"\s*\])\s*==\s*"([^"]*)"'
)

# Whole-token name mention: the name must not be glued to an identifier
# character on either side (a dot or quote boundary counts as a mention,
# so both `metrics.cpu` and `== "cpu"` match a scope for `cpu`).
def _flux_mentions_name(query: str, name: str) -> bool:
    """True when ``query`` mentions ``name`` as a whole token."""
    if not name:
        return False
    pattern = r"(?<![A-Za-z0-9_])" + _re.escape(name) + r"(?![A-Za-z0-9_])"
    return _re.search(pattern, query) is not None


def _validate_scope(listed_name: str, scope: Any) -> str:
    """Validate one entry of ``execute_scoped``'s ``scopes`` mapping.

    A scope must be shaped exactly as ``apply_access_policy`` composes it:
    ``{"measurement": str, "filters": [str, ...], "keep": [str, ...]}`` with
    a non-empty ``keep``. Returns the measurement name. A malformed scope
    raises ``ValueError`` — running the query without (or with a partial)
    scope would widen access (fail closed).
    """
    malformed = ValueError(
        f"malformed scope for {listed_name!r}: expected "
        '{"measurement": str, "filters": [str, ...], "keep": [str, ...]} '
        "as composed by apply_access_policy"
    )
    if not isinstance(scope, dict):
        raise malformed
    measurement = scope.get("measurement")
    filters = scope.get("filters")
    keep = scope.get("keep")
    if not isinstance(measurement, str) or not measurement:
        raise malformed
    if not isinstance(filters, list) or not all(
        isinstance(f, str) and f for f in filters
    ):
        raise malformed
    if (
        not isinstance(keep, list)
        or not keep
        or not all(isinstance(c, str) and c for c in keep)
    ):
        raise malformed
    # Names are embedded in double-quoted Flux literals — refuse anything
    # that could break out of the quotes (same charset the composer uses).
    for name in (measurement, *keep):
        if '"' in name or "\\" in name or any(ord(ch) < 0x20 for ch in name):
            raise malformed
    return measurement


#: Columns Flux adds to every record to say which yield / table it came from.
#: They are not data: a narrator that read ``table`` (always 0, 1, …) as a
#: number reported "the highest table is 0 for _result".
FLUX_ANNOTATION_COLUMNS = frozenset({"result", "table"})


def _serialize(value: Any) -> Any:
    if isinstance(value, datetime):
        return value.isoformat()
    return value
