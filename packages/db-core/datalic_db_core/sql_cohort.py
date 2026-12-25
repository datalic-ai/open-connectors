"""
Base SQL cohort mixin — reusable across SQL connectors.

Mirrors the override surface of ``BaseSQLColumnStatsMixin`` in
``sql_column_stats.py``: each driver supplies a small set of
dialect-specific tokens (``_quote``, ``_get_schema``, ``_limit_clause``,
``_execute_stats_query``) and the mixin composes the rest.

Provides two cohort methods:

  - ``cohort_first_seen(table, id_column, time_column)``
    → list of ``{"id": …, "first_seen": …}`` rows.

  - ``repeat_purchase(table, id_column, time_column)``
    → ``{"cohort_periods": […], "cohort_sizes": {…}, "repeat_rate_by_period": {…}}``.

The bucketing granularity for ``repeat_purchase`` is derived from the
data's time range:
  - ≤ 6 months    → monthly cohorts
  - 6m – 4 years  → quarterly cohorts (default for typical retention)
  - > 4 years     → yearly cohorts

Connectors that need a different bucketing strategy override
``_cohort_period_expression`` and ``_cohort_period_label_format``.

As in the column-stats mixin, every byte
of dialect-sensitive SQL goes through an override point. Non-SQL
connectors do NOT use this mixin — Mongo / ES / Neo4j / DynamoDB /
Redis / InfluxDB each implement these methods natively in their own
repo using their dialect's own aggregation framework.
"""

from __future__ import annotations

import logging
from datetime import date, datetime
from typing import Any

from datalic_db_core.security import validate_identifier

logger = logging.getLogger(__name__)


class BaseSQLCohortMixin:
    """Shared SQL cohort helper for drivers that opt in.

    Inherits the override surface from ``BaseSQLColumnStatsMixin`` —
    drivers that already mix that in get cohort support for free.

    Override points beyond the column-stats ones:
        ``_cohort_period_expression(qc, period)`` — how to bucket the
            time column into a cohort label. Default uses a portable
            mix of ``EXTRACT(YEAR FROM …)`` / ``EXTRACT(MONTH FROM …)``
            via ``CONCAT``. Most dialects can override with a single
            ``DATE_TRUNC`` or ``FORMAT`` call.
        ``_format_cohort_label(value, period)`` — how to render the
            cohort value returned by the SQL into a stable string label.
            Default handles the most common return shapes.
    """

    # ---- override points (subset; rest inherited from column-stats mixin)

    def _cohort_period_expression(self, qc: str, period: str) -> str:
        """SQL expression that buckets ``qc`` into a cohort label.

        ``period`` is one of ``"month"`` / ``"quarter"`` / ``"year"``.
        Default uses ANSI-portable EXTRACT — works on Postgres, DuckDB,
        Snowflake, BigQuery (with CAST), Redshift, Trino, MySQL.
        Connectors that have ``DATE_TRUNC`` should override.
        """
        if period == "year":
            return f"CAST(EXTRACT(YEAR FROM {qc}) AS VARCHAR)"
        if period == "quarter":
            return (
                f"CAST(EXTRACT(YEAR FROM {qc}) AS VARCHAR) || '-Q' || "
                f"CAST(EXTRACT(QUARTER FROM {qc}) AS VARCHAR)"
            )
        # month
        return (
            f"CAST(EXTRACT(YEAR FROM {qc}) AS VARCHAR) || '-' || "
            f"LPAD(CAST(EXTRACT(MONTH FROM {qc}) AS VARCHAR), 2, '0')"
        )

    def _format_cohort_label(self, value: Any, period: str) -> str:
        """Render a SQL-returned cohort value as a stable string."""
        if value is None:
            return "(unknown)"
        if isinstance(value, (datetime, date)):
            if period == "year":
                return f"{value.year}"
            if period == "quarter":
                q = (value.month - 1) // 3 + 1
                return f"{value.year}-Q{q}"
            return f"{value.year}-{value.month:02d}"
        return str(value)

    # ---- helpers

    @staticmethod
    def _pick_period(min_t: Any, max_t: Any) -> str:
        """Choose monthly / quarterly / yearly bucketing based on span."""
        if not isinstance(min_t, (datetime, date)) or not isinstance(
            max_t, (datetime, date)
        ):
            return "quarter"
        try:
            span_days = (max_t - min_t).days if max_t > min_t else 0
        except Exception:
            return "quarter"
        if span_days <= 31 * 6:
            return "month"
        if span_days >= 365 * 4:
            return "year"
        return "quarter"

    # ---- cohort_first_seen

    async def cohort_first_seen(
        self,
        table: str,
        id_column: str,
        time_column: str,
        schema: str | None = None,
    ) -> list[dict[str, Any]]:
        """Return one row per id with the minimum time_column value.

        Output: ``[{"id": <id>, "first_seen": <time>}, …]``.
        ``first_seen`` may be a ``date`` / ``datetime`` / ISO string —
        the connector returns whatever its driver yields; the agent
        tool serializes.
        """
        schema = schema or self._get_schema()
        validate_identifier(table, "table name")
        validate_identifier(schema, "schema name")
        validate_identifier(id_column, "id column")
        validate_identifier(time_column, "time column")

        qt = f"{self._quote(schema)}.{self._quote(table)}"
        qid = self._quote(id_column)
        qts = self._quote(time_column)

        query = (
            f"SELECT {qid} AS id, MIN({qts}) AS first_seen "
            f"FROM {qt} "
            f"WHERE {qid} IS NOT NULL AND {qts} IS NOT NULL "
            f"GROUP BY {qid}"
        )
        rows = await self._execute_stats_query(query)
        return [
            {"id": r.get("id"), "first_seen": r.get("first_seen")}
            for r in rows
        ]

    # ---- repeat_purchase

    async def repeat_purchase(
        self,
        table: str,
        id_column: str,
        time_column: str,
        schema: str | None = None,
    ) -> dict[str, Any]:
        """Return repeat-rate by cohort period.

        Output:
          - ``cohort_periods``: ordered list of cohort labels.
          - ``cohort_sizes``: ``{label: total_ids}``.
          - ``repeat_rate_by_period``: ``{label: rate in [0.0, 1.0]}``.
        """
        schema = schema or self._get_schema()
        validate_identifier(table, "table name")
        validate_identifier(schema, "schema name")
        validate_identifier(id_column, "id column")
        validate_identifier(time_column, "time column")

        qt = f"{self._quote(schema)}.{self._quote(table)}"
        qid = self._quote(id_column)
        qts = self._quote(time_column)

        # 1. Bound the time range so we know which bucketing to use.
        range_rows = await self._execute_stats_query(
            f"SELECT MIN({qts}) AS mn, MAX({qts}) AS mx FROM {qt} "
            f"WHERE {qts} IS NOT NULL"
        )
        if not range_rows:
            return {
                "cohort_periods": [],
                "cohort_sizes": {},
                "repeat_rate_by_period": {},
            }
        period = self._pick_period(
            range_rows[0].get("mn"), range_rows[0].get("mx")
        )

        # 2. For each id, get the cohort label of its first appearance
        #    AND a flag for whether the id ever appeared again. This
        #    is one CTE-style query rather than two round-trips.
        period_expr = self._cohort_period_expression(qts, period)
        # The aggregate is: total ids per cohort + how many of those
        # ids returned. "Returned" means: their MAX time > MIN time
        # (any second-or-later appearance).
        query = (
            f"WITH per_id AS ("
            f"  SELECT {qid} AS id, "
            f"         MIN({qts}) AS mn, "
            f"         MAX({qts}) AS mx "
            f"  FROM {qt} "
            f"  WHERE {qid} IS NOT NULL AND {qts} IS NOT NULL "
            f"  GROUP BY {qid}"
            f"), bucketed AS ("
            f"  SELECT id, "
            f"         {period_expr.replace(qts, 'mn')} AS cohort, "
            f"         CASE WHEN mx > mn THEN 1 ELSE 0 END AS returned "
            f"  FROM per_id"
            f") "
            f"SELECT cohort, "
            f"       COUNT(*) AS cohort_size, "
            f"       SUM(returned) AS returned_count "
            f"FROM bucketed "
            f"GROUP BY cohort "
            f"ORDER BY cohort"
        )
        try:
            rows = await self._execute_stats_query(query)
        except Exception as e:  # noqa: BLE001
            # CTE syntax not universal — fall back to two passes.
            logger.debug(
                "[repeat_purchase] CTE query failed (%s); falling back",
                e,
            )
            return await self._repeat_purchase_two_pass(
                qt, qid, qts, period
            )

        cohort_periods: list[str] = []
        cohort_sizes: dict[str, int] = {}
        rate_by_period: dict[str, float] = {}
        for r in rows:
            label = self._format_cohort_label(r.get("cohort"), period)
            size = int(r.get("cohort_size") or 0)
            returned = int(r.get("returned_count") or 0)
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

    async def _repeat_purchase_two_pass(
        self, qt: str, qid: str, qts: str, period: str
    ) -> dict[str, Any]:
        """Fallback for dialects that reject the CTE form."""
        # Per-id: first time + ever-returned flag.
        per_id = await self._execute_stats_query(
            f"SELECT {qid} AS id, MIN({qts}) AS mn, MAX({qts}) AS mx "
            f"FROM {qt} "
            f"WHERE {qid} IS NOT NULL AND {qts} IS NOT NULL "
            f"GROUP BY {qid}"
        )

        cohort_sizes: dict[str, int] = {}
        cohort_returned: dict[str, int] = {}
        for r in per_id:
            label = self._format_cohort_label(r.get("mn"), period)
            cohort_sizes[label] = cohort_sizes.get(label, 0) + 1
            mn, mx = r.get("mn"), r.get("mx")
            if mn is not None and mx is not None and mx > mn:
                cohort_returned[label] = (
                    cohort_returned.get(label, 0) + 1
                )

        cohort_periods = sorted(cohort_sizes.keys())
        rate_by_period = {
            label: (
                cohort_returned.get(label, 0) / cohort_sizes[label]
                if cohort_sizes[label]
                else 0.0
            )
            for label in cohort_periods
        }
        return {
            "cohort_periods": cohort_periods,
            "cohort_sizes": cohort_sizes,
            "repeat_rate_by_period": rate_by_period,
            "period": period,
        }
