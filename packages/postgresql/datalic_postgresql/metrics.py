"""PostgreSQL metric compilation — the ``SupportsMetricCompilation`` impl.

Compiles a structured metric (measure + dimensions + grain + join graph, all
defined in datalic-db-core) into a native PostgreSQL ``SELECT … GROUP BY``. All
dialect SQL lives here — datalic-db-core never
composes SQL, it only carries the structured, dialect-agnostic description.

The emitted statement's shape::

    SELECT <dimension exprs>, <AGG>("fact"."col") AS "<name>"
    FROM "<fact>"
    [JOIN "<t>" ON "<lt>"."<lc>" = "<rt>"."<rc>"]  -- one per join edge
    GROUP BY <dimension exprs>

Dialect details owned here:

- **Aggregate spelling.** The token→function map (``sum`` → ``SUM``, …) is
  PostgreSQL's; another dialect spells ``STDDEV`` as ``STDEV``, so the mapping
  can't live in the shared repo.
- **Identifier quoting.** Postgres quotes with ``"col"`` — the driver's own
  ``quote_identifier``. A cross-dialect repo picking one style would break the
  others.
- **Time grain.** A dimension's ``time_grain`` becomes ``date_trunc('month',
  "t"."col")``. The grain token is validated against db-core's ``TIME_GRAINS``
  at ``Dimension`` construction, so only a known literal is ever interpolated.

Fail-closed: an unknown aggregation raises ``ValueError`` (exhaustive dispatch)
before any SQL is produced — via db-core's ``resolve_metric_request`` and this
module's own aggregate lookup.
"""

from __future__ import annotations

from typing import Sequence

from datalic_db_core import (
    Dimension,
    JoinEdge,
    Measure,
    MetricCompilerPort,
    resolve_metric_request,
)
from datalic_db_core.security import quote_identifier, validate_identifier

# Token → PostgreSQL aggregate function. Owned here because the spelling is
# dialect-native (db-core defines the *tokens*; the driver maps them). Kept in
# lockstep with db-core's AGGREGATIONS by the unknown-aggregation guard below.
_SQL_AGGREGATE: dict[str, str] = {
    "sum": "SUM",
    "avg": "AVG",
    "count": "COUNT",
    "min": "MIN",
    "max": "MAX",
}


class PostgresMetricCompilerMixin(MetricCompilerPort):
    """Implements ``SupportsMetricCompilation`` for PostgreSQL.

    Overrides :meth:`compile_metric` with native SQL composition; inherits the
    fail-loud ``NotImplementedError`` default only as documentation of the seam
    it fills.
    """

    def compile_metric(
        self,
        measure: Measure,
        dimensions: Sequence[Dimension] = (),
        grain: str | None = None,
        joins: Sequence[JoinEdge] = (),
        name: str | None = None,
    ) -> str:
        """Return a native SQL ``SELECT … GROUP BY`` computing ``measure``.

        The measure is aggregated over its (qualified, quoted) column; each
        dimension becomes a grouped expression; each join edge becomes a
        ``JOIN … ON`` equi-join. Raises ``ValueError`` on an unknown aggregation
        (fail-closed) before any SQL is produced.
        """
        # Shared, dialect-agnostic gate: validates the aggregation + grain and
        # normalizes to a MetricRequest (raises on unknown aggregation). The
        # vocabulary check is defined once in db-core so every dialect agrees.
        req = resolve_metric_request(measure, dimensions, grain, joins, name)

        m = req.measure
        agg = _SQL_AGGREGATE.get(m.aggregation)
        if agg is None:
            # Exhaustive dispatch: a token that passed db-core validation but has
            # no Postgres spelling is a driver bug, not a silent fallthrough.
            raise ValueError(
                f"no PostgreSQL aggregate mapping for {m.aggregation!r} — add it "
                f"to _SQL_AGGREGATE when db-core's AGGREGATIONS gains a token"
            )

        measure_expr = f"{agg}({self._col(m.table, m.column)})"
        alias = quote_identifier(req.alias())

        dim_exprs = [self._dimension_expr(d) for d in req.dimensions]
        select_items = [*dim_exprs, f"{measure_expr} AS {alias}"]

        sql = f"SELECT {', '.join(select_items)} FROM {self._table(m.table)}"

        for edge in req.joins:
            sql += (
                f" JOIN {self._table(edge.right_table)} ON "
                f"{self._col(edge.left_table, edge.left_column)} = "
                f"{self._col(edge.right_table, edge.right_column)}"
            )

        if dim_exprs:
            sql += f" GROUP BY {', '.join(dim_exprs)}"

        return sql

    # ------------------------------------------------------------------
    # Native composition helpers (Postgres dialect — quoting + date_trunc)
    # ------------------------------------------------------------------

    @staticmethod
    def _table(name: str) -> str:
        """Quote a table identifier (``"orders"``), validating it first."""
        validate_identifier(name, "table name")
        return quote_identifier(name)

    @staticmethod
    def _col(table: str, column: str) -> str:
        """Quote a qualified column reference (``"orders"."total_amount"``)."""
        validate_identifier(table, "table name")
        validate_identifier(column, "column name")
        return f"{quote_identifier(table)}.{quote_identifier(column)}"

    def _dimension_expr(self, dim: Dimension) -> str:
        """Build a dimension's grouped expression.

        A plain dimension is its qualified column; a dimension with a
        ``time_grain`` is wrapped in ``date_trunc('<grain>', col)``. The grain
        is a known token (validated by db-core's ``Dimension``), so the literal
        is safe to interpolate.
        """
        col = self._col(dim.table, dim.column)
        if dim.time_grain:
            return f"date_trunc('{dim.time_grain}', {col})"
        return col
