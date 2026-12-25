"""MongoDB metric compilation — the ``SupportsMetricCompilation`` impl.

Compiles a structured metric (measure + dimensions + grain + join graph, all
defined in datalic-db-core) into a native MongoDB aggregation pipeline. MongoDB
doesn't speak SQL and has no ``GROUP BY`` — the aggregation is a ``$group``
stage, joins are ``$lookup`` stages — which is the whole reason dialect-native
code lives here and not in datalic-db-core.

The emitted pipeline's shape::

    [
      {"$lookup": {...}}, {"$unwind": ...},   # one pair per join edge
      {"$group": {"_id": {<dims>}, "<name>": {"$sum": "$<col>"}}},
    ]

Dialect details owned here:

- **Accumulator spelling.** The token→accumulator map (``sum`` → ``$sum``,
  ``count`` → ``$sum: 1``, …) is MongoDB's; the SQL family spells the same
  tokens ``SUM``/``COUNT``, so the mapping can't live in the shared repo.
- **Joins are ``$lookup`` + ``$unwind``.** A metric join edge
  (``orders.customer_id = customers.id``) becomes a ``$lookup`` into the joined
  collection followed by an ``$unwind`` so the joined fields are addressable as
  a flat path for grouping — the Mongo analogue of a SQL ``JOIN``.
- **Time grain.** A dimension's ``time_grain`` becomes ``$dateTrunc`` inside the
  ``$group`` ``_id``. The grain token is validated against db-core's
  ``TIME_GRAINS`` at ``Dimension`` construction.

Fail-closed: an unknown aggregation raises ``ValueError`` (exhaustive dispatch)
before any pipeline is produced — via db-core's ``resolve_metric_request`` and
this module's own accumulator lookup.
"""

from __future__ import annotations

from typing import Any, Sequence

from datalic_db_core import (
    Dimension,
    JoinEdge,
    Measure,
    MetricCompilerPort,
    resolve_metric_request,
)


class MongoMetricCompilerMixin(MetricCompilerPort):
    """Implements ``SupportsMetricCompilation`` for MongoDB.

    Overrides :meth:`compile_metric` with native aggregation-pipeline
    composition; inherits the fail-loud ``NotImplementedError`` default only as
    documentation of the seam it fills.
    """

    def compile_metric(
        self,
        measure: Measure,
        dimensions: Sequence[Dimension] = (),
        grain: str | None = None,
        joins: Sequence[JoinEdge] = (),
        name: str | None = None,
    ) -> list[dict[str, Any]]:
        """Return a native aggregation pipeline computing ``measure``.

        The pipeline is ``[<lookup+unwind per join>, $group]``: joins are
        ``$lookup`` + ``$unwind`` pairs, the ``$group`` buckets by the dimension
        keys and accumulates the measure. Raises ``ValueError`` on an unknown
        aggregation (fail-closed) before any pipeline is produced.
        """
        # Shared, dialect-agnostic gate: validates the aggregation + grain and
        # normalizes to a MetricRequest (raises on unknown aggregation). The
        # vocabulary check is defined once in db-core so the SQL and non-SQL
        # families agree on it.
        req = resolve_metric_request(measure, dimensions, grain, joins, name)

        pipeline: list[dict[str, Any]] = []

        # One $lookup + $unwind per join edge — the Mongo analogue of a SQL JOIN.
        # The fact collection is the measure's table; each edge pulls its right
        # collection in and flattens it so its fields are addressable for the
        # $group that follows.
        for edge in req.joins:
            pipeline.append(
                {
                    "$lookup": {
                        "from": edge.right_table,
                        "localField": edge.left_column,
                        "foreignField": edge.right_column,
                        "as": edge.right_table,
                    }
                }
            )
            pipeline.append(
                {"$unwind": {"path": f"${edge.right_table}", "preserveNullAndEmptyArrays": True}}
            )

        pipeline.append({"$group": self._group_stage(req)})
        return pipeline

    # ------------------------------------------------------------------
    # Native composition helpers (Mongo dialect — $group + accumulators)
    # ------------------------------------------------------------------

    def _group_stage(self, req) -> dict[str, Any]:
        """Build the ``$group`` stage: bucket by dimensions, accumulate the measure."""
        group_id = self._group_id(req.dimensions, req.measure.table)
        return {
            "_id": group_id,
            req.alias(): self._accumulator(req.measure),
        }

    def _group_id(self, dimensions: Sequence[Dimension], fact_table: str) -> Any:
        """Build the ``$group`` ``_id`` from the dimensions.

        ``None`` (a grand total) when there are no dimensions; a single field
        path or a mapping of ``{dim_name: <field expr>}`` otherwise. A field on
        the fact collection is referenced by its bare name; a field pulled in by
        a ``$lookup``+``$unwind`` is referenced through its collection path
        (``"$customers.region"``).
        """
        if not dimensions:
            return None
        return {self._dim_key(d): self._dim_expr(d, fact_table) for d in dimensions}

    @staticmethod
    def _dim_key(dim: Dimension) -> str:
        """The ``_id`` key name for a dimension (its column name)."""
        return dim.column

    @staticmethod
    def _dim_field_path(dim: Dimension, fact_table: str) -> str:
        """The ``$field`` path to a dimension's value.

        A dimension on the fact collection is a bare field (``"$region"``); a
        dimension on a joined collection is addressed through the joined path
        (``"$customers.region"``), which the ``$lookup``+``$unwind`` produced.
        """
        if dim.table == fact_table:
            return f"${dim.column}"
        return f"${dim.table}.{dim.column}"

    def _dim_expr(self, dim: Dimension, fact_table: str) -> Any:
        """A dimension's group expression — a field path, or ``$dateTrunc`` for a grain."""
        path = self._dim_field_path(dim, fact_table)
        if dim.time_grain:
            return {"$dateTrunc": {"date": path, "unit": dim.time_grain}}
        return path

    @staticmethod
    def _accumulator(measure: Measure) -> dict[str, Any]:
        """Map the measure's aggregation token to a MongoDB accumulator.

        ``count`` has no field argument in Mongo — it accumulates ``{"$sum": 1}``
        (count of grouped docs). The other tokens accumulate over the measure's
        field. An unknown token raises rather than falling through (exhaustive
        dispatch): db-core validated the vocabulary, so a gap here is a driver
        bug, not user error.
        """
        agg = measure.aggregation
        field = f"${measure.column}"
        if agg == "count":
            return {"$sum": 1}
        if agg == "sum":
            return {"$sum": field}
        if agg == "avg":
            return {"$avg": field}
        if agg == "min":
            return {"$min": field}
        if agg == "max":
            return {"$max": field}
        raise ValueError(
            f"no MongoDB accumulator mapping for {agg!r} — add it here when "
            f"db-core's AGGREGATIONS gains a token"
        )
