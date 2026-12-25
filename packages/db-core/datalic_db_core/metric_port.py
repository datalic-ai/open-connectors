"""The structured-metric model and the port a connector implements to
*compile* that metric into its native dialect — per dialect.

A metric used to be a single raw dialect string
(``MetricDefinition.definition = "SUM(orders.total_amount)"``), which only ran
on the one SQL dialect it was written for and could never run on MongoDB,
Neo4j, or Elasticsearch. This module replaces that string with a *structured*
description of the metric — a measure, the dimensions it can be sliced by, an
optional time grain, and a join graph — and defines the seam that turns that
structure into a native query at run time: a ``SELECT … GROUP BY`` for the SQL
family, a ``$group`` aggregation pipeline for MongoDB, and so on for every
other dialect.

Two rules shape the split (the same two that shape
:mod:`datalic_db_core.access_policy_port`):

DIALECT-NATIVE CODE LIVES IN THE DRIVER
=================================================================
This repo is cross-dialect. It never composes a ``SELECT``, a ``$group``, a
Cypher ``MATCH``, or any other native fragment — aggregate spelling alone
differs per dialect (``STDDEV`` on Postgres is ``STDEV`` on SQL Server),
identifier quoting differs (``"col"`` on Postgres, `` `col` `` on MySQL,
``[col]`` on SQL Server), and non-SQL stores have no ``GROUP BY`` at all. So
the port method's default implementation *raises* :class:`NotImplementedError`,
pointing the reader at the per-DB driver. Each driver overrides it in its own
repo and owns its dialect.

THE VOCABULARY IS DEFINED ONCE
========================================================
The aggregation tokens (:data:`AGGREGATIONS`) and the structured input types
(:class:`Measure`, :class:`Dimension`, :class:`JoinEdge`) are defined here,
once. The semantic layer and every driver *import* them — they never re-declare
the aggregation list or redefine the shapes. If a driver re-spelled the token
set, a metric that validates in the semantic layer could fail to compile in a
driver, silently.

This module is pure and dialect-agnostic: no I/O, no import-time side effects,
no SQL or pipeline fragments.
"""

from __future__ import annotations

from dataclasses import dataclass
from typing import Any, Protocol, Sequence, runtime_checkable

# The one place the aggregation vocabulary is spelled. Consumers (the semantic
# layer's MetricDefinition, every per-DB compiler) import this tuple and never
# hardcode the strings, so the measure that validates in one layer compiles in
# all of them. The *mapping* from a token to a native
# aggregate function (``sum`` → SQL ``SUM`` / Mongo ``$sum``) is dialect-native
# and lives in each driver — not here.
AGGREGATIONS: tuple[str, ...] = ("sum", "avg", "count", "min", "max")

# Optional time-bucketing grains a dimension may carry. A dimension over a
# date/timestamp column can be truncated to one of these buckets (the SQL family
# via ``date_trunc``, MongoDB via ``$dateTrunc``); the bucketing itself is
# dialect-native and lives in each driver. ``None`` means "group by the raw
# value, no truncation".
TIME_GRAINS: tuple[str, ...] = ("year", "quarter", "month", "week", "day", "hour")


@dataclass(frozen=True)
class Measure:
    """The quantity a metric aggregates — an aggregation over one column.

    Frozen so a metric definition can't be mutated in place after it is built
    (mirrors the schema-model immutability invariant). ``aggregation`` must be
    one of :data:`AGGREGATIONS`; an unknown token raises at construction so an
    invalid measure never reaches a driver (fail-closed, exhaustive).

    ``table``/``column`` are unquoted identifiers — each driver applies its own
    dialect quoting when it composes the native form.
    """

    aggregation: str
    table: str
    column: str

    def __post_init__(self) -> None:
        if self.aggregation not in AGGREGATIONS:
            raise ValueError(
                f"unknown aggregation: {self.aggregation!r} — "
                f"must be one of {AGGREGATIONS}. The token set is defined once in "
                f"datalic_db_core.metric_port.AGGREGATIONS; add a new aggregation "
                f"there and to every driver's accumulator map, never inline."
            )
        if not self.table or not self.column:
            raise ValueError(
                f"measure requires a non-empty table and column, got "
                f"table={self.table!r} column={self.column!r}"
            )


@dataclass(frozen=True)
class Dimension:
    """A column a metric can be grouped by, with an optional time grain.

    When ``time_grain`` is set (one of :data:`TIME_GRAINS`), a driver truncates
    the (date/timestamp) column to that bucket before grouping; when ``None``,
    the raw column value is the group key. Frozen and self-validating: an
    unknown ``time_grain`` raises at construction.
    """

    table: str
    column: str
    time_grain: str | None = None

    def __post_init__(self) -> None:
        if not self.table or not self.column:
            raise ValueError(
                f"dimension requires a non-empty table and column, got "
                f"table={self.table!r} column={self.column!r}"
            )
        if self.time_grain is not None and self.time_grain not in TIME_GRAINS:
            raise ValueError(
                f"unknown time_grain: {self.time_grain!r} — "
                f"must be None or one of {TIME_GRAINS}"
            )


@dataclass(frozen=True)
class JoinEdge:
    """One edge of a metric's join graph: an equi-join between two tables.

    ``left_table.left_column = right_table.right_column``. A driver walks the
    edge list and emits one native join per edge (a SQL ``JOIN … ON`` or a Mongo
    ``$lookup``). Frozen and self-validating: every field must be non-empty.
    """

    left_table: str
    left_column: str
    right_table: str
    right_column: str

    def __post_init__(self) -> None:
        missing = [
            n
            for n, v in (
                ("left_table", self.left_table),
                ("left_column", self.left_column),
                ("right_table", self.right_table),
                ("right_column", self.right_column),
            )
            if not v
        ]
        if missing:
            raise ValueError(
                f"join edge requires all four endpoints; missing/empty: {missing}"
            )


@dataclass(frozen=True)
class MetricRequest:
    """A validated, dialect-agnostic compile request — the shared plan.

    :func:`resolve_metric_request` returns this after validating the raw inputs.
    A driver receives it (or the individual pieces) and composes the native
    form; the request itself carries no dialect content. ``joins`` and
    ``dimensions`` are tuples so the plan is hashable and stable.
    """

    measure: Measure
    dimensions: tuple[Dimension, ...] = ()
    grain: str | None = None
    joins: tuple[JoinEdge, ...] = ()
    name: str | None = None

    def alias(self) -> str:
        """The output name for the aggregated measure column.

        Uses the explicit ``name`` when the metric carries one, else derives a
        stable default from the measure (e.g. ``sum_total_amount``). Drivers
        apply their own quoting to this alias.
        """
        return self.name or f"{self.measure.aggregation}_{self.measure.column}"


def resolve_metric_request(
    measure: Measure,
    dimensions: Sequence[Dimension] = (),
    grain: str | None = None,
    joins: Sequence[JoinEdge] = (),
    name: str | None = None,
) -> MetricRequest:
    """Validate the structured inputs and return a normalized :class:`MetricRequest`.

    The dialect-agnostic gate every driver's ``compile_metric`` calls before it
    composes a native query — the metric analogue of
    :func:`~datalic_db_core.access_policy_port.resolve_read_scope`. It re-checks
    the aggregation token and the optional top-level grain (the dataclasses also
    self-validate at construction, but a driver may be handed hand-built inputs),
    so the fail-closed "unknown aggregation raises" guarantee holds no matter
    how the request was assembled. The bucketing/quoting/accumulator mapping
    stays in the driver — this function never touches dialect content.
    """
    if measure.aggregation not in AGGREGATIONS:
        raise ValueError(
            f"unknown aggregation: {measure.aggregation!r} — "
            f"must be one of {AGGREGATIONS}"
        )
    if grain is not None and grain not in TIME_GRAINS:
        raise ValueError(
            f"unknown grain: {grain!r} — must be None or one of {TIME_GRAINS}"
        )
    return MetricRequest(
        measure=measure,
        dimensions=tuple(dimensions),
        grain=grain,
        joins=tuple(joins),
        name=name,
    )


@runtime_checkable
class SupportsMetricCompilation(Protocol):
    """Connector can compile a structured metric into its native query.

    Optional capability, gated by ``isinstance`` like the other ``Supports*``
    interfaces. A connector "implements" it structurally by defining
    ``compile_metric`` — typically by inheriting :class:`MetricCompilerPort` and
    overriding the method with dialect-native composition.
    """

    def compile_metric(
        self,
        measure: Measure,
        dimensions: Sequence[Dimension] = (),
        grain: str | None = None,
        joins: Sequence[JoinEdge] = (),
        name: str | None = None,
    ) -> Any:
        """Return a native query that computes ``measure`` sliced by ``dimensions``.

        The return type is dialect-native — a SQL ``SELECT … GROUP BY`` string
        for the SQL family, an aggregation pipeline (``list[dict]``) for MongoDB,
        and so on — so the signature types it as ``Any``. The one cross-dialect
        guarantee: the same structured metric yields an equivalent aggregation
        on every dialect, with the join graph applied. Raises ``ValueError`` on
        an unknown aggregation (fail-closed, exhaustive).
        """
        ...


class MetricCompilerPort:
    """Default (dialect-agnostic) base for :class:`SupportsMetricCompilation`.

    A driver inherits this and overrides :meth:`compile_metric` with its own
    dialect-native composition. The default *raises* rather than doing nothing,
    so a driver that forgets to override it fails loudly at integration time
    instead of silently returning nothing.
    """

    def compile_metric(
        self,
        measure: Measure,
        dimensions: Sequence[Dimension] = (),
        grain: str | None = None,
        joins: Sequence[JoinEdge] = (),
        name: str | None = None,
    ) -> Any:
        """Raise — dialect-native compilation belongs in the per-DB driver.

        datalic-db-core is cross-dialect and never composes a native query. Each driver (``datalic-postgresql``,
        ``datalic-mongodb``, …) overrides this in its own repo, using
        :func:`resolve_metric_request` for the shared, dialect-agnostic
        validation and its own quoting / accumulator map / query builder for the
        native form.
        """
        raise NotImplementedError(
            "compile_metric is dialect-specific — implement it in the per-DB "
            "driver (e.g. datalic-postgresql, datalic-mongodb) so the aggregate "
            "function, identifier quoting, join, and grouping are composed in the "
            "native dialect. Use datalic_db_core.metric_port.resolve_metric_request "
            "for the shared, dialect-agnostic validation; datalic-db-core never "
            "builds a native query."
        )
