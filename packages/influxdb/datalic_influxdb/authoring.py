"""Query-writing guidance for InfluxDB, shown to the model that authors a query.

The engine's author prompt is dialect-agnostic; it asks db-core
(:func:`datalic_db_core.authoring_guidance`) for a per-dialect note, and
db-core asks the registered connector for this text. It lives here
because Flux is this connector's query language (and its read guard,
:mod:`datalic_influxdb.read_guard`, refuses the write sinks named below).

The text describes structure only (placeholders, no business vocabulary).
"""

from __future__ import annotations

AUTHORING_GUIDANCE = (
    'Flux. from(bucket: "<bucket>") |> range(start: -7d) |> '
    'filter(fn: (r) => r._measurement == "<m>" and r._field == "<field>") |> '
    'filter(fn: (r) => r.<tag> == "<value>") |> max() (or mean(), '
    "aggregateWindow(...)). Field names are values of _field, the reading is "
    "_value; tags are columns. Never write to()."
)

__all__ = ["AUTHORING_GUIDANCE"]
