"""Query-writing notes for the MySQL-wire engines, shown to the model that
authors a query on one of them.

db-core's :func:`datalic_db_core.authoring_guidance` reads a connector's
``authoring_guidance`` attribute; each engine connector class carries its
note from :data:`ENGINE_AUTHORING_GUIDANCE`. The notes live here because
the syntax they describe is the engine's own.

Symptom they prevent: on the MPP engines a model wrote MySQL-only habits —
``FORMAT=JSON`` plans, session ``SET`` statements, multi-statement scripts —
that the engine (or the read-only guard) refuses.

The text describes structure only (placeholders, no business vocabulary).
"""

from __future__ import annotations

_COMMON = (
    "Write exactly one SELECT (or WITH ... SELECT) per call; no SET, USE, "
    "or session statements. Quote identifiers with backticks: "
    "`<schema>`.`<table>`.`<column>`."
)

#: Connector key → authoring note. Every engine served by this package has
#: an entry; MySQL and MariaDB use db-core's shared SQL note.
ENGINE_AUTHORING_GUIDANCE: dict[str, str] = {
    "tidb": _COMMON + " TiDB is MySQL 8 compatible; window functions and CTEs "
    "work. Stale reads (AS OF TIMESTAMP) are allowed inside a SELECT.",
    "singlestore": _COMMON + " SingleStore extracts JSON with "
    "<col>::<key> (JSON value) and <col>::$<key> (text); prefer those over "
    "JSON_EXTRACT for speed. Reference tables and sharded tables are queried "
    "the same way.",
    "planetscale": _COMMON + " PlanetScale runs MySQL 8 behind Vitess; a "
    "query that joins across shards works but is slower than one keyed on "
    "the sharding column.",
    "starrocks": _COMMON + " StarRocks is an MPP analytics engine: aggregate "
    "early, filter on partition columns, and use date_trunc('<unit>', <col>) "
    "for time buckets. Tables in an external catalog are addressed as "
    "`<catalog>`.`<db>`.`<table>`.",
    "doris": _COMMON + " Apache Doris is an MPP analytics engine: aggregate "
    "early, filter on partition columns, and use date_trunc(<col>, '<unit>') "
    "for time buckets. Tables in an external catalog are addressed as "
    "`<catalog>`.`<db>`.`<table>`.",
    "aurora-mysql": _COMMON + " Aurora MySQL is MySQL 8 compatible.",
}

__all__ = ["ENGINE_AUTHORING_GUIDANCE"]
