"""Namespace-depth normalization for object references, per dialect.

An object's identity carries a different number of namespace levels
depending on the store:

* three-level (Postgres, Snowflake, Redshift, SQL Server, Oracle,
  DuckDB, and every ANSI-SQL store): ``(database, schema, object)``;
* two-level (MySQL, MariaDB, MongoDB, SQLite, ClickHouse): ``(database,
  object)`` — there is no schema level;
* one-level (Elasticsearch, OpenSearch, Redis, DynamoDB): ``(object,)``
  — an object is a single name, with neither a schema nor a database
  level.

An access policy keys its grants on :class:`ObjectRef`. If a grant is
authored with more namespace levels than the dialect actually has — a
MySQL grant that names ``schema="public"`` because the authoring UI
defaulted it, or an Elasticsearch grant that names a database — the
key never equals the reference the driver reports at runtime, so the
grant silently matches nothing: it grants nothing and denies nothing.
Both outcomes are wrong; the second is a security hole (a deny grant
that never fires).

The split follows the same rule as the rest of db-core's per-dialect
knowledge:

* **How many levels a dialect has is dialect knowledge** — each
  connector declares its own ``OBJECT_REF_LEVELS`` class attribute. A
  connector that declares nothing inherits the SQL-family default
  (three-level), which is rule 9's explicit "SQL-family default"
  exception: the shared default is the ANSI-SQL shape, and a non-SQL
  or fewer-level store overrides it on its own connector.
* **The normalization and the over-level rejection are defined once,
  here** — so the SDK's contract loader, the SDK's runtime enforcement,
  and the console's policy projection all canonicalize identically and
  reject an over-level grant with the same message. No consumer writes
  an ``if db_type == ...`` ladder.

A control plane carries db-core but installs no driver package — it must
never be able to open a customer database — so it cannot read the count
off a connector. It reads :data:`_DECLARED_OBJECT_REF_LEVELS` instead, a
mirror of what the connectors declare, kept honest by a test that fails
if the two ever disagree. Without it the console would resolve every
dialect to three levels and publish exactly the inert policy described
above.

This module is pure apart from :func:`object_ref_levels`, which reads
the level count off the installed connector via the registry (a lazy
import, so importing this module has no side effects).
"""

from __future__ import annotations

import logging

from datalic_db_core.access_policy import ObjectRef

logger = logging.getLogger(__name__)

# The SQL-family default: three-part naming (database.schema.object), the
# hierarchy every ANSI-SQL store uses. A dialect whose objects have fewer
# namespace levels overrides OBJECT_REF_LEVELS on its connector to say so.
DEFAULT_OBJECT_REF_LEVELS = 3

# The same level counts, declared as data.
#
# The connector remains normative: when its package is installed, its
# OBJECT_REF_LEVELS wins and this table is never consulted. The table exists
# because a CONTROL-PLANE process carries db-core WITHOUT any driver package —
# by design, it must never be able to open a customer database — and it still
# has to project an access policy. Reading the level count off a connector it
# cannot import, it would fall back to the three-level default for every
# dialect, silently key a MySQL grant on a Postgres-shaped ref, and publish an
# inert policy. That is the exact bug this module exists to prevent, so the
# fallback cannot be a guess.
#
# A test asserts every installed connector agrees with its entry here, and that
# every connector declaring a non-default count is listed, so the two cannot
# drift.
_DECLARED_OBJECT_REF_LEVELS: dict[str, int] = {
    # Two-level: database.object, no schema.
    "mysql": 2,
    "mariadb": 2,          # wire-compatible with MySQL, same object identity
    "mongodb": 2,
    "documentdb": 2,       # served by the MongoDB driver
    "sqlite": 2,
    "clickhouse": 2,
    # MySQL-wire wrappers served by the MySQL driver: same object identity.
    "tidb": 2,
    "singlestore": 2,
    "planetscale": 2,
    "starrocks": 2,
    "doris": 2,
    "aurora-mysql": 2,
    "cassandra": 2,        # keyspace.table
    "scylladb": 2,         # served by the Cassandra driver
    "cosmosdb": 2,         # database.container
    "firestore": 2,        # database.collection
    "ravendb": 2,          # database.collection
    "arangodb": 2,         # database.collection
    "neptune": 2,          # graph.label
    "questdb": 2,
    "tdengine": 2,         # database.(super)table
    "hbase": 2,            # namespace.table
    "aerospike": 2,        # namespace.set
    # One-level: a flat object name, no database and no schema.
    "elasticsearch": 1,
    "opensearch": 1,
    "redis": 1,
    "valkey": 1,           # served by the Redis driver
    "dragonfly": 1,        # served by the Redis driver
    "keydb": 1,            # served by the Redis driver
    "dynamodb": 1,
    "couchdb": 1,
    "solr": 1,
    "meilisearch": 1,
    "typesense": 1,
    "algolia": 1,
    "vespa": 1,
    "lancedb": 1,
    "turbopuffer": 1,
    "bigtable": 1,         # table (the instance is the connection)
    "azuretable": 1,
}


class GrantExceedsDialectLevels(ValueError):
    """A grant names more namespace levels than the dialect's objects have.

    Raised at publish / contract-load time, never dropped silently: a grant
    with an extra level would key on an :class:`ObjectRef` the driver never
    reports, so it would match nothing and enforce nothing. Failing loud
    sends the author back to fix the grant (or the authoring UI back to stop
    defaulting a level the dialect lacks) instead of shipping an inert policy.
    """


def _levels_phrase(levels: int) -> str:
    """A short human description of what a dialect's object identity is."""
    if levels >= 3:
        return "database, schema and object name"
    if levels == 2:
        return "database and object name (no schema)"
    if levels == 1:
        return "a single object name (no database, no schema)"
    # Defensive: a connector that declares a nonsensical count is a bug in
    # that connector, surfaced rather than silently treated as permissive.
    return f"an unsupported level count ({levels})"


def object_ref_levels(db_type: str) -> int:
    """Return how many namespace levels ``db_type``'s object identity has.

    Resolution order, most authoritative first:

    1. ``OBJECT_REF_LEVELS`` on the installed connector for ``db_type`` — the
       dialect owns the number.
    2. :data:`_DECLARED_OBJECT_REF_LEVELS`, for a process that carries db-core
       without the driver packages. A control plane never installs a driver, by
       design; it must still project a policy with the right shape. Falling
       through to the three-level default there would key a MySQL grant on a
       Postgres-shaped ref and publish an inert policy.
    3. :data:`DEFAULT_OBJECT_REF_LEVELS` — the SQL-family shape, correct for
       every ANSI-SQL store, which is why a three-level dialect needs no entry
       anywhere. An intentional fallback.
    """
    # Lazy import so importing this module triggers no entry-point discovery.
    from datalic_db_core.registry import ConnectorRegistry

    connector_cls = ConnectorRegistry.get(db_type)
    if connector_cls is None:
        return _DECLARED_OBJECT_REF_LEVELS.get(db_type, DEFAULT_OBJECT_REF_LEVELS)

    levels = getattr(connector_cls, "OBJECT_REF_LEVELS", DEFAULT_OBJECT_REF_LEVELS)
    try:
        levels_int = int(levels)
    except (TypeError, ValueError):
        # A connector declaring a non-numeric level count is a bug in that
        # connector. Say so — defaulting in silence is how a two-level dialect
        # ends up keyed like Postgres.
        logger.warning(
            "[ref_levels] connector for %r declares a non-numeric "
            "OBJECT_REF_LEVELS (%r); falling back to %d",
            db_type, levels, DEFAULT_OBJECT_REF_LEVELS,
        )
        return DEFAULT_OBJECT_REF_LEVELS
    if levels_int < 1:
        logger.warning(
            "[ref_levels] connector for %r declares OBJECT_REF_LEVELS=%d, "
            "which is not a valid level count; falling back to %d",
            db_type, levels_int, DEFAULT_OBJECT_REF_LEVELS,
        )
        return DEFAULT_OBJECT_REF_LEVELS
    return levels_int


def canonical_ref(
    levels: int, *, database: str, schema: str | None, name: str
) -> ObjectRef:
    """Normalize an object identity to ``levels`` namespace levels.

    * ``levels >= 3`` — ``(database, schema, name)``: the schema is kept as
      given (three-level dialects identify objects by it).
    * ``levels == 2`` — ``(database, name)``: the schema is dropped; the
      dialect has no schema level, so it cannot be part of the key.
    * ``levels == 1`` — ``(name,)``: both the database and the schema are
      dropped; the object is a single flat name. Dropping the database from
      the *key* here is not the same as ignoring it for connection routing —
      routing still reads the grant's ``database`` field; only the object's
      identity loses it.

    An unknown level count raises rather than guessing (fail-closed dispatch):
    a nonsensical count is a connector bug, not a default-permissive situation.
    """
    if levels >= 3:
        return ObjectRef(database=database or "", name=name or "", schema=schema)
    if levels == 2:
        return ObjectRef(database=database or "", name=name or "", schema=None)
    if levels == 1:
        return ObjectRef(database="", name=name or "", schema=None)
    raise ValueError(
        f"object-ref level count must be >= 1, got {levels}; a connector's "
        f"OBJECT_REF_LEVELS is misconfigured"
    )


def assert_object_grant_levels(
    levels: int, *, db_type: str, database: str, schema: str | None, name: str
) -> None:
    """Raise if an object grant names a level ``db_type`` does not have.

    Only the *schema* is rejected: it serves object identity alone, so a
    schema on a dialect with fewer than three levels can only be a mistake
    (the authoring UI defaulting ``"public"``, say). The *database* is not
    rejected even on a one-level dialect — it doubles as the grant's
    connection-routing key, so a one-level grant may legitimately carry a
    database to say which connection it belongs to; :func:`canonical_ref`
    just drops it from the object identity.
    """
    if levels < 3 and schema:
        raise GrantExceedsDialectLevels(
            f"the grant for object {name!r} names schema {schema!r}, but a "
            f"{db_type} object is identified by {_levels_phrase(levels)}. "
            f"Remove the schema from the grant (the authoring UI should not "
            f"default one for {db_type}) and publish again."
        )


def assert_schema_grant_supported(
    levels: int, *, db_type: str, schema: str
) -> None:
    """Raise if a whole-schema grant is used on a dialect with no schema level.

    A schema grant covers every object in a schema at once; a dialect with
    fewer than three levels has no schema to cover, so such a grant would
    key on a :class:`SchemaRef` nothing ever resolves to — inert. Fail loud.
    """
    if levels < 3:
        raise GrantExceedsDialectLevels(
            f"a whole-schema grant names schema {schema!r}, but a {db_type} "
            f"object is identified by {_levels_phrase(levels)}, so it has no "
            f"schema level to grant. Grant the individual objects instead."
        )


__all__ = [
    "DEFAULT_OBJECT_REF_LEVELS",
    "GrantExceedsDialectLevels",
    "assert_object_grant_levels",
    "assert_schema_grant_supported",
    "canonical_ref",
    "object_ref_levels",
]
