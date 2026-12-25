"""Generic, capability-driven object catalog (`SupportsObjectList`).

Object types are NOT universal across Datalic's 20+ database families: a
relational DB has tables/views/functions/sequences, a document store has
collections, a graph DB has node-labels/relationship-types, a search engine
has indices/aliases/pipelines, a key-value store has keyspaces. Hardcoding a
relational object list into the engine or the UI would be the same
mistake we avoid for query dialects.

So this protocol lets **each connector declare its own object categories**,
and the engine + UI render whatever they get — zero hardcoded object-type
list on the cross-dialect side. The per-dialect taxonomy and the SQL/native
queries that produce it live in each per-DB repo.

A connector that doesn't implement this protocol falls back to tables-only
— the feature is capability-gated and additive.
"""

from __future__ import annotations

from dataclasses import dataclass, field
from typing import Any, Protocol, runtime_checkable


@dataclass(frozen=True)
class ObjectCategory:
    """One category of objects a connection exposes (a tree node).

    The UI renders these verbatim — one navigator node per category, using
    ``label`` + ``icon`` — so it never needs to know the dialect's taxonomy.
    """

    #: Stable id, e.g. 'tables', 'views', 'matviews', 'functions',
    #: 'sequences', 'collections', 'indices', 'node_labels', 'keyspaces'.
    #: Used as the ``DbObject.category`` discriminator and the ``category``
    #: query param — stable across releases so the UI/url contract holds.
    key: str
    #: Human plural label, e.g. "Materialized views", "Node labels".
    label: str
    #: UI icon hint, e.g. 'eye', 'function', 'table', 'braces', 'search'.
    icon: str
    #: Can ``get_object_ddl()`` return a CREATE/definition for items here?
    has_ddl: bool
    #: Expandable to columns/fields/properties/members?
    has_children: bool
    #: The dialect's own word for the hint chip, e.g. 'VIEW', 'COLLECTION'.
    native_term: str


@dataclass(frozen=True)
class DbObject:
    """One object within a category."""

    name: str
    #: The :attr:`ObjectCategory.key` this object belongs to.
    category: str
    #: Schema / database / keyspace / dataset / index that scopes it (or None).
    namespace: str | None = None
    #: Dialect subtype label, e.g. 'BASE TABLE', 'VIEW', 'MATERIALIZED VIEW'.
    native_type: str = ""
    #: Freeform per-dialect extras (rows, size, owner, engine, …).
    meta: dict[str, Any] = field(default_factory=dict)


@runtime_checkable
class SupportsObjectList(Protocol):
    """Connector exposes a per-dialect object catalog.

    Default behavior (no implementation) is tables-only — the engine falls
    back when ``isinstance(conn, SupportsObjectList)`` is False. An
    implementer returns the categories its dialect actually has; unknown
    categories passed to :meth:`list_objects` raise ``ValueError``,
    never a silent empty list.
    """

    async def list_object_categories(self) -> list[ObjectCategory]:
        """Ordered categories THIS connection exposes (drives the tree)."""
        ...

    async def list_objects(
        self, category: str, namespace: str | None = None
    ) -> list[DbObject]:
        """Objects within one category, optionally scoped to a namespace.

        An unknown ``category`` must raise
        ``ValueError(f"unknown object category: {category}")``.
        """
        ...


@runtime_checkable
class SupportsObjectDDL(Protocol):
    """Connector can produce the CREATE/definition text for any object type.

    This is the object-browser generalization of ``SupportsDDL`` — that one
    only knows tables. Rather than widen ``get_ddl``'s signature across every
    SQL connector (a cross-cutting ripple), object DDL is its own
    capability: a connector implements it only when it can render the
    definition of the richer object types its dialect declares via
    :class:`SupportsObjectList` (views, materialized views, functions,
    procedures, triggers, sequences, …).

    ``category`` is one of the :attr:`ObjectCategory.key` values the same
    connector returns from :meth:`SupportsObjectList.list_object_categories`,
    so the browser passes the category of whatever node the user clicked. A
    category this connection has no DDL for (or doesn't recognize) raises
    ``ValueError`` rather than returning a misleading empty string. The
    DDL text itself is composed in the driver's dialect, never cross-dialect.
    """

    async def get_object_ddl(
        self, name: str, category: str, namespace: str | None = None
    ) -> str:
        """CREATE/definition text for one object.

        A ``category`` the connection can't render DDL for raises
        ``ValueError(f"no DDL for object category: {category}")``.
        """
        ...


# Match-quality buckets used to rank object-search hits. Lower sorts first.
# Exposed in DbObject.meta["match"] so the UI can show why a hit ranked where
# it did. Dialect-agnostic — the ranking is pure name comparison, so it lives
# here and every per-DB search impl reuses it (the dialect-specific part is
# only which catalogs get scanned, which stays in the driver).
MATCH_EXACT = "exact"
MATCH_PREFIX = "prefix"
MATCH_SUBSTRING = "substring"
_MATCH_ORDER = {MATCH_EXACT: 0, MATCH_PREFIX: 1, MATCH_SUBSTRING: 2}


def rank_object_matches(query: str, objects: list[DbObject]) -> list[DbObject]:
    """Rank search hits by name match quality, best first.

    Stamps each object's ``meta["match"]`` with one of :data:`MATCH_EXACT` /
    :data:`MATCH_PREFIX` / :data:`MATCH_SUBSTRING` and returns the list sorted
    by (match bucket, then case-insensitive name). A connector's search method
    builds ``DbObject`` hits with its dialect SQL, then calls this so every
    dialect ranks identically. Case-insensitive; mutates each object's meta in
    place (objects are freshly built per search, so this is safe).
    """
    q = query.lower()

    def match_bucket(name: str) -> str:
        n = name.lower()
        if n == q:
            return MATCH_EXACT
        if n.startswith(q):
            return MATCH_PREFIX
        return MATCH_SUBSTRING

    for o in objects:
        o.meta["match"] = match_bucket(o.name)
    return sorted(objects, key=lambda o: (_MATCH_ORDER[o.meta["match"]], o.name.lower()))


@runtime_checkable
class SupportsObjectSearch(Protocol):
    """Connector can find objects by name across the whole connection.

    Powers the command palette / object-browser search: type a fragment, get
    back tables, views, columns, functions, sequences, … whose name matches,
    ranked best-first. Searching *columns* in particular needs a catalog query
    the driver composes in its dialect, so this is a capability a
    connector opts into rather than something the engine can synthesize from
    :class:`SupportsObjectList`. A connector without it → the UI degrades to
    client-side filtering of the already-loaded tree.

    The returned :class:`DbObject` list is ranked (see
    :func:`rank_object_matches`); each carries ``meta["match"]`` and, for a
    column hit, ``meta["table"]``.
    """

    async def search_objects(
        self, query: str, limit: int = 50
    ) -> list[DbObject]:
        """Ranked objects across the connection whose name matches ``query``."""
        ...
