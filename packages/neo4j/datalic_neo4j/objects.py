"""Neo4j object catalog — the graph-DB ``SupportsObjectList`` impl.

Neo4j is a property graph, so its taxonomy has NO tables. The objects a user
browses are node labels, relationship types, property keys, constraints,
indexes, and the procedures/functions the server exposes (built-ins plus
APOC). The category set here is entirely different from a relational DB's —
the engine and UI render whatever a connector returns, so
this per-dialect taxonomy and the Cypher that produces it live in this repo.

Neo4j has no relational schema scoping — labels and types are top-level
identifiers within a database — so the ``namespace`` argument is accepted for
protocol compatibility but ignored. An unknown category raises ``ValueError`` rather than returning a misleading empty list.
"""

from __future__ import annotations

from datalic_db_core import DbObject, ObjectCategory, rank_object_matches


# Ordered as the navigator tree should render them. node_labels / rel_types
# expand to their property keys (has_children=True); the rest are leaves.
# Constraints and indexes carry has_ddl=True: Neo4j's SHOW CONSTRAINTS /
# SHOW INDEXES return a createStatement column (the CREATE Cypher that would
# recreate the object), so the browser can render their definition. Node
# labels / relationship types / property keys are schema-less in a property
# graph — no CREATE statement exists for them — so they stay has_ddl=False.
_CATEGORIES: list[ObjectCategory] = [
    ObjectCategory("node_labels", "Node labels", "tag", has_ddl=False, has_children=True, native_term="LABEL"),
    ObjectCategory("rel_types", "Relationship types", "git-branch", has_ddl=False, has_children=True, native_term="RELATIONSHIP"),
    ObjectCategory("property_keys", "Property keys", "key", has_ddl=False, has_children=False, native_term="PROPERTY KEY"),
    ObjectCategory("constraints", "Constraints", "shield", has_ddl=True, has_children=False, native_term="CONSTRAINT"),
    ObjectCategory("indexes", "Indexes", "list-tree", has_ddl=True, has_children=False, native_term="INDEX"),
    ObjectCategory("procedures", "Procedures", "function", has_ddl=False, has_children=False, native_term="PROCEDURE"),
    ObjectCategory("functions", "Functions", "function", has_ddl=False, has_children=False, native_term="FUNCTION"),
]

_CATEGORY_KEYS = frozenset(c.key for c in _CATEGORIES)


class Neo4jObjectListMixin:
    """Implements ``SupportsObjectList`` for Neo4j.

    Relies on the host connector providing ``self._run_query(cypher)`` (returns
    records as a list of dicts), exactly like the other Neo4j mixins. Each
    catalog query yields a single column; the listing builds one
    :class:`DbObject` per record from that column.
    """

    async def list_object_categories(self) -> list[ObjectCategory]:
        return list(_CATEGORIES)

    async def list_objects(
        self, category: str, namespace: str | None = None
    ) -> list[DbObject]:
        if category not in _CATEGORY_KEYS:
            raise ValueError(f"unknown object category: {category}")

        # Neo4j has no relational schema scoping — labels/types are top-level
        # within the database — so namespace is intentionally ignored.

        if category == "node_labels":
            records = await self._run_query(
                "CALL db.labels() YIELD label RETURN label ORDER BY label"
            )
            return [
                DbObject(r["label"], "node_labels", native_type="LABEL")
                for r in records
            ]

        if category == "rel_types":
            records = await self._run_query(
                "CALL db.relationshipTypes() YIELD relationshipType "
                "RETURN relationshipType ORDER BY relationshipType"
            )
            return [
                DbObject(r["relationshipType"], "rel_types", native_type="RELATIONSHIP")
                for r in records
            ]

        if category == "property_keys":
            records = await self._run_query(
                "CALL db.propertyKeys() YIELD propertyKey "
                "RETURN propertyKey ORDER BY propertyKey"
            )
            return [
                DbObject(r["propertyKey"], "property_keys", native_type="PROPERTY KEY")
                for r in records
            ]

        if category == "constraints":
            # SHOW CONSTRAINTS is the Neo4j 4.4+/5 form. Older servers used
            # CALL db.constraints(); we standardize on SHOW CONSTRAINTS since
            # the connector already targets that form elsewhere (get_constraints).
            records = await self._run_query(
                "SHOW CONSTRAINTS YIELD name RETURN name ORDER BY name"
            )
            return [
                DbObject(r["name"], "constraints", native_type="CONSTRAINT")
                for r in records
            ]

        if category == "indexes":
            records = await self._run_query(
                "SHOW INDEXES YIELD name RETURN name ORDER BY name"
            )
            return [
                DbObject(r["name"], "indexes", native_type="INDEX")
                for r in records
            ]

        if category == "procedures":
            records = await self._run_query(
                "SHOW PROCEDURES YIELD name RETURN name ORDER BY name"
            )
            return [
                DbObject(r["name"], "procedures", native_type="PROCEDURE")
                for r in records
            ]

        if category == "functions":
            records = await self._run_query(
                "SHOW FUNCTIONS YIELD name RETURN name ORDER BY name"
            )
            return [
                DbObject(r["name"], "functions", native_type="FUNCTION")
                for r in records
            ]

        # Every key in _CATEGORY_KEYS is handled above; reaching here means a
        # category was added to the list without a branch — fail loudly.
        raise ValueError(f"unhandled object category: {category}")


# Categories whose CREATE/definition text get_object_ddl can render. For a
# property graph this is only the two object types Neo4j stores a definition
# for: constraints and indexes, whose SHOW form yields a createStatement
# column. Everything else (node labels, relationship types, property keys,
# procedures, functions) is schema-less or server-provided and has no CREATE
# statement, so it raises ValueError. Mirrors the has_ddl flags on _CATEGORIES.
_DDL_CATEGORIES = frozenset({"constraints", "indexes"})


class Neo4jObjectDDLMixin:
    """Implements ``SupportsObjectDDL`` for Neo4j.

    Neo4j's ``SHOW CONSTRAINTS`` / ``SHOW INDEXES`` each expose a
    ``createStatement`` column — the Cypher that would recreate the object —
    so object DDL is just looking up the row whose ``name`` matches and
    returning its ``createStatement``. There is no CREATE form for labels,
    relationship types, or property keys (a property graph is schema-less), so
    those categories raise before any Cypher runs. All Cypher stays in
    this repo. Relies on the host connector's ``self._run_query``,
    like the sibling mixins. ``namespace`` is accepted for protocol
    compatibility but ignored — Neo4j has no relational schema scoping.
    """

    async def get_object_ddl(
        self, name: str, category: str, namespace: str | None = None
    ) -> str:
        if category not in _DDL_CATEGORIES:
            raise ValueError(f"no DDL for object category: {category}")

        # Neo4j has no relational schema scoping — constraints/indexes are
        # top-level within the database — so namespace is intentionally ignored.

        if category == "constraints":
            records = await self._run_query(
                "SHOW CONSTRAINTS YIELD name, createStatement "
                "RETURN name, createStatement"
            )
        elif category == "indexes":
            records = await self._run_query(
                "SHOW INDEXES YIELD name, createStatement "
                "RETURN name, createStatement"
            )
        else:
            # _DDL_CATEGORIES is fully covered above; a new entry without a
            # branch falls through here — fail loudly rather than return "".
            raise ValueError(f"unhandled DDL category: {category}")

        for r in records:
            if r.get("name") == name:
                statement = r.get("createStatement")
                if not statement:
                    raise ValueError(
                        f"{category[:-1]} has no createStatement: {name}"
                    )
                return statement

        raise ValueError(f"{category[:-1]} not found: {name}")


# Per-source cap before ranking — bounds each catalog scan so one source can't
# crowd out the others or blow up the response. The final rank_object_matches
# result is trimmed to the caller's limit.
_SEARCH_SCAN_CAP = 200


class Neo4jObjectSearchMixin:
    """Implements ``SupportsObjectSearch`` for Neo4j.

    Scans the graph's object names — node labels, relationship types,
    constraints, indexes — for a case-insensitive substring match, then defers
    ranking to the shared dialect-agnostic ``rank_object_matches``. The catalog
    Cypher (``CALL db.labels()`` etc.) is the dialect-specific part and stays
    here; the ranking is identical across dialects. Relies on the
    host connector's ``self._run_query``, like the sibling mixins.

    Neo4j has no per-property catalog cheap to scan by name across all labels,
    so property keys are intentionally not searched here — the object tree's
    client-side filter covers them once a label is expanded.
    """

    async def search_objects(self, query: str, limit: int = 50) -> list[DbObject]:
        q = query.lower()

        def _matches(name: str) -> bool:
            return q in name.lower()

        hits: list[DbObject] = []

        labels = await self._run_query(
            "CALL db.labels() YIELD label RETURN label ORDER BY label"
        )
        for r in labels[:_SEARCH_SCAN_CAP]:
            name = r.get("label", "")
            if name and _matches(name):
                hits.append(DbObject(name, "node_labels", native_type="LABEL"))

        rel_types = await self._run_query(
            "CALL db.relationshipTypes() YIELD relationshipType "
            "RETURN relationshipType ORDER BY relationshipType"
        )
        for r in rel_types[:_SEARCH_SCAN_CAP]:
            name = r.get("relationshipType", "")
            if name and _matches(name):
                hits.append(DbObject(name, "rel_types", native_type="RELATIONSHIP"))

        constraints = await self._run_query(
            "SHOW CONSTRAINTS YIELD name RETURN name ORDER BY name"
        )
        for r in constraints[:_SEARCH_SCAN_CAP]:
            name = r.get("name", "")
            if name and _matches(name):
                hits.append(DbObject(name, "constraints", native_type="CONSTRAINT"))

        indexes = await self._run_query(
            "SHOW INDEXES YIELD name RETURN name ORDER BY name"
        )
        for r in indexes[:_SEARCH_SCAN_CAP]:
            name = r.get("name", "")
            if name and _matches(name):
                hits.append(DbObject(name, "indexes", native_type="INDEX"))

        return rank_object_matches(query, hits)[:limit]
