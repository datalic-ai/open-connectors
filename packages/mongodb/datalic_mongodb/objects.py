"""MongoDB object catalog — the document-store ``SupportsObjectList`` impl.

MongoDB is a DOCUMENT store, so its taxonomy is nothing like the relational
set (tables/views/functions/sequences/triggers). It exposes:

* **databases** — the cluster's databases (Mongo's top-level namespace),
* **collections** — the document containers within a database,
* **views** — read-only collections defined by an aggregation pipeline,
* **indexes** — the indexes on a single collection,
* **validators** — collections carrying a JSON-schema document validator.

There are no procedures, triggers, or sequences in MongoDB; those categories
are deliberately absent rather than empty. All native catalog access lives
here (`list_database_names`, `list_collections`, `index_information`) and
never in the cross-dialect engine.

The category set is data the UI renders verbatim. An unknown category passed
to :meth:`list_objects` raises ``ValueError`` rather than
returning a misleading empty list.
"""

from __future__ import annotations

import json
import logging

from pymongo.errors import OperationFailure

from datalic_db_core import DbObject, ObjectCategory, rank_object_matches

logger = logging.getLogger(__name__)

# MongoDB's "Unauthorized" error code. The cluster-level ``listDatabases``
# command requires a cluster privilege a single-database, least-privilege user
# (the common Atlas / scoped-credential setup) does not have, so it fails with
# this code rather than returning an empty list.
_UNAUTHORIZED = 13


# Ordered as the navigator tree should render them. ``databases`` is
# cluster-wide and ignores the namespace arg; ``collections``/``views``/
# ``validators`` scope to a database (defaulting to the connection's db);
# ``indexes`` scope to a single collection (the namespace IS the collection).
_CATEGORIES: list[ObjectCategory] = [
    ObjectCategory("databases", "Databases", "database", has_ddl=False, has_children=True, native_term="DATABASE"),
    ObjectCategory("collections", "Collections", "table", has_ddl=False, has_children=True, native_term="COLLECTION"),
    # views/validators carry a renderable definition (the aggregation
    # pipeline / the JSON-schema validator doc) so their has_ddl is True —
    # MongoObjectDDLMixin.get_object_ddl renders them.
    ObjectCategory("views", "Views", "eye", has_ddl=True, has_children=True, native_term="VIEW"),
    ObjectCategory("indexes", "Indexes", "list-tree", has_ddl=False, has_children=False, native_term="INDEX"),
    ObjectCategory("validators", "Schema validators", "shield-check", has_ddl=True, has_children=False, native_term="VALIDATOR"),
]

_CATEGORY_KEYS = frozenset(c.key for c in _CATEGORIES)

# System databases the navigator hides — Mongo's internal bookkeeping DBs.
_SYSTEM_DBS = frozenset({"admin", "local", "config"})


class MongoObjectListMixin:
    """Implements ``SupportsObjectList`` for MongoDB.

    Relies on the host connector providing ``self._client`` (the motor
    ``AsyncIOMotorClient``) and ``self._db`` (the current database handle),
    exactly like the other connector methods.
    """

    async def list_object_categories(self) -> list[ObjectCategory]:
        return list(_CATEGORIES)

    async def list_objects(
        self, category: str, namespace: str | None = None
    ) -> list[DbObject]:
        if category not in _CATEGORY_KEYS:
            raise ValueError(f"unknown object category: {category}")

        if category == "databases":
            try:
                names = sorted(
                    n
                    for n in await self._client.list_database_names()
                    if n not in _SYSTEM_DBS
                )
            except OperationFailure as e:
                # A connection scoped to one database with least-privilege
                # credentials cannot run the cluster-level listDatabases command
                # (Unauthorized). Degrade to the single database the connection
                # is bound to — the user can always see that one — instead of
                # surfacing a 502. Other failures are real and propagate.
                if e.code != _UNAUTHORIZED:
                    raise
                logger.warning(
                    "[mongodb.objects] listDatabases unauthorized for this "
                    "connection (%s); falling back to the connected database "
                    "%r only",
                    e, self._db.name, exc_info=True,
                )
                names = [self._db.name]
            return [
                DbObject(name, "databases", native_type="DATABASE")
                for name in names
            ]

        # ``indexes`` are per-collection: the namespace here is the COLLECTION
        # name, not a database. Without one there's nothing to scope to —
        # raising is honest where returning [] would be misleading.
        if category == "indexes":
            if not namespace:
                raise ValueError("indexes require a collection namespace")
            info = await self._coll(namespace).index_information()
            return [
                DbObject(index_name, "indexes", namespace=namespace, native_type="INDEX")
                for index_name in info
            ]

        # collections / views / validators all read the database's collection
        # info once and filter by type / options.
        db = self._client[namespace] if namespace else self._db
        db_name = db.name
        # motor's list_collections() returns an async cursor; drain it to a
        # list of collection-info dicts (name / type / options).
        cursor = await db.list_collections()
        infos = await cursor.to_list(length=None)

        results: list[DbObject] = []
        for info in infos:
            name = info.get("name", "")
            if not name or name.startswith("system."):
                continue
            ctype = info.get("type", "collection")
            options = info.get("options", {}) or {}

            if category == "collections":
                if ctype == "collection":
                    results.append(
                        DbObject(name, "collections", namespace=db_name, native_type="COLLECTION")
                    )
            elif category == "views":
                if ctype == "view":
                    meta = {}
                    view_on = options.get("viewOn")
                    if view_on:
                        meta["viewOn"] = view_on
                    results.append(
                        DbObject(name, "views", namespace=db_name, native_type="VIEW", meta=meta)
                    )
            elif category == "validators":
                if options.get("validator"):
                    results.append(
                        DbObject(
                            name, "validators", namespace=db_name, native_type="VALIDATOR",
                            meta={"has_validator": True},
                        )
                    )

        results.sort(key=lambda o: o.name)
        return results


# Categories whose definition text get_object_ddl can render. MongoDB has no
# CREATE statements — "DDL" here is the object's definition document rendered
# as readable text: a view's source collection + aggregation pipeline, and a
# collection's JSON-schema validator. Everything else (databases, plain
# collections, indexes) has no standalone definition document and raises
# ValueError; their ObjectCategory.has_ddl is False to match.
_DDL_CATEGORIES = frozenset({"views", "validators"})


class MongoObjectDDLMixin:
    """Implements ``SupportsObjectDDL`` for MongoDB.

    MongoDB is not SQL, so there is no ``CREATE ...`` statement to fetch. The
    closest analogue is the object's **definition document** rendered as
    readable text:

    * **views** — the read-only collection's source (``viewOn``) plus its
      aggregation ``pipeline``, taken from ``listCollections``' ``options``.
    * **validators** — the collection's ``$jsonSchema`` / query document
      validator, again from ``options``.

    Both read the database's collection info via the native client and never
    compose anything cross-dialect. Relies on the host connector
    providing ``self._client`` and ``self._db`` like the sibling mixins.
    """

    async def get_object_ddl(
        self, name: str, category: str, namespace: str | None = None
    ) -> str:
        # Reject unknown / non-definition categories BEFORE any client call so
        # a bad category never touches MongoDB.
        if category not in _DDL_CATEGORIES:
            raise ValueError(f"no DDL for object category: {category}")

        db = self._client[namespace] if namespace else self._db
        db_name = db.name
        cursor = await db.list_collections(filter={"name": name})
        infos = await cursor.to_list(length=None)
        if not infos:
            raise ValueError(f"object not found: {db_name}.{name}")
        info = infos[0]
        options = info.get("options", {}) or {}

        if category == "views":
            view_on = options.get("viewOn")
            pipeline = options.get("pipeline")
            if not view_on:
                raise ValueError(f"view has no definition: {db_name}.{name}")
            definition = {"viewOn": view_on, "pipeline": pipeline or []}
            body = json.dumps(definition, indent=2, default=str)
            return f"// View {db_name}.{name}\n{body}"

        if category == "validators":
            validator = options.get("validator")
            if not validator:
                raise ValueError(f"collection has no validator: {db_name}.{name}")
            body = json.dumps(validator, indent=2, default=str)
            return f"// Validator for {db_name}.{name}\n{body}"

        # _DDL_CATEGORIES is fully covered above; a new entry without a branch
        # falls through to here — fail loudly rather than return "".
        raise ValueError(f"unhandled DDL category: {category}")


# Per-source cap before ranking — bounds the catalog scan on a database with
# many collections/indexes so one source can't crowd out the others or blow up
# the response. The final rank_object_matches result is trimmed to the limit.
_SEARCH_SCAN_CAP = 200


class MongoObjectSearchMixin:
    """Implements ``SupportsObjectSearch`` for MongoDB.

    Scans the current database's collection, view, and index NAMES for a
    case-insensitive substring match, then defers ranking to the shared
    dialect-agnostic ``rank_object_matches``. The catalog access
    (``list_collections`` / ``index_information``) is the Mongo-specific part
    and stays here; the ranking is identical across dialects. Hits
    use the same category keys the object catalog exposes (``collections`` /
    ``views`` / ``indexes``); index hits carry their collection in
    ``meta["table"]``. Relies on ``self._client`` / ``self._db`` like the
    sibling mixins.
    """

    async def search_objects(self, query: str, limit: int = 50) -> list[DbObject]:
        needle = query.lower()
        db = self._db
        db_name = db.name

        cursor = await db.list_collections()
        infos = await cursor.to_list(length=None)

        hits: list[DbObject] = []
        collection_names: list[str] = []
        scanned = 0
        for info in infos:
            if scanned >= _SEARCH_SCAN_CAP:
                break
            name = info.get("name", "")
            if not name or name.startswith("system."):
                continue
            scanned += 1
            ctype = info.get("type", "collection")
            if ctype == "collection":
                collection_names.append(name)
            if needle not in name.lower():
                continue
            if ctype == "view":
                hits.append(DbObject(name, "views", namespace=db_name, native_type="VIEW"))
            else:
                hits.append(
                    DbObject(name, "collections", namespace=db_name, native_type="COLLECTION")
                )

        # Index names are per-collection; scan each base collection's indexes,
        # capped overall so a database with many collections can't blow up.
        index_scanned = 0
        for coll_name in collection_names:
            if index_scanned >= _SEARCH_SCAN_CAP:
                break
            info = await db[coll_name].index_information()
            for index_name in info:
                if index_scanned >= _SEARCH_SCAN_CAP:
                    break
                index_scanned += 1
                if needle not in index_name.lower():
                    continue
                hits.append(
                    DbObject(
                        index_name, "indexes", namespace=db_name, native_type="INDEX",
                        meta={"table": coll_name},
                    )
                )

        return rank_object_matches(query, hits)[:limit]
