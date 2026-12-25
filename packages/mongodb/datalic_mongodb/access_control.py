"""MongoDB Connection Access Control.

Native enforcement + introspection helpers for connection access
control. This module owns the MongoDB-specific
destructive surface and the ``IntrospectedObject`` taxonomy.

The :class:`MongoAccessControlMixin` slots into :class:`MongoDBConnector`
beside the other mixins (``MongoWriteMixin``, ``MongoPrepNativeMixin``)
so the access-control hooks live alongside the methods they constrain.

Protocol seam: ``ConnectionManager.enforce_read_only`` /
``introspect_scope`` — default impls raise ``NotImplementedError`` so a
missing per-driver override is loud at integration time.
- Object-type mapping: ``docs/access-control-object-types.md``.
"""

from __future__ import annotations

import json
import logging
from typing import Any

from datalic_db_core.read_only import READ_ONLY_ERROR_MSG, ReadOnlyViolationError
from datalic_db_core.read_guard import find_denied_key


logger = logging.getLogger(__name__)


# ---------------------------------------------------------------------
# Destructive surface
# ---------------------------------------------------------------------
#
# Three buckets, each enforced by ``enforce_read_only``:
#
# 1. Aggregation pipeline stages that write — block on ``read_only``.
# 2. CRUD / DDL methods that mutate documents, indexes, or namespaces —
#    block on ``read_only``. Includes server-side script writes
#    (``db.system.js``).
# 3. Admin DDL — *always* blocked regardless of mode. Roles,
#    users, replica-set / sharding admin are not in the user's mental
#    model of "data they want to analyze" and are a footgun even for
#    ``read_write`` agents.
#
# Tokens are kept as module-level frozensets so the test suite can
# parametrize over them and the dispatch is O(1).

#: Aggregation pipeline stages that mutate state (write into a target
#: collection / namespace). ``$out`` rewrites a collection; ``$merge``
#: upserts into one. Both block on ``read_only``.
DESTRUCTIVE_AGG_STAGES: frozenset[str] = frozenset({
    "$out",
    "$merge",
})

#: Operators that run server-side JavaScript. They are not writes in the
#: stage sense, but the JavaScript runs inside the server with whatever the
#: engine allows, can stall a node, and has historically been an injection
#: surface — a read-only connection refuses them at any depth.
JS_EXECUTION_OPERATORS: frozenset[str] = frozenset({
    "$where",
    "$function",
    "$accumulator",
})

#: Every key a read-only query may not contain, at any nesting depth:
#: inside ``$lookup.pipeline``, ``$facet`` branches, ``$unionWith``,
#: ``$expr``, ``$and`` / ``$or`` lists, projections and accumulators.
READ_ONLY_DENIED_KEYS: frozenset[str] = DESTRUCTIVE_AGG_STAGES | JS_EXECUTION_OPERATORS


def find_read_only_violation(payload: Any) -> str | None:
    """Return the path of the first write / JavaScript operator in ``payload``.

    Walks dicts and lists at any depth (db-core's ``find_denied_key``) with
    the Mongo vocabulary above. ``None`` means the payload is a pure read.
    """
    return find_denied_key(payload, READ_ONLY_DENIED_KEYS)


def enforce_mongo_read_query(payload: Any) -> None:
    """Refuse a find filter or aggregation pipeline that is not a pure read.

    The connector's read paths (``execute``, ``execute_scoped``,
    ``count_query``, ``explain``) call this. Raises ``ValueError`` naming
    the operator and where it sits, e.g. ``$merge`` at
    ``$[0].$lookup.pipeline[0].$merge``. The previous check looked only at
    top-level stage names, so a ``$merge`` inside ``$lookup.pipeline`` or a
    ``$where`` inside ``$match`` passed.
    """
    hit = find_read_only_violation(payload)
    if hit:
        operator = hit.rsplit(".", 1)[-1]
        logger.warning("[mongo read guard] blocked %s at %s", operator, hit)
        raise ValueError(
            f"Read-only mode: MongoDB operator '{operator}' is not allowed "
            f"(found at {hit}). {operator} writes data or runs server-side "
            f"JavaScript; this connection only reads."
        )

#: CRUD methods + DDL that mutate documents, indexes, or namespaces.
#: Blocked when the connection is ``read_only``.
DESTRUCTIVE_METHODS: frozenset[str] = frozenset({
    # Document writes
    "insert",
    "insertOne",
    "insertMany",
    "update",
    "updateOne",
    "updateMany",
    "replaceOne",
    "delete",
    "deleteOne",
    "deleteMany",
    "findAndModify",
    "findOneAndUpdate",
    "findOneAndReplace",
    "findOneAndDelete",
    "bulkWrite",
    "save",
    # Namespace / index DDL
    "createCollection",
    "dropCollection",
    "drop",
    "dropDatabase",
    "createIndex",
    "createIndexes",
    "dropIndex",
    "dropIndexes",
    "renameCollection",
    "createView",
    # Server-side script writes. The collection name itself
    # is the signal; we treat any insert/update/delete naming the
    # ``system.js`` namespace as blocked.
    "mapReduce",  # ``out`` parameter writes a collection
})

#: Admin DDL — blocked regardless of ``access_mode``. These
#: are never advertised to the agent: roles, users, replica-set /
#: sharding administration, server-config writes.
ADMIN_DDL_METHODS: frozenset[str] = frozenset({
    "createUser",
    "updateUser",
    "dropUser",
    "dropAllUsersFromDatabase",
    "grantRolesToUser",
    "revokeRolesFromUser",
    "createRole",
    "updateRole",
    "dropRole",
    "dropAllRolesFromDatabase",
    "grantPrivilegesToRole",
    "revokePrivilegesFromRole",
    "grantRolesToRole",
    "revokeRolesFromRole",
    # Replica-set admin
    "replSetInitiate",
    "replSetReconfig",
    "replSetStepDown",
    "replSetFreeze",
    "replSetMaintenance",
    "replSetSyncFrom",
    "replSetResizeOplog",
    # Sharding admin
    "addShard",
    "removeShard",
    "addShardToZone",
    "removeShardFromZone",
    "enableSharding",
    "shardCollection",
    "moveChunk",
    "splitChunk",
    "split",
    "balancerStart",
    "balancerStop",
    "balancerCollectionStatus",
    "mergeChunks",
    "refineCollectionShardKey",
    "reshardCollection",
    "movePrimary",
    # Server config / cluster admin
    "setParameter",
    "setFeatureCompatibilityVersion",
    "setClusterParameter",
    "shutdown",
    "fsync",
    "fsyncUnlock",
    "logRotate",
})

#: System databases that should never appear in the connection wizard's
#: scope picker. Mongo's ``admin``, ``local``, and ``config`` are
#: cluster-internal and not user data.
SYSTEM_DATABASES: frozenset[str] = frozenset({
    "admin",
    "local",
    "config",
})

#: System namespaces inside a user database that should never appear
#: as agent-visible collections — the ``system.*`` namespace prefix
#: is reserved by MongoDB for internal collections (``system.js``,
#: ``system.views``, ``system.profile``, ``system.indexes``, …). The
#: per-collection introspection filters them out.
_SYSTEM_NS_PREFIX = "system."


# ---------------------------------------------------------------------
# enforce_read_only
# ---------------------------------------------------------------------


def _check_pipeline(pipeline: list[Any]) -> None:
    """Block destructive stages and server-side JavaScript at any depth.

    Pipeline shape: ``[{"$stage": payload}, ...]``. ``$out`` / ``$merge``
    write; ``$where`` / ``$function`` / ``$accumulator`` run JavaScript.
    Nested pipelines (``$lookup.pipeline``, ``$facet.<key>``,
    ``$unionWith.pipeline``) and expressions (``$expr``) are walked to the
    bottom — the stage can sit anywhere.

    Always raises :class:`ReadOnlyViolationError` from ``datalic_db_core.read_only``
    so an agent's auto-fix loop classifies the error as non-retriable.
    """
    hit = find_read_only_violation(pipeline)
    if hit:
        raise ReadOnlyViolationError(
            f"{READ_ONLY_ERROR_MSG} "
            f"(blocked aggregation operator: {hit.rsplit('.', 1)[-1]!r})"
        )


def _check_command(query: dict[str, Any]) -> None:
    """Inspect a command-shaped dict for destructive method tokens.

    A "command" dict here is the wire-protocol command shape
    (``{"insert": "users", "documents": [...]}``) or the higher-level
    method-name wrapper our agent emits
    (``{"insertMany": {"collection": "users", "documents": [...]}}``).
    Either way, the *first key* is treated as the method name; any
    additional destructive keys nested inside the value are also
    blocked (defense in depth).

    Also blocks any operation targeting the reserved ``system.js``
    namespace.
    """
    # Admin DDL is always blocked, regardless of access mode. Two
    # surfaces: a top-level dict key naming the admin command, or a
    # ``runCommand`` wrapper containing one.
    for key in query.keys():
        if key in ADMIN_DDL_METHODS:
            raise ReadOnlyViolationError(
                f"{READ_ONLY_ERROR_MSG} "
                f"(blocked administrative operation: {key!r} — "
                f"never permitted via the agent)"
            )

    # Detect the destructive surface — both top-level keys and a
    # ``runCommand`` envelope.
    inner: Any = query
    if "runCommand" in query and isinstance(query["runCommand"], dict):
        inner = query["runCommand"]
        for key in inner.keys():
            if key in ADMIN_DDL_METHODS:
                raise ReadOnlyViolationError(
                    f"{READ_ONLY_ERROR_MSG} "
                    f"(blocked administrative operation: {key!r} — "
                    f"never permitted via the agent)"
                )

    if not isinstance(inner, dict):
        return

    # A find filter / command body can carry $where or a nested pipeline
    # with $out / $merge at any depth.
    hit = find_read_only_violation(inner)
    if hit:
        raise ReadOnlyViolationError(
            f"{READ_ONLY_ERROR_MSG} "
            f"(blocked operator: {hit.rsplit('.', 1)[-1]!r})"
        )

    for key, value in inner.items():
        if key in DESTRUCTIVE_METHODS:
            raise ReadOnlyViolationError(
                f"{READ_ONLY_ERROR_MSG} "
                f"(blocked write operation: {key!r})"
            )

        # ``mapReduce`` with ``out`` writing to a collection is a
        # destructive sub-shape we already enumerate above as the
        # method name; flag any explicit ``$out``-equivalent param too.
        if key == "out" and isinstance(value, (str, dict)):
            # mapReduce/aggregate ``out`` — only ``"inline"`` is safe.
            if isinstance(value, str) and value != "inline":
                raise ReadOnlyViolationError(
                    f"{READ_ONLY_ERROR_MSG} "
                    f"(blocked write target: out={value!r})"
                )
            if isinstance(value, dict) and value.get("inline") != 1:
                raise ReadOnlyViolationError(
                    f"{READ_ONLY_ERROR_MSG} "
                    f"(blocked write target: out={value!r})"
                )

    # Block any operation naming the reserved ``system.js`` namespace —
    # writes there install server-side stored functions.
    for key in ("collection", "ns", "namespace"):
        if key in inner and isinstance(inner[key], str):
            ns = inner[key]
            if ns == "system.js" or ns.endswith(".system.js"):
                raise ReadOnlyViolationError(
                    f"{READ_ONLY_ERROR_MSG} "
                    f"(blocked write to system.js — server-side "
                    f"stored functions are not permitted via the agent)"
                )


class MongoAccessControlMixin:
    """Connection Access Control hooks for :class:`MongoDBConnector`.

    Implements two ``ConnectionManager`` Protocol methods:

    - :meth:`enforce_read_only` (sync) — pure inspection of the query
      payload. Raises :class:`ReadOnlyViolationError` from
      ``datalic_db_core.read_only`` on any destructive operation.
    - :meth:`introspect_scope` (async) — discovery I/O against the
      MongoDB cluster, returning the wizard-ready DB summary plus the
      per-collection :class:`IntrospectedObject` taxonomy.

    Both methods are dialect-specific by design. The cross-dialect harness never composes a Mongo command
    string — it calls these via the ``ConnectionManager`` Protocol.
    """

    def enforce_read_only(self, query: Any) -> None:
        """Block destructive MongoDB operations on read-only connections.

        Inspects the native-dialect query payload and raises
        :class:`ReadOnlyViolationError` from ``datalic_db_core.read_only`` on any of:

        - Aggregation stages: ``$out``, ``$merge`` (recursive into
          ``$lookup.pipeline`` / ``$unionWith.pipeline`` / ``$facet``).
        - CRUD / DDL methods: ``insertOne``, ``insertMany``,
          ``updateOne``, ``updateMany``, ``deleteOne``, ``deleteMany``,
          ``replaceOne``, ``findOneAndUpdate``, ``findOneAndDelete``,
          ``bulkWrite``, ``dropCollection``, ``dropDatabase``,
          ``createIndex``, ``renameCollection``, …
        - ``db.system.js`` writes.
        - Admin DDL: ``createUser``, ``grantRolesToUser``,
          ``dropUser``, replica-set / sharding admin commands.
          *Always* blocked regardless of ``access_mode``.

        Args:
            query: A native MongoDB payload — list (aggregation
                pipeline), dict (find filter or command), or string
                (JSON-encoded list/dict). Find filters and aggregation
                pipelines composed exclusively of read stages pass
                through silently.

        Raises:
            ReadOnlyViolationError: when ``query`` contains any of the
                tokens above. Carries the canonical
                :data:`datalic_db_core.read_only.READ_ONLY_ERROR_MSG` plus a short
                diagnostic naming the blocked operation.

        Notes:
            * Synchronous: pure inspection of the in-memory payload.
              No I/O — the Protocol seam method is async by signature
              but the implementation only awaits when it has to. We
              keep this sync because the harness gate (L5) needs to
              decide *before* awaiting the driver.
            * Idempotent: calling twice on the same payload raises
              identically. The harness is allowed to call this from
              multiple validation layers (L5, L6) — duplicates are
              cheap.
            * Shares the any-depth operator walk with the connector's read
              paths (``enforce_mongo_read_query``), extends it to the
              full MongoDB destructive method surface, and lifts the
              exception type to ``ReadOnlyViolationError`` so the
              agent's auto-fix loop classifies it correctly.
        """
        if isinstance(query, str):
            try:
                parsed = json.loads(query)
            except json.JSONDecodeError:
                # Not JSON — could be a SQL string mistakenly routed
                # to MongoDB. The driver's own execute() raises a
                # helpful error; here we treat unparseable strings as
                # benign (defer the diagnostic to the driver). A SQL
                # ``DROP TABLE`` won't reach the DB — the driver's
                # entry point rejects non-JSON strings.
                return
            self.enforce_read_only(parsed)
            return

        if isinstance(query, list):
            _check_pipeline(query)
            return

        if isinstance(query, dict):
            _check_command(query)
            return

        # Other types (int, bool, None) are not valid Mongo payloads —
        # let the driver raise its own type error. Defer.
        return

    # ------------------------------------------------------------------
    # introspect_scope
    # ------------------------------------------------------------------

    async def introspect_scope(self) -> dict[str, Any]:
        """Return per-DB summary + typed leaf objects for the wizard.

        Drives the ``Step 2 — Scope & permissions`` step of the
        connection wizard. Output is shaped per the
        ``IntrospectedObject`` contract.

        Returns:
            A dict with two keys::

                {
                    "databases": [
                        {"name": "analytics",
                         "schema_count": 1,    # always 1 for Mongo
                         "table_count": 12},
                        ...
                    ],
                    "objects": [
                        {"name": "users",
                         "schema": None,
                         "database": "analytics",
                         "object_type": "collection",
                         "is_writable_target": True,
                         "is_federation_route": False,
                         "row_count": 1234},
                        ...
                    ],
                }

        Notes:
            * **Schemas don't exist in MongoDB.** Mongo has only
              database → collection. we still
              return ``schema_count: 1`` per DB to keep the wizard's
              cross-dialect summary shape uniform — the user sees one
              implicit "default" namespace.
            * **System DBs are filtered.** ``admin``, ``local``, and
              ``config`` are never returned (cluster-internal, not
              user data).
            * **System collections are filtered.** Any collection
              whose name starts with ``system.`` is excluded — these
              are reserved (``system.js`` for stored functions,
              ``system.views`` for view metadata, ``system.profile``
              for the slow-query log).
            * **Object types:**
              - Plain collections → ``object_type="collection"``,
                ``is_writable_target=True``.
              - Views (Mongo 3.4+, created via ``createView``) →
                ``object_type="view"``,
                ``is_writable_target=False``.
              - GridFS buckets — heuristic: a pair of collections
                ``<name>.files`` + ``<name>.chunks`` indicates a
                GridFS bucket. We list the *bucket* once with
                ``object_type="gridfs_bucket"`` (and skip the
                ``.chunks`` collection — it's an implementation
                detail). The ``.files`` metadata collection is
                replaced by the bucket entry.
              - ``data_stream`` is an Elasticsearch concept; not
                applicable to Mongo (left out of the output).
            * **Federation:** Mongo doesn't expose dblink-style
              federation in standard deployments, so
              ``is_federation_route=False`` for all entries. (Atlas
              Data Federation is a separate connection type — out of
              scope here.)
            * **Row count:** uses ``estimated_document_count``
              because it's O(1) (reads the collection's metadata)
              vs. a full ``count_documents({})`` scan. Views report
              ``None`` — counting a view requires materializing the
              underlying pipeline. GridFS buckets report the
              ``.files`` collection's count (one entry per stored
              file).

        Raises:
            ConnectionError / OperationFailure: pass through from
                the underlying ``motor`` client. The wizard surfaces
                them to the user as a connection-error toast.
        """
        if self._client is None:
            await self.connect()
        client = self._client
        assert client is not None  # narrowed by connect()

        all_db_names = await client.list_database_names()
        user_db_names = sorted(
            n for n in all_db_names if n not in SYSTEM_DATABASES
        )

        databases: list[dict[str, Any]] = []
        objects: list[dict[str, Any]] = []

        for db_name in user_db_names:
            db = client[db_name]
            try:
                # ``list_collections`` returns metadata richer than
                # ``list_collection_names`` — needed to distinguish
                # views from collections (``type`` field).
                coll_meta = await db.list_collections().to_list(length=None)
            except Exception as e:
                # Privilege revoked, or DB dropped between list and
                # describe. Skip silently — surfacing a phantom row
                # would lie to the wizard.
                logger.warning(
                    "[introspect_scope] cannot list collections in %r: %s",
                    db_name, e, exc_info=True,
                )
                continue

            db_objects = _classify_collections(db_name, coll_meta)

            # Row counts — only for live collections + GridFS buckets.
            for obj in db_objects:
                if obj["object_type"] == "view":
                    obj["row_count"] = None
                    continue
                count_target = obj.get("_count_collection", obj["name"])
                try:
                    count = await db[count_target].estimated_document_count()
                    obj["row_count"] = int(count)
                except Exception as e:
                    logger.warning(
                        "[introspect_scope] cannot count %s.%s: %s",
                        db_name, count_target, e, exc_info=True,
                    )
                    obj["row_count"] = None
                # Strip the internal helper key before returning.
                obj.pop("_count_collection", None)

            databases.append({
                "name": db_name,
                "schema_count": 1,  # Mongo has no schemas
                "table_count": len(db_objects),
            })
            objects.extend(db_objects)

        return {"databases": databases, "objects": objects}


# ---------------------------------------------------------------------
# Pure helper — collection classification (no I/O, easy to unit-test)
# ---------------------------------------------------------------------


def _classify_collections(
    db_name: str,
    coll_meta: list[dict[str, Any]],
) -> list[dict[str, Any]]:
    """Convert ``listCollections`` output to typed
    :class:`IntrospectedObject` dicts.

    Args:
        db_name: The database the collections belong to.
        coll_meta: Raw output from ``db.list_collections().to_list()``.
            Each entry has ``name`` and ``type`` (``"collection"`` /
            ``"view"`` / ``"timeseries"``).

    Returns:
        A list of ``IntrospectedObject``-shaped dicts. GridFS buckets
        (``.files`` + ``.chunks`` pairs) are folded into a single
        ``gridfs_bucket`` entry; the ``.chunks`` companion is
        suppressed. Each entry carries an internal
        ``_count_collection`` key naming the collection to query for
        ``row_count`` — the caller pops it before returning.
    """
    # First pass — build the GridFS bucket index. A bucket is named
    # ``<bucket>.files`` paired with ``<bucket>.chunks``.
    names: set[str] = {c["name"] for c in coll_meta}
    buckets: set[str] = set()
    for n in names:
        if n.endswith(".files"):
            stem = n[: -len(".files")]
            if f"{stem}.chunks" in names:
                buckets.add(stem)

    # Second pass — emit one IntrospectedObject per logical leaf.
    seen_buckets: set[str] = set()
    out: list[dict[str, Any]] = []
    for entry in sorted(coll_meta, key=lambda e: e["name"]):
        name = entry["name"]
        coll_type = entry.get("type", "collection")

        # Skip system namespaces (system.js, system.views, …).
        if name.startswith(_SYSTEM_NS_PREFIX):
            continue

        # GridFS bucket folding.
        bucket_stem: str | None = None
        if name.endswith(".files"):
            stem = name[: -len(".files")]
            if stem in buckets:
                bucket_stem = stem
        elif name.endswith(".chunks"):
            stem = name[: -len(".chunks")]
            if stem in buckets:
                # Suppressed — the bucket entry is emitted via .files.
                continue

        if bucket_stem is not None:
            if bucket_stem in seen_buckets:
                continue
            seen_buckets.add(bucket_stem)
            out.append({
                "name": bucket_stem,
                "schema": None,
                "database": db_name,
                "object_type": "gridfs_bucket",
                "is_writable_target": True,
                "is_federation_route": False,
                "row_count": None,
                # Count via the .files collection — one entry per file.
                "_count_collection": f"{bucket_stem}.files",
            })
            continue

        if coll_type == "view":
            out.append({
                "name": name,
                "schema": None,
                "database": db_name,
                "object_type": "view",
                "is_writable_target": False,
                "is_federation_route": False,
                "row_count": None,
            })
            continue

        # Plain collection (covers the default ``"collection"`` type
        # plus ``"timeseries"`` — time-series collections are still
        # writable targets in MongoDB 5.0+).
        out.append({
            "name": name,
            "schema": None,
            "database": db_name,
            "object_type": "collection",
            "is_writable_target": True,
            "is_federation_route": False,
            "row_count": None,
            "_count_collection": name,
        })

    return out
