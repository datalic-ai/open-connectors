"""InfluxDB object catalog — the `SupportsObjectList` impl for InfluxDB.

InfluxDB v2 is a time-series store: its object taxonomy is nothing like a
relational catalog. The top-level navigator nodes are **buckets** (the storage
containers), **measurements** (the time-series tables inside a bucket), and
**tasks** (scheduled Flux jobs). A measurement's children are its tags and
fields, but those are surfaced through ``describe_table`` rather than as
top-level categories — so the categories declared here stay: buckets,
measurements, tasks (ordered as the tree renders).

All dialect-native access (the InfluxDB client APIs + the Flux
``schema.measurements`` query) lives here, never in the cross-dialect engine. An unknown category passed to :meth:`list_objects` raises ``ValueError`` rather than returning a misleading empty list.
"""

from __future__ import annotations

import logging

from datalic_db_core import DbObject, ObjectCategory, rank_object_matches
from datalic_db_core.security import validate_identifier


logger = logging.getLogger(__name__)


# Ordered as the navigator tree renders them. Buckets are the cluster-wide
# containers (ignore the namespace arg); measurements scope to a bucket
# (defaulting to the connection's bucket when omitted); tasks are org-wide.
# Buckets expand to measurements and measurements expand to tags/fields, so
# both carry has_children=True; tasks are leaves.
#
# DDL flags: a bucket has a renderable definition (its retention rules +
# description, shown as a config block) and a task is a stored Flux script, so
# both carry has_ddl=True. A measurement is schema-on-write — there is no
# CREATE/definition for it — so it stays has_ddl=False.
_CATEGORIES: list[ObjectCategory] = [
    ObjectCategory("buckets", "Buckets", "database", has_ddl=True, has_children=True, native_term="BUCKET"),
    ObjectCategory("measurements", "Measurements", "table", has_ddl=False, has_children=True, native_term="MEASUREMENT"),
    ObjectCategory("tasks", "Tasks", "zap", has_ddl=True, has_children=False, native_term="TASK"),
]

_CATEGORY_KEYS = frozenset(c.key for c in _CATEGORIES)

# InfluxDB's internal buckets — hidden from the object tree (they hold the
# monitoring/task system data, not the user's measurements). The list_objects
# filter also drops any other underscore-prefixed bucket the server reserves.
_SYSTEM_BUCKETS = frozenset({"_monitoring", "_tasks"})


class InfluxDBObjectListMixin:
    """Implements ``SupportsObjectList`` for InfluxDB.

    Relies on the host connector providing ``self._client`` (an
    ``influxdb_client.InfluxDBClient``), ``self._org``, and ``self._bucket``,
    exactly like the other mixins on the connector.
    """

    _org: str
    _bucket: str

    async def list_object_categories(self) -> list[ObjectCategory]:
        return list(_CATEGORIES)

    async def list_objects(
        self, category: str, namespace: str | None = None
    ) -> list[DbObject]:
        if category not in _CATEGORY_KEYS:
            raise ValueError(f"unknown object category: {category}")

        if category == "buckets":
            return self._list_buckets()

        if category == "measurements":
            return self._list_measurements(namespace)

        if category == "tasks":
            return self._list_tasks()

        # Every key in _CATEGORY_KEYS is handled above; reaching here means a
        # category was added to the list without a branch — fail loudly.
        raise ValueError(f"unhandled object category: {category}")

    def _list_buckets(self) -> list[DbObject]:
        """User buckets via the client's buckets API.

        Skips InfluxDB's internal buckets (``_monitoring``/``_tasks`` and any
        other underscore-prefixed reserved bucket). The buckets API ships with
        the installed ``influxdb_client``, so it is used directly rather than a
        Flux ``buckets()`` fallback.
        """
        buckets = self._client.buckets_api().find_buckets()
        items = buckets.buckets if hasattr(buckets, "buckets") else []
        out: list[DbObject] = []
        for b in items:
            name = b.name
            if name in _SYSTEM_BUCKETS or name.startswith("_"):
                continue
            out.append(DbObject(name, "buckets", native_type="BUCKET"))
        return out

    def _list_measurements(self, namespace: str | None) -> list[DbObject]:
        """Measurements in a bucket via the Flux ``schema.measurements`` call.

        Scopes to ``namespace`` (the bucket clicked in the tree) or the
        connection's default bucket. The bucket name is validated before being
        interpolated into the Flux string. The ``schema.measurements`` result
        carries each measurement name in the ``_value`` column.
        """
        bucket = namespace or self._bucket
        validate_identifier(bucket, "bucket name")
        flux = (
            f'import "influxdata/influxdb/schema"\n'
            f'schema.measurements(bucket: "{bucket}")'
        )
        tables = self._client.query_api().query(flux, org=self._org)
        names: list[str] = []
        for table in tables:
            for record in table.records:
                val = record.get_value()
                if val:
                    names.append(val)
        names.sort()
        return [
            DbObject(n, "measurements", namespace=bucket, native_type="MEASUREMENT")
            for n in names
        ]

    def _list_tasks(self) -> list[DbObject]:
        """Scheduled Flux tasks via the client's tasks API.

        The tasks API can be absent on a token without task-read scope (or on
        an older client build). That is not fatal to the object tree, so the
        failure is logged and an empty list returned rather than swallowed
        silently or propagated as a tree-breaking error.
        """
        try:
            tasks = self._client.tasks_api().find_tasks()
        except Exception as e:  # noqa: BLE001
            logger.warning(
                "[objects] tasks_api().find_tasks() unavailable: %s", e, exc_info=True
            )
            return []
        out: list[DbObject] = []
        for t in tasks or []:
            name = getattr(t, "name", None)
            if name:
                out.append(DbObject(name, "tasks", native_type="TASK"))
        return out


# Categories whose definition text get_object_ddl can render. A task is a
# stored Flux script; a bucket renders to its retention/config block. Anything
# outside this set (measurements — schema-on-write) raises ValueError, and the
# corresponding ObjectCategory.has_ddl is False to match.
_DDL_CATEGORIES = frozenset({"buckets", "tasks"})


class InfluxDBObjectDDLMixin:
    """Implements ``SupportsObjectDDL`` for InfluxDB.

    InfluxDB is not SQL, so "DDL" here is a definition document rendered as
    text, fetched through the native client APIs (never composed
    cross-dialect):

    * a **task** returns its stored Flux script verbatim;
    * a **bucket** returns a config block — its retention rules and
      description — since there is no native CREATE statement to echo.

    A measurement has no definition (schema-on-write), so its category is
    rejected before any client call. Relies on the host connector providing
    ``self._client`` exactly like the sibling mixins.
    """

    async def get_object_ddl(
        self, name: str, category: str, namespace: str | None = None
    ) -> str:
        if category not in _DDL_CATEGORIES:
            raise ValueError(f"no DDL for object category: {category}")

        if category == "tasks":
            return self._task_ddl(name)

        if category == "buckets":
            return self._bucket_ddl(name)

        # _DDL_CATEGORIES is fully covered above; a new entry without a branch
        # falls through to here — fail loudly rather than return "".
        raise ValueError(f"unhandled DDL category: {category}")

    def _task_ddl(self, name: str) -> str:
        """The stored Flux script for a task, found by name.

        The tasks API returns every task; we match on name and return its
        ``flux`` field verbatim — that is the task's definition document.
        """
        tasks = self._client.tasks_api().find_tasks()
        for t in tasks or []:
            if getattr(t, "name", None) == name:
                flux = getattr(t, "flux", None)
                if flux:
                    return flux
                # The task exists but carries no script — surface that rather
                # than a misleading empty string.
                raise ValueError(f"task has no flux script: {name}")
        raise ValueError(f"task not found: {name}")

    def _bucket_ddl(self, name: str) -> str:
        """A bucket's retention/config rendered as a text definition block.

        There is no native bucket CREATE to echo, so this composes a stable
        text view from the bucket's own fields (description + retention rules).
        Each retention rule's ``every_seconds`` is the data expiry; 0 means
        infinite retention.
        """
        buckets = self._client.buckets_api().find_buckets()
        items = buckets.buckets if hasattr(buckets, "buckets") else []
        for b in items:
            if getattr(b, "name", None) == name:
                lines = [f"BUCKET {name}"]
                description = getattr(b, "description", None)
                if description:
                    lines.append(f"  description: {description}")
                rules = getattr(b, "retention_rules", None) or []
                if rules:
                    for rule in rules:
                        secs = getattr(rule, "every_seconds", 0) or 0
                        if secs:
                            lines.append(f"  retention: {secs}s")
                        else:
                            lines.append("  retention: infinite")
                else:
                    lines.append("  retention: infinite")
                return "\n".join(lines)
        raise ValueError(f"bucket not found: {name}")


# Per-source cap before ranking — bounds each name scan so one source can't
# crowd out the others. The final rank_object_matches result is trimmed to the
# caller's limit.
_SEARCH_SCAN_CAP = 200


class InfluxDBObjectSearchMixin:
    """Implements ``SupportsObjectSearch`` for InfluxDB.

    Scans bucket, task, and measurement names for a case-insensitive substring
    match, then defers ranking to the shared dialect-agnostic
    ``rank_object_matches``. Measurements are scanned only within the
    connection's default bucket via the Flux ``schema.measurements`` call —
    scanning every bucket would be O(buckets) extra Flux queries, so the
    cross-bucket case is intentionally omitted here. The native scans (the
    buckets/tasks client APIs + the Flux query) stay here; the ranking
    is identical across dialects. Relies on ``self._client`` / ``self._bucket``
    / ``self._org`` like the sibling mixins.
    """

    _bucket: str
    _org: str

    async def search_objects(self, query: str, limit: int = 50) -> list[DbObject]:
        q = query.lower()
        hits: list[DbObject] = []

        # Bucket names (skip InfluxDB's internal reserved buckets, matching the
        # object tree's bucket lister).
        try:
            buckets = self._client.buckets_api().find_buckets()
            items = buckets.buckets if hasattr(buckets, "buckets") else []
            scanned = 0
            for b in items:
                name = getattr(b, "name", None)
                if not name or name in _SYSTEM_BUCKETS or name.startswith("_"):
                    continue
                if q in name.lower():
                    hits.append(DbObject(name, "buckets", native_type="BUCKET"))
                    scanned += 1
                    if scanned >= _SEARCH_SCAN_CAP:
                        break
        except Exception as e:  # noqa: BLE001
            logger.warning(
                "[objects] buckets scan for search failed: %s", e, exc_info=True
            )

        # Task names — the tasks API may be unavailable on a token without
        # task-read scope; that is not fatal to search.
        try:
            tasks = self._client.tasks_api().find_tasks()
            scanned = 0
            for t in tasks or []:
                name = getattr(t, "name", None)
                if not name:
                    continue
                if q in name.lower():
                    hits.append(DbObject(name, "tasks", native_type="TASK"))
                    scanned += 1
                    if scanned >= _SEARCH_SCAN_CAP:
                        break
        except Exception as e:  # noqa: BLE001
            logger.warning(
                "[objects] tasks scan for search failed: %s", e, exc_info=True
            )

        # Measurement names in the connection's default bucket.
        try:
            bucket = self._bucket
            validate_identifier(bucket, "bucket name")
            flux = (
                f'import "influxdata/influxdb/schema"\n'
                f'schema.measurements(bucket: "{bucket}")'
            )
            tables = self._client.query_api().query(flux, org=self._org)
            scanned = 0
            for table in tables:
                for record in table.records:
                    name = record.get_value()
                    if not name:
                        continue
                    if q in name.lower():
                        hits.append(
                            DbObject(
                                name, "measurements", namespace=bucket,
                                native_type="MEASUREMENT",
                            )
                        )
                        scanned += 1
                        if scanned >= _SEARCH_SCAN_CAP:
                            break
                if scanned >= _SEARCH_SCAN_CAP:
                    break
        except Exception as e:  # noqa: BLE001
            logger.warning(
                "[objects] measurements scan for search failed: %s", e, exc_info=True
            )

        return rank_object_matches(query, hits)[:limit]
