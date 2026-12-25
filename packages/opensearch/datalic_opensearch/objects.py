"""OpenSearch object catalog — the search-engine ``SupportsObjectList`` impl.

OpenSearch is a SEARCH engine (a fork of Elasticsearch), so its taxonomy is
nothing like the relational set (tables/views/functions/sequences/triggers).
It exposes:

* **indices** — the document containers (an index IS the namespace; mappings
  are its children/fields),
* **aliases** — virtual names that point at one or more indices,
* **index templates** — templates that govern index creation by name pattern,
* **component templates** — reusable mapping/settings fragments composed into
  index templates,
* **ingest pipelines** — document-transform pipelines applied at index time,
* **data streams** — append-only time-series abstractions over backing indices.

There are no tables, views, procedures, triggers, or sequences in
OpenSearch; those categories are deliberately absent rather than empty.
OpenSearch is flat — there is no logical schema/database scope — so the
``namespace`` argument is ignored. All native client access lives here
(``indices.get``, ``indices.get_alias``, ``indices.get_index_template``,
``cluster.get_component_template``, ``ingest.get_pipeline``,
``indices.get_data_stream``) and never in the cross-dialect engine.
The ``opensearch-py`` client mirrors the Elasticsearch client for each of
these calls.

The category set is data the UI renders verbatim. An unknown category passed
to :meth:`list_objects` raises ``ValueError`` rather than
returning a misleading empty list.
"""

from __future__ import annotations

import json
import logging

from datalic_db_core import DbObject, ObjectCategory, rank_object_matches


logger = logging.getLogger(__name__)


# Ordered as the navigator tree should render them. OpenSearch is flat — no
# logical schema/database — so every category ignores the ``namespace`` arg.
# Only ``indices`` expand to children (their mapping fields).
#
# ``has_ddl`` marks the categories whose "definition" we can render as text:
# an index's mapping+settings JSON and an index template's body are the
# closest OpenSearch analogs to a relational CREATE. Aliases, component
# templates, ingest pipelines, and data streams have no standalone CREATE-like
# definition the object viewer renders, so they stay ``has_ddl=False``.
_CATEGORIES: list[ObjectCategory] = [
    ObjectCategory("indices", "Indices", "table", has_ddl=True, has_children=True, native_term="INDEX"),
    ObjectCategory("aliases", "Aliases", "link", has_ddl=False, has_children=False, native_term="ALIAS"),
    ObjectCategory("index_templates", "Index templates", "layers", has_ddl=True, has_children=False, native_term="INDEX TEMPLATE"),
    ObjectCategory("component_templates", "Component templates", "puzzle", has_ddl=False, has_children=False, native_term="COMPONENT TEMPLATE"),
    ObjectCategory("ingest_pipelines", "Ingest pipelines", "git-merge", has_ddl=False, has_children=False, native_term="PIPELINE"),
    ObjectCategory("data_streams", "Data streams", "git-commit", has_ddl=False, has_children=False, native_term="DATA STREAM"),
]

_CATEGORY_KEYS = frozenset(c.key for c in _CATEGORIES)


def _is_system(name: str) -> bool:
    """Hidden/system objects are dot-prefixed (``.kibana``, ``.opendistro``, …)."""
    return name.startswith(".")


class OpenSearchObjectListMixin:
    """Implements ``SupportsObjectList`` for OpenSearch.

    Relies on the host connector providing ``self._client`` (the
    ``AsyncOpenSearch`` client), exactly like the other connector methods.
    """

    async def list_object_categories(self) -> list[ObjectCategory]:
        return list(_CATEGORIES)

    async def list_objects(
        self, category: str, namespace: str | None = None
    ) -> list[DbObject]:
        # ``namespace`` is intentionally ignored — OpenSearch is flat
        # (an index IS the top-level identifier; there is no schema/database).
        if category not in _CATEGORY_KEYS:
            raise ValueError(f"unknown object category: {category}")

        if category == "indices":
            resp = await self._client.indices.get(index="*")
            names = sorted(name for name in resp.keys() if not _is_system(name))
            return [DbObject(name, "indices", native_type="INDEX") for name in names]

        if category == "aliases":
            resp = await self._client.indices.get_alias(index="*")
            # resp maps index -> {"aliases": {alias_name: {...}, ...}}. Collect
            # the distinct alias names across every index.
            alias_names: set[str] = set()
            for index_block in resp.values():
                for alias_name in (index_block or {}).get("aliases", {}):
                    if not _is_system(alias_name):
                        alias_names.add(alias_name)
            return [
                DbObject(name, "aliases", native_type="ALIAS")
                for name in sorted(alias_names)
            ]

        if category == "index_templates":
            resp = await self._client.indices.get_index_template()
            templates = resp.get("index_templates", [])
            names = sorted(
                t["name"] for t in templates
                if t.get("name") and not _is_system(t["name"])
            )
            return [
                DbObject(name, "index_templates", native_type="INDEX TEMPLATE")
                for name in names
            ]

        if category == "component_templates":
            resp = await self._client.cluster.get_component_template()
            templates = resp.get("component_templates", [])
            names = sorted(
                t["name"] for t in templates
                if t.get("name") and not _is_system(t["name"])
            )
            return [
                DbObject(name, "component_templates", native_type="COMPONENT TEMPLATE")
                for name in names
            ]

        if category == "ingest_pipelines":
            # The pipeline API returns a dict keyed by pipeline id; an empty
            # response means no pipelines defined.
            resp = await self._client.ingest.get_pipeline()
            names = sorted(name for name in resp.keys() if not _is_system(name))
            return [
                DbObject(name, "ingest_pipelines", native_type="PIPELINE")
                for name in names
            ]

        if category == "data_streams":
            resp = await self._client.indices.get_data_stream()
            streams = resp.get("data_streams", [])
            names = sorted(
                s["name"] for s in streams
                if s.get("name") and not _is_system(s["name"])
            )
            return [
                DbObject(name, "data_streams", native_type="DATA STREAM")
                for name in names
            ]

        # Every key in _CATEGORY_KEYS is handled above; reaching here means a
        # category was added to the list without a branch — fail loudly.
        raise ValueError(f"unhandled object category: {category}")


# Categories whose "definition" text get_object_ddl can render. OpenSearch
# has no SQL CREATE, so the closest analogs are an index's mapping+settings
# JSON and an index template's body — both rendered as pretty JSON. Anything
# outside this set (aliases, component templates, ingest pipelines, data
# streams) raises ValueError; each such category's ObjectCategory.has_ddl is
# False to match.
_DDL_CATEGORIES = frozenset({"indices", "index_templates"})


class OpenSearchObjectDDLMixin:
    """Implements ``SupportsObjectDDL`` for OpenSearch.

    OpenSearch is a search engine with no SQL DDL, so the "definition" of an
    object is its native configuration JSON: for an index, its ``settings`` and
    ``mappings`` (via ``indices.get``); for an index template, the stored
    template body (via ``indices.get_index_template``). Both are rendered as
    pretty-printed JSON — the closest analog to a CREATE statement. All native
    client access stays here, never in the cross-dialect engine.

    Relies on the host connector providing ``self._client`` (the
    ``AsyncOpenSearch`` client), exactly like the sibling mixins. A category
    this connection can't render DDL for (or doesn't recognize) raises
    ``ValueError`` *before* any client call; a missing object also
    raises ``ValueError``.
    """

    async def get_object_ddl(
        self, name: str, category: str, namespace: str | None = None
    ) -> str:
        # ``namespace`` is intentionally ignored — OpenSearch is flat (an
        # index/template name IS the top-level identifier). Reject before any
        # client call so a non-DDL/unknown category never hits the cluster.
        if category not in _DDL_CATEGORIES:
            raise ValueError(f"no DDL for object category: {category}")

        if category == "indices":
            resp = await self._client.indices.get(index=name)
            block = resp.get(name)
            if not block:
                raise ValueError(f"index not found: {name}")
            # Render only the definition-bearing parts (settings + mappings),
            # dropping volatile per-index bookkeeping like ``aliases`` so the
            # text reads like a recreate-able definition.
            definition = {
                "settings": block.get("settings", {}),
                "mappings": block.get("mappings", {}),
            }
            return json.dumps(definition, indent=2, sort_keys=True)

        if category == "index_templates":
            resp = await self._client.indices.get_index_template(name=name)
            templates = resp.get("index_templates", [])
            match = next(
                (t for t in templates if t.get("name") == name), None
            )
            if not match:
                raise ValueError(f"index template not found: {name}")
            # The stored template body lives under ``index_template``; fall
            # back to the whole entry if a future OpenSearch shape inlines it.
            body = match.get("index_template", match)
            return json.dumps(body, indent=2, sort_keys=True)

        # _DDL_CATEGORIES is fully covered above; a new entry without a branch
        # falls through to here — fail loudly rather than return "".
        raise ValueError(f"unhandled DDL category: {category}")


# Per-source cap before ranking — bounds each name scan so one source can't
# crowd out the others or blow up the response on a cluster with thousands of
# indices. The final rank_object_matches result is trimmed to the caller's
# limit.
_SEARCH_SCAN_CAP = 200


class OpenSearchObjectSearchMixin:
    """Implements ``SupportsObjectSearch`` for OpenSearch.

    OpenSearch objects are identified by name with no SQL catalog to scan,
    so search is a case-insensitive substring match over index, alias, and
    index-template *names* gathered from the cat/get APIs, then ranked by the
    shared dialect-agnostic ``rank_object_matches``. The set of catalogs
    scanned is the dialect-specific part and stays here; the
    ranking is identical across dialects.

    Relies on the host connector providing ``self._client`` like the sibling
    mixins. Dot-prefixed system objects are skipped, matching the object-list
    behavior.
    """

    async def search_objects(self, query: str, limit: int = 50) -> list[DbObject]:
        q = query.lower()

        def _keep(name: str) -> bool:
            return bool(name) and not _is_system(name) and q in name.lower()

        hits: list[DbObject] = []

        # Indices.
        index_resp = await self._client.indices.get(index="*")
        index_names = sorted(n for n in index_resp.keys() if _keep(n))
        for name in index_names[:_SEARCH_SCAN_CAP]:
            hits.append(DbObject(name, "indices", native_type="INDEX"))

        # Aliases (distinct names across every index).
        alias_resp = await self._client.indices.get_alias(index="*")
        alias_names: set[str] = set()
        for index_block in alias_resp.values():
            for alias_name in (index_block or {}).get("aliases", {}):
                if _keep(alias_name):
                    alias_names.add(alias_name)
        for name in sorted(alias_names)[:_SEARCH_SCAN_CAP]:
            hits.append(DbObject(name, "aliases", native_type="ALIAS"))

        # Index templates.
        tmpl_resp = await self._client.indices.get_index_template()
        tmpl_names = sorted(
            t["name"] for t in tmpl_resp.get("index_templates", [])
            if t.get("name") and _keep(t["name"])
        )
        for name in tmpl_names[:_SEARCH_SCAN_CAP]:
            hits.append(DbObject(name, "index_templates", native_type="INDEX TEMPLATE"))

        return rank_object_matches(query, hits)[:limit]
