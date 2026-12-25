"""Storage access for lake-table connectors (Iceberg, Delta).

A lake connector learns its tables' locations from a catalog / log, then
needs DuckDB to read exactly those locations and nothing else. This turns
``(table locations, storage credentials)`` into a :class:`PathScope` plus
the engine setup (extensions, secrets, filesystems), reusing the
object-store providers so the S3 / GCS / Azure credential handling exists
once.
"""

from __future__ import annotations

from dataclasses import dataclass
from typing import Any

from datalic_duckdb.scoped import PathScope
from datalic_duckdb.scoped.path_scope import parse_remote_root

from datalic_objectstore.providers import make_provider, provider_for_scheme


@dataclass
class LakeStorage:
    """Scope + DuckDB setup for a set of lake-table locations."""

    scope: PathScope
    extensions: tuple[str, ...]
    setup_sql: tuple[str, ...]
    filesystems: tuple[Any, ...]


def location_root(location: str) -> str:
    """A table location as a root: local path, or ``scheme://bucket/prefix/``."""
    text = location.strip()
    if text.lower().startswith("file://"):
        text = text[len("file://"):]
    if "://" not in text:
        return text.rstrip("/") or "/"
    return parse_remote_root(text).url


def lake_storage(locations: list[str], storage: dict[str, Any] | None) -> LakeStorage:
    """Build the scope and engine setup that can read exactly ``locations``.

    ``storage`` holds the credentials in the object-store provider format
    (``access_key_id`` / ``endpoint`` / ``service_account_info`` /
    ``sas_token`` ...). Locations on different stores each get their
    provider's setup; one provider per scheme.
    """
    storage = dict(storage or {})
    local: list[str] = []
    remote_by_provider: dict[str, list[str]] = {}
    for loc in locations:
        root = location_root(loc)
        if "://" not in root:
            local.append(root)
            continue
        provider = provider_for_scheme(root.split("://", 1)[0])
        remote_by_provider.setdefault(provider, []).append(root)

    extensions: list[str] = []
    setup: list[str] = []
    filesystems: list[Any] = []
    remote_roots = []
    for provider_name, roots in sorted(remote_by_provider.items()):
        provider = make_provider(provider_name, {**storage, "roots": sorted(set(roots))})
        ext, stmts, fss = provider.duckdb_setup()
        extensions.extend(e for e in ext if e not in extensions)
        setup.extend(stmts)
        filesystems.extend(fss)
        remote_roots.extend(provider.roots)
    local_scope = PathScope.from_roots(sorted(set(local))) if local else PathScope()
    scope = PathScope(
        local_roots=local_scope.local_roots,
        local_spellings=local_scope.local_spellings,
        remote_roots=tuple(remote_roots),
    )
    return LakeStorage(scope, tuple(extensions), tuple(setup), tuple(filesystems))


__all__ = ["LakeStorage", "lake_storage", "location_root"]
