"""IcebergConnector — read-only SQL over Apache Iceberg tables.

Config::

    {
        "catalog": {                      # passed to pyiceberg.load_catalog
            "name": "default",            # catalog name (SQL catalogs key rows by it)
            "type": "rest",               # rest | glue | hive | sql
            "uri": "https://catalog.example.com",
            "warehouse": "s3://lake/warehouse",
            # ...any other pyiceberg catalog property (token, credential, s3.*)
        },
        "namespaces": ["retail"],         # optional allowlist (default: all)
        "storage": {                      # how DuckDB reads the data files;
            "access_key_id": "...",       # object-store provider format.
            "secret_access_key": "...",   # Default: derived from the catalog's
            "endpoint": "...",            # s3.* properties.
        },
        "max_tables": 1000,
        "query_timeout_seconds": 120,
    }

Each table is a view over ``iceberg_scan('<current metadata file>')``. The
DuckDB sandbox and the read guard allow exactly the tables' locations.
Native introspection: namespaces, snapshots, partition spec, properties,
and reading a past snapshot.
"""

from __future__ import annotations

import asyncio
import logging
from datetime import UTC, datetime
from typing import Any

from datalic_db_core import QueryResponse
from datalic_duckdb.scoped import (
    Dataset,
    EngineSettings,
    ScopedFileConnector,
    quote_literal,
    sanitize_name,
    unique_names,
)
from datalic_objectstore.lake_storage import lake_storage

from datalic_iceberg.authoring import AUTHORING_GUIDANCE
from datalic_iceberg.read_guard import FAMILIES

logger = logging.getLogger(__name__)

# pyiceberg S3 property → object-store provider storage key.
_S3_PROPERTY_MAP: dict[str, str] = {
    "s3.endpoint": "endpoint",
    "s3.access-key-id": "access_key_id",
    "s3.secret-access-key": "secret_access_key",
    "s3.session-token": "session_token",
    "s3.region": "region",
}


def storage_from_catalog_properties(props: dict[str, Any]) -> dict[str, Any]:
    """Object-store storage config derived from a catalog's ``s3.*`` properties."""
    out = {dst: props[src] for src, dst in _S3_PROPERTY_MAP.items() if props.get(src)}
    if str(props.get("s3.path-style-access", "")).lower() == "true":
        out["url_style"] = "path"
    return out


def _ms_to_iso(ms: int | None) -> str | None:
    if ms is None:
        return None
    return datetime.fromtimestamp(ms / 1000, tz=UTC).isoformat()


def _int_or_none(value: Any) -> int | None:
    try:
        return int(value) if value is not None else None
    except (TypeError, ValueError):
        return None


class IcebergConnector(ScopedFileConnector):
    """Read-only DuckDB SQL over the tables of one Iceberg catalog."""

    database_type = "iceberg"
    families = FAMILIES
    authoring_guidance = AUTHORING_GUIDANCE

    def __init__(self, config: dict[str, Any]) -> None:
        super().__init__(config)
        props = self.config.get("catalog")
        if not isinstance(props, dict) or not props:
            raise ValueError("iceberg connection needs 'catalog' (pyiceberg catalog properties)")
        catalog_type = str(props.get("type", "rest")).lower()
        if catalog_type not in ("rest", "glue", "hive", "sql"):
            raise ValueError(
                f"unknown iceberg catalog type: {catalog_type!r} (expected rest, glue, hive or sql)"
            )
        props = dict(props)
        # The catalog name matters: a SQL catalog stores it in every row, so
        # the same database holds different tables under different names.
        self._catalog_name = str(props.pop("name", None) or "default")
        self._catalog_props = {**props, "type": catalog_type}
        self._catalog_obj: Any = None

    # -- catalog -----------------------------------------------------------

    def _catalog(self) -> Any:
        if self._catalog_obj is None:
            from pyiceberg.catalog import load_catalog

            self._catalog_obj = load_catalog(self._catalog_name, **self._catalog_props)
        return self._catalog_obj

    def _namespaces(self) -> list[tuple[str, ...]]:
        wanted = self.config.get("namespaces")
        if wanted:
            return [tuple(str(n).split(".")) for n in wanted]
        out: list[tuple[str, ...]] = []
        pending = [()]
        while pending:
            parent = pending.pop()
            for ns in self._catalog().list_namespaces(parent) if parent else \
                    self._catalog().list_namespaces():
                ns = tuple(ns)
                if ns in out:
                    continue
                out.append(ns)
                pending.append(ns)
        return sorted(out)

    def _discover(self) -> list[Dataset]:
        catalog = self._catalog()
        max_tables = int(self.config.get("max_tables", 1000))
        datasets: list[Dataset] = []
        for ns in self._namespaces():
            for ident in catalog.list_tables(ns):
                if len(datasets) >= max_tables:
                    logger.warning("[IcebergConnector] more than %d tables; truncated", max_tables)
                    break
                ident = tuple(ident)
                try:
                    table = catalog.load_table(ident)
                except Exception as e:  # one broken table must not hide the rest
                    logger.warning("[IcebergConnector] cannot load %s: %s", ".".join(ident), e)
                    continue
                datasets.append(self._dataset_for(ident, table))
        for ds, name in zip(datasets, unique_names([d.name for d in datasets])):
            ds.name = name
        return datasets

    def _dataset_for(self, ident: tuple[str, ...], table: Any) -> Dataset:
        snap = table.current_snapshot()
        summary = dict(snap.summary.additional_properties) if snap and snap.summary else {}
        spec = table.spec()
        return Dataset(
            name=sanitize_name(ident[-1]),
            source_sql=f"iceberg_scan({quote_literal(table.metadata_location)})",
            kind="iceberg",
            format="iceberg",
            location=table.location(),
            count_is_cheap=True,
            meta={
                "identifier": ".".join(ident),
                "namespace": ".".join(ident[:-1]),
                "metadata_location": table.metadata_location,
                "format_version": table.metadata.format_version,
                "snapshot_id": snap.snapshot_id if snap else None,
                "snapshot_count": len(table.snapshots()),
                "row_count": _int_or_none(summary.get("total-records")) if snap else 0,
                "size_bytes": _int_or_none(summary.get("total-files-size")) if snap else 0,
                "file_count": _int_or_none(summary.get("total-data-files")) if snap else 0,
                "modified": _ms_to_iso(snap.timestamp_ms) if snap else None,
                "partition_fields": [
                    {"name": f.name, "source_id": f.source_id, "transform": str(f.transform)}
                    for f in spec.fields
                ],
            },
        )

    def _engine_settings(self, datasets: list[Dataset]) -> EngineSettings:
        storage = self.config.get("storage") or storage_from_catalog_properties(
            self._catalog_props
        )
        lake = lake_storage([d.location for d in datasets], storage)
        return EngineSettings(
            scope=lake.scope,
            extensions=("iceberg",) + tuple(e for e in lake.extensions if e != "iceberg"),
            setup_sql=lake.setup_sql,
            fsspec_filesystems=lake.filesystems,
            memory_limit=self.config.get("memory_limit"),
            threads=self.config.get("threads"),
            extension_directory=self.config.get("extension_directory"),
        )

    def _database_label(self) -> str:
        return str(self.config.get("name") or self._catalog_props.get("uri") or "iceberg")

    # -- native introspection ---------------------------------------------

    def _load(self, table: str) -> Any:
        ds = self._dataset(table)
        return self._catalog().load_table(tuple(ds.meta["identifier"].split(".")))

    async def list_namespaces(self) -> list[str]:
        """Namespaces in the catalog (or the configured allowlist)."""
        return [".".join(ns) for ns in await asyncio.to_thread(self._namespaces)]

    async def list_snapshots(self, table: str) -> list[dict[str, Any]]:
        """Every snapshot of ``table``: id, parent, time, operation, summary."""
        await self.connect()

        def _run() -> list[dict[str, Any]]:
            t = self._load(table)
            current = t.current_snapshot()
            out = []
            for s in t.snapshots():
                summary = dict(s.summary.additional_properties) if s.summary else {}
                out.append({
                    "snapshot_id": s.snapshot_id,
                    "parent_snapshot_id": s.parent_snapshot_id,
                    "timestamp": _ms_to_iso(s.timestamp_ms),
                    "operation": str(s.summary.operation.value) if s.summary else None,
                    "is_current": bool(current and s.snapshot_id == current.snapshot_id),
                    "total_records": _int_or_none(summary.get("total-records")),
                    "summary": summary,
                })
            return out

        return await asyncio.to_thread(_run)

    async def get_partition_spec(self, table: str) -> list[dict[str, Any]]:
        """The current partition spec: field name, source column, transform."""
        await self.connect()

        def _run() -> list[dict[str, Any]]:
            t = self._load(table)
            schema = t.schema()
            return [
                {"name": f.name, "source_column": schema.find_column_name(f.source_id),
                 "transform": str(f.transform)}
                for f in t.spec().fields
            ]

        return await asyncio.to_thread(_run)

    async def get_table_properties(self, table: str) -> dict[str, str]:
        """Iceberg table properties."""
        await self.connect()
        return await asyncio.to_thread(lambda: dict(self._load(table).properties))

    async def read_snapshot(
        self, table: str, snapshot_id: int, max_rows: int = 1000,
    ) -> QueryResponse:
        """Rows of ``table`` as of ``snapshot_id`` (time travel)."""
        await self.connect()
        if isinstance(snapshot_id, bool) or not isinstance(snapshot_id, int):
            raise ValueError("snapshot_id must be an integer")
        ds = self._dataset(table)
        return await self.execute(
            f"SELECT * FROM iceberg_scan({quote_literal(ds.meta['metadata_location'])}, "
            f"snapshot_from_id = {int(snapshot_id)})",
            max_rows=max_rows,
        )


__all__ = ["IcebergConnector", "storage_from_catalog_properties"]
