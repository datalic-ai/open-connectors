"""DeltaConnector — read-only SQL over Delta Lake tables.

Config::

    {
        "tables": {"orders": "s3://lake/delta/orders"},   # name → table URI, or a list
        "root": "s3://lake/delta/",       # and/or: discover every table under a root
        "storage": {                      # object-store provider format
            "access_key_id": "...", "secret_access_key": "...",
            "endpoint": "...", "region": "...",
        },
        "query_timeout_seconds": 120,
    }

Each table is a view over ``delta_scan('<uri>')``. The DuckDB sandbox and
the read guard allow exactly the tables' locations. Native introspection
(deltalake): versions / history, partition columns, file stats, reading
a past version.
"""

from __future__ import annotations

import asyncio
import logging
import os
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
from datalic_objectstore.lake_storage import lake_storage, location_root
from datalic_objectstore.providers import make_provider, provider_for_scheme

from datalic_delta.authoring import AUTHORING_GUIDANCE
from datalic_delta.read_guard import FAMILIES

logger = logging.getLogger(__name__)

_LOG_DIR = "_delta_log"


def deltalake_storage_options(uri: str, storage: dict[str, Any]) -> dict[str, str]:
    """delta-rs ``storage_options`` for ``uri`` from provider-format credentials."""
    scheme = uri.split("://", 1)[0].lower() if "://" in uri else "file"
    opts: dict[str, str] = {}
    if scheme == "file":
        return opts
    provider = provider_for_scheme(scheme)
    if provider == "s3":
        if storage.get("access_key_id"):
            opts["AWS_ACCESS_KEY_ID"] = str(storage["access_key_id"])
            opts["AWS_SECRET_ACCESS_KEY"] = str(storage.get("secret_access_key") or "")
        if storage.get("session_token"):
            opts["AWS_SESSION_TOKEN"] = str(storage["session_token"])
        opts["AWS_REGION"] = str(storage.get("region") or "us-east-1")
        endpoint = storage.get("endpoint")
        if endpoint:
            text = str(endpoint)
            if "://" not in text:
                text = f"{'https' if storage.get('use_ssl', True) else 'http'}://{text}"
            opts["AWS_ENDPOINT_URL"] = text
            if text.startswith("http://"):
                opts["AWS_ALLOW_HTTP"] = "true"
            if (storage.get("url_style") or "path") == "path":
                opts["AWS_VIRTUAL_HOSTED_STYLE_REQUEST"] = "false"
    elif provider == "gcs":
        if storage.get("service_account_file"):
            opts["GOOGLE_SERVICE_ACCOUNT"] = str(storage["service_account_file"])
        if storage.get("service_account_info"):
            import json

            opts["GOOGLE_SERVICE_ACCOUNT_KEY"] = json.dumps(storage["service_account_info"])
    elif provider == "azure":
        if storage.get("account_name"):
            opts["AZURE_STORAGE_ACCOUNT_NAME"] = str(storage["account_name"])
        if storage.get("sas_token"):
            opts["AZURE_STORAGE_SAS_TOKEN"] = str(storage["sas_token"]).lstrip("?")
        if storage.get("endpoint"):
            opts["AZURE_STORAGE_ENDPOINT"] = str(storage["endpoint"])
            if str(storage["endpoint"]).startswith("http://"):
                opts["AZURE_STORAGE_ALLOW_HTTP"] = "true"
    else:  # pragma: no cover — provider_for_scheme raises for unknown schemes
        raise ValueError(f"unknown provider {provider!r}")
    return opts


def _ms_to_iso(ms: Any) -> str | None:
    try:
        return datetime.fromtimestamp(int(ms) / 1000, tz=UTC).isoformat()
    except (TypeError, ValueError):
        return None


class DeltaConnector(ScopedFileConnector):
    """Read-only DuckDB SQL over configured / discovered Delta tables."""

    database_type = "delta"
    families = FAMILIES
    authoring_guidance = AUTHORING_GUIDANCE

    def __init__(self, config: dict[str, Any]) -> None:
        super().__init__(config)
        if not self.config.get("tables") and not self.config.get("root"):
            raise ValueError("delta connection needs 'tables' (name → URI) or 'root'")
        self._storage = dict(self.config.get("storage") or {})

    # -- discovery -----------------------------------------------------------

    def _table_uris(self) -> list[tuple[str, str]]:
        tables = self.config.get("tables") or {}
        out: list[tuple[str, str]] = []
        if isinstance(tables, dict):
            out.extend((str(n), str(u).rstrip("/")) for n, u in tables.items())
        elif isinstance(tables, (list, tuple)):
            out.extend((str(u).rstrip("/").rsplit("/", 1)[-1], str(u).rstrip("/")) for u in tables)
        else:
            raise ValueError("'tables' must be a mapping of name → URI or a list of URIs")
        if self.config.get("root"):
            known = {u for _, u in out}
            for uri in self._discover_under(str(self.config["root"])):
                if uri not in known:
                    out.append((uri.rsplit("/", 1)[-1], uri))
        return out

    def _discover_under(self, root: str) -> list[str]:
        """Table URIs (directories holding ``_delta_log``) under ``root``."""
        found: set[str] = set()
        if "://" not in root or root.lower().startswith("file://"):
            base = location_root(root)
            for dirpath, dirnames, _ in os.walk(base, followlinks=False):
                if _LOG_DIR in dirnames:
                    found.add(dirpath.rstrip("/"))
                    dirnames[:] = []
                else:
                    dirnames[:] = [d for d in dirnames if not d.startswith((".", "_"))]
            return sorted(found)
        url = location_root(root)
        scheme, rest = url.split("://", 1)
        bucket, _, prefix = rest.partition("/")
        provider = make_provider(provider_for_scheme(scheme), {**self._storage, "roots": [url]})
        for obj in provider.list_objects(bucket, prefix, max_keys=int(
                self.config.get("max_files", 100000))):
            if f"/{_LOG_DIR}/" in f"/{obj.key}":
                table_key = f"/{obj.key}".split(f"/{_LOG_DIR}/", 1)[0].lstrip("/")
                found.add(f"{scheme}://{bucket}/{table_key}".rstrip("/"))
        return sorted(found)

    def _open_table(self, uri: str, version: int | None = None) -> Any:
        from deltalake import DeltaTable

        return DeltaTable(
            uri, version=version,
            storage_options=deltalake_storage_options(uri, self._storage) or None,
        )

    def _discover(self) -> list[Dataset]:
        import pyarrow as pa

        datasets: list[Dataset] = []
        for name, uri in self._table_uris():
            try:
                dt = self._open_table(uri)
            except Exception as e:  # one broken table must not hide the rest
                logger.warning("[DeltaConnector] cannot open %s: %s", uri, e)
                continue
            adds = pa.table(dt.get_add_actions(flatten=True))
            cols = adds.column_names
            rows = sum(v or 0 for v in adds.column("num_records").to_pylist()) \
                if "num_records" in cols else None
            size = sum(v or 0 for v in adds.column("size_bytes").to_pylist()) \
                if "size_bytes" in cols else None
            meta = dt.metadata()
            path = location_root(uri) if "://" not in uri or uri.startswith("file://") else uri
            datasets.append(Dataset(
                name=sanitize_name(name),
                source_sql=f"delta_scan({quote_literal(path)})",
                kind="delta",
                format="delta",
                location=path,
                count_is_cheap=True,
                meta={
                    "uri": uri,
                    "version": dt.version(),
                    "partition_columns": list(meta.partition_columns),
                    "row_count": rows,
                    "size_bytes": size,
                    "file_count": adds.num_rows,
                    "table_name": meta.name,
                    "description": meta.description,
                    "created": _ms_to_iso(meta.created_time),
                },
            ))
        for ds, n in zip(datasets, unique_names([d.name for d in datasets])):
            ds.name = n
        return datasets

    def _engine_settings(self, datasets: list[Dataset]) -> EngineSettings:
        lake = lake_storage([d.location for d in datasets], self._storage)
        return EngineSettings(
            scope=lake.scope,
            extensions=("delta",) + tuple(e for e in lake.extensions if e != "delta"),
            setup_sql=lake.setup_sql,
            fsspec_filesystems=lake.filesystems,
            memory_limit=self.config.get("memory_limit"),
            threads=self.config.get("threads"),
            extension_directory=self.config.get("extension_directory"),
        )

    # -- native introspection ---------------------------------------------

    async def list_versions(self, table: str, limit: int | None = None) -> list[dict[str, Any]]:
        """Commit history of ``table``, newest first: version, time, operation."""
        await self.connect()
        ds = self._dataset(table)

        def _run() -> list[dict[str, Any]]:
            history = self._open_table(ds.meta["uri"]).history(limit)
            return [
                {
                    "version": h.get("version"),
                    "timestamp": _ms_to_iso(h.get("timestamp")),
                    "operation": h.get("operation"),
                    "operation_parameters": h.get("operationParameters"),
                    "operation_metrics": h.get("operationMetrics"),
                }
                for h in history
            ]

        return await asyncio.to_thread(_run)

    async def get_partition_columns(self, table: str) -> list[str]:
        """Partition columns of ``table``."""
        await self.connect()
        return list(self._dataset(table).meta["partition_columns"])

    async def list_table_files(self, table: str) -> list[dict[str, Any]]:
        """Active data files of ``table``: path, size, records, partition values."""
        await self.connect()
        ds = self._dataset(table)

        def _run() -> list[dict[str, Any]]:
            import pyarrow as pa

            adds = pa.table(self._open_table(ds.meta["uri"]).get_add_actions(flatten=True))
            out = []
            for row in adds.to_pylist():
                out.append({
                    "path": row.get("path"),
                    "size_bytes": row.get("size_bytes"),
                    "num_records": row.get("num_records"),
                    "partition": {k.split(".", 1)[1]: v for k, v in row.items()
                                  if k.startswith("partition.")},
                })
            return out

        return await asyncio.to_thread(_run)

    async def read_version(self, table: str, version: int, max_rows: int = 1000) -> QueryResponse:
        """Rows of ``table`` as of ``version`` (time travel)."""
        await self.connect()
        if isinstance(version, bool) or not isinstance(version, int):
            raise ValueError("version must be an integer")
        ds = self._dataset(table)
        return await self.execute(
            f"SELECT * FROM delta_scan({quote_literal(ds.location)}, version = {int(version)})",
            max_rows=max_rows,
        )


__all__ = ["DeltaConnector", "deltalake_storage_options"]
