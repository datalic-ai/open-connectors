"""ObjectStoreConnector — read-only SQL over files in S3 / GCS / Azure Blob.

Config (``objectstore`` key; the ``s3`` / ``gcs`` / ``azureblob`` keys fix
``provider``)::

    {
        "provider": "s3",                  # s3 | gcs | azure
        "bucket": "lake", "prefix": "retail/",   # or "roots": ["s3://lake/retail/"]
        # S3 / MinIO / R2: region, endpoint, url_style, use_ssl,
        #   access_key_id, secret_access_key, session_token
        # GCS: service_account_info | service_account_file | token | anonymous,
        #   project, endpoint (emulator)
        # Azure: account_name + sas_token | connection_string, endpoint
        "max_files": 10000,
        "query_timeout_seconds": 120,
        "memory_limit": "2GB",
    }

Every recognised file under a root becomes a table; a Hive-partitioned
folder becomes one table. Native listing (buckets, prefixes, objects with
size / mtime) goes through the provider SDK and is limited to the roots.
"""

from __future__ import annotations

import asyncio
import logging
from typing import Any

from datalic_duckdb.scoped import (
    Dataset,
    EngineSettings,
    FileEntry,
    ScopedFileConnector,
    detect_format,
    plan_datasets,
    unique_names,
)

from datalic_objectstore.authoring import AUTHORING_GUIDANCE
from datalic_objectstore.providers import (
    PROVIDER_AZURE,
    PROVIDER_GCS,
    PROVIDER_S3,
    SCHEME_BY_PROVIDER,
    Provider,
    make_provider,
)
from datalic_objectstore.read_guard import FAMILIES

logger = logging.getLogger(__name__)


class ObjectStoreConnector(ScopedFileConnector):
    """Read-only DuckDB SQL over the files under configured bucket roots."""

    database_type = "objectstore"
    families = FAMILIES
    authoring_guidance = AUTHORING_GUIDANCE
    #: Set by the fixed-provider subclasses; None = read ``config["provider"]``.
    fixed_provider: str | None = None

    def __init__(self, config: dict[str, Any]) -> None:
        super().__init__(config)
        name = self.fixed_provider or self.config.get("provider")
        if not name:
            raise ValueError("objectstore connection needs 'provider' (s3, gcs or azure)")
        self.provider: Provider = make_provider(name, self.config)

    def _engine_settings(self, datasets: list[Dataset]) -> EngineSettings:
        extensions, setup_sql, filesystems = self.provider.duckdb_setup()
        if any(d.format == "xlsx" for d in datasets):
            extensions = tuple(extensions) + ("excel",)
        return EngineSettings(
            scope=self.provider.scope,
            extensions=tuple(extensions),
            setup_sql=tuple(setup_sql),
            fsspec_filesystems=tuple(filesystems),
            memory_limit=self.config.get("memory_limit"),
            threads=self.config.get("threads"),
            extension_directory=self.config.get("extension_directory"),
        )

    def _discover(self) -> list[Dataset]:
        datasets: list[Dataset] = []
        max_files = int(self.config.get("max_files", 10000))
        for root in self.provider.roots:
            objects = self.provider.list_objects(root.bucket, root.prefix, max_keys=max_files)
            files = [
                FileEntry(o.key[len(root.prefix):], o.size, o.modified)
                for o in objects if o.key.startswith(root.prefix)
            ]
            plan = plan_datasets(f"{root.scheme}://{root.bucket}/{root.prefix}", files)
            datasets.extend(plan.datasets)
        for ds, name in zip(datasets, unique_names([d.name for d in datasets])):
            ds.name = name
        return datasets

    def _database_label(self) -> str:
        return str(self.config.get("name") or ", ".join(r.url for r in self.provider.roots))

    # -- native introspection ---------------------------------------------

    async def list_roots(self) -> list[str]:
        """The configured ``scheme://bucket/prefix/`` roots."""
        return [r.url for r in self.provider.roots]

    async def list_buckets(self) -> list[dict[str, Any]]:
        """Buckets the credentials can see, flagged with whether a root is in them.

        Needs list-buckets permission; a scoped read-only credential often
        lacks it, in which case only the configured buckets are returned.
        """
        configured = sorted({r.bucket for r in self.provider.roots})
        try:
            visible = await asyncio.to_thread(self.provider.list_buckets)
        except Exception as e:
            logger.warning("[ObjectStoreConnector.list_buckets] cannot list buckets "
                           "(returning configured ones): %s", e)
            visible = configured
        return [{"name": b, "in_scope": b in configured} for b in sorted(set(visible) | set(configured))]

    async def list_prefixes(self, bucket: str, prefix: str = "") -> list[str]:
        """Immediate sub-folders of ``bucket/prefix`` (inside the roots only)."""
        self._check_listing(bucket, prefix)
        return await asyncio.to_thread(self.provider.list_prefixes, bucket, prefix)

    async def list_files(
        self, bucket: str | None = None, prefix: str | None = None, recursive: bool = True,
    ) -> list[dict[str, Any]]:
        """Objects under ``bucket/prefix`` (default: every root) with size, mtime, format."""
        targets = (
            [(bucket, prefix or "")] if bucket is not None
            else [(r.bucket, r.prefix) for r in self.provider.roots]
        )
        out: list[dict[str, Any]] = []
        scheme = SCHEME_BY_PROVIDER[self.provider.name]
        for b, p in targets:
            self._check_listing(b, p)
            objs = await asyncio.to_thread(
                self.provider.list_objects, b, p, recursive=recursive,
                max_keys=int(self.config.get("max_files", 10000)),
            )
            out.extend({
                "url": f"{scheme}://{b}/{o.key}", "bucket": b, "key": o.key,
                "size_bytes": o.size, "modified": o.modified, "format": detect_format(o.key),
            } for o in objs)
        return out

    def _check_listing(self, bucket: str, prefix: str) -> None:
        scheme = SCHEME_BY_PROVIDER[self.provider.name]
        self.provider.scope.check(f"{scheme}://{bucket}/{prefix}")


class S3Connector(ObjectStoreConnector):
    """``s3`` key: Amazon S3 and S3-compatible stores (MinIO, R2, ...)."""

    database_type = "s3"
    fixed_provider = PROVIDER_S3


class GCSConnector(ObjectStoreConnector):
    """``gcs`` key: Google Cloud Storage."""

    database_type = "gcs"
    fixed_provider = PROVIDER_GCS


class AzureBlobConnector(ObjectStoreConnector):
    """``azureblob`` key: Azure Blob Storage."""

    database_type = "azureblob"
    fixed_provider = PROVIDER_AZURE


__all__ = ["AzureBlobConnector", "GCSConnector", "ObjectStoreConnector", "S3Connector"]
