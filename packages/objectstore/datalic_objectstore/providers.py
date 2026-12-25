"""Object-store providers: S3 (and S3-compatible: MinIO, R2, ...), GCS, Azure Blob.

Each provider knows three things about its store:

* its roots — the ``scheme://bucket/prefix/`` locations this connection may
  read (the path allowlist the read guard and the DuckDB sandbox enforce);
* how DuckDB reaches it — extensions + ``CREATE SECRET`` statements (S3,
  Azure: DuckDB's native filesystems, sandboxed with
  ``allowed_directories``) or an fsspec filesystem (GCS: ``gcsfs``, with every
  native DuckDB filesystem disabled and the filesystem itself refusing
  out-of-scope paths);
* how to list it natively — buckets, prefixes ("folders") and objects with
  size and modification time, through the provider's own SDK.

Credentials are never logged. Every SDK is imported lazily, so installing
the package for one provider does not require the others.
"""

from __future__ import annotations

import logging
from collections.abc import Callable
from dataclasses import dataclass
from datetime import datetime
from typing import Any

from datalic_duckdb.scoped import PathScope, RemoteRoot, quote_literal
from datalic_duckdb.scoped.path_scope import parse_remote_root

logger = logging.getLogger(__name__)

PROVIDER_S3 = "s3"
PROVIDER_GCS = "gcs"
PROVIDER_AZURE = "azure"
PROVIDERS: tuple[str, ...] = (PROVIDER_S3, PROVIDER_GCS, PROVIDER_AZURE)

#: URL scheme each provider's paths use in SQL.
SCHEME_BY_PROVIDER: dict[str, str] = {
    PROVIDER_S3: "s3",
    PROVIDER_GCS: "gs",
    PROVIDER_AZURE: "az",
}


@dataclass(frozen=True)
class ObjectInfo:
    """One listed object."""

    key: str
    size: int | None = None
    modified: str | None = None  # ISO 8601


def _iso(value: Any) -> str | None:
    if value is None:
        return None
    if isinstance(value, datetime):
        return value.isoformat()
    return str(value)


def configured_roots(config: dict[str, Any], provider: str) -> list[RemoteRoot]:
    """Roots from ``roots`` (URLs) or the ``bucket`` + ``prefix`` shorthand."""
    scheme = SCHEME_BY_PROVIDER[provider]
    raw = config.get("roots")
    if isinstance(raw, str):
        raw = [raw]
    if not raw:
        bucket = config.get("bucket") or config.get("container")
        if not bucket:
            raise ValueError(
                f"{provider} connection needs 'bucket' (+ optional 'prefix') or 'roots'"
            )
        prefix = str(config.get("prefix") or "").strip("/")
        raw = [f"{scheme}://{bucket}/{prefix}"]
    roots = [parse_remote_root(r) for r in raw]
    for root in roots:
        if root.scheme not in _schemes_for(provider):
            raise ValueError(
                f"root {root.url!r} does not use the {provider} scheme ({scheme}://)"
            )
    return roots


class Provider:
    """Base: roots, DuckDB access, native listing. Subclasses fill the I/O."""

    name: str = ""
    extensions: tuple[str, ...] = ()

    def __init__(self, config: dict[str, Any]) -> None:
        self.config = config
        self.roots = configured_roots(config, self.name)

    @property
    def scope(self) -> PathScope:
        """The path allowlist for this connection."""
        return PathScope(remote_roots=tuple(self.roots))

    def duckdb_setup(self) -> tuple[tuple[str, ...], tuple[str, ...], tuple[Any, ...]]:
        """(extensions, setup statements, fsspec filesystems) for the engine."""
        raise NotImplementedError

    def list_buckets(self) -> list[str]:
        """Buckets / containers the credentials can see."""
        raise NotImplementedError

    def list_objects(
        self, bucket: str, prefix: str, *, recursive: bool = True, max_keys: int = 10000,
    ) -> list[ObjectInfo]:
        """Objects under ``bucket/prefix`` (keys are full object keys)."""
        raise NotImplementedError

    def list_prefixes(self, bucket: str, prefix: str) -> list[str]:
        """Immediate sub-"folders" of ``bucket/prefix`` (each ends with ``/``)."""
        raise NotImplementedError

    def check_listing_scope(self, bucket: str, prefix: str) -> None:
        """Refuse listing outside the roots (listing reveals object names)."""
        url = f"{SCHEME_BY_PROVIDER[self.name]}://{bucket}/{prefix}"
        self.scope.check(url)


def _schemes_for(provider: str) -> frozenset[str]:
    return {
        PROVIDER_S3: frozenset({"s3"}),
        PROVIDER_GCS: frozenset({"gs", "gcs"}),
        PROVIDER_AZURE: frozenset({"az", "azure"}),
    }[provider]


# ---------------------------------------------------------------------------
# S3 and S3-compatible stores
# ---------------------------------------------------------------------------


class S3Provider(Provider):
    """Amazon S3 and S3-compatible stores (MinIO, Cloudflare R2, Ceph, ...).

    Config: ``region``, ``endpoint`` (``host:port`` or a URL — set for any
    non-AWS store), ``url_style`` (``path`` for MinIO), ``use_ssl``,
    ``access_key_id`` / ``secret_access_key`` / ``session_token``. With no
    keys, DuckDB's ``credential_chain`` (env, profile, instance role) is used.
    """

    name = PROVIDER_S3

    def _endpoint(self) -> tuple[str | None, bool]:
        endpoint = self.config.get("endpoint")
        use_ssl = self.config.get("use_ssl")
        if not endpoint:
            return None, True if use_ssl is None else bool(use_ssl)
        text = str(endpoint)
        if text.startswith("http://"):
            return text[len("http://"):].rstrip("/"), False if use_ssl is None else bool(use_ssl)
        if text.startswith("https://"):
            return text[len("https://"):].rstrip("/"), True if use_ssl is None else bool(use_ssl)
        return text.rstrip("/"), True if use_ssl is None else bool(use_ssl)

    def duckdb_setup(self) -> tuple[tuple[str, ...], tuple[str, ...], tuple[Any, ...]]:
        endpoint, use_ssl = self._endpoint()
        has_keys = bool(self.config.get("access_key_id"))
        stmts: list[str] = []
        for i, bucket in enumerate(sorted({r.bucket for r in self.roots})):
            parts = ["TYPE s3"]
            if has_keys:
                parts.append(f"KEY_ID {quote_literal(self.config['access_key_id'])}")
                parts.append(f"SECRET {quote_literal(self.config.get('secret_access_key') or '')}")
                if self.config.get("session_token"):
                    parts.append(f"SESSION_TOKEN {quote_literal(self.config['session_token'])}")
            else:
                parts.append("PROVIDER credential_chain")
            if self.config.get("region"):
                parts.append(f"REGION {quote_literal(self.config['region'])}")
            if endpoint:
                parts.append(f"ENDPOINT {quote_literal(endpoint)}")
            url_style = self.config.get("url_style") or ("path" if endpoint else None)
            if url_style:
                if url_style not in ("path", "vhost"):
                    raise ValueError(f"unknown url_style: {url_style!r} (expected path or vhost)")
                parts.append(f"URL_STYLE {quote_literal(url_style)}")
            parts.append(f"USE_SSL {'true' if use_ssl else 'false'}")
            parts.append(f"SCOPE {quote_literal(f's3://{bucket}')}")
            stmts.append(f"CREATE SECRET datalic_s3_{i} ({', '.join(parts)})")
        extensions = ("httpfs",) if has_keys else ("httpfs", "aws")
        return extensions, tuple(stmts), ()

    def client(self) -> Any:
        """A boto3 S3 client for listing."""
        import boto3
        from botocore.config import Config

        endpoint, use_ssl = self._endpoint()
        url_style = self.config.get("url_style") or ("path" if endpoint else "auto")
        kwargs: dict[str, Any] = {
            "region_name": self.config.get("region") or "us-east-1",
            "config": Config(
                signature_version="s3v4",
                s3={"addressing_style": "path" if url_style == "path" else "auto"},
            ),
        }
        if endpoint:
            kwargs["endpoint_url"] = f"{'https' if use_ssl else 'http'}://{endpoint}"
        if self.config.get("access_key_id"):
            kwargs["aws_access_key_id"] = self.config["access_key_id"]
            kwargs["aws_secret_access_key"] = self.config.get("secret_access_key")
            if self.config.get("session_token"):
                kwargs["aws_session_token"] = self.config["session_token"]
        return boto3.client("s3", **kwargs)

    def list_buckets(self) -> list[str]:
        resp = self.client().list_buckets()
        return sorted(b["Name"] for b in resp.get("Buckets", []))

    def list_objects(
        self, bucket: str, prefix: str, *, recursive: bool = True, max_keys: int = 10000,
    ) -> list[ObjectInfo]:
        out: list[ObjectInfo] = []
        paginator = self.client().get_paginator("list_objects_v2")
        kwargs: dict[str, Any] = {"Bucket": bucket, "Prefix": prefix}
        if not recursive:
            kwargs["Delimiter"] = "/"
        for page in paginator.paginate(**kwargs):
            for obj in page.get("Contents", []) or []:
                if obj["Key"].endswith("/"):
                    continue
                out.append(ObjectInfo(obj["Key"], obj.get("Size"), _iso(obj.get("LastModified"))))
                if len(out) >= max_keys:
                    return out
        return out

    def list_prefixes(self, bucket: str, prefix: str) -> list[str]:
        paginator = self.client().get_paginator("list_objects_v2")
        out: list[str] = []
        for page in paginator.paginate(Bucket=bucket, Prefix=prefix, Delimiter="/"):
            out.extend(p["Prefix"] for p in page.get("CommonPrefixes", []) or [])
        return out


# ---------------------------------------------------------------------------
# Google Cloud Storage
# ---------------------------------------------------------------------------


def scoped_gcsfs_class(roots: tuple[RemoteRoot, ...]) -> type:
    """A ``gcsfs.GCSFileSystem`` subclass that refuses every path outside ``roots``.

    Every path gcsfs touches passes through ``_strip_protocol``; checking
    there means a read DuckDB attempts outside the roots fails inside the
    filesystem itself, even if the read guard were bypassed. Ancestors of
    a root (``bucket/`` when the root is ``bucket/prefix/``) are refused
    too, so the store cannot be listed above the roots.
    """
    # The plain filesystem, not ``gcsfs.GCSFileSystem``: recent gcsfs swaps
    # that name for an "extended" class that first probes each bucket's
    # layout over gRPC (a 60 s stall per bucket against emulators and
    # private endpoints) before falling back to the same JSON API.
    from gcsfs.core import GCSFileSystem

    allowed = tuple(f"{r.bucket}/{r.prefix}".rstrip("/") for r in roots)

    class ScopedGCSFileSystem(GCSFileSystem):
        protocol = ("gs", "gcs")
        _datalic_allowed = allowed

        @classmethod
        def _strip_protocol(cls, path):  # type: ignore[override]
            stripped = super()._strip_protocol(path)
            items = stripped if isinstance(stripped, list) else [stripped]
            for item in items:
                text = str(item).rstrip("/")
                if ".." in text.split("/") or not any(
                    text == a or text.startswith(a + "/") for a in cls._datalic_allowed
                ):
                    raise PermissionError(
                        f"gs://{text} is outside this connection's configured roots"
                    )
            return stripped

    return ScopedGCSFileSystem


class GCSProvider(Provider):
    """Google Cloud Storage through ``gcsfs``.

    Config: ``service_account_info`` (the JSON key as a dict) or
    ``service_account_file``, or ``token`` (an OAuth access token), or
    ``anonymous: true`` (public buckets / the emulator); ``project``;
    ``endpoint`` (emulator URL only).
    """

    name = PROVIDER_GCS

    def _token(self) -> Any:
        if self.config.get("anonymous"):
            return "anon"
        if self.config.get("service_account_info"):
            return dict(self.config["service_account_info"])
        if self.config.get("service_account_file"):
            return str(self.config["service_account_file"])
        if self.config.get("token"):
            from google.oauth2.credentials import Credentials

            return Credentials(token=str(self.config["token"]))
        return "google_default"

    def _fs_kwargs(self) -> dict[str, Any]:
        kwargs: dict[str, Any] = {"token": self._token(), "skip_instance_cache": True}
        if self.config.get("project"):
            kwargs["project"] = self.config["project"]
        if self.config.get("endpoint"):
            kwargs["endpoint_url"] = str(self.config["endpoint"]).rstrip("/")
        return kwargs

    def duckdb_setup(self) -> tuple[tuple[str, ...], tuple[str, ...], tuple[Any, ...]]:
        cls = scoped_gcsfs_class(tuple(self.roots))
        return (), (), (cls(**self._fs_kwargs()),)

    def fs(self) -> Any:
        """An unscoped gcsfs filesystem for listing (callers check scope first)."""
        from gcsfs.core import GCSFileSystem

        return GCSFileSystem(**self._fs_kwargs())

    def list_buckets(self) -> list[str]:
        return sorted(str(b).rstrip("/") for b in self.fs().ls(""))

    def list_objects(
        self, bucket: str, prefix: str, *, recursive: bool = True, max_keys: int = 10000,
    ) -> list[ObjectInfo]:
        fs = self.fs()
        base = f"{bucket}/{prefix}".rstrip("/")
        if recursive:
            listing = fs.find(base, detail=True)
            entries = listing.values() if isinstance(listing, dict) else listing
        else:
            entries = [e for e in fs.ls(base, detail=True) if e.get("type") == "file"]
        out: list[ObjectInfo] = []
        for e in entries:
            name = str(e.get("name", ""))
            key = name.split("/", 1)[1] if "/" in name else name
            if key.endswith("/") or e.get("type") == "directory":
                continue
            out.append(ObjectInfo(key, e.get("size"), _iso(e.get("updated") or e.get("mtime"))))
            if len(out) >= max_keys:
                break
        return out

    def list_prefixes(self, bucket: str, prefix: str) -> list[str]:
        base = f"{bucket}/{prefix}".rstrip("/")
        out = []
        for e in self.fs().ls(base, detail=True):
            if e.get("type") == "directory":
                name = str(e["name"]).rstrip("/")
                out.append(name.split("/", 1)[1] + "/" if "/" in name else name + "/")
        return out


# ---------------------------------------------------------------------------
# Azure Blob Storage
# ---------------------------------------------------------------------------


class AzureProvider(Provider):
    """Azure Blob Storage through DuckDB's ``azure`` extension.

    Config: ``account_name`` + ``sas_token`` (read + list), or a
    ``connection_string``; ``endpoint`` (blob endpoint URL — Azurite or a
    sovereign cloud). With only ``account_name``, DuckDB's
    ``credential_chain`` (managed identity / CLI) is used.
    """

    name = PROVIDER_AZURE
    extensions = ("azure",)

    def connection_string(self) -> str | None:
        """A connection string built from the config, or None (credential chain)."""
        if self.config.get("connection_string"):
            return str(self.config["connection_string"])
        account = self.config.get("account_name")
        sas = self.config.get("sas_token")
        if account and sas:
            endpoint = self.config.get("endpoint") or f"https://{account}.blob.core.windows.net"
            return f"BlobEndpoint={str(endpoint).rstrip('/')};SharedAccessSignature={str(sas).lstrip('?')}"
        return None

    def duckdb_setup(self) -> tuple[tuple[str, ...], tuple[str, ...], tuple[Any, ...]]:
        conn_str = self.connection_string()
        if conn_str:
            stmt = (f"CREATE SECRET datalic_az (TYPE azure, "
                    f"CONNECTION_STRING {quote_literal(conn_str)})")
        elif self.config.get("account_name"):
            stmt = (f"CREATE SECRET datalic_az (TYPE azure, PROVIDER credential_chain, "
                    f"ACCOUNT_NAME {quote_literal(self.config['account_name'])})")
        else:
            raise ValueError(
                "azure connection needs 'account_name' + 'sas_token', or 'connection_string'"
            )
        stmts = [stmt, "SET azure_transport_option_type = 'curl'"]
        return ("azure",), tuple(stmts), ()

    def service(self) -> Any:
        """An azure-storage-blob ``BlobServiceClient`` for listing."""
        from azure.storage.blob import BlobServiceClient

        conn_str = self.connection_string()
        if conn_str:
            return BlobServiceClient.from_connection_string(conn_str)
        from azure.identity import DefaultAzureCredential

        account = self.config["account_name"]
        endpoint = self.config.get("endpoint") or f"https://{account}.blob.core.windows.net"
        return BlobServiceClient(account_url=endpoint, credential=DefaultAzureCredential())

    def list_buckets(self) -> list[str]:
        return sorted(c["name"] for c in self.service().list_containers())

    def list_objects(
        self, bucket: str, prefix: str, *, recursive: bool = True, max_keys: int = 10000,
    ) -> list[ObjectInfo]:
        container = self.service().get_container_client(bucket)
        out: list[ObjectInfo] = []
        blobs = (container.list_blobs(name_starts_with=prefix or None) if recursive
                 else container.walk_blobs(name_starts_with=prefix or None, delimiter="/"))
        for b in blobs:
            name = b.get("name") if isinstance(b, dict) else getattr(b, "name", None)
            if not name or name.endswith("/") or not hasattr(b, "size"):
                continue
            out.append(ObjectInfo(name, getattr(b, "size", None), _iso(getattr(b, "last_modified", None))))
            if len(out) >= max_keys:
                break
        return out

    def list_prefixes(self, bucket: str, prefix: str) -> list[str]:
        container = self.service().get_container_client(bucket)
        return [
            b.name for b in container.walk_blobs(name_starts_with=prefix or None, delimiter="/")
            if b.name.endswith("/")
        ]


_PROVIDER_CLASSES: dict[str, Callable[[dict[str, Any]], Provider]] = {
    PROVIDER_S3: S3Provider,
    PROVIDER_GCS: GCSProvider,
    PROVIDER_AZURE: AzureProvider,
}


def provider_for_scheme(scheme: str) -> str:
    """The provider name serving URL ``scheme`` (``s3`` / ``gs`` / ``az`` ...); raises for unknown."""
    key = (scheme or "").lower()
    for provider in PROVIDERS:
        if key in _schemes_for(provider):
            return provider
    raise ValueError(f"no object-store provider for scheme {scheme!r}")


def make_provider(name: str, config: dict[str, Any]) -> Provider:
    """The provider for ``name`` (``s3`` / ``gcs`` / ``azure``); raises for unknown."""
    key = (name or "").strip().lower()
    aliases = {"minio": PROVIDER_S3, "r2": PROVIDER_S3, "gs": PROVIDER_GCS,
               "azureblob": PROVIDER_AZURE, "azblob": PROVIDER_AZURE}
    key = aliases.get(key, key)
    cls = _PROVIDER_CLASSES.get(key)
    if cls is None:
        raise ValueError(f"unknown object-store provider: {name!r} (expected one of {PROVIDERS})")
    return cls(config)


__all__ = [
    "PROVIDERS",
    "AzureProvider",
    "GCSProvider",
    "ObjectInfo",
    "Provider",
    "S3Provider",
    "configured_roots",
    "make_provider",
    "provider_for_scheme",
    "scoped_gcsfs_class",
]
