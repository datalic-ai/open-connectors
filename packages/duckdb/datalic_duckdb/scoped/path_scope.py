"""Path allowlist for DuckDB connections that read files and object storage.

A file / lake connector (local folders, S3, GCS, Azure Blob, Iceberg,
Delta) hands DuckDB a set of *roots* it may read. Every path a query names
— the first argument of ``read_parquet`` / ``read_csv`` / ``iceberg_scan`` /
``delta_scan`` / ..., or a quoted file name DuckDB would turn into a scan
(``FROM 's3://bucket/x.parquet'``) — must sit under one of those roots.

This module is pure: it decides on the path *text*. The DuckDB sandbox
(``enable_external_access = false`` + ``allowed_directories``) enforces the
same roots at runtime as a second layer; see :mod:`.engine`.

Rules, in order:

* Remote paths (``scheme://bucket/key``): the scheme must be one a root uses,
  the bucket must match, the key must start with the root's prefix. ``..``
  and ``.`` segments, empty segments, backslashes, ``%`` escapes and URL
  query / fragment characters (``?`` / ``#``) are refused outright — an S3
  URL's query string can override the endpoint or credentials DuckDB uses.
* Local paths: absolute only (``file://`` is stripped), no ``..`` segment,
  no ``~``; the real path of the part before the first glob character must
  resolve inside a root's real path, so a symlink cannot lead outside.
* Every other scheme (``http``, ``https``, ``hf``, ``md``, ...) is refused.
"""

from __future__ import annotations

import logging
import os
import posixpath
from dataclasses import dataclass, field

logger = logging.getLogger(__name__)

#: Schemes DuckDB treats as the same store. A root written with one of them
#: admits paths written with any member of its group.
_SCHEME_GROUPS: tuple[frozenset[str], ...] = (
    frozenset({"s3"}),
    frozenset({"r2"}),
    frozenset({"gs", "gcs"}),
    frozenset({"az", "azure"}),
    frozenset({"abfss"}),
)
_GLOB_CHARS = ("*", "?", "[")
# Characters a remote key may never contain: URL query / fragment (``?`` can
# carry ``s3_endpoint=`` overrides), percent escapes, backslashes, controls.
_REMOTE_FORBIDDEN = ("?", "#", "%", "\\")


class PathScopeError(ValueError):
    """A path is outside the connection's configured roots."""


def _scheme_group(scheme: str) -> frozenset[str]:
    for group in _SCHEME_GROUPS:
        if scheme in group:
            return group
    return frozenset({scheme})


@dataclass(frozen=True)
class RemoteRoot:
    """One allowed object-store location: ``scheme://bucket/prefix/``."""

    scheme: str
    bucket: str
    prefix: str = ""  # "" = whole bucket; otherwise ends with "/"

    @property
    def url(self) -> str:
        """The root as a URL with a trailing slash."""
        return f"{self.scheme}://{self.bucket}/{self.prefix}"


@dataclass(frozen=True)
class PathScope:
    """The set of roots a connection may read. Empty = no file access."""

    local_roots: tuple[str, ...] = ()
    remote_roots: tuple[RemoteRoot, ...] = field(default=())
    #: The local roots as configured (absolute, symlinks unresolved). DuckDB's
    #: runtime check compares path text, so both spellings are allowed there;
    #: the static check above always compares real paths.
    local_spellings: tuple[str, ...] = ()

    @classmethod
    def from_roots(cls, roots: list[str] | tuple[str, ...]) -> PathScope:
        """Build a scope from root strings (local paths or ``scheme://`` URLs)."""
        local: list[str] = []
        spellings: list[str] = []
        remote: list[RemoteRoot] = []
        for raw in roots:
            if not isinstance(raw, str) or not raw.strip():
                raise PathScopeError(f"root must be a non-empty string, got {raw!r}")
            root = raw.strip()
            if "://" in root and not root.lower().startswith("file://"):
                remote.append(parse_remote_root(root))
            else:
                real = _normalise_local_root(root)
                local.append(real)
                spellings.append(real)
                text = root[len("file://"):] if root.lower().startswith("file://") else root
                spellings.append(os.path.abspath(os.path.expanduser(text)))
        return cls(
            local_roots=tuple(dict.fromkeys(local)),
            remote_roots=tuple(remote),
            local_spellings=tuple(dict.fromkeys(spellings)),
        )

    @property
    def is_empty(self) -> bool:
        """True when the connection may read no file at all."""
        return not self.local_roots and not self.remote_roots

    def allowed_directories(self) -> list[str]:
        """Roots in the form DuckDB's ``allowed_directories`` setting takes."""
        dirs = [r.rstrip("/") + "/" for r in (self.local_spellings or self.local_roots)]
        for root in self.remote_roots:
            for scheme in sorted(_scheme_group(root.scheme)):
                dirs.append(f"{scheme}://{root.bucket}/{root.prefix}")
        return dirs

    def check(self, path: str) -> str:
        """Return ``path`` when it is inside a root; raise :class:`PathScopeError`."""
        if not isinstance(path, str) or not path.strip():
            raise PathScopeError("a file path must be a non-empty string literal")
        if any(ord(ch) < 32 for ch in path):
            raise PathScopeError(f"path {path!r} contains a control character")
        text = path.strip()
        lowered = text.lower()
        if lowered.startswith("file://"):
            return self._check_local(text[len("file://"):], path)
        if "://" in text:
            return self._check_remote(text, path)
        if ":" in text.split("/", 1)[0]:
            # ``s3:bucket/x`` or a Windows drive — not a form we vouch for.
            raise PathScopeError(f"path {path!r} has an unrecognised scheme")
        return self._check_local(text, path)

    # -- local ---------------------------------------------------------------

    def _check_local(self, text: str, original: str) -> str:
        if not self.local_roots:
            raise PathScopeError(
                f"path {original!r} is a local path; this connection reads no local files"
            )
        if not text.startswith("/"):
            raise PathScopeError(
                f"path {original!r} must be absolute (under one of the configured roots)"
            )
        if "~" in text or "\\" in text:
            raise PathScopeError(f"path {original!r} contains '~' or '\\'")
        segments = text.split("/")
        if ".." in segments:
            raise PathScopeError(f"path {original!r} contains a '..' segment")
        static = _static_prefix(text)
        real = os.path.realpath(static) if static else "/"
        for root in self.local_roots:
            if real == root or real.startswith(root.rstrip("/") + "/"):
                return text
        raise PathScopeError(
            f"path {original!r} is outside the configured roots"
        )

    # -- remote --------------------------------------------------------------

    def _check_remote(self, text: str, original: str) -> str:
        scheme, _, rest = text.partition("://")
        scheme = scheme.lower()
        if any(ch in rest for ch in _REMOTE_FORBIDDEN):
            raise PathScopeError(
                f"path {original!r} contains a character object-store paths may not "
                f"use here ('?', '#', '%' or '\\')"
            )
        bucket, _, key = rest.partition("/")
        if not bucket:
            raise PathScopeError(f"path {original!r} names no bucket")
        segments = key.split("/") if key else []
        for i, seg in enumerate(segments):
            if seg in ("..", "."):
                raise PathScopeError(f"path {original!r} contains a '{seg}' segment")
            if seg == "" and i != len(segments) - 1:
                raise PathScopeError(f"path {original!r} contains an empty segment ('//')")
        for root in self.remote_roots:
            if scheme not in _scheme_group(root.scheme) or bucket != root.bucket:
                continue
            if not root.prefix or key.startswith(root.prefix) or key == root.prefix.rstrip("/"):
                return text
        raise PathScopeError(
            f"path {original!r} is outside the configured buckets / prefixes"
        )


def parse_remote_root(url: str) -> RemoteRoot:
    """Parse ``scheme://bucket[/prefix]`` into a :class:`RemoteRoot`."""
    scheme, sep, rest = url.strip().partition("://")
    if not sep or not scheme:
        raise PathScopeError(f"root {url!r} is not a scheme://bucket URL")
    scheme = scheme.lower()
    if scheme in ("http", "https"):
        raise PathScopeError(f"root {url!r}: http(s) URLs are not allowed as roots")
    if any(ch in rest for ch in _REMOTE_FORBIDDEN + ("*", "[")):
        raise PathScopeError(f"root {url!r} contains a forbidden character")
    bucket, _, prefix = rest.partition("/")
    if not bucket:
        raise PathScopeError(f"root {url!r} names no bucket")
    prefix = prefix.strip("/")
    if any(seg in ("..", ".", "") for seg in prefix.split("/")) and prefix:
        raise PathScopeError(f"root {url!r} has an invalid prefix")
    return RemoteRoot(scheme=scheme, bucket=bucket, prefix=f"{prefix}/" if prefix else "")


def _normalise_local_root(root: str) -> str:
    text = root[len("file://"):] if root.lower().startswith("file://") else root
    text = os.path.expanduser(text)
    if not os.path.isabs(text):
        raise PathScopeError(f"local root {root!r} must be an absolute path")
    real = os.path.realpath(text)
    if real == "/":
        raise PathScopeError("the filesystem root '/' cannot be a connection root")
    return real


def _static_prefix(path: str) -> str:
    """The part of ``path`` before its first glob character, as a directory or file."""
    cut = len(path)
    for ch in _GLOB_CHARS:
        idx = path.find(ch)
        if idx != -1:
            cut = min(cut, idx)
    if cut == len(path):
        return posixpath.normpath(path)
    head = path[:cut]
    return posixpath.dirname(head) if not head.endswith("/") else head.rstrip("/") or "/"


__all__ = ["PathScope", "PathScopeError", "RemoteRoot", "parse_remote_root"]
