"""LocalFilesConnector — read-only SQL over folders of data files.

Config::

    {
        "roots": ["/data/exports", "/data/drops"],  # or "path": "/data/exports"
        "recursive": true,            # walk sub-folders (default true)
        "max_files": 5000,            # listing cap per root
        "exact_row_counts": false,    # describe_table counts CSV/JSON by scanning
        "query_timeout_seconds": 60,  # interrupt long queries
        "memory_limit": "2GB",        # DuckDB memory cap
    }

Every recognised file becomes a table named after its path relative to its
root; a Hive-partitioned folder becomes one table; each Excel sheet becomes
a table when ``openpyxl`` is installed. Symlinks are not followed out of a
root, hidden files and folders are skipped.
"""

from __future__ import annotations

import logging
import os
from datetime import UTC, datetime
from typing import Any

from datalic_duckdb.scoped import (
    Dataset,
    EngineSettings,
    FileEntry,
    PathScope,
    ScopedFileConnector,
    detect_format,
    plan_datasets,
    unique_names,
)

from datalic_localfiles.authoring import AUTHORING_GUIDANCE
from datalic_localfiles.read_guard import FAMILIES

logger = logging.getLogger(__name__)


def _configured_roots(config: dict[str, Any]) -> list[str]:
    roots = config.get("roots")
    if roots is None and config.get("path"):
        roots = [config["path"]]
    if isinstance(roots, str):
        roots = [roots]
    if not roots:
        raise ValueError("files connection needs 'roots' (a list of folders) or 'path'")
    return list(roots)


def list_folder(root: str, *, recursive: bool = True, max_files: int = 5000) -> list[FileEntry]:
    """Files under ``root`` (real path) as :class:`FileEntry`, hidden entries skipped.

    A symlink whose target resolves outside ``root`` is skipped and logged.
    """
    entries: list[FileEntry] = []
    root_real = os.path.realpath(root)
    for dirpath, dirnames, filenames in os.walk(root_real, followlinks=False):
        dirnames[:] = sorted(d for d in dirnames if not d.startswith("."))
        if not recursive:
            dirnames[:] = []
        for fname in sorted(filenames):
            if fname.startswith("."):
                continue
            full = os.path.join(dirpath, fname)
            real = os.path.realpath(full)
            if not (real == root_real or real.startswith(root_real.rstrip("/") + "/")):
                logger.warning(
                    "[list_folder] skipping %s: it links outside the root %s", full, root_real,
                )
                continue
            try:
                st = os.stat(real)
            except OSError as e:
                logger.warning("[list_folder] cannot stat %s: %s", full, e)
                continue
            entries.append(FileEntry(
                relative=os.path.relpath(full, root_real).replace(os.sep, "/"),
                size=st.st_size,
                modified=datetime.fromtimestamp(st.st_mtime, tz=UTC).isoformat(),
            ))
            if len(entries) >= max_files:
                logger.warning("[list_folder] %s holds more than %d files; truncated",
                               root_real, max_files)
                return entries
    return entries


def excel_sheet_names(path: str) -> list[str] | None:
    """Sheet names of an .xlsx file, or None when openpyxl is not installed / fails."""
    try:
        import openpyxl
    except ImportError:
        return None
    try:
        wb = openpyxl.load_workbook(path, read_only=True)
        try:
            return list(wb.sheetnames)
        finally:
            wb.close()
    except Exception as e:  # corrupt / password-protected workbook
        logger.warning("[excel_sheet_names] cannot read sheets of %s: %s", path, e)
        return None


class LocalFilesConnector(ScopedFileConnector):
    """Read-only DuckDB SQL over configured local folders."""

    database_type = "files"
    families = FAMILIES
    authoring_guidance = AUTHORING_GUIDANCE

    def __init__(self, config: dict[str, Any]) -> None:
        super().__init__(config)
        self._roots = _configured_roots(self.config)
        self._scope = PathScope.from_roots(self._roots)

    def _engine_settings(self, datasets: list[Dataset]) -> EngineSettings:
        needs_excel = any(d.format == "xlsx" for d in datasets)
        return EngineSettings(
            scope=self._scope,
            extensions=("excel",) if needs_excel else (),
            memory_limit=self.config.get("memory_limit"),
            threads=self.config.get("threads"),
            extension_directory=self.config.get("extension_directory"),
        )

    def _list(self, root: str) -> list[FileEntry]:
        return list_folder(
            root,
            recursive=bool(self.config.get("recursive", True)),
            max_files=int(self.config.get("max_files", 5000)),
        )

    def _discover(self) -> list[Dataset]:
        datasets: list[Dataset] = []
        for root in self._scope.local_roots:
            if not os.path.isdir(root):
                raise ValueError(f"files root {root!r} is not a directory")
            files = self._list(root)
            sheets = {
                f.relative: names
                for f in files
                if detect_format(f.relative) == "xlsx"
                and (names := excel_sheet_names(os.path.join(root, f.relative)))
            }
            plan = plan_datasets(root.rstrip("/") + "/", files, excel_sheets=sheets)
            datasets.extend(plan.datasets)
        for ds, name in zip(datasets, unique_names([d.name for d in datasets])):
            ds.name = name
        return datasets

    # -- native introspection ---------------------------------------------

    async def list_roots(self) -> list[str]:
        """The configured root folders (real paths)."""
        return list(self._scope.local_roots)

    async def list_files(self, root: str | None = None) -> list[dict[str, Any]]:
        """Every file under one root (or all roots): path, size, modified, format."""
        import asyncio

        roots = list(self._scope.local_roots)
        if root is not None:
            real = os.path.realpath(root)
            if real not in roots:
                raise ValueError(f"{root!r} is not one of this connection's roots")
            roots = [real]
        out: list[dict[str, Any]] = []
        for r in roots:
            for f in await asyncio.to_thread(self._list, r):
                out.append({
                    "root": r, "path": f.relative, "size_bytes": f.size,
                    "modified": f.modified, "format": detect_format(f.relative),
                })
        return out


__all__ = ["LocalFilesConnector", "excel_sheet_names", "list_folder"]
