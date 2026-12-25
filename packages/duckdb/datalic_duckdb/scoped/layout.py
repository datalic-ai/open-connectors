"""Turn a listing of files under a root into catalog datasets (pure).

Shared by the local-folder and object-storage connectors: both list files
(``os.scandir`` / a bucket listing), then call :func:`plan_datasets` to
decide what the agent sees as tables.

* A directory holding Hive-style partitions (``<dir>/<key>=<value>/...``)
  becomes ONE dataset over ``<dir>/**/*.<ext>`` with ``hive_partitioning``,
  its partition keys recorded in ``meta["partition_keys"]``.
* Every other recognised file becomes one dataset named after its relative
  path (``sales/2024/orders.csv`` → ``sales__2024__orders``).
* Unrecognised files are ignored (counted in the plan's ``skipped``).
"""

from __future__ import annotations

import logging
import re
from dataclasses import dataclass, field

from datalic_duckdb.scoped.engine import Dataset, quote_literal

logger = logging.getLogger(__name__)

#: Suffix → format token. Longest suffixes first so ``.csv.gz`` beats ``.gz``.
FORMAT_SUFFIXES: tuple[tuple[str, str], ...] = (
    (".csv.gz", "csv"), (".csv.zst", "csv"), (".tsv.gz", "tsv"),
    (".jsonl.gz", "jsonl"), (".ndjson.gz", "jsonl"), (".json.gz", "json"),
    (".parquet", "parquet"), (".pq", "parquet"),
    (".csv", "csv"), (".tsv", "tsv"), (".tab", "tsv"),
    (".jsonl", "jsonl"), (".ndjson", "jsonl"), (".json", "json"),
    (".xlsx", "xlsx"),
)
SUPPORTED_FORMATS: frozenset[str] = frozenset(f for _, f in FORMAT_SUFFIXES)
#: Formats whose row count comes from file metadata, not a scan.
CHEAP_COUNT_FORMATS: frozenset[str] = frozenset({"parquet"})

_PARTITION_SEG_RE = re.compile(r"^[A-Za-z_][A-Za-z0-9_]*=[^/]*$")
_NAME_RE = re.compile(r"[^a-z0-9_]+")


@dataclass(frozen=True)
class FileEntry:
    """One listed file: its path relative to the root, plus size / mtime."""

    relative: str
    size: int | None = None
    modified: str | None = None  # ISO 8601


@dataclass
class DatasetPlan:
    """The datasets planned for one root, plus files that were skipped."""

    datasets: list[Dataset] = field(default_factory=list)
    skipped: list[str] = field(default_factory=list)


def detect_format(path: str) -> str | None:
    """Format token for ``path`` by suffix, or None when unsupported."""
    lowered = path.lower()
    for suffix, fmt in FORMAT_SUFFIXES:
        if lowered.endswith(suffix):
            return fmt
    return None


def strip_format_suffix(path: str) -> str:
    """``path`` without its recognised format suffix."""
    lowered = path.lower()
    for suffix, _ in FORMAT_SUFFIXES:
        if lowered.endswith(suffix):
            return path[: -len(suffix)]
    return path


def sanitize_name(text: str) -> str:
    """A catalog-safe table name: lowercase ``[a-z0-9_]``, not starting with a digit."""
    name = _NAME_RE.sub("_", text.lower().replace("/", "__")).strip("_")
    name = re.sub(r"_{3,}", "__", name)
    if not name:
        name = "table"
    if name[0].isdigit():
        name = f"t_{name}"
    return name


def unique_names(names: list[str]) -> list[str]:
    """Make ``names`` unique by appending ``_2``, ``_3``, ... to repeats."""
    seen: dict[str, int] = {}
    out: list[str] = []
    for n in names:
        if n not in seen:
            seen[n] = 1
            out.append(n)
            continue
        i = seen[n] + 1
        while f"{n}_{i}" in seen:
            i += 1
        seen[n] = i
        seen[f"{n}_{i}"] = 1
        out.append(f"{n}_{i}")
    return out


def reader_sql(fmt: str, path: str, *, hive: bool = False, sheet: str | None = None) -> str:
    """The DuckDB table expression that reads ``path`` in format ``fmt``."""
    p = quote_literal(path)
    hive_opt = ", hive_partitioning = true" if hive else ""
    if fmt == "parquet":
        return f"read_parquet({p}{hive_opt})"
    if fmt == "csv":
        return f"read_csv_auto({p}{hive_opt})"
    if fmt == "tsv":
        return f"read_csv_auto({p}, delim = '\\t'{hive_opt})"
    if fmt == "json":
        return f"read_json_auto({p}{hive_opt})"
    if fmt == "jsonl":
        return f"read_json_auto({p}, format = 'newline_delimited'{hive_opt})"
    if fmt == "xlsx":
        sheet_opt = f", sheet = {quote_literal(sheet)}" if sheet else ""
        return f"read_xlsx({p}{sheet_opt})"
    raise ValueError(f"unknown file format: {fmt!r}")


def _partition_split(relative: str) -> tuple[str, list[str]] | None:
    """For ``a/b/k=v/j=w/f.parquet`` return (``a/b``, [``k``, ``j``]); else None."""
    parts = relative.split("/")[:-1]
    for i, seg in enumerate(parts):
        if _PARTITION_SEG_RE.match(seg):
            keys = [p.split("=", 1)[0] for p in parts[i:] if _PARTITION_SEG_RE.match(p)]
            return "/".join(parts[:i]), keys
    return None


def plan_datasets(
    root_url: str,
    files: list[FileEntry],
    *,
    schema: str = "main",
    excel_sheets: dict[str, list[str]] | None = None,
    max_datasets: int = 2000,
) -> DatasetPlan:
    """Plan the catalog datasets for the files listed under ``root_url``.

    ``root_url`` ends with ``/`` (a local directory or ``scheme://bucket/prefix/``).
    ``excel_sheets`` maps a relative ``.xlsx`` path to its sheet names when
    the caller could read them (one dataset per sheet); otherwise the first
    sheet is read.
    """
    base = root_url if root_url.endswith("/") else root_url + "/"
    plan = DatasetPlan()
    partitioned: dict[tuple[str, str], dict] = {}
    singles: list[tuple[str, FileEntry, str]] = []
    for entry in sorted(files, key=lambda f: f.relative):
        fmt = detect_format(entry.relative)
        if fmt is None or entry.relative.rsplit("/", 1)[-1].startswith((".", "_")):
            plan.skipped.append(entry.relative)
            continue
        split = _partition_split(entry.relative)
        if split is not None and fmt != "xlsx":
            directory, keys = split
            slot = partitioned.setdefault(
                (directory, fmt), {"keys": [], "files": 0, "bytes": 0},
            )
            for k in keys:
                if k not in slot["keys"]:
                    slot["keys"].append(k)
            slot["files"] += 1
            slot["bytes"] += entry.size or 0
            continue
        singles.append((entry.relative, entry, fmt))

    raw: list[tuple[str, Dataset]] = []
    for (directory, fmt), slot in sorted(partitioned.items()):
        ext_glob = {"jsonl": "*.json*", "tsv": "*.tsv*", "csv": "*.csv*"}.get(fmt, "*.parquet")
        location = f"{base}{directory + '/' if directory else ''}**/{ext_glob}"
        label = directory or base.rstrip("/").rsplit("/", 1)[-1]
        raw.append((sanitize_name(label), Dataset(
            name="", source_sql=reader_sql(fmt, location, hive=True), kind="partitioned",
            format=fmt, location=location, schema=schema,
            count_is_cheap=fmt in CHEAP_COUNT_FORMATS,
            meta={"partition_keys": slot["keys"], "file_count": slot["files"],
                  "size_bytes": slot["bytes"]},
        )))
    for relative, entry, fmt in singles:
        location = f"{base}{relative}"
        meta = {"size_bytes": entry.size, "modified": entry.modified}
        sheets = (excel_sheets or {}).get(relative) if fmt == "xlsx" else None
        if sheets:
            for sheet in sheets:
                raw.append((sanitize_name(f"{strip_format_suffix(relative)}__{sheet}"), Dataset(
                    name="", source_sql=reader_sql(fmt, location, sheet=sheet), kind="file",
                    format=fmt, location=location, schema=schema,
                    meta={**meta, "sheet": sheet},
                )))
            continue
        raw.append((sanitize_name(strip_format_suffix(relative)), Dataset(
            name="", source_sql=reader_sql(fmt, location), kind="file", format=fmt,
            location=location, schema=schema, count_is_cheap=fmt in CHEAP_COUNT_FORMATS,
            meta=meta,
        )))
    if len(raw) > max_datasets:
        logger.warning(
            "[layout.plan_datasets] %d datasets under %s; keeping the first %d",
            len(raw), base, max_datasets,
        )
        raw = raw[:max_datasets]
    for name, ds in zip(unique_names([n for n, _ in raw]), (d for _, d in raw)):
        ds.name = name
        plan.datasets.append(ds)
    return plan


__all__ = [
    "CHEAP_COUNT_FORMATS",
    "SUPPORTED_FORMATS",
    "DatasetPlan",
    "FileEntry",
    "detect_format",
    "plan_datasets",
    "reader_sql",
    "sanitize_name",
    "strip_format_suffix",
    "unique_names",
]
