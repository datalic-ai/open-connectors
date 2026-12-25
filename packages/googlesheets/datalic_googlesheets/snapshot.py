"""Turn raw sheet cells into a typed table (pure).

* :func:`detect_header` — which row (if any) holds column names.
* :func:`infer_column_type` — BOOLEAN / BIGINT / DOUBLE / DATE / TIMESTAMP /
  VARCHAR from the cells (numbers come unformatted, dates as formatted
  strings — see :mod:`.client`).
* :func:`build_table` — a pyarrow table with those types; blank cells are
  NULL, fully blank rows are dropped.
"""

from __future__ import annotations

import logging
import re
from dataclasses import dataclass
from datetime import datetime
from typing import Any

logger = logging.getLogger(__name__)

TYPE_BOOLEAN = "BOOLEAN"
TYPE_BIGINT = "BIGINT"
TYPE_DOUBLE = "DOUBLE"
TYPE_DATE = "DATE"
TYPE_TIMESTAMP = "TIMESTAMP"
TYPE_VARCHAR = "VARCHAR"

_DATE_FORMATS = ("%Y-%m-%d", "%m/%d/%Y", "%d/%m/%Y", "%Y/%m/%d", "%d.%m.%Y", "%b %d, %Y",
                 "%d %b %Y", "%B %d, %Y")
_DATETIME_FORMATS = ("%Y-%m-%d %H:%M:%S", "%Y-%m-%dT%H:%M:%S", "%m/%d/%Y %H:%M:%S",
                     "%Y-%m-%d %H:%M", "%m/%d/%Y %H:%M", "%d/%m/%Y %H:%M:%S")
_NUMBERISH_RE = re.compile(r"^-?[\d.,]+%?$")


@dataclass
class SheetTable:
    """A typed sheet: column names, DuckDB types, and the data rows."""

    columns: list[str]
    types: list[str]
    rows: list[list[Any]]
    header_row: int | None  # 1-based row of the header, None when absent


def _blank(v: Any) -> bool:
    return v is None or (isinstance(v, str) and not v.strip())


def column_letter(index: int) -> str:
    """0 → ``A``, 25 → ``Z``, 26 → ``AA``."""
    out = ""
    n = index + 1
    while n:
        n, rem = divmod(n - 1, 26)
        out = chr(65 + rem) + out
    return out


def _is_label_row(row: list[Any]) -> bool:
    cells = [c for c in row if not _blank(c)]
    return bool(cells) and all(
        isinstance(c, str) and not _NUMBERISH_RE.match(c.strip()) and len(c) <= 64
        for c in cells
    )


def detect_header(rows: list[list[Any]], *, scan: int = 10) -> int | None:
    """0-based index of the header row, or None when the sheet has no header.

    Candidates are the first ``scan`` non-blank rows whose cells are all
    short, non-numeric text (title rows above a table are skipped because
    they are narrower than the data below). A candidate is the header when:

    * it covers more than half the width of the rows below it, and
    * some column below holds a typed (non-text) value — or, when every
      cell below is text, the candidate spans the full width of the data.
    A sheet whose only row is text is treated as a header with no data.
    """
    nonblank = [i for i, r in enumerate(rows) if any(not _blank(c) for c in r)]
    for pos, i in enumerate(nonblank[:scan]):
        candidate = rows[i]
        if not _is_label_row(candidate):
            if any(not _blank(c) and not isinstance(c, str) for c in candidate):
                return None  # typed data reached before any label row
            continue
        labels = sum(1 for c in candidate if not _blank(c))
        below = [rows[j] for j in nonblank[pos + 1:pos + 1 + scan]]
        if not below:
            return i if pos == 0 else None
        width = max(sum(1 for c in r if not _blank(c)) for r in below)
        used = max(len(r) for r in below)
        if labels * 2 <= width and labels < width:
            continue  # a title / note row above the table
        typed_below = any(
            not _blank(r[j]) and not isinstance(r[j], str)
            for r in below for j in range(min(len(candidate), len(r)))
        )
        if typed_below or labels >= used:
            return i
        return None
    return None


def _parse_date(text: str, formats: tuple[str, ...]) -> datetime | None:
    for fmt in formats:
        try:
            return datetime.strptime(text.strip(), fmt)
        except ValueError:
            continue
    return None


def infer_column_type(values: list[Any]) -> str:
    """DuckDB type for a column's non-blank cells (VARCHAR when mixed)."""
    vals = [v for v in values if not _blank(v)]
    if not vals:
        return TYPE_VARCHAR
    if all(isinstance(v, bool) for v in vals):
        return TYPE_BOOLEAN
    if all(isinstance(v, (int, float)) and not isinstance(v, bool) for v in vals):
        if all(float(v).is_integer() and abs(v) < 2**63 for v in vals):
            return TYPE_BIGINT
        return TYPE_DOUBLE
    if all(isinstance(v, str) for v in vals):
        if all(_parse_date(v, _DATE_FORMATS) for v in vals):
            return TYPE_DATE
        if all(_parse_date(v, _DATETIME_FORMATS) or _parse_date(v, _DATE_FORMATS)
               for v in vals):
            return TYPE_TIMESTAMP
    return TYPE_VARCHAR


def _convert(value: Any, type_: str) -> Any:
    if _blank(value):
        return None
    if type_ == TYPE_BOOLEAN:
        return bool(value)
    if type_ == TYPE_BIGINT:
        return int(value)
    if type_ == TYPE_DOUBLE:
        return float(value)
    if type_ == TYPE_DATE:
        parsed = _parse_date(str(value), _DATE_FORMATS)
        return parsed.date() if parsed else None
    if type_ == TYPE_TIMESTAMP:
        return _parse_date(str(value), _DATETIME_FORMATS) or _parse_date(str(value), _DATE_FORMATS)
    if type_ == TYPE_VARCHAR:
        if isinstance(value, float) and value.is_integer():
            return str(int(value))
        return str(value)
    raise ValueError(f"unknown column type: {type_!r}")


def _unique_columns(names: list[str]) -> list[str]:
    seen: dict[str, int] = {}
    out = []
    for n in names:
        key = n.lower()
        if key in seen:
            seen[key] += 1
            n = f"{n}_{seen[key]}"
        else:
            seen[key] = 1
        out.append(n)
    return out


def type_sheet(rows: list[list[Any]], header_row: int | str | None = "auto") -> SheetTable:
    """Header + typed columns for a sheet's raw rows.

    ``header_row``: ``"auto"`` (detect), ``"none"`` / None (no header), or a
    1-based row number.
    """
    if header_row == "auto":
        h = detect_header(rows)
    elif header_row in (None, "none"):
        h = None
    elif isinstance(header_row, int) and not isinstance(header_row, bool) and header_row >= 1:
        h = header_row - 1
    else:
        raise ValueError(f"unknown header_row: {header_row!r} (expected 'auto', 'none' or >= 1)")
    data = rows[h + 1:] if h is not None else list(rows)
    data = [r for r in data if any(not _blank(c) for c in r)]
    width = max([len(r) for r in data] + [len(rows[h]) if h is not None else 0] + [0])
    header = list(rows[h]) if h is not None else []
    names = []
    for j in range(width):
        cell = header[j] if j < len(header) else None
        names.append(str(cell).strip() if not _blank(cell) else column_letter(j))
    names = _unique_columns(names)
    padded = [list(r) + [None] * (width - len(r)) for r in data]
    types = [infer_column_type([r[j] for r in padded]) for j in range(width)]
    typed = [[_convert(r[j], types[j]) for j in range(width)] for r in padded]
    return SheetTable(columns=names, types=types, rows=typed,
                      header_row=(h + 1) if h is not None else None)


_ARROW_TYPES = {
    TYPE_BOOLEAN: "bool_", TYPE_BIGINT: "int64", TYPE_DOUBLE: "float64",
    TYPE_DATE: "date32", TYPE_TIMESTAMP: "timestamp_us", TYPE_VARCHAR: "string",
}


def to_arrow(table: SheetTable) -> Any:
    """The typed sheet as a pyarrow table."""
    import pyarrow as pa

    arrays = []
    for j, type_ in enumerate(table.types):
        name = _ARROW_TYPES[type_]
        pa_type = pa.timestamp("us") if name == "timestamp_us" else getattr(pa, name)()
        arrays.append(pa.array([r[j] for r in table.rows], type=pa_type))
    return pa.Table.from_arrays(arrays, names=table.columns)


__all__ = [
    "SheetTable",
    "column_letter",
    "detect_header",
    "infer_column_type",
    "to_arrow",
    "type_sheet",
]
