"""
Type normalization — maps native database types to a consistent set.

Every database has different type names (varchar, TEXT, String, keyword, ObjectId).
This module normalizes them to a small set of portable type names.
"""

from __future__ import annotations

import re
import uuid
from datetime import date, datetime, time
from decimal import Decimal
from typing import Any

# Normalized types that all datalic-* libraries use
NORMALIZED_TYPES = {
    "string",
    "integer",
    "float",
    "boolean",
    "datetime",
    "date",
    "time",
    "json",
    "array",
    "binary",
    "uuid",
    "decimal",
    "unknown",
}

# Pattern-based mapping: regex pattern → normalized type
_TYPE_PATTERNS: list[tuple[str, str]] = [
    # Arrays (MUST be first — catches integer[], text[], etc. before type-specific patterns)
    (r".*\[\]$", "array"),  # PostgreSQL array notation: integer[], text[]
    (r"(?i)^array", "array"),
    # Vector / embedding types (before Binary: ``binary_vector`` is a vector).
    (r"(?i)^(dense_|knn_|float_|binary_|sparse_|float16_|bfloat16_)?vector\b", "array"),
    (r"(?i)^halfvec\b", "array"),         # pgvector half precision
    (r"(?i)^tensor\b", "array"),          # Vespa tensor(x[384])
    # Collection types: Arrow lists, Cassandra / Vespa containers.
    (r"(?i)^(large_|fixed_size_)?list\b", "array"),
    (r"(?i)^(set|tuple|weightedset)\s*<", "array"),
    (r"(?i)^(map|frozen)\s*<", "json"),
    (r"(?i)^struct\b", "json"),           # Arrow / Spark struct<...>
    (r"(?i)^dictionary\s*<", "string"),   # Arrow dictionary-encoded (categorical)

    # Interval (must be before int patterns)
    (r"(?i)^interval", "time"),

    # Strings
    (r"(?i)^(var)?char", "string"),
    (r"(?i)^text", "string"),
    (r"(?i)^string", "string"),
    (r"(?i)^keyword", "string"),  # Elasticsearch
    (r"(?i)^name", "string"),
    (r"(?i)^citext", "string"),
    (r"(?i)^nvar", "string"),  # SQL Server nvarchar
    (r"(?i)^ntext", "string"),
    (r"(?i)^clob", "string"),  # Oracle
    (r"(?i)^objectid", "string"),  # MongoDB ObjectId
    (r"(?i)^enum", "string"),
    (r"(?i)^(large_)?utf8$", "string"),    # Arrow
    (r"(?i)^large_string$", "string"),     # Arrow
    (r"(?i)^ascii$", "string"),            # Cassandra
    (r"(?i)^inet$", "string"),             # Cassandra / Postgres
    (r"(?i)^nclob", "string"),
    (r"(?i)^(var)?graphic", "string"),     # Db2 double-byte strings
    (r"(?i)^lvarchar", "string"),          # Informix
    (r"(?i)^symbol$", "string"),           # QuestDB / kdb+
    (r"(?i)^(text_\w+|strings?)$", "string"),  # Solr text_general, strings
    (r"(?i)^s?(solr\.)?(str|text)field$", "string"),  # Solr field classes

    # Integers
    (r"(?i)^(big|small|tiny|medium)?int(eger)?(\(\d+\))?$", "integer"),
    (r"(?i)^(big|small|tiny|medium)?int\d*$", "integer"),
    (r"(?i)^(big|small)?serial", "integer"),
    (r"(?i)^long", "integer"),
    (r"(?i)^number$", "integer"),
    (r"(?i)^u?int(8|16|32|64|128|256)$", "integer"),  # Arrow / ClickHouse / Typesense
    (r"(?i)^(varint|counter|byteint)$", "integer"),  # Cassandra / Teradata
    (r"(?i)^[pt](int|long)s?$", "integer"),          # Solr point / trie types
    (r"(?i)^(int|long)s$", "integer"),                # Solr multi-valued

    # Floats
    (r"(?i)^(double|float|real)", "float"),
    (r"(?i)^half_float", "float"),
    (r"(?i)^scaled_float", "float"),
    (r"(?i)^[pt](float|double)s?$", "float"),        # Solr point / trie types
    (r"(?i)^(float|double)s$", "float"),             # Solr multi-valued

    # Decimals
    (r"(?i)^(decimal|numeric|money)", "decimal"),
    (r"(?i)^big_?decimal$", "decimal"),              # Pinot BIG_DECIMAL
    (r"(?i)^number\(", "decimal"),  # Oracle NUMBER(p,s)

    # Booleans
    (r"(?i)^bool", "boolean"),
    (r"(?i)^bit$", "boolean"),
    (r"(?i)^booleans$", "boolean"),                  # Solr multi-valued

    # Datetime
    (r"(?i)^timestamp", "datetime"),
    (r"(?i)^datetime", "datetime"),
    (r"(?i)^[pt]dates?$", "datetime"),               # Solr point / trie dates
    (r"(?i)^seconddate$", "datetime"),               # SAP HANA
    (r"(?i)^date64$", "datetime"),                   # Arrow (ms since epoch)

    # Date
    (r"(?i)^date$", "date"),
    (r"(?i)^date32$", "date"),                       # Arrow

    # Time
    (r"(?i)^time$", "time"),
    (r"(?i)^time\s", "time"),
    (r"(?i)^time(32|64)\b", "time"),                 # Arrow
    (r"(?i)^duration\b", "time"),                   # Arrow / Cassandra

    # JSON
    (r"(?i)^json", "json"),
    (r"(?i)^object$", "json"),  # Elasticsearch object type
    (r"(?i)^nested$", "json"),  # Elasticsearch nested
    (r"(?i)^document$", "json"),

    # (arrays handled at top of list)

    # Binary
    (r"(?i)^(byte|blob|binary|bytea|image|varbinary)", "binary"),
    (r"(?i)^large_binary$", "binary"),   # Arrow
    (r"(?i)^raw", "binary"),  # Oracle RAW

    # UUID
    (r"(?i)^uuid", "uuid"),
    (r"(?i)^uniqueidentifier", "uuid"),  # SQL Server
    (r"(?i)^timeuuid$", "uuid"),         # Cassandra
]

_COMPILED_PATTERNS = [(re.compile(p), t) for p, t in _TYPE_PATTERNS]


def normalize_type(native_type: str) -> str:
    """
    Normalize a native database type to a portable type name.

    Examples:
        normalize_type("varchar(255)") → "string"
        normalize_type("int8") → "integer"
        normalize_type("TIMESTAMP WITH TIME ZONE") → "datetime"
        normalize_type("ObjectId") → "string"
        normalize_type("keyword") → "string"
        normalize_type("boolean") → "boolean"
        normalize_type("jsonb") → "json"
        normalize_type("_int4") → "array"  (PG array)
    """
    if not native_type:
        return "unknown"

    cleaned = native_type.strip()

    # PostgreSQL array prefix (e.g., _int4, _text)
    if cleaned.startswith("_"):
        return "array"

    for pattern, normalized in _COMPILED_PATTERNS:
        if pattern.search(cleaned):
            return normalized

    return "unknown"


def infer_token_from_value(value: Any) -> str:
    """Infer a normalized type token from a materialized Python result value.

    ``normalize_type`` works from a declared column type name (from
    introspection). A raw query result carries no declared types — only the
    Python values the driver materialized — so this maps those runtime values
    to the same :data:`NORMALIZED_TYPES` vocabulary. That lets a result grid be
    typed without a second schema round-trip.

    Returns ``"unknown"`` for ``None``: a caller types a column by scanning its
    rows for the first non-null value, so an all-null column legitimately
    stays ``"unknown"``.
    """
    if value is None:
        return "unknown"
    # bool is a subclass of int — must be tested first,
    # else every True/False would be reported as an integer column.
    if isinstance(value, bool):
        return "boolean"
    if isinstance(value, int):
        return "integer"
    if isinstance(value, float):
        return "float"
    if isinstance(value, Decimal):
        return "decimal"
    # datetime is a subclass of date — test datetime first.
    if isinstance(value, datetime):
        return "datetime"
    if isinstance(value, date):
        return "date"
    if isinstance(value, time):
        return "time"
    if isinstance(value, uuid.UUID):
        return "uuid"
    if isinstance(value, (bytes, bytearray, memoryview)):
        return "binary"
    if isinstance(value, dict):
        return "json"
    if isinstance(value, (list, tuple, set)):
        return "array"
    if isinstance(value, str):
        return "string"
    return "unknown"


def decimal_to_number(value: Decimal) -> float | str:
    """A driver ``Decimal`` as a JSON number when that is exact, else its text.

    SQL drivers hand back ``NUMERIC`` / ``DECIMAL`` values (and every
    ``SUM`` / ``AVG`` over them) as :class:`~decimal.Decimal`, which JSON
    cannot carry; serialised as-is it reached callers as a string
    (``"2698.00"``) and an aggregate looked like text. A value a float
    represents exactly (``Decimal("2698.00") == 2698.0``) becomes that
    float; one it cannot — more significant digits than a double holds,
    or NaN / Infinity, which JSON has no number for — stays a string so no
    digit is silently lost.
    """
    if not value.is_finite():
        return str(value)
    as_float = float(value)
    if Decimal(repr(as_float)) == value:
        return as_float
    return str(value)


def decimals_to_numbers(rows: list[dict[str, Any]]) -> list[dict[str, Any]]:
    """Apply :func:`decimal_to_number` to every top-level ``Decimal`` cell, in place."""
    for row in rows:
        for key, cell in row.items():
            if isinstance(cell, Decimal):
                row[key] = decimal_to_number(cell)
    return rows
