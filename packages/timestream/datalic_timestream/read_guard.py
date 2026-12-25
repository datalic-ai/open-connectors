"""Timestream read-only guard — the dialect half of db-core's AST guard.

Timestream for LiveAnalytics SQL is a Presto/Trino-family dialect, so the
query is parsed with sqlglot's ``trino`` dialect by db-core's
:func:`~datalic_db_core.read_guard.enforce_read_only_sql`, which refuses
anything that is not one read statement. That covers ``UNLOAD`` (Timestream's
only statement that writes: it exports a result to S3), which does not parse
as a read and is refused. The ``timestream-query`` API itself runs no DML or
DDL; this guard is the wall that keeps UNLOAD out.
"""

from __future__ import annotations

import re

from datalic_db_core.read_guard import ReadOnlyQueryError, ReadOnlyStatement, enforce_read_only_sql

SQL_DIALECT = "trino"

#: Timestream duration literals (``ago(15m)``, ``bin(time, 1h)``) — not Trino syntax.
_DURATION = re.compile(r"(?<![\w.])\d+(?:\.\d+)?(?:ns|us|ms|s|m|h|d)\b", re.IGNORECASE)
#: ``measure_value::double`` names a column on single-measure tables — not a Trino cast.
_MEASURE_VALUE = re.compile(r"\bmeasure_value::(\w+)", re.IGNORECASE)
_QUOTED = re.compile(r"('(?:[^']|'')*'|\"(?:[^\"]|\"\")*\")")


def parseable(sql: str) -> str:
    """``sql`` with Timestream's own literals rewritten so a Trino parser can read it.

    Only for the guard's parse: ``1h`` becomes ``1`` and ``measure_value::double``
    becomes the identifier ``measure_value__double``. String literals and quoted
    identifiers are left alone. The query sent to Timestream is never rewritten.
    """
    parts = _QUOTED.split(sql)
    for i in range(0, len(parts), 2):  # even parts are outside quotes
        parts[i] = _MEASURE_VALUE.sub(r"measure_value__\1", _DURATION.sub(lambda m: re.match(r"\d+", m.group(0)).group(0), parts[i]))
    return "".join(parts)


def enforce_timestream_read_only(sql: str) -> ReadOnlyStatement:
    """Refuse ``sql`` unless it is one read-only Timestream statement (``ReadOnlyQueryError``)."""
    if isinstance(sql, str) and sql.lstrip().upper().startswith("UNLOAD"):
        raise ReadOnlyQueryError("Read-only mode: UNLOAD writes the result to Amazon S3 and is not allowed")
    if not isinstance(sql, str):
        raise ReadOnlyQueryError(f"Read-only mode: SQL must be a string, got {type(sql).__name__}")
    return enforce_read_only_sql(parseable(sql), dialect=SQL_DIALECT)


def raise_if_not_read_only(sql: str) -> None:
    """Access-control form: the canonical ``ReadOnlyViolationError`` with the reason chained."""
    from datalic_db_core.read_only import READ_ONLY_ERROR_MSG, ReadOnlyViolationError

    try:
        enforce_timestream_read_only(sql)
    except ReadOnlyQueryError as e:
        raise ReadOnlyViolationError(f"{READ_ONLY_ERROR_MSG} ({e})") from e


__all__ = ["SQL_DIALECT", "enforce_timestream_read_only", "raise_if_not_read_only"]
