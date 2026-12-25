"""Hive / Spark SQL read-only guard — the dialect half of db-core's AST guard.

db-core's :func:`~datalic_db_core.read_guard.enforce_read_only_sql` parses
the query (sqlglot ``hive`` or ``spark`` dialect) and refuses anything that
is not one read statement. That already covers ``INSERT OVERWRITE
[LOCAL] DIRECTORY``, ``LOAD DATA``, ``ADD JAR``, ``CREATE [TEMPORARY]
FUNCTION ... USING JAR``, ``MSCK REPAIR``, ``SET`` / ``RESET``, ``dfs``,
``!cmd``, ``CACHE`` / ``UNCACHE`` / ``REFRESH`` and ``ANALYZE TABLE``.

Three HiveServer2-family escapes still look like a plain ``SELECT`` to it,
so this module refuses them (fail closed):

* ``SELECT TRANSFORM(col) USING '<shell command>'`` — Hive/Spark script
  transforms pipe rows through an arbitrary program on the cluster.
* ``reflect`` / ``reflect2`` / ``java_method`` / ``try_reflect`` — call an
  arbitrary Java static method; ``in_file`` reads a server-side file.
* ``SELECT * FROM parquet.`/path``` (and csv / json / orc / text / avro /
  delta / ...) — a direct file-path read that bypasses the metastore and
  any table-level authorization, including local server files.
"""

from __future__ import annotations

from sqlglot import expressions as exp

from datalic_db_core.read_guard import (
    ReadOnlyQueryError,
    ReadOnlyStatement,
    enforce_read_only_sql,
)

#: sqlglot dialects this family parses with, by connector key.
#: Impala SQL is HiveQL family; sqlglot has no Impala dialect of its own.
SQL_DIALECTS: dict[str, str] = {"hive": "hive", "spark": "spark", "impala": "hive"}

#: Functions refused on a read-only connection, lowercased. Added to
#: db-core's generic set (``sleep`` / ``nextval`` / ``setval``).
SIDE_EFFECT_FUNCTIONS: frozenset[str] = frozenset({
    "reflect", "reflect2", "java_method", "try_reflect",  # arbitrary Java calls
    "in_file",  # reads a file on the HiveServer2 host
})

#: Data-source names Spark (and Hive-on-Spark) accept as a "database"
#: qualifier meaning "read this path directly": ``parquet.`/x```.
FILE_FORMAT_QUALIFIERS: frozenset[str] = frozenset({
    "parquet", "orc", "json", "csv", "text", "avro", "delta", "binaryfile",
    "xml", "hudi", "iceberg", "file", "jdbc", "libsvm", "image",
})


def _refuse(reason: str, sql: str) -> ReadOnlyQueryError:
    preview = " ".join(sql.split())[:120]
    return ReadOnlyQueryError(f"Read-only mode: {reason}. Query: {preview}")


def _check_family_escapes(root: exp.Expression, sql: str) -> None:
    for node in root.walk():
        target = node[0] if isinstance(node, tuple) else node
        if isinstance(target, exp.QueryTransform):
            raise _refuse("TRANSFORM ... USING runs an external script and is not allowed", sql)
        if isinstance(target, exp.Table):
            qualifier = (target.db or "").strip("`").lower()
            if qualifier in FILE_FORMAT_QUALIFIERS:
                raise _refuse(
                    f"direct file-path reads ({qualifier}.`<path>`) bypass table "
                    f"authorization and are not allowed",
                    sql,
                )


def enforce_hive_read_only(sql: str, dialect: str = "hive") -> ReadOnlyStatement:
    """Refuse ``sql`` unless it is one read-only Hive / Spark SQL statement.

    ``dialect`` is the connector key (``hive`` or ``spark``). Raises
    :class:`~datalic_db_core.read_guard.ReadOnlyQueryError` (a
    ``ValueError``) with the reason; returns the parsed statement.
    """
    try:
        sqlglot_dialect = SQL_DIALECTS[dialect]
    except KeyError as e:
        raise ValueError(f"unknown HiveServer2-family dialect: {dialect!r}") from e
    stmt = enforce_read_only_sql(
        sql, dialect=sqlglot_dialect, denied_functions=SIDE_EFFECT_FUNCTIONS,
    )
    if isinstance(stmt.root, exp.Expression):
        _check_family_escapes(stmt.root, sql)
    return stmt


def enforce_spark_read_only(sql: str) -> ReadOnlyStatement:
    """Spark SQL form of :func:`enforce_hive_read_only`."""
    return enforce_hive_read_only(sql, dialect="spark")


def raise_if_not_read_only(sql: str, dialect: str = "hive") -> None:
    """Access-control form of :func:`enforce_hive_read_only`.

    Raises ``ReadOnlyViolationError`` (the canonical read-only error the
    agent treats as non-retriable) with the canonical message; the guard's
    specific reason is chained as ``__cause__``.
    """
    from datalic_db_core.read_only import READ_ONLY_ERROR_MSG, ReadOnlyViolationError

    try:
        enforce_hive_read_only(sql, dialect=dialect)
    except ReadOnlyQueryError as e:
        raise ReadOnlyViolationError(READ_ONLY_ERROR_MSG) from e


__all__ = [
    "FILE_FORMAT_QUALIFIERS",
    "SIDE_EFFECT_FUNCTIONS",
    "SQL_DIALECTS",
    "enforce_hive_read_only",
    "enforce_spark_read_only",
    "raise_if_not_read_only",
]
