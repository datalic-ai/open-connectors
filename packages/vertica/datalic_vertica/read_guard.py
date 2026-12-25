"""Vertica read-only guard — the dialect half of db-core's AST guard.

db-core's :func:`~datalic_db_core.read_guard.enforce_read_only_sql` parses
the query and refuses anything that is not a single read statement. sqlglot
has no Vertica dialect; Vertica's SQL descends from PostgreSQL's, so the
query is parsed with the ``postgres`` dialect. What that parser cannot know
is Vertica's large family of *meta-functions*: administration is done with
``SELECT <function>(...)`` — closing sessions, purging, dropping partitions,
exporting files, training ML models that create tables. Those are refused
here by exact name and by prefix, and ``seq.NEXTVAL`` (a column reference
to the parser) is refused by walking the tree.

Vertica-only read syntax the postgres parser cannot read (``TIMESERIES``,
``LIMIT ... OVER``, ``MATCH``) is refused — fail closed.
"""

from __future__ import annotations

import logging
import re
from dataclasses import dataclass

from sqlglot import expressions as exp

from datalic_db_core.read_guard import (
    ReadOnlyQueryError,
    ReadOnlyStatement,
    enforce_read_only_sql,
)

logger = logging.getLogger(__name__)

#: sqlglot dialect used to parse queries for this connector (closest to Vertica).
SQL_DIALECT = "postgres"

#: Functions refused on a read-only connection, lowercased. A trailing
#: ``.`` refuses a whole package. Added to db-core's generic set
#: (``sleep`` / ``nextval`` / ``setval``).
SIDE_EFFECT_FUNCTIONS: frozenset[str] = frozenset({
    # Sessions and statements
    "interrupt_statement", "shutdown", "notify",
    # Storage maintenance
    "purge", "make_ahm_now", "do_tm_task", "evaluate_delete_performance",
    # Flex tables: these create or rewrite tables / views
    "compute_flextable_keys", "compute_flextable_keys_and_build_view",
    "build_flextable_view", "materialize_flextable_columns",
    "restore_flextable_default_keys_table_name",
    # Machine learning: training creates a model; data prep creates tables / views
    "linear_reg", "logistic_reg", "poisson_reg", "kmeans", "bisecting_kmeans", "kprototypes",
    "naive_bayes", "rf_classifier", "rf_regressor", "svm_classifier", "svm_regressor",
    "xgb_classifier", "xgb_regressor", "pca", "svd", "iforest", "arima", "autoregressor",
    "moving_average", "one_hot_encoder_fit", "normalize_fit", "detect_outliers", "balance",
    "impute", "normalize", "import_models", "export_models", "upgrade_model",
    "delete_model", "train_model",
    # Sequence advance
    "nextvaluefor",
})

#: Meta-function name prefixes refused on a read-only connection.
SIDE_EFFECT_PREFIXES: tuple[str, ...] = (
    "close_", "purge_", "analyze_", "export_", "set_", "clear_", "drop_", "release_",
    "enable_", "disable_", "reenable_", "copy_", "move_", "swap_", "partition_",
    "rebalance", "start_", "stop_", "cancel_", "refresh", "reset_", "alter_", "create_",
    "install_", "uninstall_", "restore_", "rotate_", "flush_", "mark_", "reload_",
    "sync_", "upgrade_", "add_", "remove_", "assign_", "demote_", "promote_", "hard_",
    "retire_", "migrate_", "update_", "delete_", "save_", "import_", "make_",
)


_EXPLAIN_PREFIX_RE = re.compile(
    r"\A\s*EXPLAIN(?:\s+(?:VERBOSE|LOCAL|JSON|GRAPHVIZ|ANNOTATED))*\s+", re.IGNORECASE,
)


@dataclass(frozen=True)
class VerticaStatement:
    """A query the guard accepted; ``body`` has no trailing ``;``."""

    sql: str
    body: str
    statement: ReadOnlyStatement

    @property
    def has_row_limit(self) -> bool:
        """True when the top-level statement already caps its rows."""
        return self.statement.has_row_limit


def _refuse(reason: str, sql: str) -> ReadOnlyQueryError:
    preview = " ".join(sql.split())[:120]
    logger.warning("[read_guard] vertica refused: %s | sql=%r", reason, preview)
    return ReadOnlyQueryError(f"Read-only mode: {reason}. Query: {preview}")


def _function_name(node: exp.Func) -> str:
    if isinstance(node, exp.Anonymous):
        return str(node.name or "").strip('"').lower()
    return node.sql_name().lower()


def _check_tree_extras(root: exp.Expression, sql: str) -> None:
    for func in root.find_all(exp.Func):
        name = _function_name(func)
        if name.startswith(SIDE_EFFECT_PREFIXES):
            raise _refuse(
                f"function {name}() is a Vertica meta-function with side effects and is "
                f"blocked on a read-only connection",
                sql,
            )
    for col in root.find_all(exp.Column):
        if col.table and col.name.lower() == "nextval":
            raise _refuse("seq.NEXTVAL advances a sequence", sql)


def enforce_vertica_read_only(sql: str) -> VerticaStatement:
    """Refuse ``sql`` unless it is one read-only Vertica statement.

    Raises :class:`~datalic_db_core.read_guard.ReadOnlyQueryError`
    (a ``ValueError``) with the reason; returns the accepted statement.
    """
    statement = enforce_read_only_sql(
        sql, dialect=SQL_DIALECT, denied_functions=SIDE_EFFECT_FUNCTIONS,
    )
    if statement.kind == "EXPLAIN":
        # db-core vetted the explained statement with the exact-name list;
        # run the Vertica-only checks on it too.
        inner = _EXPLAIN_PREFIX_RE.sub("", sql, count=1)
        if inner == sql:
            raise _refuse("EXPLAIN options could not be verified", sql)
        enforce_vertica_read_only(inner)
    elif isinstance(statement.root, exp.Expression):
        _check_tree_extras(statement.root, sql)
    body = sql.rstrip()
    while body.endswith(";"):
        body = body[:-1].rstrip()
    return VerticaStatement(sql=sql, body=body, statement=statement)


def raise_if_not_read_only(sql: str) -> None:
    """Access-control form of :func:`enforce_vertica_read_only`.

    Raises ``ReadOnlyViolationError`` (the canonical read-only error the
    agent treats as non-retriable) with the canonical message; the guard's
    specific reason is logged and chained as ``__cause__``.
    """
    from datalic_db_core.read_only import READ_ONLY_ERROR_MSG, ReadOnlyViolationError

    try:
        enforce_vertica_read_only(sql)
    except ReadOnlyQueryError as e:
        raise ReadOnlyViolationError(READ_ONLY_ERROR_MSG) from e


__all__ = [
    "SIDE_EFFECT_FUNCTIONS",
    "SIDE_EFFECT_PREFIXES",
    "SQL_DIALECT",
    "VerticaStatement",
    "enforce_vertica_read_only",
    "raise_if_not_read_only",
]
